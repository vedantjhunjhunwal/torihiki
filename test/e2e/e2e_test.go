// Package e2e builds the real binary, runs it against PostgreSQL and drives
// it over HTTP: full purchase journey, search freshness, kill -9 during
// purchases with recovery on restart, and graceful shutdown on SIGTERM.
package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/db"
	"github.com/vedantjhunjhunwal/torihiki/internal/testdb"
)

type server struct {
	cmd  *exec.Cmd
	base string
	out  *strings.Builder
}

func freePort(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return fmt.Sprint(l.Addr().(*net.TCPAddr).Port)
}

func build(t *testing.T) string {
	bin := filepath.Join(t.TempDir(), "torihiki")
	out, err := exec.Command("go", "build", "-race", "-o", bin, "../../cmd/torihiki").CombinedOutput()
	if err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func start(t *testing.T, bin, dsn string, extra ...string) *server {
	port := freePort(t)
	cmd := exec.Command(bin)
	cmd.Env = append(os.Environ(), "TORIHIKI_DSN="+dsn, "PORT="+port, "SEED_USERS=80", "RECONCILE_AFTER=1s")
	cmd.Env = append(cmd.Env, extra...)
	out := &strings.Builder{}
	cmd.Stdout, cmd.Stderr = &syncWriter{w: out}, &syncWriter{w: out}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	s := &server{cmd: cmd, base: "http://127.0.0.1:" + port, out: out}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(s.base + "/readyz"); err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return s
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	cmd.Process.Kill()
	t.Fatalf("server not ready:\n%s", out)
	return nil
}

type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func (s *server) call(t *testing.T, method, path, user, body string, hdr ...string) (int, map[string]any) {
	req, _ := http.NewRequest(method, s.base+path, strings.NewReader(body))
	if user != "" {
		req.Header.Set("X-User-ID", user)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return -1, nil
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]any
	json.Unmarshal(b, &m)
	return resp.StatusCode, m
}

func TestEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("e2e")
	}
	_, dsn := testdb.New(t)
	bin := build(t)
	s := start(t, bin, dsn, "PSP_LATENCY_MS=150") // slow PSP so the kill lands mid-payment

	// 1. A seller lists 30 items; search must show them within a second.
	var ids []string
	for i := 0; i < 30; i++ {
		code, it := s.call(t, "POST", "/v1/items", "1",
			fmt.Sprintf(`{"title":"NIKE ダンク ロー ブラック %d","category":"靴","condition":"good","price":%d}`, i, 5000+i*100))
		if code != 201 {
			t.Fatalf("list: %d %v", code, it)
		}
		ids = append(ids, fmt.Sprint(int64(it["id"].(float64))))
	}
	listed := time.Now()
	for {
		_, res := s.call(t, "GET", "/v1/search?q="+url.QueryEscape("ﾅｲｷ だんく"), "", "")
		if res != nil && res["total"].(float64) == 30 {
			break
		}
		if time.Since(listed) > time.Second {
			t.Fatalf("search not fresh after 1s: %v", res)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Logf("new listings searchable after %v", time.Since(listed).Round(time.Millisecond))

	// 2. 60 buyers race for the first item: exactly one wins.
	var wins atomic.Int64
	var wg sync.WaitGroup
	for b := 2; b <= 61; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			if code, _ := s.call(t, "POST", "/v1/items/"+ids[0]+"/purchase", fmt.Sprint(b), "", "Idempotency-Key", fmt.Sprintf("race-key-%d", b)); code == 201 {
				wins.Add(1)
			}
		}(b)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("%d winners", wins.Load())
	}

	// 3. kill -9 in the middle of a purchase burst over 300 fresh items.
	var burst []string
	for i := 0; i < 300; i++ {
		_, it := s.call(t, "POST", "/v1/items", "1", fmt.Sprintf(`{"title":"ノースフェイス ヌプシ %d","category":"アウター","condition":"good","price":%d}`, i, 20000+i))
		burst = append(burst, fmt.Sprint(int64(it["id"].(float64))))
	}
	stopLoad := make(chan struct{})
	var sent atomic.Int64
	for b := 2; b <= 41; b++ {
		wg.Add(1)
		go func(b int) {
			defer wg.Done()
			for k := 0; ; k++ {
				select {
				case <-stopLoad:
					return
				default:
				}
				item := burst[(b*7+k)%len(burst)]
				s.call(t, "POST", "/v1/items/"+item+"/purchase", fmt.Sprint(b), "", "Idempotency-Key", fmt.Sprintf("burst-%d-%d", b, k))
				sent.Add(1)
			}
		}(b)
	}
	time.Sleep(400 * time.Millisecond)
	s.cmd.Process.Signal(syscall.SIGKILL)
	s.cmd.Wait()
	close(stopLoad)
	wg.Wait()
	t.Logf("killed with -9 after %d purchase requests", sent.Load())

	// 4. Restart with lossy PSP responses; nobody retries, so the reconciler
	// has to settle every unknown payment.
	left := pendingOrders(t, dsn)
	t.Logf("left behind by the crash: %d orders with unknown payment (%d already charged by the PSP)", left,
		count(t, dsn, `SELECT count(*) FROM orders o JOIN psp.charges c ON c.idempotency_key = o.payment_ref
			WHERE o.status = 'pending_payment' AND c.status = 'captured'`))
	if left == 0 {
		t.Log("warning: the kill did not land mid-payment this run")
	}
	s = start(t, bin, dsn, "PSP_LOSE_EVERY=2")
	for i := 0; i < 2; i++ {
		_, it := s.call(t, "POST", "/v1/items", "1", `{"title":"アディダス スタンスミス 白","category":"靴","condition":"new","price":9000}`)
		id := fmt.Sprint(int64(it["id"].(float64)))
		s.call(t, "POST", "/v1/items/"+id+"/purchase", fmt.Sprint(70+i), "", "Idempotency-Key", fmt.Sprintf("lossy-key-%d", i))
	}
	deadline := time.Now().Add(10 * time.Second)
	var rep map[string]any
	for {
		var code int
		code, rep = s.call(t, "GET", "/v1/admin/audit", "", "")
		if code == 200 && pendingOrders(t, dsn) == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("not settled: %d %v pending=%d\n%s", code, rep, pendingOrders(t, dsn), s.out)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if rep["ok"] != true {
		t.Fatalf("audit after crash: %v", rep)
	}

	// 5. Search agrees with the database after the crash and restart.
	_, res := s.call(t, "GET", "/v1/search?q=nike&limit=100", "", "")
	if got, want := int(res["total"].(float64)), onSale(t, dsn, "%NIKE%"); got != want {
		t.Fatalf("search shows %d on-sale NIKE items, database has %d", got, want)
	}

	// 6. Full journey on a fresh item, then graceful shutdown.
	_, it := s.call(t, "POST", "/v1/items", "1", `{"title":"任天堂 スイッチ 本体","category":"ゲーム","condition":"like_new","price":25000}`)
	id := fmt.Sprint(int64(it["id"].(float64)))
	code, o := s.call(t, "POST", "/v1/items/"+id+"/purchase", "79", "", "Idempotency-Key", "journey-0001")
	for code == 503 { // lossy PSP: retry with the same key, as a client should
		code, o = s.call(t, "POST", "/v1/items/"+id+"/purchase", "79", "", "Idempotency-Key", "journey-0001")
	}
	if code != 201 {
		t.Fatalf("journey purchase: %d %v", code, o)
	}
	oid := fmt.Sprint(int64(o["id"].(float64)))
	if c, _ := s.call(t, "POST", "/v1/orders/"+oid+"/ship", "1", ""); c != 200 {
		t.Fatalf("ship %d", c)
	}
	if c, _ := s.call(t, "POST", "/v1/orders/"+oid+"/receive", "79", `{"rating":"good"}`); c != 200 {
		t.Fatalf("receive %d", c)
	}
	if c, rep := s.call(t, "GET", "/v1/admin/audit", "", ""); c != 200 || rep["ok"] != true {
		t.Fatalf("final audit %d %v", c, rep)
	}
	s.cmd.Process.Signal(syscall.SIGTERM)
	done := make(chan error, 1)
	go func() { done <- s.cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("unclean exit: %v\n%s", err, s.out)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("did not stop on SIGTERM")
	}
}

func pendingOrders(t *testing.T, dsn string) int {
	return count(t, dsn, `SELECT count(*) FROM orders WHERE status = 'pending_payment'`)
}

func onSale(t *testing.T, dsn, like string) int {
	return count(t, dsn, `SELECT count(*) FROM items WHERE status = 'on_sale' AND title LIKE $1`, like)
}

func count(t *testing.T, dsn, q string, args ...any) int {
	d, err := db.Open(context.Background(), dsn, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	var n int
	if err := d.QueryRowContext(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

package api_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/vedantjhunjhunwal/torihiki/internal/api"
	"github.com/vedantjhunjhunwal/torihiki/internal/market"
	"github.com/vedantjhunjhunwal/torihiki/internal/psp"
	"github.com/vedantjhunjhunwal/torihiki/internal/search"
	"github.com/vedantjhunjhunwal/torihiki/internal/testdb"
)

type client struct {
	t   *testing.T
	url string
}

func (c client) do(method, path string, user string, body string, hdr ...string) (int, http.Header, map[string]any) {
	c.t.Helper()
	req, _ := http.NewRequest(method, c.url+path, strings.NewReader(body))
	if user != "" {
		req.Header.Set("X-User-ID", user)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var m map[string]any
	json.Unmarshal(b, &m)
	return resp.StatusCode, resp.Header, m
}

func setup(t *testing.T) (client, *search.Tailer, *psp.Client) {
	d, _ := testdb.New(t)
	pay := psp.New(d)
	svc := market.New(d, pay)
	for i := int64(1); i <= 3; i++ {
		svc.EnsureUser(context.Background(), i, "u")
	}
	ix := search.NewIndex()
	srv := &api.Server{Market: svc, Index: ix, DB: d, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	return client{t, ts.URL}, &search.Tailer{DB: d, Index: ix}, pay
}

func TestHTTPTransactionFlow(t *testing.T) {
	c, tail, _ := setup(t)
	code, _, it := c.do("POST", "/v1/items", "1", `{"title":"ナイキ エアマックス90 ブラック","category":"靴","brand":"NIKE","condition":"good","price":8800}`)
	if code != 201 {
		t.Fatalf("list: %d %v", code, it)
	}
	id := int64(it["id"].(float64))
	path := "/v1/items/" + jsonNum(id)

	tail.Poll(context.Background())
	code, _, res := c.do("GET", "/v1/search?q="+url.QueryEscape("ﾅｲｷ ぶらっく"), "", "")
	if code != 200 || res["total"].(float64) != 1 {
		t.Fatalf("search: %d %v", code, res)
	}

	if code, _, _ := c.do("POST", path+"/purchase", "", "", "Idempotency-Key", "k-00000001"); code != 401 {
		t.Fatalf("no user: %d", code)
	}
	if code, _, _ := c.do("POST", path+"/purchase", "2", ""); code != 400 {
		t.Fatalf("no key: %d", code)
	}
	code, h, o := c.do("POST", path+"/purchase", "2", "", "Idempotency-Key", "k-00000001")
	if code != 201 || h.Get("Idempotent-Replayed") != "" {
		t.Fatalf("buy: %d %v", code, o)
	}
	code, h, o2 := c.do("POST", path+"/purchase", "2", "", "Idempotency-Key", "k-00000001")
	if code != 201 || h.Get("Idempotent-Replayed") != "true" || o2["id"] != o["id"] {
		t.Fatalf("replay: %d %v %v", code, h, o2)
	}
	if code, _, _ := c.do("POST", path+"/purchase", "3", "", "Idempotency-Key", "k-00000002"); code != 409 {
		t.Fatalf("second buyer: %d", code)
	}

	tail.Poll(context.Background())
	if _, _, res := c.do("GET", "/v1/search?q=nike", "", ""); res["total"].(float64) != 0 {
		t.Fatalf("item in trading must leave search: %v", res)
	}

	order := "/v1/orders/" + jsonNum(int64(o["id"].(float64)))
	if code, _, _ := c.do("GET", order, "3", ""); code != 404 {
		t.Fatalf("stranger sees order: %d", code)
	}
	if code, _, _ := c.do("POST", order+"/ship", "2", ""); code != 403 {
		t.Fatalf("buyer ships: %d", code)
	}
	if code, _, _ := c.do("POST", order+"/ship", "1", ""); code != 200 {
		t.Fatalf("ship: %d", code)
	}
	if code, _, _ := c.do("POST", order+"/receive", "2", `{"rating":"meh"}`); code != 400 {
		t.Fatalf("bad rating: %d", code)
	}
	if code, _, _ := c.do("POST", order+"/receive", "2", `{"rating":"good","extra":1}`); code != 400 {
		t.Fatalf("unknown field: %d", code)
	}
	if code, _, done := c.do("POST", order+"/receive", "2", `{"rating":"good"}`); code != 200 || done["status"] != "completed" {
		t.Fatalf("receive: %d %v", code, done)
	}
	code, _, rep := c.do("GET", "/v1/admin/audit", "", "")
	if code != 200 || rep["ok"] != true || rep["seller_payouts"].(float64) != 8800-880 {
		t.Fatalf("audit: %d %v", code, rep)
	}
}

func TestHTTPErrorsAndValidation(t *testing.T) {
	c, _, pay := setup(t)
	cases := []struct {
		method, path, user, body string
		want                     int
	}{
		{"POST", "/v1/items", "1", `{"title":"x","category":"c","condition":"new","price":100}`, 400},
		{"POST", "/v1/items", "1", `{not json`, 400},
		{"POST", "/v1/items", "abc", `{}`, 401},
		{"GET", "/v1/items/0", "", "", 400},
		{"GET", "/v1/items/999", "", "", 404},
		{"GET", "/v1/search?sort=random", "", "", 400},
		{"GET", "/v1/search?min_price=-1", "", "", 400},
		{"DELETE", "/v1/items/1", "1", "", 405},
	}
	for _, tc := range cases {
		if code, _, body := c.do(tc.method, tc.path, tc.user, tc.body); code != tc.want {
			t.Errorf("%s %s: got %d want %d (%v)", tc.method, tc.path, code, tc.want, body)
		}
	}
	// PSP response lost: 503 with Retry-After, and the retry succeeds once
	_, _, it := c.do("POST", "/v1/items", "1", `{"title":"ソニー α7","category":"カメラ","condition":"good","price":90000}`)
	p := "/v1/items/" + jsonNum(int64(it["id"].(float64))) + "/purchase"
	pay.Faults.LoseResponseEvery.Store(1)
	code, h, _ := c.do("POST", p, "2", "", "Idempotency-Key", "retry-key-1")
	if code != 503 || h.Get("Retry-After") != "1" {
		t.Fatalf("pending: %d %v", code, h)
	}
	pay.Faults.LoseResponseEvery.Store(0)
	if code, _, _ := c.do("POST", p, "2", "", "Idempotency-Key", "retry-key-1"); code != 201 {
		t.Fatalf("retry: %d", code)
	}
	if code, _, _ := c.do("POST", "/v1/items/"+jsonNum(int64(it["id"].(float64)))+"/purchase", "2", "", "Idempotency-Key", "retry-key-1"); code != 201 {
		t.Fatalf("replay: %d", code)
	}
}

func TestMetricsExposed(t *testing.T) {
	c, _, _ := setup(t)
	c.do("GET", "/healthz", "", "")
	resp, err := http.Get(c.url + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	for _, want := range []string{
		`torihiki_http_requests_total{route="GET /healthz",code="200"} 1`,
		`torihiki_http_request_duration_seconds_bucket{route="GET /healthz",le="+Inf"} 1`,
	} {
		if !strings.Contains(string(b), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

func jsonNum(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

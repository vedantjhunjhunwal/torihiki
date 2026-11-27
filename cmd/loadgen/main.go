// Command loadgen drives a running Torihiki server with a mix of searches and
// contended purchases, then checks the audit endpoint.
//
//	go run ./cmd/loadgen -url http://localhost:8080 -items 2000 -workers 64 -duration 20s
//
// The server must have been started with SEED_USERS >= workers+1.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"sort"
	"sync"
	"time"
)

var queries = []string{"ナイキ スニーカー", "ﾅｲｷ ぶらっく", "adidas 白", "ユニクロ tシャツ", "ノースフェイス ジャケット",
	"sony カメラ", "任天堂 switch", "スニーカー 27cm", "ジャケット", "キャノン"}
var titles = []string{"NIKE エアマックス ブラック", "アディダス スタンスミス ホワイト", "UNIQLO エアリズム Tシャツ 白",
	"THE NORTH FACE ヌプシ ジャケット", "ソニー α7 カメラ", "Nintendo Switch 本体", "ナイキ ダンク 27cm", "キヤノン EOS カメラ"}

type stats struct {
	mu   sync.Mutex
	lat  map[string][]time.Duration
	code map[string]int
}

func (s *stats) add(op string, d time.Duration, code int) {
	s.mu.Lock()
	s.lat[op] = append(s.lat[op], d)
	s.code[fmt.Sprintf("%s %d", op, code)]++
	s.mu.Unlock()
}

func pct(d []time.Duration, p float64) time.Duration {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return d[int(math.Min(float64(len(d)-1), p*float64(len(d))))]
}

func main() {
	base := flag.String("url", "http://localhost:8080", "server URL")
	nItems := flag.Int("items", 2000, "items to list before the run")
	workers := flag.Int("workers", 64, "concurrent clients")
	dur := flag.Duration("duration", 20*time.Second, "run length")
	searchShare := flag.Int("search", 80, "percent of requests that are searches")
	flag.Parse()

	tr := &http.Transport{MaxIdleConnsPerHost: *workers * 2}
	cl := &http.Client{Transport: tr, Timeout: 10 * time.Second}
	do := func(method, path, user, key string, body []byte) (int, []byte) {
		req, _ := http.NewRequest(method, *base+path, bytes.NewReader(body))
		req.Header.Set("X-User-ID", user)
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := cl.Do(req)
		if err != nil {
			return -1, nil
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return resp.StatusCode, b
	}

	// sellers are the last user id; buyers are 1..workers
	seller := fmt.Sprint(*workers + 1)
	var ids []int64
	for i := 0; i < *nItems; i++ {
		body, _ := json.Marshal(map[string]any{"title": fmt.Sprintf("%s %d", titles[i%len(titles)], i), "category": "c",
			"condition": "good", "price": 1000 + i})
		code, b := do("POST", "/v1/items", seller, "", body)
		if code != 201 {
			log.Fatalf("list item: %d %s", code, b)
		}
		var it struct{ ID int64 }
		json.Unmarshal(b, &it)
		ids = append(ids, it.ID)
	}
	time.Sleep(500 * time.Millisecond) // let the index catch up

	st := &stats{lat: map[string][]time.Duration{}, code: map[string]int{}}
	stop := time.Now().Add(*dur)
	var wg sync.WaitGroup
	for w := 1; w <= *workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(w), 99))
			for k := 0; time.Now().Before(stop); k++ {
				t0 := time.Now()
				if r.IntN(100) < *searchShare {
					code, _ := do("GET", "/v1/search?q="+url.QueryEscape(queries[r.IntN(len(queries))]), fmt.Sprint(w), "", nil)
					st.add("search", time.Since(t0), code)
					continue
				}
				// purchases concentrate on a hot 5% of items to create contention
				item := ids[r.IntN(max(1, len(ids)/20))]
				if r.IntN(2) == 0 {
					item = ids[r.IntN(len(ids))]
				}
				key := fmt.Sprintf("load-%d-%d", w, k)
				code, _ := do("POST", fmt.Sprintf("/v1/items/%d/purchase", item), fmt.Sprint(w), key, nil)
				for tries := 0; code == 503 && tries < 5; tries++ {
					code, _ = do("POST", fmt.Sprintf("/v1/items/%d/purchase", item), fmt.Sprint(w), key, nil)
				}
				st.add("purchase", time.Since(t0), code)
			}
		}(w)
	}
	wg.Wait()

	total := 0
	fmt.Printf("%d workers for %v against %s (%d items)\n\n", *workers, *dur, *base, *nItems)
	fmt.Printf("%-9s %8s %8s %9s %9s %9s\n", "op", "requests", "req/s", "p50", "p95", "p99")
	for _, op := range []string{"search", "purchase"} {
		l := st.lat[op]
		if len(l) == 0 {
			continue
		}
		total += len(l)
		fmt.Printf("%-9s %8d %8.0f %9v %9v %9v\n", op, len(l), float64(len(l))/dur.Seconds(),
			pct(l, .5).Round(10*time.Microsecond), pct(l, .95).Round(10*time.Microsecond), pct(l, .99).Round(10*time.Microsecond))
	}
	fmt.Printf("%-9s %8d %8.0f\n\nstatus codes:", "total", total, float64(total)/dur.Seconds())
	var keys []string
	for k := range st.code {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		fmt.Printf("  %s=%d", k, st.code[k])
	}
	code, b := do("GET", "/v1/admin/audit", "1", "", nil)
	fmt.Printf("\n\naudit (%d): %s\n", code, b)
}

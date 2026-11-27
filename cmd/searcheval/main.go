// Command searcheval measures search quality and latency on a synthetic
// Japanese marketplace catalogue with graded relevance labels.
//
// It compares three systems over the same items in PostgreSQL:
//
//	sql-ilike     each query word must appear in title+description (ILIKE), newest first
//
// Recall is over the full result set: the share of exact-match listings
// (right brand, type and colour) a buyer can reach at all. Precision is the
// share of returned listings that are exact matches (non-empty results only).
//
//	torihiki      Normalize + bigrams + dictionary + BM25 (+ relaxed fallback)
//	no-dictionary torihiki with the synonym dictionary switched off (ablation)
//
// Titles and queries are written with independently chosen surface forms
// (ナイキ / ﾅｲｷ / ＮＩＫＥ / ないき / Nike ...). The dictionary lists only one
// Latin and one katakana/kanji form per concept, so width, case and
// hiragana variants have to be solved by normalisation, not by the labels.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math"
	"math/rand/v2"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/vedantjhunjhunwal/torihiki/internal/db"
	"github.com/vedantjhunjhunwal/torihiki/internal/search"
)

type concept struct {
	key   string
	forms []string
}

var (
	brands = []concept{
		{"nike", []string{"NIKE", "Nike", "ナイキ", "ﾅｲｷ", "ＮＩＫＥ", "ないき"}},
		{"adidas", []string{"adidas", "ADIDAS", "アディダス", "ｱﾃﾞｨﾀﾞｽ", "あでぃだす"}},
		{"uniqlo", []string{"UNIQLO", "ユニクロ", "ﾕﾆｸﾛ", "ゆにくろ"}},
		{"northface", []string{"THE NORTH FACE", "ノースフェイス", "ﾉｰｽﾌｪｲｽ", "north face"}},
		{"sony", []string{"SONY", "Sony", "ソニー", "ｿﾆｰ"}},
		{"canon", []string{"Canon", "CANON", "キヤノン", "キャノン"}},
		{"nintendo", []string{"Nintendo", "任天堂", "ニンテンドー"}},
	}
	types = []struct {
		concept
		category string
	}{
		{concept{"sneaker", []string{"スニーカー", "ｽﾆｰｶｰ", "すにーかー", "Sneaker", "SNEAKER"}}, "靴"},
		{concept{"tshirt", []string{"Tシャツ", "Ｔシャツ", "ティーシャツ", "tシャツ"}}, "トップス"},
		{concept{"backpack", []string{"リュック", "ﾘｭｯｸ", "バックパック", "Backpack"}}, "バッグ"},
		{concept{"jacket", []string{"ジャケット", "ｼﾞｬｹｯﾄ", "JACKET"}}, "アウター"},
		{concept{"camera", []string{"カメラ", "ｶﾒﾗ", "Camera"}}, "カメラ"},
		{concept{"console", []string{"ゲーム機", "game console"}}, "ゲーム"},
	}
	colors = []concept{
		{"black", []string{"ブラック", "黒", "BLACK", "ﾌﾞﾗｯｸ", "black"}},
		{"white", []string{"ホワイト", "白", "WHITE", "ﾎﾜｲﾄ"}},
		{"red", []string{"レッド", "赤", "RED"}},
		{"blue", []string{"ブルー", "青", "BLUE", "ﾌﾞﾙｰ"}},
		{"gray", []string{"グレー", "灰色", "GRAY", "ｸﾞﾚｰ", "grey"}},
	}
	fits = map[string][]string{
		"nike": {"sneaker", "tshirt", "backpack", "jacket"}, "adidas": {"sneaker", "tshirt", "backpack", "jacket"},
		"uniqlo": {"tshirt", "jacket"}, "northface": {"jacket", "backpack", "tshirt"},
		"sony": {"camera", "console"}, "canon": {"camera"}, "nintendo": {"console"},
	}
	models = map[string][]string{
		"nike": {"エアマックス", "エアフォース1", "ダンク"}, "adidas": {"スタンスミス", "スーパースター"},
		"uniqlo": {"エアリズム", "ウルトラライトダウン"}, "northface": {"ヌプシ", "マウンテンパーカー"},
		"sony": {"α7", "PS5", "サイバーショット"}, "canon": {"EOS", "PowerShot"}, "nintendo": {"Switch", "スイッチ"},
	}
	fillers = []string{"美品", "中古", "used", "限定", "2024年モデル", "27cm", "Mサイズ", "L", "送料込み", "即購入OK", "箱あり"}
)

type item struct {
	brand, typ, color string
	title, desc, cat  string
}

type query struct {
	text              string
	brand, typ, color string
}

func pick[T any](r *rand.Rand, xs []T) T { return xs[r.IntN(len(xs))] }

func typeIdx(k string) int {
	for i, t := range types {
		if t.key == k {
			return i
		}
	}
	panic(k)
}

func generate(r *rand.Rand, n int) []item {
	out := make([]item, n)
	for i := range out {
		b := pick(r, brands)
		ti := typeIdx(pick(r, fits[b.key]))
		c := pick(r, colors)
		parts := []string{pick(r, b.forms), pick(r, types[ti].forms), pick(r, models[b.key]), pick(r, fillers)}
		desc := "目立った傷や汚れなし。ペット・喫煙者なし。"
		if r.IntN(100) < 85 {
			parts = append(parts, pick(r, c.forms))
		} else {
			desc += "カラー: " + pick(r, c.forms) + "。"
		}
		r.Shuffle(len(parts), func(i, j int) { parts[i], parts[j] = parts[j], parts[i] })
		title := strings.Join(parts, " ")
		if len([]rune(title)) > 40 {
			title = string([]rune(title)[:40])
		}
		out[i] = item{brand: b.key, typ: types[ti].key, color: c.key, title: title, desc: desc, cat: types[ti].category}
	}
	return out
}

func makeQueries(r *rand.Rand, n int) []query {
	qs := make([]query, n)
	for i := range qs {
		b := pick(r, brands)
		ti := typeIdx(pick(r, fits[b.key]))
		c := pick(r, colors)
		var q query
		switch k := r.IntN(10); {
		case k < 4:
			q = query{brand: b.key, typ: types[ti].key}
			q.text = pick(r, b.forms) + " " + pick(r, types[ti].forms)
		case k < 8:
			q = query{brand: b.key, typ: types[ti].key, color: c.key}
			q.text = pick(r, b.forms) + " " + pick(r, types[ti].forms) + " " + pick(r, c.forms)
		default:
			q = query{typ: types[ti].key, color: c.key}
			q.text = pick(r, types[ti].forms) + " " + pick(r, c.forms)
		}
		qs[i] = q
	}
	return qs
}

func grade(q query, it item) float64 {
	if (q.brand != "" && q.brand != it.brand) || q.typ != it.typ {
		return 0
	}
	if q.color == "" || q.color == it.color {
		return 2
	}
	return 1 // right product, wrong colour: partly useful
}

type metrics struct {
	ndcg, recall, prec, zero float64
	lat                      []time.Duration
}

func (m *metrics) add(q query, ranked []int64, all []int64, items map[int64]item, totalRel int) {
	dcg, idcg := 0.0, 0.0
	for i, id := range ranked {
		if i >= 10 {
			break
		}
		dcg += (math.Pow(2, grade(q, items[id])) - 1) / math.Log2(float64(i)+2)
	}
	// ideal: as many grade-2 items as exist, then grade-1
	var ideal []float64
	for _, it := range items {
		if g := grade(q, it); g > 0 {
			ideal = append(ideal, g)
		}
	}
	sort.Sort(sort.Reverse(sort.Float64Slice(ideal)))
	for i, g := range ideal {
		if i >= 10 {
			break
		}
		idcg += (math.Pow(2, g) - 1) / math.Log2(float64(i)+2)
	}
	if idcg > 0 {
		m.ndcg += dcg / idcg
	}
	found := 0
	for _, id := range all {
		if grade(q, items[id]) == 2 {
			found++
		}
	}
	if totalRel > 0 {
		m.recall += float64(found) / float64(totalRel)
	}
	if len(all) == 0 {
		m.zero++
	} else {
		m.prec += float64(found) / float64(len(all))
	}
}

func pct(d []time.Duration, p float64) time.Duration {
	s := append([]time.Duration(nil), d...)
	sort.Slice(s, func(i, j int) bool { return s[i] < s[j] })
	return s[int(math.Min(float64(len(s)-1), p*float64(len(s))))]
}

func main() {
	dsn := flag.String("dsn", os.Getenv("TORIHIKI_DSN"), "postgres DSN of an EMPTY, migrated database")
	nItems := flag.Int("items", 20000, "catalogue size")
	nQueries := flag.Int("queries", 400, "number of queries")
	seed := flag.Uint64("seed", 42, "random seed")
	flag.Parse()
	ctx := context.Background()
	d, err := db.Open(ctx, *dsn, 8)
	if err != nil {
		log.Fatal(err)
	}
	if err := db.Migrate(ctx, d); err != nil {
		log.Fatal(err)
	}
	r := rand.New(rand.NewPCG(*seed, 1))
	cat := generate(r, *nItems)
	qs := makeQueries(r, *nQueries)

	if _, err := d.Exec(`INSERT INTO users (id, name) VALUES (1, 'seller') ON CONFLICT DO NOTHING`); err != nil {
		log.Fatal(err)
	}
	var existing int
	d.QueryRow(`SELECT count(*) FROM items`).Scan(&existing)
	if existing > 0 {
		log.Fatal("database must be empty")
	}
	items := map[int64]item{}
	start := time.Now()
	for lo := 0; lo < len(cat); lo += 500 {
		tx, _ := d.Begin()
		for i := lo; i < min(lo+500, len(cat)); i++ {
			it := cat[i]
			var id int64
			if err := tx.QueryRow(`INSERT INTO items (seller_id, title, description, category, brand, condition, price, created_at)
				VALUES (1, $1, $2, $3, '', 'good', $4, now() - $5 * interval '1 second') RETURNING id`,
				it.title, it.desc, it.cat, 300+r.IntN(30000), int64(len(cat)-i)).Scan(&id); err != nil {
				log.Fatal(err)
			}
			items[id] = it
		}
		if err := tx.Commit(); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Printf("loaded %d items in %v\n", len(items), time.Since(start).Round(time.Millisecond))

	relCount := func(q query) int {
		n := 0
		for _, it := range items {
			if grade(q, it) == 2 {
				n++
			}
		}
		return n
	}

	// ---- baseline: SQL ILIKE ------------------------------------------
	var base metrics
	for _, q := range qs {
		words := strings.Fields(q.text)
		var conds []string
		var args []any
		for i, w := range words {
			conds = append(conds, fmt.Sprintf("(title || ' ' || description) ILIKE $%d", i+1))
			args = append(args, "%"+strings.NewReplacer("%", `\%`, "_", `\_`).Replace(w)+"%")
		}
		t0 := time.Now()
		rows, err := d.Query(`SELECT id FROM items WHERE status = 'on_sale' AND `+strings.Join(conds, " AND ")+` ORDER BY created_at DESC`, args...)
		if err != nil {
			log.Fatal(err)
		}
		var all []int64
		for rows.Next() {
			var id int64
			rows.Scan(&id)
			all = append(all, id)
		}
		rows.Close()
		base.lat = append(base.lat, time.Since(t0))
		base.add(q, all, all, items, relCount(q))
	}

	runIndex := func(dict bool) (metrics, time.Duration, int) {
		search.UseDictionary = dict
		defer func() { search.UseDictionary = true }()
		ix := search.NewIndex()
		t0 := time.Now()
		_, n, err := search.Load(ctx, d, ix)
		if err != nil {
			log.Fatal(err)
		}
		build := time.Since(t0)
		var m metrics
		for _, q := range qs {
			t1 := time.Now()
			res := ix.Search(search.Query{Text: q.text, Limit: -1}) // all hits, for recall
			m.lat = append(m.lat, time.Since(t1))
			var ids []int64
			for _, h := range res.Hits {
				ids = append(ids, h.ID)
			}
			m.add(q, ids, ids, items, relCount(q))
		}
		return m, build, n
	}
	tor, build, n := runIndex(true)
	nod, _, _ := runIndex(false)

	nq := float64(len(qs))
	fmt.Printf("catalogue %d items, %d queries (seed %d); index build %v for %d docs\n\n", len(items), len(qs), *seed, build.Round(time.Millisecond), n)
	fmt.Printf("%-14s %8s %8s %10s %9s %10s %10s\n", "system", "nDCG@10", "Recall", "Precision", "zero-hit", "p50", "p95")
	for _, row := range []struct {
		name string
		m    metrics
	}{{"sql-ilike", base}, {"torihiki", tor}, {"no-dictionary", nod}} {
		fmt.Printf("%-14s %8.3f %8.3f %10.3f %8.1f%% %10v %10v\n", row.name, row.m.ndcg/nq, row.m.recall/nq, row.m.prec/(nq-row.m.zero), 100*row.m.zero/nq,
			pct(row.m.lat, 0.5).Round(time.Microsecond), pct(row.m.lat, 0.95).Round(time.Microsecond))
	}
}

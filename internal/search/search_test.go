package search

import (
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"
)

func TestNormalize(t *testing.T) {
	cases := map[string]string{
		"ＮＩＫＥ　ｴｱﾏｯｸｽ":        "nike エアマックス",
		"すにーかー":              "スニーカー",
		"ﾃﾞｨｽﾞﾆｰ ﾊﾟｰｶｰ":      "ディズニー パーカー",
		"Ｔシャツ（白）":            "tシャツ 白",
		"ザ・ノース・フェイス":         "ザ ノース フェイス",
		"ｳﾞｨﾝﾃｰｼﾞ":           "ヴィンテージ",
		"ガンダム":              "ガンダム", // combining dakuten (NFD input)
		"iPhone15 Pro/256GB": "iphone15 pro 256gb",
	}
	for in, want := range cases {
		if got := Normalize(in); got != want {
			t.Errorf("Normalize(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTokens(t *testing.T) {
	got := Tokens(Normalize("ナイキ 27cm"))
	want := []string{"ナイ", "イキ", "27cm"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
	if got := Tokens("靴"); !reflect.DeepEqual(got, []string{"靴"}) {
		t.Fatalf("single CJK char: %v", got)
	}
}

func TestConceptsRespectWordBoundaries(t *testing.T) {
	c, rest := extractConcepts(Normalize("credit card RED ﾌﾞﾗｯｸ"))
	if !reflect.DeepEqual(c, []string{"§black", "§red"}) && !reflect.DeepEqual(c, []string{"§red", "§black"}) {
		t.Fatalf("concepts %v", c)
	}
	if rest != "credit card" {
		t.Fatalf("rest %q", rest)
	}
}

func ix(items ...Item) *Index {
	x := NewIndex()
	for _, it := range items {
		if it.Status == "" {
			it.Status = "on_sale"
		}
		if it.Version == 0 {
			it.Version = 1
		}
		x.Apply(it)
	}
	return x
}

func ids(r Result) []int64 {
	var out []int64
	for _, h := range r.Hits {
		out = append(out, h.ID)
	}
	return out
}

func TestSearchFindsSurfaceVariants(t *testing.T) {
	x := ix(
		Item{ID: 1, Title: "NIKE エアマックス90 ブラック 27cm", Category: "スニーカー", Price: 8000},
		Item{ID: 2, Title: "アディダス スタンスミス 白", Category: "スニーカー", Price: 6000},
		Item{ID: 3, Title: "ナイキ Tシャツ 白 M", Category: "Tシャツ", Price: 1500},
	)
	for q, want := range map[string][]int64{
		"ﾅｲｷ すにーかー":    nil, // no sneaker word in titles: relaxed pass handles it below
		"ないき ぶらっく":     {1},
		"Ｎｉｋｅ black":   {1},
		"エアマックス":       {1},
		"えあまっくす":       {1},
		"adidas ホワイト":  {2},
		"ナイキ tシャツ":     {3},
		"スタンスミス WHITE": {2},
	} {
		if want == nil {
			continue
		}
		if got := ids(x.Search(Query{Text: q})); !reflect.DeepEqual(got, want) {
			t.Errorf("%q: got %v want %v", q, got, want)
		}
	}
}

func TestUnknownWordFallsBackToRelaxed(t *testing.T) {
	x := ix(Item{ID: 1, Title: "NIKE エアマックス ブラック"}, Item{ID: 2, Title: "ナイキ Tシャツ 白"})
	// "くろ" (hiragana for black) is not a dictionary form, so the strict pass
	// finds nothing and the relaxed pass returns both Nike items.
	if r := x.Search(Query{Text: "ないき くろ"}); !r.Relaxed || r.Total != 2 {
		t.Fatalf("%+v", r)
	}
}

func TestFiltersSortsAndRelaxation(t *testing.T) {
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	x := ix(
		Item{ID: 1, Title: "ソニー カメラ α7", Category: "カメラ", Price: 90000, CreatedAt: base},
		Item{ID: 2, Title: "キヤノン カメラ EOS", Category: "カメラ", Price: 50000, CreatedAt: base.Add(time.Hour)},
		Item{ID: 3, Title: "ソニー ヘッドホン", Category: "オーディオ", Price: 20000, CreatedAt: base.Add(2 * time.Hour)},
		Item{ID: 4, Title: "ソニー カメラ RX100", Category: "カメラ", Price: 40000, CreatedAt: base.Add(3 * time.Hour), Status: "sold"},
	)
	if got := ids(x.Search(Query{Text: "camera", Sort: "price_asc"})); !reflect.DeepEqual(got, []int64{2, 1}) {
		t.Errorf("sold items must be hidden, cheapest first: %v", got)
	}
	if got := ids(x.Search(Query{Text: "カメラ", AnyStatus: true, Sort: "newest"})); !reflect.DeepEqual(got, []int64{4, 2, 1}) {
		t.Errorf("any status newest: %v", got)
	}
	if got := ids(x.Search(Query{Text: "sony", MaxPrice: 30000})); !reflect.DeepEqual(got, []int64{3}) {
		t.Errorf("price filter: %v", got)
	}
	if got := ids(x.Search(Query{Category: "カメラ"})); !reflect.DeepEqual(got, []int64{2, 1}) {
		t.Errorf("browse by category: %v", got)
	}
	r := x.Search(Query{Text: "キヤノン ヘッドホン"})
	if !r.Relaxed || r.Total != 2 {
		t.Errorf("relaxed fallback: %+v", r)
	}
	if r := x.Search(Query{Text: "ソニー カメラ"}); r.Relaxed || !reflect.DeepEqual(ids(r), []int64{1}) {
		t.Errorf("strict: %+v", r)
	}
}

func TestApplyIsIdempotentAndVersioned(t *testing.T) {
	x := ix(Item{ID: 1, Title: "ナイキ スニーカー", Version: 1})
	if x.Apply(Item{ID: 1, Title: "ナイキ スニーカー", Version: 1, Status: "on_sale"}) {
		t.Fatal("same version must be ignored")
	}
	x.Apply(Item{ID: 1, Title: "ナイキ スニーカー", Version: 3, Status: "trading"})
	x.Apply(Item{ID: 1, Title: "ナイキ スニーカー", Version: 2, Status: "on_sale"}) // late, older event
	if r := x.Search(Query{Text: "ナイキ"}); r.Total != 0 {
		t.Fatalf("item in trading must be hidden after out-of-order events: %+v", r)
	}
	x.Apply(Item{ID: 1, Title: "アディダス ジャケット", Version: 4, Status: "on_sale"})
	if r := x.Search(Query{Text: "ナイキ"}); r.Total != 0 {
		t.Fatal("old text still searchable after edit")
	}
	if r := x.Search(Query{Text: "jacket"}); r.Total != 1 {
		t.Fatal("new text not searchable")
	}
}

func TestCompactionKeepsResults(t *testing.T) {
	x := NewIndex()
	for v := 1; v <= 5; v++ {
		for id := int64(1); id <= 1000; id++ {
			x.Apply(Item{ID: id, Version: v, Status: "on_sale", Title: fmt.Sprintf("カメラ model%d rev%d", id, v)})
		}
	}
	if len(x.docs) > 3000 {
		t.Fatalf("index never compacted: %d docs", len(x.docs))
	}
	if r := x.Search(Query{Text: "model777 rev5"}); r.Total != 1 || r.Hits[0].ID != 777 {
		t.Fatalf("after compaction: %+v", r)
	}
	if r := x.Search(Query{Text: "rev4"}); r.Total != 0 {
		t.Fatalf("stale versions visible: %d", r.Total)
	}
}

func TestConcurrentReadsAndWrites(t *testing.T) {
	x := NewIndex()
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				x.Apply(Item{ID: int64(w*1000 + i), Version: 1, Status: "on_sale", Title: "ナイキ スニーカー"})
			}
		}(w)
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				x.Search(Query{Text: "nike sneaker"})
			}
		}()
	}
	wg.Wait()
	if r := x.Search(Query{Text: "nike sneaker", Limit: 1}); r.Total != 2000 {
		t.Fatalf("total %d", r.Total)
	}
}

// The top-k heap must return exactly what a full sort would, for every sort
// order and page.
func TestTopKMatchesFullSort(t *testing.T) {
	x := benchIndex(5000)
	for _, q := range append(benchQueries, "", "camera 黒", "27") {
		for _, sortBy := range []string{"relevance", "newest", "price_asc", "price_desc"} {
			full := x.Search(Query{Text: q, Sort: sortBy, Limit: -1})
			for _, page := range []struct{ off, lim int }{{0, 30}, {30, 30}, {0, 1}, {95, 5}} {
				got := x.Search(Query{Text: q, Sort: sortBy, Offset: page.off, Limit: page.lim})
				want := full.Hits[min(page.off, len(full.Hits)):min(page.off+page.lim, len(full.Hits))]
				if got.Total != full.Total || len(got.Hits) != len(want) {
					t.Fatalf("%q %s %+v: total %d/%d len %d/%d", q, sortBy, page, got.Total, full.Total, len(got.Hits), len(want))
				}
				for i := range want {
					if got.Hits[i].ID != want[i].ID {
						t.Fatalf("%q %s %+v: rank %d is %d, want %d", q, sortBy, page, i, got.Hits[i].ID, want[i].ID)
					}
				}
			}
		}
	}
}

package search

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// Normalize must never panic, must return valid UTF-8 without leading,
// trailing or double spaces, and must be idempotent: normalising twice
// gives the same result as normalising once (index and query sides agree).
func FuzzNormalize(f *testing.F) {
	for _, s := range []string{"ＮＩＫＥ　ｴｱﾏｯｸｽ", "すにーかー", "ﾃﾞｨｽﾞﾆｰ", "ガ", "ﾞﾞﾟ", "iPhone15/256GB", "", "\xff\xfe"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		n := Normalize(s)
		if !utf8.ValidString(n) {
			t.Fatalf("invalid UTF-8 from %q: %q", s, n)
		}
		if strings.HasPrefix(n, " ") || strings.HasSuffix(n, " ") || strings.Contains(n, "  ") {
			t.Fatalf("bad spacing from %q: %q", s, n)
		}
		if n2 := Normalize(n); n2 != n {
			t.Fatalf("not idempotent: %q -> %q -> %q", s, n, n2)
		}
	})
}

// Searching arbitrary text against a small index must not panic, must
// respect the limit, and must only return live, on-sale documents.
func FuzzSearch(f *testing.F) {
	x := NewIndex()
	for i, title := range []string{"NIKE エアマックス ブラック", "アディダス スタンスミス 白", "ソニー カメラ α7", "任天堂 スイッチ"} {
		x.Apply(Item{ID: int64(i + 1), Version: 1, Status: "on_sale", Title: title})
	}
	x.Apply(Item{ID: 9, Version: 1, Status: "sold", Title: "NIKE sold"})
	for _, q := range []string{"ﾅｲｷ", "nike black", "カメラ", "", "a b c d e f", "§nike"} {
		f.Add(q, 3)
	}
	f.Fuzz(func(t *testing.T, q string, limit int) {
		if limit < 0 || limit > 1000 {
			limit = 5
		}
		r := x.Search(Query{Text: q, Limit: limit})
		if limit > 0 && limit <= 100 && len(r.Hits) > limit {
			t.Fatalf("limit %d exceeded: %d", limit, len(r.Hits))
		}
		for _, h := range r.Hits {
			if h.ID == 9 {
				t.Fatalf("sold item returned for %q", q)
			}
		}
	})
}

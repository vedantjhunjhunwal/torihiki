package search

import (
	"fmt"
	"math/rand/v2"
	"testing"
)

var benchTitles = []string{"NIKE エアマックス ブラック", "ナイキ ダンク 白 27cm", "アディダス スタンスミス ホワイト", "ユニクロ エアリズム Tシャツ",
	"ノースフェイス ヌプシ ジャケット 黒", "ソニー α7 カメラ", "キヤノン EOS カメラ", "任天堂 スイッチ 本体", "ｽﾆｰｶｰ ﾌﾞﾙｰ ﾅｲｷ", "used リュック グレー"}

func benchIndex(n int) *Index {
	x := NewIndex()
	r := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < n; i++ {
		x.Apply(Item{ID: int64(i + 1), Version: 1, Status: "on_sale", Price: 300 + r.IntN(20000),
			Title:       fmt.Sprintf("%s %d", benchTitles[r.IntN(len(benchTitles))], r.IntN(1000)),
			Description: "目立った傷や汚れなし"})
	}
	return x
}

var benchQueries = []string{"ナイキ スニーカー", "ﾅｲｷ ぶらっく", "adidas 白", "カメラ", "ジャケット 黒", "任天堂"}

func BenchmarkSearch20k(b *testing.B) {
	x := benchIndex(20000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		x.Search(Query{Text: benchQueries[i%len(benchQueries)], Limit: 30})
	}
}

func BenchmarkSearch20kParallel(b *testing.B) {
	x := benchIndex(20000)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			x.Search(Query{Text: benchQueries[i%len(benchQueries)], Limit: 30})
			i++
		}
	})
}

func BenchmarkApply(b *testing.B) {
	x := NewIndex()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		x.Apply(Item{ID: int64(i), Version: 1, Status: "on_sale", Title: benchTitles[i%len(benchTitles)]})
	}
}

func BenchmarkNormalize(b *testing.B) {
	s := "ＮＩＫＥ　ｴｱﾏｯｸｽ ﾌﾞﾗｯｸ すにーかー 27cm"
	b.ReportAllocs()
	b.SetBytes(int64(len(s)))
	for i := 0; i < b.N; i++ {
		Normalize(s)
	}
}

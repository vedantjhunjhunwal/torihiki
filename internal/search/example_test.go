package search_test

import (
	"fmt"

	"github.com/vedantjhunjhunwal/torihiki/internal/search"
)

func ExampleNormalize() {
	fmt.Println(search.Normalize("ＮＩＫＥ　ｴｱﾏｯｸｽ ﾌﾞﾗｯｸ"))
	fmt.Println(search.Normalize("すにーかー"))
	// Output:
	// nike エアマックス ブラック
	// スニーカー
}

func ExampleIndex_Search() {
	ix := search.NewIndex()
	ix.Apply(search.Item{ID: 1, Version: 1, Status: "on_sale", Title: "NIKE エアマックス ブラック"})
	ix.Apply(search.Item{ID: 2, Version: 1, Status: "on_sale", Title: "アディダス スタンスミス 白"})
	res := ix.Search(search.Query{Text: "ﾅｲｷ くろ"}) // "くろ" is not in the dictionary
	fmt.Println(len(res.Hits), res.Hits[0].ID, res.Relaxed)
	// Output: 1 1 true
}

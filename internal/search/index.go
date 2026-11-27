package search

import (
	"container/heap"
	"hash/fnv"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
)

// Synonyms maps concepts to the surface forms a dictionary lists for them:
// one Latin and one katakana/kanji spelling each. Width, case and
// hiragana/katakana variants are handled by Normalize, not listed here.
var Synonyms = map[string][]string{
	"nike":        {"nike", "ナイキ"},
	"adidas":      {"adidas", "アディダス"},
	"uniqlo":      {"uniqlo", "ユニクロ"},
	"nintendo":    {"nintendo", "任天堂", "ニンテンドー"},
	"sony":        {"sony", "ソニー"},
	"canon":       {"canon", "キヤノン", "キャノン"},
	"northface":   {"the north face", "north face", "ノースフェイス"},
	"black":       {"black", "黒", "ブラック"},
	"white":       {"white", "白", "ホワイト"},
	"red":         {"red", "赤", "レッド"},
	"blue":        {"blue", "青", "ブルー"},
	"gray":        {"gray", "grey", "グレー", "灰色"},
	"sneaker":     {"sneaker", "スニーカー"},
	"tshirt":      {"tシャツ", "ティーシャツ", "t shirt"},
	"backpack":    {"backpack", "リュック", "バックパック"},
	"jacket":      {"jacket", "ジャケット"},
	"gameconsole": {"ゲーム機", "game console"},
	"camera":      {"camera", "カメラ"},
}

type synForm struct {
	form, concept string
}

// forms are matched longest first so "the north face" wins over "north face".
var forms = func() []synForm {
	var fs []synForm
	for c, list := range Synonyms {
		for _, f := range list {
			fs = append(fs, synForm{Normalize(f), c})
		}
	}
	sort.Slice(fs, func(i, j int) bool {
		if len([]rune(fs[i].form)) != len([]rune(fs[j].form)) {
			return len([]rune(fs[i].form)) > len([]rune(fs[j].form))
		}
		return fs[i].form < fs[j].form
	})
	return fs
}()

// extractConcepts finds dictionary forms in normalised text, returns their
// concept tokens and the text with those forms removed. Latin forms must
// match on word boundaries ("red" must not fire inside "credit").
// UseDictionary switches the synonym dictionary on or off (for ablations).
var UseDictionary = true

func extractConcepts(norm string) (concepts []string, rest string) {
	if !UseDictionary {
		return nil, norm
	}
	rest = " " + norm + " "
	for _, f := range forms {
		pos := 0
		for {
			i := strings.Index(rest[pos:], f.form)
			if i < 0 {
				break
			}
			i += pos
			end := i + len(f.form)
			if isASCIIWord(f.form) && (rest[i-1] != ' ' || rest[end] != ' ') {
				pos = i + 1 // inside a longer word: keep looking
				continue
			}
			concepts = append(concepts, "§"+f.concept)
			rest = rest[:i] + " " + rest[end:]
			pos = i
		}
	}
	return dedupe(concepts), strings.Join(strings.Fields(rest), " ")
}

func isASCIIWord(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] >= 0x80 {
			return false
		}
	}
	return true
}

func dedupe(s []string) []string {
	seen := map[string]bool{}
	out := s[:0]
	for _, x := range s {
		if !seen[x] {
			seen[x] = true
			out = append(out, x)
		}
	}
	return out
}

// Item is what the index stores for one listing.
type Item struct {
	ID          int64     `json:"id"`
	Version     int       `json:"version"`
	Title       string    `json:"title"`
	Description string    `json:"description"`
	Brand       string    `json:"brand"`
	Category    string    `json:"category"`
	Price       int       `json:"price"`
	Status      string    `json:"status"`
	CreatedAt   time.Time `json:"created_at"`
}

type posting struct {
	doc int32
	tf  float32
}

type doc struct {
	id       int64
	version  int
	status   string
	category string
	price    int
	created  int64
	length   float32
	textHash uint64
	alive    bool
}

// Index is safe for concurrent use: many readers, one writer at a time.
type Index struct {
	mu       sync.RWMutex
	postings map[string][]posting
	docs     []doc
	byID     map[int64]int32
	alive    int
	totalLen float64
}

func NewIndex() *Index {
	return &Index{postings: map[string][]posting{}, byID: map[int64]int32{}}
}

const (
	weightTitle = 2.0
	weightBrand = 2.0
	weightDesc  = 1.0
	k1          = 1.2
	bParam      = 0.75
)

func docTokens(it Item) map[string]float32 {
	tf := map[string]float32{}
	add := func(text string, w float32) {
		c, rest := extractConcepts(Normalize(text))
		for _, x := range c {
			tf[x] += w
		}
		for _, x := range Tokens(rest) {
			tf[x] += w
		}
	}
	add(it.Title, weightTitle)
	add(it.Brand, weightBrand)
	add(it.Description, weightDesc)
	return tf
}

func textHash(it Item) uint64 {
	h := fnv.New64a()
	h.Write([]byte(it.Title + "\x00" + it.Brand + "\x00" + it.Description))
	return h.Sum64()
}

// Apply inserts or updates an item. Updates with a version not newer than
// what is indexed are ignored, so events may arrive twice or out of order.
func (ix *Index) Apply(it Item) bool {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	h := textHash(it)
	if ord, ok := ix.byID[it.ID]; ok {
		d := &ix.docs[ord]
		if d.version >= it.Version {
			return false
		}
		if d.textHash == h { // only status/price changed: update in place
			d.version, d.status, d.price, d.category = it.Version, it.Status, it.Price, it.Category
			return true
		}
		d.alive = false
		ix.alive--
		ix.totalLen -= float64(d.length)
	}
	tf := docTokens(it)
	var length float32
	for _, v := range tf {
		length += v
	}
	ord := int32(len(ix.docs))
	ix.docs = append(ix.docs, doc{id: it.ID, version: it.Version, status: it.Status, category: it.Category,
		price: it.Price, created: it.CreatedAt.UnixNano(), length: length, textHash: h, alive: true})
	for t, v := range tf {
		ix.postings[t] = append(ix.postings[t], posting{ord, v})
	}
	ix.byID[it.ID] = ord
	ix.alive++
	ix.totalLen += float64(length)
	if dead := len(ix.docs) - ix.alive; dead > 1000 && dead > ix.alive/2 {
		ix.compact()
	}
	return true
}

// compact drops postings of replaced documents. Caller holds the write lock.
func (ix *Index) compact() {
	remap := make([]int32, len(ix.docs))
	var docs []doc
	for i, d := range ix.docs {
		if d.alive {
			remap[i] = int32(len(docs))
			docs = append(docs, d)
		} else {
			remap[i] = -1
		}
	}
	for t, ps := range ix.postings {
		out := ps[:0]
		for _, p := range ps {
			if r := remap[p.doc]; r >= 0 {
				out = append(out, posting{r, p.tf})
			}
		}
		if len(out) == 0 {
			delete(ix.postings, t)
		} else {
			ix.postings[t] = out
		}
	}
	for id, ord := range ix.byID {
		ix.byID[id] = remap[ord]
	}
	ix.docs = docs
}

// Len is the number of live documents.
func (ix *Index) Len() int {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	return ix.alive
}

// Query is a search request.
type Query struct {
	Text      string
	Category  string
	MinPrice  int
	MaxPrice  int
	AnyStatus bool   // default: on_sale only
	Sort      string // relevance (default), newest, price_asc, price_desc
	Limit     int
	Offset    int
}

// Hit is one result.
type Hit struct {
	ID    int64   `json:"id"`
	Score float64 `json:"score"`
	ord   int32   // position in ix.docs, so ranking needs no map lookups
}

// Result is a page of hits.
type Result struct {
	Hits    []Hit `json:"hits"`
	Total   int   `json:"total"`
	Relaxed bool  `json:"relaxed"` // strict match found nothing; one query term was dropped
}

// Search runs q. Each whitespace-separated query term must match a document
// (a dictionary concept exactly, a Latin word exactly, a CJK term by at least
// 70% of its bigrams). If that finds nothing and there are 2+ terms, it
// retries allowing one term to miss and marks the result Relaxed.
func (ix *Index) Search(q Query) Result {
	ix.mu.RLock()
	defer ix.mu.RUnlock()
	if q.Limit == 0 || q.Limit > 100 {
		q.Limit = 30 // the HTTP API never passes a negative limit
	}
	terms := parseQuery(q.Text)
	if len(terms) > 60 {
		terms = terms[:60]
	}
	res := ix.run(q, terms, len(terms))
	if res.Total == 0 && len(terms) >= 2 {
		res = ix.run(q, terms, len(terms)-1)
		res.Relaxed = res.Total > 0
	}
	return res
}

func parseQuery(text string) []term {
	concepts, rest := extractConcepts(Normalize(text))
	var terms []term
	for _, c := range concepts {
		terms = append(terms, term{text: c, tokens: []string{c}, strict: true})
	}
	for _, f := range strings.Fields(rest) {
		if t := tokenizeTerm(f); len(t.tokens) > 0 {
			terms = append(terms, t)
		}
	}
	return terms
}

func (t term) need() int {
	if t.strict || len(t.tokens) <= 2 {
		return len(t.tokens)
	}
	return int(math.Ceil(0.7 * float64(len(t.tokens))))
}

// scratch holds per-query accumulators indexed by document ordinal. Reusing
// them through a sync.Pool removes the per-document map entries and
// allocations that dominated the profile.
type scratch struct {
	score   []float64
	hits    []uint8 // hits[ord*nTerms+term]
	touched []int32
}

var scratchPool = sync.Pool{New: func() any { return new(scratch) }}

func getScratch(nDocs, nTerms int) *scratch {
	sc := scratchPool.Get().(*scratch)
	if cap(sc.score) < nDocs {
		sc.score = make([]float64, nDocs)
	}
	sc.score = sc.score[:nDocs]
	if cap(sc.hits) < nDocs*nTerms {
		sc.hits = make([]uint8, nDocs*nTerms)
	}
	sc.hits = sc.hits[:nDocs*nTerms]
	sc.touched = sc.touched[:0]
	return sc
}

// putScratch zeroes only what this query touched, then returns it.
func putScratch(sc *scratch, nTerms int) {
	for _, d := range sc.touched {
		sc.score[d] = 0
		clear(sc.hits[int(d)*nTerms : int(d+1)*nTerms])
	}
	scratchPool.Put(sc)
}

func (ix *Index) run(q Query, terms []term, mustMatch int) Result {
	n := float64(ix.alive)
	avg := 1.0
	if ix.alive > 0 {
		avg = ix.totalLen / n
	}
	keep := func(d *doc) bool {
		if !d.alive || (!q.AnyStatus && d.status != "on_sale") {
			return false
		}
		if q.Category != "" && d.category != q.Category {
			return false
		}
		if q.MinPrice > 0 && d.price < q.MinPrice {
			return false
		}
		if q.MaxPrice > 0 && d.price > q.MaxPrice {
			return false
		}
		return true
	}
	var hits []Hit
	if len(terms) == 0 { // browse: filters only
		for i := range ix.docs {
			if keep(&ix.docs[i]) {
				hits = append(hits, Hit{ID: ix.docs[i].id, ord: int32(i)})
			}
		}
		if q.Sort == "" || q.Sort == "relevance" {
			q.Sort = "newest"
		}
	} else {
		nt := len(terms)
		sc := getScratch(len(ix.docs), nt)
		for ti, t := range terms {
			for _, tok := range t.tokens {
				ps := ix.postings[tok]
				if len(ps) == 0 {
					continue
				}
				idf := math.Log(1 + (n-float64(len(ps))+0.5)/(float64(len(ps))+0.5))
				for _, p := range ps {
					d := &ix.docs[p.doc]
					if !keep(d) {
						continue
					}
					if sc.score[p.doc] == 0 { // idf and tf are > 0, so 0 means untouched
						sc.touched = append(sc.touched, p.doc)
					}
					tf := float64(p.tf)
					sc.score[p.doc] += idf * tf * (k1 + 1) / (tf + k1*(1-bParam+bParam*float64(d.length)/avg))
					if h := &sc.hits[int(p.doc)*nt+ti]; *h < 255 {
						*h++
					}
				}
			}
		}
		for _, ord := range sc.touched {
			ok := 0
			row := sc.hits[int(ord)*nt : int(ord+1)*nt]
			for ti, t := range terms {
				if int(row[ti]) >= t.need() {
					ok++
				}
			}
			if ok >= mustMatch && ok > 0 {
				hits = append(hits, Hit{ID: ix.docs[ord].id, Score: math.Round(sc.score[ord]*1000) / 1000, ord: ord})
			}
		}
		putScratch(sc, nt)
	}
	total := len(hits)
	k := len(hits)
	if q.Limit > 0 {
		k = min(k, q.Offset+q.Limit)
	}
	hits = ix.topK(hits, k, q.Sort)
	if q.Offset >= len(hits) {
		hits = nil
	} else {
		hits = hits[q.Offset:]
	}
	return Result{Hits: hits, Total: total}
}

// better reports whether a ranks before b under the given sort.
func (ix *Index) better(sortBy string) func(a, b Hit) bool {
	return func(a, b Hit) bool {
		da, db := &ix.docs[a.ord], &ix.docs[b.ord]
		switch sortBy {
		case "newest":
			if da.created != db.created {
				return da.created > db.created
			}
		case "price_asc":
			if da.price != db.price {
				return da.price < db.price
			}
		case "price_desc":
			if da.price != db.price {
				return da.price > db.price
			}
		default:
			if a.Score != b.Score {
				return a.Score > b.Score
			}
			if da.created != db.created {
				return da.created > db.created
			}
		}
		return a.ID > b.ID
	}
}

// topK returns the k best hits in rank order. For a page of 30 out of
// thousands of matches it keeps a size-k heap (O(n log k)) instead of sorting
// everything (O(n log n)).
func (ix *Index) topK(h []Hit, k int, sortBy string) []Hit {
	better := ix.better(sortBy)
	if k >= len(h)/2 {
		sort.Slice(h, func(i, j int) bool { return better(h[i], h[j]) })
		return h[:k]
	}
	worstFirst := &hitHeap{better: better}
	for _, x := range h {
		if len(worstFirst.h) < k {
			heap.Push(worstFirst, x)
		} else if k > 0 && better(x, worstFirst.h[0]) {
			worstFirst.h[0] = x
			heap.Fix(worstFirst, 0)
		}
	}
	out := worstFirst.h
	sort.Slice(out, func(i, j int) bool { return better(out[i], out[j]) })
	return out
}

// hitHeap is a heap whose root is the worst of the kept hits.
type hitHeap struct {
	h      []Hit
	better func(a, b Hit) bool
}

func (x *hitHeap) Len() int           { return len(x.h) }
func (x *hitHeap) Less(i, j int) bool { return x.better(x.h[j], x.h[i]) }
func (x *hitHeap) Swap(i, j int)      { x.h[i], x.h[j] = x.h[j], x.h[i] }
func (x *hitHeap) Push(v any)         { x.h = append(x.h, v.(Hit)) }
func (x *hitHeap) Pop() any {
	v := x.h[len(x.h)-1]
	x.h = x.h[:len(x.h)-1]
	return v
}

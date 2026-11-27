// Package search is an in-memory, Japanese-aware listing search: text
// normalisation, character-bigram + word tokens, a small synonym dictionary,
// BM25 ranking with per-term matching, filters, sorts, and a relaxed second
// pass when a strict query finds nothing.
package search

import (
	"strings"
	"unicode"
)

const (
	halfKana = "ｦｧｨｩｪｫｬｭｮｯｰｱｲｳｴｵｶｷｸｹｺｻｼｽｾｿﾀﾁﾂﾃﾄﾅﾆﾇﾈﾉﾊﾋﾌﾍﾎﾏﾐﾑﾒﾓﾔﾕﾖﾗﾘﾙﾚﾛﾜﾝ"
	fullKana = "ヲァィゥェォャュョッーアイウエオカキクケコサシスセソタチツテトナニヌネノハヒフヘホマミムメモヤユヨラリルレロワン"
)

var halfToFull = func() map[rune]rune {
	m := map[rune]rune{}
	h, f := []rune(halfKana), []rune(fullKana)
	for i := range h {
		m[h[i]] = f[i]
	}
	return m
}()

// Normalize folds the surface variation sellers and buyers type:
// full-width ASCII (ＮＩＫＥ) to ASCII, half-width katakana (ｽﾆｰｶｰ) to
// full-width with voiced marks composed (ﾃﾞ → デ), hiragana to katakana
// (すにーかー → スニーカー), and Latin to lower case. Punctuation becomes a space.
func Normalize(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	var prev rune = -1
	flush := func() {
		if prev >= 0 {
			b.WriteRune(prev)
			prev = -1
		}
	}
	for _, r := range s {
		switch {
		case r >= 0xFF01 && r <= 0xFF5E: // full-width ASCII
			r -= 0xFEE0
		case r == 0x3000:
			r = ' '
		case r >= 0xFF66 && r <= 0xFF9D:
			r = halfToFull[r]
		case r == 0xFF9E || r == 0x3099 || r == 0x309B: // dakuten (half-width, combining, spacing)
			if v, ok := voiced(prev); ok {
				prev = v
				continue
			}
			continue
		case r == 0xFF9F || r == 0x309A || r == 0x309C: // handakuten
			if prev >= 'ハ' && prev <= 'ホ' && (prev-'ハ')%3 == 0 {
				prev += 2
			}
			continue
		}
		if r >= 0x3041 && r <= 0x3096 { // hiragana → katakana
			r += 0x60
		}
		if r == 'ｰ' || r == '－' || r == '〜' {
			r = 'ー'
		}
		r = unicode.ToLower(r)
		if !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == 'ー') {
			r = ' '
		}
		flush()
		prev = r
	}
	flush()
	return strings.Join(strings.Fields(b.String()), " ")
}

// voiced returns the dakuten form of a katakana (カ → ガ, ウ → ヴ).
func voiced(r rune) (rune, bool) {
	switch {
	case r == 'ウ':
		return 'ヴ', true
	case r >= 'カ' && r <= 'ヂ' && (r-'カ')%2 == 0:
		return r + 1, true
	case r >= 'ツ' && r <= 'ド' && (r-'ツ')%2 == 0:
		return r + 1, true
	case r >= 'ハ' && r <= 'ホ' && (r-'ハ')%3 == 0:
		return r + 1, true
	}
	return r, false
}

func isCJK(r rune) bool {
	return unicode.Is(unicode.Katakana, r) || unicode.Is(unicode.Han, r) || r == 'ー' || unicode.Is(unicode.Hiragana, r)
}

// term is one whitespace-separated part of a query (or of a document field)
// broken into tokens. CJK runs become overlapping character bigrams, because
// Japanese has no spaces between words; Latin/digit runs stay whole words.
type term struct {
	text   string
	tokens []string
	strict bool // every token required (words, synonym concepts)
}

func tokenizeTerm(t string) term {
	out := term{text: t}
	rs := []rune(t)
	i := 0
	allWords := true
	for i < len(rs) {
		j := i
		cjk := isCJK(rs[i])
		for j < len(rs) && isCJK(rs[j]) == cjk {
			j++
		}
		run := rs[i:j]
		if cjk {
			allWords = false
			if len(run) == 1 {
				out.tokens = append(out.tokens, string(run))
			}
			for k := 0; k+1 < len(run); k++ {
				out.tokens = append(out.tokens, string(run[k:k+2]))
			}
		} else {
			out.tokens = append(out.tokens, string(run))
		}
		i = j
	}
	out.strict = allWords
	return out
}

// Tokens returns all index tokens for a piece of normalised text.
func Tokens(norm string) []string {
	var toks []string
	for _, f := range strings.Fields(norm) {
		toks = append(toks, tokenizeTerm(f).tokens...)
	}
	return toks
}

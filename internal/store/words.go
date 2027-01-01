package store

import (
	"database/sql"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/mattn/go-sqlite3"
)

// FTS5 takes what stands between spaces and punctuation for a word. Chinese,
// Japanese, Thai, Lao, Khmer and Burmese put no spaces between words, and
// Korean joins words into longer ones, so nothing inside a sentence would be
// found. For the index each character of these scripts is a word of its own,
// and a search for several is one for them in a row: any part of a text is
// found, however short, and nothing that merely shares its characters.

// runes is a range of code points, both ends in it.
type runes struct{ first, last rune }

// unspaced are the scripts indexed by the character, and marks what hangs on
// the character before it and is part of it: vowel signs, tones. Both are
// written out, not taken from package unicode: an entry leaves the index by
// being made again from its text, so what is made of a text may change only
// together with schemaVersion.
var (
	unspaced = []runes{
		{0x0E00, 0x0EFF}, // Thai, Lao
		{0x1000, 0x109F}, // Burmese
		{0x1100, 0x11FF}, // Hangul, in parts
		{0x1780, 0x17FF}, // Khmer
		{0x3005, 0x3007}, // 々 and the like
		{0x3040, 0x30FF}, // Hiragana, Katakana
		{0x3100, 0x318F}, // Bopomofo, Hangul letters
		{0x31F0, 0x31FF}, // small Katakana
		{0x3400, 0x4DBF}, // Han
		{0x4E00, 0x9FFF},
		{0xAC00, 0xD7A3}, // Hangul
		{0xF900, 0xFAFF}, // Han
		{0xFF66, 0xFF9F}, // halfwidth Katakana
		{0x20000, 0x3FFFF},
	}
	marks = []runes{
		{0x0E31, 0x0E31}, {0x0E34, 0x0E3A}, {0x0E47, 0x0E4E}, // Thai
		{0x0EB1, 0x0EB1}, {0x0EB4, 0x0EBC}, {0x0EC8, 0x0ECE}, // Lao
		{0x102B, 0x103E}, {0x1056, 0x1059}, {0x105E, 0x1060}, {0x1062, 0x1064}, // Burmese
		{0x1067, 0x106D}, {0x1071, 0x1074}, {0x1082, 0x108D}, {0x108F, 0x108F}, {0x109A, 0x109D},
		{0x17B4, 0x17D3}, {0x17DD, 0x17DD}, // Khmer
		{0x3099, 0x309A}, // the voicing of a Kana, on its own
	}
)

func among(ranges []runes, r rune) bool {
	for _, in := range ranges {
		if r <= in.last {
			return r >= in.first
		}
	}
	return false
}

// spaced is a text as the index takes it: with spaces around each character
// of the unspaced scripts. Any other text stays as it is.
func spaced(text string) string {
	var b strings.Builder
	done, alone := 0, false
	for i, r := range text {
		if r < unspaced[0].first && !alone || among(marks, r) {
			continue
		}
		was := alone
		if alone = among(unspaced, r); (alone || was) && i > 0 {
			b.WriteString(text[done:i])
			b.WriteByte(' ')
			done = i
		}
	}
	if done == 0 {
		return text
	}
	b.WriteString(text[done:])
	return b.String()
}

// markChars lists the marks for FTS5, which would else end a word at each.
func markChars() string {
	var b []byte
	for _, in := range marks {
		for r := in.first; r <= in.last; r++ {
			b = utf8.AppendRune(b, r)
		}
	}
	return string(b)
}

// driver is SQLite with spaced as the function search_text, which the index's
// triggers call.
const driver = "pill-signal-sqlite3"

func init() {
	sql.Register(driver, &sqlite3.SQLiteDriver{ConnectHook: func(c *sqlite3.SQLiteConn) error {
		if err := c.RegisterFunc("search_text", spaced, true); err != nil {
			return fmt.Errorf("failed to add search_text: %w", err)
		}
		return nil
	}})
}

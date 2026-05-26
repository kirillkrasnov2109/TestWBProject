package normalize

import (
	"strings"
	"unicode"

	"golang.org/x/text/unicode/norm"
)

const maxQueryLen = 128

// Query returns the canonical exact-match key for a raw search query:
//
//  1. Trim leading/trailing whitespace.
//  2. Unicode NFC normalisation (composes combining characters, etc.).
//  3. Lowercase (Unicode-aware; handles Cyrillic correctly).
//  4. Replace «ё» → «е» (standard Russian spelling equivalence).
//  5. Collapse internal whitespace runs to a single space.
//  6. Remove control characters and other non-printable runes.
//  7. Truncate to maxQueryLen runes.
//
// Returns an empty string for blank or purely-unprintable input.
// The result is used as ExactKey for hot-storage counting and stop-list
// membership checks. Two queries that differ only in case, extra spaces, or
// ё/е spelling produce the same key; otherwise they are distinct.
func Query(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}

	// NFC normalisation collapses e + combining-acute into é, etc.
	raw = norm.NFC.String(raw)

	var b strings.Builder
	b.Grow(len(raw))

	prevSpace := false
	runeCount := 0

	for _, r := range strings.ToLower(raw) {
		if runeCount >= maxQueryLen {
			break
		}
		// Strip control chars that are not whitespace (NUL, BEL, DEL, etc.).
		// Whitespace controls (tab, newline) are handled below as word separators.
		if unicode.IsControl(r) && !unicode.IsSpace(r) {
			continue
		}
		if unicode.IsSpace(r) {
			if !prevSpace {
				b.WriteRune(' ')
				runeCount++
			}
			prevSpace = true
			continue
		}
		if !unicode.IsPrint(r) {
			continue
		}
		// Normalise ё → е for Russian spelling equivalence.
		if r == 'ё' {
			r = 'е'
		}
		b.WriteRune(r)
		runeCount++
		prevSpace = false
	}

	return strings.TrimSpace(b.String())
}

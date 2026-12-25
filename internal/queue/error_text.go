package queue

import (
	"strings"
	"unicode"
)

// WithoutURLQueries returns the text with `?…` in place of the query of each URL. The error of a job is saved, logged
// and shown like that. Rust does the same (without_queries), and the tests of both have the same cases.
//
// A URL ends at a space. One that starts after a `"` ends at the next `"`, as it can have spaces if it is no valid one.
// A bracket does not end it, because a query can have one.
func WithoutURLQueries(text string) string {
	var shown strings.Builder

	for {
		schemeEnds := strings.Index(text, "://")
		if schemeEnds < 0 {
			shown.WriteString(text)

			return shown.String()
		}

		isQuoted := strings.HasSuffix(strings.TrimRightFunc(text[:schemeEnds], isInScheme), `"`)
		url := text[schemeEnds:]

		urlEnds := strings.IndexFunc(url, func(r rune) bool {
			return r == '"' || (!isQuoted && unicode.IsSpace(r))
		})
		if urlEnds < 0 {
			urlEnds = len(url)
		}

		address, query, hasQuery := strings.Cut(url[:urlEnds], "?")

		shown.WriteString(text[:schemeEnds])
		shown.WriteString(address)

		if hasQuery {
			shown.WriteString("?…")
			// What the sentence goes on with.
			shown.WriteString(query[len(strings.TrimRight(query, `)]}\':,;.`)):])
		}

		text = url[urlEnds:]
	}
}

func isInScheme(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("+-.", r)
}

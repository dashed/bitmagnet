package queue

import (
	"strings"
	"unicode"
)

// WithoutURLQueries returns the text with `?…` in place of the query of each URL, and `…@` in place of a user and a
// password. The error of a job is saved, logged and shown like that. Rust does the same (without_url_queries), and the
// tests of both have the same cases.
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
		shown.WriteString(withoutUser(address))

		if hasQuery {
			shown.WriteString("?…")
			// What the sentence goes on with.
			shown.WriteString(query[len(strings.TrimRight(query, `)]}\':,;.`)):])
		}

		text = url[urlEnds:]
	}
}

// withoutUser takes what a URL has from its `://` on. An `@` behind the host is part of the path.
func withoutUser(address string) string {
	hostEnds := strings.IndexAny(address[len("://"):], "/#")
	if hostEnds < 0 {
		hostEnds = len(address)
	} else {
		hostEnds += len("://")
	}

	userEnds := strings.LastIndex(address[:hostEnds], "@")
	if userEnds < 0 {
		return address
	}

	return "://…" + address[userEnds:]
}

func isInScheme(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || strings.ContainsRune("+-.", r)
}

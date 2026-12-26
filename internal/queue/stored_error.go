package queue

import (
	"strings"
	"unicode/utf8"
)

const (
	// longestError is in bytes. An error with a line for each torrent of a large job is longer.
	longestError = 8 * 1024
	// cutError ends a text that was cut.
	cutError = "…"
)

// StoredError returns the text of an error as queue_jobs.error can hold it. The error is written together
// with the job's new status, so if PostgreSQL refused the text, the job would stay as it was and come first
// again at the next claim. It refuses a zero byte and whatever is no UTF-8. Both become U+FFFD.
//
// A URL in it has no query, and no user or password: see WithoutURLQueries. Rust does the same (ErrorText).
func StoredError(text string) string {
	// The queries go first: half of one would be left if the text were cut before.
	text = WithoutURLQueries(strings.ToValidUTF8(text, "\uFFFD"))
	text = strings.ReplaceAll(text, "\x00", "\uFFFD")

	if len(text) <= longestError {
		return text
	}

	end := longestError - len(cutError)
	for !utf8.RuneStart(text[end]) {
		end--
	}

	// The cut can be in what is left of a query. This makes it end as every other does.
	return WithoutURLQueries(text[:end] + cutError)
}

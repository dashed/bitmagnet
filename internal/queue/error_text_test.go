package queue

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWithoutURLQueries(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ text, shown string }{
		{"no URL? None at all", "no URL? None at all"},
		{"at http://a.b/c: refused", "at http://a.b/c: refused"},
		{
			`Get "https://a.b/c?x=1&y=SECRET": timeout?`,
			`Get "https://a.b/c?…": timeout?`,
		},
		{
			"request for url (https://a.b/c?x=(1)&y=SECRET): timeout",
			"request for url (https://a.b/c?…): timeout",
		},
		{
			`parse "https://a.b/c?x=1 2&y=SECRET": not valid`,
			`parse "https://a.b/c?…": not valid`,
		},
		{
			`{"error":"Get \"HTTPS://a.b?y=SECRET\": timeout"}`,
			`{"error":"Get \"HTTPS://a.b?…\": timeout"}`,
		},
		{
			"http://a?SECRET http://b/?u=http://c?SECRET, and\nhttp://d?SECRET",
			"http://a?… http://b/?…, and\nhttp://d?…",
		},
		{`"http://a.b/c?y=SECR`, `"http://a.b/c?…`},
		{"é://ü?SECRET.", "é://ü?…."},
		{"://", "://"},
	} {
		require.Equal(t, tc.shown, WithoutURLQueries(tc.text))
	}
}

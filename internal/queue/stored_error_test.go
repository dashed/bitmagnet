package queue

import (
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/require"
)

func TestStoredError(t *testing.T) {
	t.Parallel()

	longest := strings.Repeat("e", longestError)

	for _, tc := range []struct{ text, stored string }{
		{"", ""},
		{"nothing to change, é", "nothing to change, é"},
		{"\x00before\x00after\x00", "\uFFFDbefore\uFFFDafter\uFFFD"},
		{"before\xffafter", "before\uFFFDafter"},
		{longest, longest},
		{longest + "e", longest[:longestError-len(cutError)] + cutError},
		{"http://a?x\x00y \x00", "http://a?… \uFFFD"},
	} {
		require.Equal(t, tc.stored, StoredError(tc.text))
	}
}

// TestStoredErrorIsCutBetweenTwoCharacters lets the cut fall at each byte of a character.
func TestStoredErrorIsCutBetweenTwoCharacters(t *testing.T) {
	t.Parallel()

	for before := range 8 {
		text := strings.Repeat("e", before) + strings.Repeat("é…😀", longestError)
		stored := StoredError(text)

		require.LessOrEqual(t, len(stored), longestError)
		require.True(t, utf8.ValidString(stored))
		require.True(t, strings.HasPrefix(text, strings.TrimSuffix(stored, cutError)))
		require.Equal(t, stored, StoredError(stored), "once more")
	}
}

// TestStoredErrorIsCutWithoutAQuery lets the cut fall in a character, in a URL, in what is left of its query and
// behind it.
func TestStoredErrorIsCutWithoutAQuery(t *testing.T) {
	t.Parallel()

	const end = "é \"http://é:SECRET@é.b/c?x=SECRET&y=(SECRET)\"). \x00 http://d?SECRET).,;"

	for before := longestError - 2*len(end); before <= longestError+1; before++ {
		start := strings.Repeat("e", before)
		stored := StoredError(start + end)

		require.LessOrEqual(t, len(stored), longestError)
		require.True(t, utf8.ValidString(stored))
		require.NotContains(t, stored, "SECRET")
		require.NotContains(t, stored, "\x00")
		require.True(t, strings.HasPrefix(stored, start[:min(before, longestError-len(cutError))]))
		require.Equal(t, stored, StoredError(stored), "once more")
	}
}

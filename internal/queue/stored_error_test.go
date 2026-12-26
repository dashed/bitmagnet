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

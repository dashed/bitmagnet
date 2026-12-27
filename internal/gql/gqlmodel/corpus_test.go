package gqlmodel

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// reconcileCorpus compares the cases with the file, which has one of them in each line. With update it
// writes the file instead.
func reconcileCorpus[T any](t *testing.T, path string, update bool, cases []T) {
	t.Helper()

	var actual bytes.Buffer
	for _, oracle := range cases {
		require.NoError(t, json.NewEncoder(&actual).Encode(oracle))
	}

	if update {
		require.NoError(t, os.WriteFile(path, actual.Bytes(), 0o644))
		return
	}

	expected, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Empty(t, firstDifference(string(expected), actual.String()), path)
}

// firstDifference is empty if both texts are the same.
func firstDifference(expected, actual string) string {
	want, got := strings.Split(expected, "\n"), strings.Split(actual, "\n")
	for line := range max(len(want), len(got)) {
		switch {
		case line >= len(want):
			return fmt.Sprintf("line %d is too much: %s", line+1, got[line])
		case line >= len(got):
			return fmt.Sprintf("line %d is missing: %s", line+1, want[line])
		case want[line] != got[line]:
			return fmt.Sprintf("line %d\nwant: %s\n got: %s", line+1, want[line], got[line])
		}
	}

	return ""
}

func TestTheFirstDifferenceIsNamed(t *testing.T) {
	t.Parallel()

	for _, it := range []struct{ expected, actual, difference string }{
		{"a\nb\n", "a\nb\n", ""},
		{"a\nb\n", "a\nc\n", "line 2\nwant: b\n got: c"},
		{"a\nb", "a", "line 2 is missing: b"},
		{"a", "a\nb", "line 2 is too much: b"},
		{"a\n", "a", "line 2 is missing: "},
	} {
		require.Equal(t, it.difference, firstDifference(it.expected, it.actual))
	}
}

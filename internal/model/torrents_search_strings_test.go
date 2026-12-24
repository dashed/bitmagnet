package model

import (
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// quadraticEarlierSuffixes compares each string with all of those before it.
func quadraticEarlierSuffixes(strs []string) []int {
	lengths := make([]int, len(strs))

	for i, a := range strs {
		for _, b := range strs[:i] {
			l := 0
			for l < len(a) && l < len(b) && a[len(a)-l-1] == b[len(b)-l-1] {
				l++
			}

			lengths[i] = max(lengths[i], l)
		}
	}

	return lengths
}

func TestLongestEarlierSuffixes(t *testing.T) {
	t.Parallel()

	assert.Empty(t, longestEarlierSuffixes(nil))
	assert.Equal(t, []int{0, 4, 4, 7},
		longestEarlierSuffixes([]string{"one.mkv", "two.mkv", "x.mkv", "a two.mkv"}))

	random := rand.New(rand.NewSource(1))
	parts := []string{"a", "b", "1", "_", "/", ".", " ", "-", "é", "\u65e5", "\xff"}

	for range 5_000 {
		var strs []string

		for range random.Intn(40) {
			var b strings.Builder
			for range random.Intn(10) {
				_, _ = b.WriteString(parts[random.Intn(len(parts))])
			}

			str := b.String()

			if len(strs) > 0 {
				other := strs[random.Intn(len(strs))]

				switch random.Intn(5) {
				case 0:
					str = other
				case 1:
					str += other
				case 2:
					str = other + str
				}
			}

			strs = append(strs, str)
		}

		require.Equal(t, quadraticEarlierSuffixes(strs), longestEarlierSuffixes(strs), "%q", strs)
	}
}

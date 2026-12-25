package untrusted

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPairsAndItems(t *testing.T) {
	t.Parallel()

	pairs := map[string]string{}

	require.NoError(t, Pairs([]byte("d1:ai1e2:bbl1:xee"), func(key, value []byte) error {
		pairs[string(key)] = string(value)
		return nil
	}))
	assert.Equal(t, map[string]string{"a": "i1e", "bb": "l1:xe"}, pairs)

	var items []string

	require.NoError(t, Items([]byte("li-7e0:d1:alee3:abce"), func(value []byte) error {
		items = append(items, string(value))
		return nil
	}))
	assert.Equal(t, []string{"i-7e", "0:", "d1:alee", "3:abc"}, items)

	stop := errors.New("stop")
	calls := 0
	count := func() error {
		calls++
		return stop
	}

	require.ErrorIs(t, Pairs([]byte("d1:ai1e1:bi1ee"), func(_, _ []byte) error { return count() }), stop)
	require.ErrorIs(t, Items([]byte("l1:a1:be"), func([]byte) error { return count() }), stop)
	assert.Equal(t, 2, calls)
}

func TestPairsAndItemsRefuse(t *testing.T) {
	t.Parallel()

	nothing := func(_, _ []byte) error { return nil }

	for data, want := range map[string]error{
		"le": ErrNotADict, "i1e": ErrNotADict, "1:a": ErrNotADict,
		"di1ei2ee": ErrPairs, "d1:ae": ErrPairs, "dlei1ee": ErrPairs, "d1:ai1e1:be": ErrPairs,
	} {
		require.NoError(t, Check([]byte(data)))
		require.ErrorIs(t, Pairs([]byte(data), nothing), want, data)
	}

	require.ErrorIs(t, Items([]byte("de"), func([]byte) error { return nil }), ErrNotAList)

	_, err := String([]byte("i1e"))
	require.ErrorIs(t, err, ErrNotAString)
}

func TestSize(t *testing.T) {
	t.Parallel()

	for data, size := range map[string]int{
		"i12e":          4,
		"i12eee":        4,
		"0:":            2,
		"3:eeerest":     5,
		"le":            2,
		"d1:al1:eee":    10,
		"d1:ai1eepiece": 8,
		"d1:ad0:deeee":  11,
	} {
		assert.Equal(t, size, Size([]byte(data)), data)
	}
}

package untrusted_test

import (
	"errors"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func checked(t *testing.T, data string) untrusted.Value {
	t.Helper()

	value, _, err := untrusted.Check([]byte(data))
	require.NoError(t, err)

	return value
}

// raw returns the bytes of a value.
func raw(t *testing.T, value untrusted.Value) string {
	t.Helper()

	var b bencode.Bytes

	require.NoError(t, value.Unmarshal(&b))
	assert.Len(t, b, value.Size())

	return string(b)
}

func TestPairsAndItems(t *testing.T) {
	t.Parallel()

	pairs := map[string]string{}

	require.NoError(t, checked(t, "d1:ai1e2:bbl1:xee").Pairs(func(key []byte, value untrusted.Value) error {
		pairs[string(key)] = raw(t, value)
		return nil
	}))
	assert.Equal(t, map[string]string{"a": "i1e", "bb": "l1:xe"}, pairs)

	var items []string

	require.NoError(t, checked(t, "li-7e0:d1:alee3:abce").Items(func(value untrusted.Value) error {
		items = append(items, raw(t, value))
		return nil
	}))
	assert.Equal(t, []string{"i-7e", "0:", "d1:alee", "3:abc"}, items)

	stop := errors.New("stop")
	calls := 0
	item := func(untrusted.Value) error {
		calls++
		return stop
	}
	pair := func(_ []byte, value untrusted.Value) error { return item(value) }

	require.ErrorIs(t, checked(t, "d1:ai1e1:bi1ee").Pairs(pair), stop)
	require.ErrorIs(t, checked(t, "l1:a1:be").Items(item), stop)
	assert.Equal(t, 2, calls)
}

func TestPairsAndItemsRefuse(t *testing.T) {
	t.Parallel()

	for data, want := range map[string]error{
		"le": untrusted.ErrNotADict, "i1e": untrusted.ErrNotADict, "1:a": untrusted.ErrNotADict,
		"di1ei2ee": untrusted.ErrPairs, "d1:ae": untrusted.ErrPairs,
		"dlei1ee": untrusted.ErrPairs, "d1:ai1e1:be": untrusted.ErrPairs,
	} {
		err := checked(t, data).Pairs(func([]byte, untrusted.Value) error { return nil })
		require.ErrorIs(t, err, want, data)
	}

	err := checked(t, "de").Items(func(untrusted.Value) error { return nil })
	require.ErrorIs(t, err, untrusted.ErrNotAList)

	_, err = checked(t, "i1e").Text()
	require.ErrorIs(t, err, untrusted.ErrNotAString)
}

// The check finds the end of the first value, and so do the methods that go through a list.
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
		value, rest, err := untrusted.Check([]byte(data))
		require.NoError(t, err)
		assert.Equal(t, size, value.Size(), data)
		assert.Equal(t, data[size:], string(rest))

		var sizes []int

		require.NoError(t, checked(t, "l"+data[:size]+"i1ee").Items(func(value untrusted.Value) error {
			sizes = append(sizes, value.Size())
			return nil
		}))
		assert.Equal(t, []int{size, 3}, sizes, data)
	}
}

func TestUnmarshal(t *testing.T) {
	t.Parallel()

	var number int

	require.NoError(t, untrusted.Unmarshal([]byte("i7e"), &number))
	assert.Equal(t, 7, number)

	require.ErrorIs(t, untrusted.Unmarshal([]byte("i7ee"), &number), untrusted.ErrTrailing)
	require.ErrorIs(t, untrusted.Unmarshal([]byte("134217727:"), new(string)), untrusted.ErrStringSize)
	require.Error(t, untrusted.Unmarshal([]byte("1:a"), &number))

	var panicked interface{ Panicked() any }

	require.ErrorAs(t, untrusted.Unmarshal([]byte("i7e"), new(fails)), &panicked)
}

type fails struct{}

func (*fails) UnmarshalBencode([]byte) error { panic("as a mistake in our code would") }

package untrusted

import (
	"bytes"
	"errors"
	"strconv"

	"github.com/anacrolix/torrent/bencode"
)

var (
	ErrNotADict   = errors.New("expected a bencoded dictionary")
	ErrNotAList   = errors.New("expected a bencoded list")
	ErrNotAString = errors.New("expected a bencoded string")
	ErrPairs      = errors.New("bencoded dictionary has something else than keys with values")
)

// The methods of a Value go through what is in it without a copy, so that what nobody reads is never decoded.

// Pairs calls f for each key of a dictionary with its value.
func (v Value) Pairs(f func(key []byte, value Value) error) error {
	if v.data[0] != 'd' {
		return ErrNotADict
	}

	for rest := v.data[1:]; rest[0] != 'e'; {
		var key, value Value

		key, rest = first(rest)

		text, err := key.Text()
		if err != nil || rest[0] == 'e' {
			return ErrPairs
		}

		value, rest = first(rest)
		if err := f(text, value); err != nil {
			return err
		}
	}

	return nil
}

// Items calls f for each value of a list.
func (v Value) Items(f func(value Value) error) error {
	if v.data[0] != 'l' {
		return ErrNotAList
	}

	for rest := v.data[1:]; rest[0] != 'e'; {
		var value Value

		value, rest = first(rest)
		if err := f(value); err != nil {
			return err
		}
	}

	return nil
}

// Text returns the bytes of a string.
func (v Value) Text() ([]byte, error) {
	if v.data[0] < '0' || v.data[0] > '9' {
		return nil, ErrNotAString
	}

	return v.data[bytes.IndexByte(v.data, ':')+1:], nil
}

// Size is how many bytes the value has as bencode.
func (v Value) Size() int {
	return len(v.data)
}

// Unmarshal decodes the value with the decoder of the library.
func (v Value) Unmarshal(target any) error {
	return bencode.Unmarshal(v.data, target)
}

// first returns the first value of what is in a list or a dictionary, and what follows it. That must not be the
// end of the list or dictionary.
func first(data []byte) (value Value, rest []byte) {
	size := sizeOfFirst(data)
	return Value{data[:size:size]}, data[size:]
}

func sizeOfFirst(data []byte) int {
	depth, at := 0, 0

	for {
		switch data[at] {
		case 'd', 'l':
			depth++
			at++
		case 'e':
			depth--
			at++
		case 'i':
			at += bytes.IndexByte(data[at:], 'e') + 1
		default:
			colon := at + bytes.IndexByte(data[at:], ':')
			length, _ := strconv.Atoi(string(data[at:colon]))
			at = colon + 1 + length
		}

		if depth == 0 {
			return at
		}
	}
}

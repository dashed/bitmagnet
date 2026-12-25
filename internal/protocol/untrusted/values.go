package untrusted

import (
	"bytes"
	"errors"
	"strconv"
)

var (
	ErrNotADict   = errors.New("expected a bencoded dictionary")
	ErrNotAList   = errors.New("expected a bencoded list")
	ErrNotAString = errors.New("expected a bencoded string")
	ErrPairs      = errors.New("bencoded dictionary has something else than keys with values")
)

// The functions here go through values without a copy, so that what nobody reads is never decoded: the
// decoder builds the values of unknown keys too, and some take hundreds of times the room that they have
// as bytes. All of them expect bytes that have been through Check.

// Pairs calls f for each key of a dictionary with its value.
func Pairs(dict []byte, f func(key, value []byte) error) error {
	if dict[0] != 'd' {
		return ErrNotADict
	}

	for rest := dict[1:]; rest[0] != 'e'; {
		keySize := Size(rest)

		key, err := String(rest[:keySize])
		if err != nil || rest[keySize] == 'e' {
			return ErrPairs
		}

		size := keySize + Size(rest[keySize:])
		if err := f(key, rest[keySize:size]); err != nil {
			return err
		}

		rest = rest[size:]
	}

	return nil
}

// Items calls f for each value of a list.
func Items(list []byte, f func(value []byte) error) error {
	if list[0] != 'l' {
		return ErrNotAList
	}

	for rest := list[1:]; rest[0] != 'e'; {
		size := Size(rest)
		if err := f(rest[:size]); err != nil {
			return err
		}

		rest = rest[size:]
	}

	return nil
}

// String returns the text of a string.
func String(value []byte) ([]byte, error) {
	if value[0] < '0' || value[0] > '9' {
		return nil, ErrNotAString
	}

	return value[bytes.IndexByte(value, ':')+1:], nil
}

// Size returns how many bytes the first value has. That must not be the end of a list or dictionary.
func Size(data []byte) int {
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

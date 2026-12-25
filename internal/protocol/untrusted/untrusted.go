// Package untrusted reads the bencoded bytes that other nodes and peers send. It is the only one that calls the
// decoder of the library.
//
// The decoder trusts the lengths and the nesting that the bytes claim. So these are checked before it sees the
// bytes: it only gets a Value, and only Check makes one.
package untrusted

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
)

const (
	// MaxDepth is how many lists and dictionaries may be inside each other. In the info of a torrent
	// with a file tree, each directory is one of them.
	MaxDepth = 64
	// maxIntLength is how many characters an integer may have. 64 bits need 20 at most.
	maxIntLength = 64
	// maxWork is how many bytes there may be if each counts once for every list and dictionary that
	// it is in. An info of 10 MiB, the most that we take from a peer, may be 16 deep on average.
	maxWork = 16 * 10 * 1024 * 1024
)

var (
	ErrTooDeep     = errors.New("bencode is nested too deeply")
	ErrTooMuch     = errors.New("bencode has too much in nested values")
	ErrIntTooLong  = errors.New("bencoded integer is too long")
	ErrStringSize  = errors.New("bencoded string is longer than what is left")
	ErrIncomplete  = errors.New("bencode ends too early")
	ErrUnknownType = errors.New("unknown bencode type")
	ErrTrailing    = errors.New("something follows the bencoded value")
)

// Value is a bencoded value that has been through Check. It is a part of the bytes, not a copy.
type Value struct {
	data []byte
}

// Unmarshal checks and decodes data that has one value, and nothing after it.
func Unmarshal(data []byte, target any) (err error) {
	defer Recover(&err)

	value, rest, err := Check(data)
	if err != nil {
		return err
	}

	if len(rest) > 0 {
		return ErrTrailing
	}

	return value.Unmarshal(target)
}

// Check returns the first value in data, if it can be given to the decoder, and what follows it. It does not
// find every mistake: finding the others is up to the decoder.
func Check(data []byte) (value Value, rest []byte, err error) {
	size, err := check(data)
	if err != nil {
		return Value{}, nil, err
	}

	return Value{data[:size:size]}, data[size:], nil
}

// check returns the size of the first value.
func check(data []byte) (int, error) {
	depth, work, all := 0, 0, len(data)

	for len(data) > 0 {
		skip := 1

		switch first := data[0]; {
		case first == 'd' || first == 'l':
			if depth++; depth > MaxDepth {
				return 0, ErrTooDeep
			}
		case first == 'e':
			if depth--; depth < 0 {
				return 0, ErrUnknownType
			}
		case first == 'i':
			end := bytes.IndexByte(data, 'e')
			if end < 0 {
				return 0, ErrIncomplete
			}

			if end > maxIntLength {
				return 0, ErrIntTooLong
			}

			skip = end + 1
		case first >= '0' && first <= '9':
			colon := bytes.IndexByte(data, ':')
			if colon < 0 {
				return 0, ErrIncomplete
			}

			size, err := strconv.Atoi(string(data[:min(colon, maxIntLength)]))
			if err != nil {
				return 0, fmt.Errorf("size of a bencoded string: %w", err)
			}

			if size > len(data)-colon-1 {
				return 0, ErrStringSize
			}

			skip = colon + 1 + size
		default:
			return 0, ErrUnknownType
		}

		if depth == 0 {
			return all - len(data) + skip, nil
		}

		if work += skip * depth; work > maxWork {
			return 0, ErrTooMuch
		}

		data = data[skip:]
	}

	return 0, ErrIncomplete
}

// panicError is a panic that Recover has turned into an error.
type panicError struct {
	value any
}

func (e *panicError) Error() string {
	return fmt.Sprintf("panic: %v", e.value)
}

// Panicked returns what the panic was called with. Tests ask for this method, to tell a panic that
// was caught from a check that has refused the bytes.
func (e *panicError) Panicked() any {
	return e.value
}

// Recover turns a panic of the function that defers it into an error, so that one bad message does
// not stop the process. It is the second line of defence: a stack that is too deep can't be caught.
// What is known to go wrong has a check that comes before.
func Recover(err *error) {
	//nolint:revive // this is the function that is deferred
	if value := recover(); value != nil {
		*err = &panicError{value: value}
	}
}

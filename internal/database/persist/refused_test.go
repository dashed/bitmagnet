package persist

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/bits"
	"math/rand"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRefusedData(t *testing.T) {
	t.Parallel()

	for _, code := range []string{
		"22021", // text that is not UTF-8
		"22P05", // a zero byte in JSON
		"22003", // a number that is too large
		"23502", // a missing value
		"23514", // a check
		"54000", // too long for an index
	} {
		assert.Equal(t, code, RefusedData(fmt.Errorf("saving: %w", &pgconn.PgError{Code: code})))
	}

	for _, code := range []string{
		"08006", // the connection
		"25006", // a server that only reads
		"40001", // a serialization failure
		"40P01", // a deadlock
		"42P01", // a missing table
		"53300", // too many connections
		"54001", // a statement that is too complex
		"57014", // a statement that took too long
		"57P01", // a shutdown
		"XX000",
	} {
		assert.Empty(t, RefusedData(&pgconn.PgError{Code: code}), code)
	}

	for _, err := range []error{nil, io.ErrUnexpectedEOF, context.DeadlineExceeded, &pgconn.ConnectError{}} {
		assert.Empty(t, RefusedData(err), "%v", err)
	}
}

func TestInParts(t *testing.T) {
	t.Parallel()

	refused := &pgconn.PgError{Code: "22021"}

	// run saves the numbers up to n, of which some are refused.
	run := func(n int, bad map[int]bool) (saved, givenUp []int, calls int) {
		all := make([]int, n)
		for i := range all {
			all[i] = i
		}

		InParts(all, func(part []int) error {
			calls++

			for _, i := range part {
				if bad[i] {
					return refused
				}
			}

			saved = append(saved, part...)

			return nil
		}, func(part []int, err error) {
			require.ErrorIs(t, err, refused)

			givenUp = append(givenUp, part...)
		})

		return saved, givenUp, calls
	}

	random := rand.New(rand.NewSource(1))

	for _, n := range []int{1, 2, 3, 10, 999, 1000} {
		for _, count := range []int{0, 1, 2, n / 2, n} {
			bad := map[int]bool{}
			for range count {
				bad[random.Intn(n)] = true
			}

			var wantSaved, wantGivenUp []int

			for i := range n {
				if bad[i] {
					wantGivenUp = append(wantGivenUp, i)
				} else {
					wantSaved = append(wantSaved, i)
				}
			}

			saved, givenUp, calls := run(n, bad)
			assert.Equal(t, wantSaved, saved)
			assert.Equal(t, wantGivenUp, givenUp)
			assert.LessOrEqual(t, calls, 2*n-1)

			switch len(bad) {
			case 0:
				assert.Equal(t, 1, calls)
			case 1:
				assert.LessOrEqual(t, calls, 1+2*bits.Len(uint(n-1)))
			}
		}
	}
}

func TestInPartsOtherErrors(t *testing.T) {
	t.Parallel()

	lost := errors.New("the connection is lost")
	calls := 0

	InParts(make([]int, 1000), func([]int) error {
		calls++
		return lost
	}, func(part []int, err error) {
		assert.Len(t, part, 1000)
		assert.Equal(t, lost, err)
	})
	assert.Equal(t, 1, calls)
}

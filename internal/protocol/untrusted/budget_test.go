package untrusted

import (
	"context"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func short(t *testing.T) context.Context {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	t.Cleanup(cancel)

	return ctx
}

func TestBudget(t *testing.T) {
	t.Parallel()

	budget := NewBudget(6400)
	other, first, second := budget.Share(), budget.Share(), budget.Share()

	require.NoError(t, other.Resize(context.Background(), 1599))
	assert.False(t, budget.IsFilling())
	require.NoError(t, other.Resize(context.Background(), 1600))
	assert.True(t, budget.IsFilling())
	require.NoError(t, first.Resize(context.Background(), 1600))
	require.ErrorIs(t, first.Resize(context.Background(), 1601), ErrNeverFits)
	assert.Equal(t, 3200, budget.Held())

	// A large share finds no room now, and a small one does.
	err := second.Resize(short(t), 51)
	require.ErrorIs(t, err, ErrNoRoom)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.NoError(t, second.Resize(short(t), 50))
	assert.Equal(t, 3250, budget.Held())

	// It gets the room as soon as somebody else gives it back.
	got := make(chan error)

	go func() {
		got <- second.Resize(context.Background(), 1500)
	}()

	select {
	case <-got:
		t.Fatal("there was no room yet")
	case <-time.After(20 * time.Millisecond):
	}

	require.NoError(t, first.Resize(context.Background(), 100))
	require.NoError(t, <-got)
	assert.Equal(t, 3200, budget.Held())

	first.Release()
	first.Release()
	assert.Equal(t, 3100, budget.Held())
	require.Error(t, first.Resize(context.Background(), 1))

	other.Release()
	second.Release()
	assert.Zero(t, budget.Held())
	assert.Equal(t, 2, budget.Waits())

	var none *Share

	none.Release()
}

// If all is taken, everybody who has nothing yet can wait. Of those that have something one small and one large one
// can, and whoever comes second gets ErrNoRoom at once.
func TestWhoWaitsIfAllIsTaken(t *testing.T) {
	t.Parallel()

	budget := newBudget(limits{all: 100, growing: 50, share: 25, small: 10})
	with := func(size int) *Share {
		share := budget.Share()
		freed, err := share.take(size)
		require.NoError(t, err)
		require.Nil(t, freed)

		return share
	}
	waits := func(share *Share, size int) {
		t.Helper()

		held := share.held
		freed, err := share.take(size)
		require.NoError(t, err)
		require.NotNil(t, freed)
		require.Equal(t, held, share.held)
	}
	getsIt := func(share *Share, size int) {
		t.Helper()

		freed, err := share.take(size)
		require.NoError(t, err)
		require.Nil(t, freed)
		require.Equal(t, size, share.held)
	}
	isRefused := func(share *Share, size int) {
		t.Helper()

		held := share.held
		freed, err := share.take(size)
		require.ErrorIs(t, err, ErrNoRoom)
		require.Nil(t, freed)
		require.Equal(t, held, share.held)
	}

	first, second, third := with(25), with(10), with(10)

	// The large ones have their half, and the second waits. It may ask again.
	waits(second, 20)
	isRefused(third, 16)
	waits(second, 20)

	// So it costs no small one anything.
	small := []*Share{with(10), with(10), with(10), with(10), with(10), with(4), with(1)}

	require.Equal(t, 100, budget.Held())
	waits(small[5], 6)
	isRefused(small[6], 2)
	isRefused(third, 16)

	newcomers := []*Share{budget.Share(), budget.Share(), budget.Share()}
	for _, newcomer := range newcomers {
		waits(newcomer, 1)
	}

	third.Release()
	getsIt(small[5], 6)
	waits(second, 20)
	getsIt(small[6], 2)

	for _, newcomer := range newcomers {
		getsIt(newcomer, 1)
	}

	// Another one can wait as soon as one has given up, or has what it wanted.
	isRefused(small[0], 11)
	second.stopWaiting()
	waits(small[0], 11)
	isRefused(second, 20)

	for _, share := range small[1:] {
		share.Release()
	}

	getsIt(small[0], 11)
	waits(second, 25)
	first.Release()
	getsIt(second, 25)

	for _, share := range append(newcomers, small[0], second) {
		share.Release()
	}

	assert.Zero(t, budget.Held())
	assert.Equal(t, [2]*Share{}, budget.waiting)
}

// Somebody whose time is up leaves the place to the next one.
func TestWaitingEndsWithTheTime(t *testing.T) {
	t.Parallel()

	budget := newBudget(limits{all: 100, growing: 50, share: 25, small: 10})
	first, second, third := budget.Share(), budget.Share(), budget.Share()

	for _, share := range []*Share{first, second, third} {
		require.NoError(t, share.Resize(context.Background(), 15))
	}

	for _, share := range []*Share{first, second, third} {
		err := share.Resize(short(t), 25)
		require.ErrorIs(t, err, ErrNoRoom)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}

	assert.Equal(t, 3, budget.Waits())
}

func TestBudgetManyAtOnce(t *testing.T) {
	t.Parallel()

	const limit = 64_000

	budget := NewBudget(limit)

	var (
		wait sync.WaitGroup
		most atomic.Int64
	)

	for seed := range 100 {
		wait.Add(1)

		go func() {
			defer wait.Done()

			random := rand.New(rand.NewSource(int64(seed)))

			for range 100 {
				share := budget.Share()

				for range random.Intn(5) {
					ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
					_ = share.Resize(ctx, random.Intn(limit/3))

					cancel()

					if held := int64(budget.Held()); held > most.Load() {
						most.Store(held)
					}
				}

				share.Release()
			}
		}()
	}

	wait.Wait()
	assert.Zero(t, budget.Held())
	assert.LessOrEqual(t, most.Load(), int64(limit))
	assert.Positive(t, most.Load())
}

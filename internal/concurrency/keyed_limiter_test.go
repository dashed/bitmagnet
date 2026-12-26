package concurrency

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testLimiter(t *testing.T, every time.Duration, burst int) *keyedLimiter {
	t.Helper()

	l, ok := NewKeyedLimiter(every, burst, 0).(*keyedLimiter)
	require.True(t, ok)

	return l
}

func TestKeyedLimiterGivesABurstAndThenASteadyRate(t *testing.T) {
	t.Parallel()

	l := testLimiter(t, time.Second, 10)
	start := time.Now()
	allowed := 0

	// Ten times as many as it may use, for a minute, and 5,000 others in between that come and go.
	for ms := 0; ms < 60_000; ms += 100 {
		now := start.Add(time.Duration(ms) * time.Millisecond)

		if _, ok := l.take("busy", now, 0); ok {
			allowed++
		}

		for n := range 10 {
			_, ok := l.take(strconv.Itoa((ms/100*10+n)%5_000), now, 0)
			assert.True(t, ok)
		}
	}

	// ten at once, and one after each of the 59 seconds that are full
	assert.Equal(t, 10+59, allowed)

	// Only a pause as long as that brings the burst back.
	now := start.Add(time.Minute + 10*time.Second)

	for n := range 11 {
		_, ok := l.take("busy", now, 0)
		assert.Equal(t, n < 10, ok, n)
	}
}

func TestKeyedLimiterForgetsOnlyFullBuckets(t *testing.T) {
	t.Parallel()

	l := testLimiter(t, time.Second, 10)
	start := time.Now()
	largest := 0

	// 1,000 new ones each second, and each bucket is full again after one second. We look every ten seconds.
	for ms := range 24_000 {
		now := start.Add(time.Duration(ms) * time.Millisecond)

		if ms == 15_000 {
			for range 10 {
				_, ok := l.take("busy", now, 0)
				assert.True(t, ok)
			}
		}

		_, ok := l.take("other "+strconv.Itoa(ms), now, 0)
		assert.True(t, ok)

		largest = max(largest, len(l.fullAt))
	}

	assert.LessOrEqual(t, largest, 10*1_000+1_000+1)
	assert.Contains(t, l.fullAt, "busy")

	// Nine seconds have brought nine tokens.
	for n := range 10 {
		_, ok := l.take("busy", start.Add(24*time.Second), 0)
		assert.Equal(t, n < 9, ok, n)
	}
}

func heapInUse() uint64 {
	var stats runtime.MemStats

	runtime.GC()
	runtime.ReadMemStats(&stats)

	return stats.HeapAlloc
}

// This one runs alone, since it measures memory.
//
//nolint:paralleltest
func TestKeyedLimiterGivesMemoryBack(t *testing.T) {
	const (
		keys     = 1_000_000
		megabyte = 1 << 20
	)

	l := testLimiter(t, time.Second, 10)
	before, start := heapInUse(), time.Now()

	for n := range keys {
		_, ok := l.take(strconv.Itoa(n), start, 0)
		assert.True(t, ok)
	}

	require.Greater(t, heapInUse(), before+50*megabyte)

	for n := range 3 {
		_, ok := l.take("later", start.Add(10*time.Second+time.Duration(n)*time.Millisecond), 0)
		assert.True(t, ok)
	}

	assert.Less(t, heapInUse(), before+megabyte)
	runtime.KeepAlive(l)
}

func TestKeyedLimiterLetsEachWaitForItsTurn(t *testing.T) {
	t.Parallel()

	l := testLimiter(t, time.Second, 4)
	now := time.Now()

	for n := range 24 {
		wait, ok := l.take("busy", now, 20*time.Second)
		assert.True(t, ok)
		assert.Equal(t, time.Duration(max(n-3, 0))*time.Second, wait)
	}

	// One more would wait for 21 seconds. It takes nothing, so there is a place a second later.
	for range 100 {
		_, ok := l.take("busy", now, 20*time.Second)
		assert.False(t, ok)
	}

	wait, ok := l.take("busy", now.Add(time.Second), 20*time.Second)
	assert.True(t, ok)
	assert.Equal(t, 20*time.Second, wait)
}

func TestKeyedLimiterWait(t *testing.T) {
	t.Parallel()

	const every = 50 * time.Millisecond

	l := NewKeyedLimiter(every, 1, time.Second)
	start := time.Now()

	for range 4 {
		require.NoError(t, l.Wait(context.Background(), "a"))
	}

	assert.GreaterOrEqual(t, time.Since(start), 3*every)

	slow := NewKeyedLimiter(time.Hour, 1, 2*time.Hour)
	require.NoError(t, slow.Wait(context.Background(), "a"))
	assert.False(t, slow.Allow("a"))
	assert.True(t, slow.Allow("b"))

	short, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()

	start = time.Now()

	require.ErrorIs(t, slow.Wait(short, "a"), ErrBusy)
	assert.Less(t, time.Since(start), time.Minute)

	gone, end := context.WithCancel(context.Background())
	ended := make(chan error)

	go func() { ended <- slow.Wait(gone, "a") }()

	time.Sleep(20 * time.Millisecond)
	end()
	require.ErrorIs(t, <-ended, context.Canceled)

	// Whoever gave up has used its token, so the next one has to wait for two hours and not for one.
	wait, ok := slow.(*keyedLimiter).take("a", time.Now(), 2*time.Hour)
	assert.True(t, ok)
	assert.Greater(t, wait, 90*time.Minute)

	require.ErrorIs(t, slow.Wait(gone, "c"), context.Canceled)
	assert.True(t, slow.Allow("c"))
}

// However long its context lasts, nobody waits for longer than the limiter allows.
func TestKeyedLimiterRefusesALongWait(t *testing.T) {
	t.Parallel()

	const (
		all     = 100
		waiting = 3
	)

	l := NewKeyedLimiter(time.Hour, 1, waiting*time.Hour)
	metrics := prometheus.NewRegistry()
	require.NoError(t, metrics.Register(l.Collector("some", "user")))

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	answers := make(chan error, all)

	for range all {
		go func() { answers <- l.Wait(ctx, "busy") }()
	}

	answer := func() error {
		select {
		case err := <-answers:
			return err
		case <-time.After(10 * time.Second):
			return errors.New("still waits")
		}
	}

	// One has its turn and three wait. All others are refused at once.
	granted := 0

	for range all - waiting {
		err := answer()
		if err == nil {
			granted++
			continue
		}

		require.ErrorIs(t, err, ErrBusy)
	}

	assert.Equal(t, 1, granted)

	want := func(waiting int) string {
		return fmt.Sprintf(`
# HELP some_user_limiter_refused_total Total number of those who were refused for a busy address.
# TYPE some_user_limiter_refused_total counter
some_user_limiter_refused_total 96
# HELP some_user_limiter_waiting Number of those who wait for a busy address.
# TYPE some_user_limiter_waiting gauge
some_user_limiter_waiting %d
`, waiting)
	}

	require.Eventually(t, func() bool {
		return testutil.GatherAndCompare(metrics, strings.NewReader(want(waiting))) == nil
	}, 10*time.Second, time.Millisecond)

	cancel()

	for range waiting {
		require.ErrorIs(t, answer(), context.Canceled)
	}

	require.NoError(t, testutil.GatherAndCompare(metrics, strings.NewReader(want(0))))
}

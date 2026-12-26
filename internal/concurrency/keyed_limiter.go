package concurrency

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// KeyedLimiter limits how often each key is used.
type KeyedLimiter interface {
	// Allow takes a token if there is one now.
	Allow(key string) bool
	// Wait takes a token and waits until it is there. If that would be longer than the longest wait of the
	// limiter, or than the context allows, it takes none and returns ErrBusy at once.
	Wait(ctx context.Context, key string) error
	// Collector has how many wait now, and how many got ErrBusy.
	Collector(namespace string, subsystem string) prometheus.Collector
}

// ErrBusy means that too many others wait for the same key. So nothing was tried, and whatever has the
// key may be fine.
var ErrBusy = errors.New("too many wait for the same key")

// Clock is the time of a limiter. Only tests have one of their own.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, wait time.Duration) error
}

// keyedLimiter has a bucket of tokens for each key. A bucket is kept as one point in time, when it is full again,
// and each token that is taken moves that on by one interval. A full bucket has nothing to remember and is dropped,
// and no other is. So a key only has a full bucket again when its own is full.
//
// A bucket is full burst * every after its last token at the latest, and that is also how often we look for full
// ones. So the limiter only knows keys that had a token within twice that time, however many there are.
type keyedLimiter struct {
	clock   Clock
	every   time.Duration
	burst   int
	maxWait time.Duration
	waiting atomic.Int64
	refused atomic.Int64

	mu     sync.Mutex
	fullAt map[string]time.Time
	// lookedAt is when we last looked for full buckets.
	lookedAt time.Time
}

// NewKeyedLimiter allows one use of a key in each interval, and so many at once. Nobody waits for longer than
// maxWait. Whoever waits mostly has one of a limited number of places, for example as a worker, so this also
// limits how many places one key can have: one for each interval in maxWait.
func NewKeyedLimiter(every time.Duration, burst int, maxWait time.Duration) KeyedLimiter {
	return NewKeyedLimiterWithClock(RealClock{}, every, burst, maxWait)
}

func NewKeyedLimiterWithClock(clock Clock, every time.Duration, burst int, maxWait time.Duration) KeyedLimiter {
	return &keyedLimiter{
		clock:   clock,
		every:   every,
		burst:   burst,
		maxWait: maxWait,
		fullAt:  make(map[string]time.Time),
	}
}

func (l *keyedLimiter) Allow(key string) bool {
	_, ok := l.take(key, l.clock.Now(), 0)

	return ok
}

// Wait uses up the token of a caller that gives up while it waits.
func (l *keyedLimiter) Wait(ctx context.Context, key string) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	longest := l.maxWait
	if deadline, ok := ctx.Deadline(); ok {
		longest = min(longest, time.Until(deadline))
	}

	wait, ok := l.take(key, l.clock.Now(), longest)
	if !ok {
		l.refused.Add(1)

		return ErrBusy
	}

	if wait <= 0 {
		return nil
	}

	l.waiting.Add(1)
	defer l.waiting.Add(-1)

	return l.clock.Sleep(ctx, wait)
}

func (l *keyedLimiter) Collector(namespace string, subsystem string) prometheus.Collector {
	desc := func(name string, help string) *prometheus.Desc {
		return prometheus.NewDesc(prometheus.BuildFQName(namespace, subsystem, name), help, nil, nil)
	}

	return limiterCollector{
		limiter: l,
		waiting: desc("limiter_waiting", "Number of those who wait for a busy address."),
		refused: desc("limiter_refused_total", "Total number of those who were refused for a busy address."),
	}
}

type limiterCollector struct {
	limiter          *keyedLimiter
	waiting, refused *prometheus.Desc
}

func (c limiterCollector) Describe(descs chan<- *prometheus.Desc) {
	descs <- c.waiting

	descs <- c.refused
}

func (c limiterCollector) Collect(metrics chan<- prometheus.Metric) {
	waiting, refused := float64(c.limiter.waiting.Load()), float64(c.limiter.refused.Load())

	metrics <- prometheus.MustNewConstMetric(c.waiting, prometheus.GaugeValue, waiting)

	metrics <- prometheus.MustNewConstMetric(c.refused, prometheus.CounterValue, refused)
}

// RealClock is the time of this machine.
type RealClock struct{}

func (RealClock) Now() time.Time { return time.Now() }

func (RealClock) Sleep(ctx context.Context, wait time.Duration) error {
	timer := time.NewTimer(wait)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// take takes a token and returns how long it takes until it is there, unless that is longer than the longest wait.
func (l *keyedLimiter) take(key string, now time.Time, longest time.Duration) (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if now.Sub(l.lookedAt) >= time.Duration(l.burst)*l.every {
		l.dropFullBuckets(now)
	}

	fullAt := l.fullAt[key]
	if fullAt.Before(now) {
		fullAt = now
	}

	fullAt = fullAt.Add(l.every)

	wait := max(fullAt.Sub(now)-time.Duration(l.burst)*l.every, 0)
	if wait > longest {
		return 0, false
	}

	l.fullAt[key] = fullAt

	return wait, true
}

// dropFullBuckets makes a new map, because a map keeps its memory when keys are deleted.
func (l *keyedLimiter) dropFullBuckets(now time.Time) {
	kept := make(map[string]time.Time)

	for key, at := range l.fullAt {
		if at.After(now) {
			kept[key] = at
		}
	}

	l.fullAt, l.lookedAt = kept, now
}

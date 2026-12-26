package server

import (
	"context"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// countingServer answers every query, and counts them for each address.
type countingServer struct {
	Server
	mutex   sync.Mutex
	queries map[netip.Addr]int
}

func (s *countingServer) Query(
	_ context.Context,
	addr netip.AddrPort,
	_ string,
	_ dht.MsgArgs,
) (dht.RecvMsg, error) {
	s.mutex.Lock()
	defer s.mutex.Unlock()

	s.queries[addr.Addr()]++

	return dht.RecvMsg{}, nil
}

// standingClock doesn't move. Whoever sleeps by it sleeps until it is released.
type standingClock struct {
	released chan struct{}
	mutex    sync.Mutex
	sleeps   []time.Duration
}

func (*standingClock) Now() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

func (c *standingClock) Sleep(_ context.Context, wait time.Duration) error {
	c.mutex.Lock()
	c.sleeps = append(c.sleeps, wait)
	c.mutex.Unlock()

	<-c.released

	return nil
}

func TestQueryLimiterRefusesALongWait(t *testing.T) {
	t.Parallel()

	const (
		every   = 50 * time.Millisecond
		burst   = 4
		waiting = 10
		queries = 1000
	)

	clock := &standingClock{released: make(chan struct{})}
	sent := &countingServer{queries: map[netip.Addr]int{}}
	limiter := queryLimiter{
		server:       sent,
		queryLimiter: concurrency.NewKeyedLimiterWithClock(clock, every, burst, waiting*every),
	}
	busy, other := netip.MustParseAddr("192.0.2.1"), netip.MustParseAddr("192.0.2.2")
	results := make(chan error, queries+1)
	query := func(addr netip.AddrPort) {
		_, err := limiter.Query(context.Background(), addr, dht.QPing, dht.MsgArgs{})
		results <- err
	}
	next := func() error {
		select {
		case err := <-results:
			return err
		case <-time.After(time.Minute):
			require.FailNow(t, "a query that needn't wait doesn't end")
			return nil
		}
	}

	for port := range queries {
		go query(netip.AddrPortFrom(busy, uint16(port+1)))
	}

	// All but those that wait for their turn end at once.
	refused := 0

	for range queries - waiting {
		if err := next(); err != nil {
			require.ErrorIs(t, err, concurrency.ErrBusy)

			refused++
		}
	}

	assert.Equal(t, queries-waiting-burst, refused)

	// Another address doesn't have to wait for this one.
	go query(netip.AddrPortFrom(other, 1))
	require.NoError(t, next())

	close(clock.released)

	for range waiting {
		require.NoError(t, next())
	}

	assert.Equal(t, map[netip.Addr]int{busy: burst + waiting, other: 1}, sent.queries)

	want := make([]time.Duration, waiting)
	for i := range want {
		want[i] = time.Duration(i+1) * every
	}

	assert.ElementsMatch(t, want, clock.sleeps)
}

func TestQueryLimiterEndsWithItsCaller(t *testing.T) {
	t.Parallel()

	limiter := queryLimiter{
		server:       &countingServer{queries: map[netip.Addr]int{}},
		queryLimiter: concurrency.NewKeyedLimiter(time.Hour, 1, 2*time.Hour),
	}
	addr := netip.MustParseAddrPort("192.0.2.1:1")

	_, err := limiter.Query(context.Background(), addr, dht.QPing, dht.MsgArgs{})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = limiter.Query(ctx, addr, dht.QPing, dht.MsgArgs{})
	require.ErrorIs(t, err, context.Canceled)
}

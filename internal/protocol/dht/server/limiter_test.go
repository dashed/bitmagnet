package server

import (
	"context"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/time/rate"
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

func TestQueryLimiterRefusesALongWait(t *testing.T) {
	t.Parallel()

	const (
		burst   = 4
		queries = 1000
	)

	// Nobody can wait for an hour here, so whoever isn't refused at once makes the test run out of time.
	sent := &countingServer{queries: map[netip.Addr]int{}}
	limiter := queryLimiter{
		server:       sent,
		queryLimiter: concurrency.NewKeyedLimiter(rate.Every(time.Hour), burst, 1000, 10*time.Hour),
		maxWait:      30 * time.Minute,
	}
	query := func(addr netip.AddrPort) error {
		_, err := limiter.Query(context.Background(), addr, dht.QPing, dht.MsgArgs{})
		return err
	}
	busy := netip.MustParseAddr("192.0.2.1")

	var (
		wait    sync.WaitGroup
		refused atomic.Int64
	)

	for port := range queries {
		wait.Add(1)

		go func() {
			defer wait.Done()

			if err := query(netip.AddrPortFrom(busy, uint16(port+1))); err != nil {
				assert.ErrorIs(t, err, ErrAddrBusy)
				refused.Add(1)
			}
		}()
	}

	wait.Wait()
	assert.Equal(t, burst, sent.queries[busy])
	assert.Equal(t, int64(queries-burst), refused.Load())

	// Another address has a share of its own.
	require.NoError(t, query(netip.MustParseAddrPort("192.0.2.2:1")))
}

func TestQueryLimiterWaitsForItsTurn(t *testing.T) {
	t.Parallel()

	sent := &countingServer{queries: map[netip.Addr]int{}}
	limiter := queryLimiter{
		server:       sent,
		queryLimiter: concurrency.NewKeyedLimiter(rate.Every(10*time.Millisecond), 1, 1000, time.Hour),
		maxWait:      time.Hour,
	}
	addr := netip.MustParseAddrPort("192.0.2.1:1")

	for range 5 {
		_, err := limiter.Query(context.Background(), addr, dht.QPing, dht.MsgArgs{})
		require.NoError(t, err)
	}

	assert.Equal(t, 5, sent.queries[addr.Addr()])
}

func TestQueryLimiterEndsWithItsCaller(t *testing.T) {
	t.Parallel()

	limiter := queryLimiter{
		server:       &countingServer{queries: map[netip.Addr]int{}},
		queryLimiter: concurrency.NewKeyedLimiter(rate.Every(time.Hour), 1, 1000, time.Hour),
		maxWait:      2 * time.Hour,
	}
	addr := netip.MustParseAddrPort("192.0.2.1:1")

	_, err := limiter.Query(context.Background(), addr, dht.QPing, dht.MsgArgs{})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err = limiter.Query(ctx, addr, dht.QPing, dht.MsgArgs{})
	require.ErrorIs(t, err, context.Canceled)
}

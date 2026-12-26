package metainforequester

import (
	"context"
	"net/netip"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
)

const (
	// An address gets a request every half second, and four at once.
	addrInterval = time.Second / 2
	addrBurst    = 4
	// addrMaxWait is how long a request waits for its turn at most. Meanwhile it keeps one of the places of the
	// crawler, so no address has more than two that wait. If requests for an address keep coming, it gets the
	// same number of them however long they may wait.
	addrMaxWait = time.Second
)

type requestLimiter struct {
	requester Requester
	limiter   concurrency.KeyedLimiter
}

// WithLimit asks no address too often. A request that would have to wait for too long gets concurrency.ErrBusy,
// and then nobody was asked.
func WithLimit(requester Requester, clock concurrency.Clock) (Requester, concurrency.KeyedLimiter) {
	limiter := concurrency.NewKeyedLimiterWithClock(clock, addrInterval, addrBurst, addrMaxWait)

	return requestLimiter{requester: requester, limiter: limiter}, limiter
}

func (r requestLimiter) Request(ctx context.Context, infoHash protocol.ID, node netip.AddrPort) (Response, error) {
	if limitErr := r.limiter.Wait(ctx, node.Addr().String()); limitErr != nil {
		return Response{}, limitErr
	}

	return r.requester.Request(ctx, infoHash, node)
}

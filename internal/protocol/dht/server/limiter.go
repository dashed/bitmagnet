package server

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht"
)

// ErrAddrBusy is the answer to a query that was not sent, because too many others wait to be sent to the
// same address. It says nothing about the node there.
var ErrAddrBusy = errors.New("too many queries to the same address")

type queryLimiter struct {
	server       Server
	queryLimiter concurrency.KeyedLimiter
	// maxWait is how long a query waits at most for its turn. The answer to an older one is of little use.
	maxWait time.Duration
}

func (s queryLimiter) start() error {
	return s.server.start()
}

func (s queryLimiter) stop() {
	s.server.stop()
}

func (s queryLimiter) Query(
	ctx context.Context,
	addr netip.AddrPort,
	q string,
	args dht.MsgArgs,
) (r dht.RecvMsg, err error) {
	waitCtx, cancel := context.WithTimeout(ctx, s.maxWait)
	defer cancel()

	// If the wait would be longer than that, this returns at once.
	if limitErr := s.queryLimiter.Wait(waitCtx, addr.Addr().String()); limitErr != nil {
		if ctx.Err() != nil {
			return r, ctx.Err()
		}

		return r, ErrAddrBusy
	}

	return s.server.Query(ctx, addr, q, args)
}

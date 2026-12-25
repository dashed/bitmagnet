package metainforequester

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"go.uber.org/zap"
)

type requestLogger struct {
	logger *zap.SugaredLogger
	// noMemory gets a line when there was no memory for what a peer sent.
	noMemory  *zap.SugaredLogger
	requester Requester
}

func (r requestLogger) Request(ctx context.Context, infoHash protocol.ID, addr netip.AddrPort) (Response, error) {
	start := time.Now()
	resp, err := r.requester.Request(ctx, infoHash, addr)
	keyValues := []interface{}{
		"infoHash", infoHash,
		"addr", addr,
		"duration", time.Since(start),
	}
	message := "request"

	if err != nil {
		keyValues = append(keyValues, "error", err)
		message += " failed"
	} else {
		keyValues = append(keyValues,
			"peerId", resp.PeerID,
			"torrentName", resp.Info.BestName(),
		)
	}

	r.logger.Debugw(message, keyValues...)

	if errors.Is(err, untrusted.ErrNoRoom) {
		r.noMemory.Warn("there is no memory left for the metadata that a peer sends")
	}

	return resp, err
}

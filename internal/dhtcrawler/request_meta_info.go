package dhtcrawler

import (
	"context"
	"errors"
	"net/netip"
	"sync"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/metainforequester"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus"
)

func (c *crawler) runRequestMetaInfo(ctx context.Context) {
	_ = c.requestMetaInfo.Run(ctx, func(req infoHashWithPeers) {
		mi, reqErr := c.doRequestMetaInfo(ctx, req.infoHash, req.peers)
		if reqErr != nil {
			return
		}
		select {
		case <-ctx.Done():
			mi.Held.Release()
		case c.persistTorrents.In() <- infoHashWithMetaInfo{
			nodeHasPeersForHash: req.nodeHasPeersForHash,
			metaInfo:            mi.ParsedInfo,
			held:                mi.Held,
		}:
		}
	})
}

// maxTimePerHash is how long we ask peers for one torrent. A request takes a few seconds, so that is
// enough for about a hundred of them.
const maxTimePerHash = 5 * time.Minute

// newPeersAsked counts how many peers were asked for a hash. The result is "found" if the last of them
// had the metadata, "none" if all peers were asked and none had it, and "time" if the time was up. It is "no_room"
// if there was no memory for what one of them sent, and "refused" if the last of them had metadata that we don't take.
func newPeersAsked() *prometheus.HistogramVec {
	return prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "bitmagnet",
		Subsystem: "dht_crawler",
		Name:      "peers_asked",
		Help:      "How many peers were asked for the metadata of a torrent, by result.",
		Buckets:   []float64{1, 2, 5, 10, 20, 30, 60, 100, 200},
	}, []string{"result"})
}

func (c *crawler) doRequestMetaInfo(
	ctx context.Context,
	hash protocol.ID,
	peers []netip.AddrPort,
) (metainforequester.Response, error) {
	var errs []error

	errsMutex := sync.Mutex{}
	addErr := func(err error) {
		errsMutex.Lock()
		errs = append(errs, err)
		errsMutex.Unlock()
	}

	requestCtx, cancel := context.WithTimeout(ctx, c.maxTimePerHash)
	defer cancel()

	asked, noRoom := 0, 0

	for _, p := range peers {
		if requestCtx.Err() != nil {
			addErr(requestCtx.Err())
			break
		}

		res, err := c.metainfoRequester.Request(requestCtx, hash, p)
		if errors.Is(err, outbound.ErrRefused) {
			addErr(err)
			continue
		}

		asked++

		if errors.Is(err, untrusted.ErrNoRoom) {
			noRoom++
		}

		// The other peers have the same.
		if errors.Is(err, metainfo.ErrRefused) {
			c.peersAsked.WithLabelValues("refused").Observe(float64(asked))

			return metainforequester.Response{}, err
		}

		if err != nil {
			addErr(err)
			continue
		}

		c.peersAsked.WithLabelValues("found").Observe(float64(asked))

		if banErr := c.banningChecker.Check(res.Info); banErr != nil {
			res.Held.Release()

			_ = c.blockingManager.Block(ctx, []protocol.ID{hash}, false)
			return metainforequester.Response{}, banErr
		}

		return res, nil
	}

	// If the crawler has stopped, that says nothing about the peers.
	if ctx.Err() == nil {
		result := "none"
		if requestCtx.Err() != nil {
			result = "time"
		} else if noRoom > 0 {
			result = "no_room"
		}

		c.peersAsked.WithLabelValues(result).Observe(float64(asked))
	}

	// That is no fault of the torrent.
	if noRoom > 0 {
		c.ignoreHashes.takeAgain(hash)
	}

	return metainforequester.Response{}, errors.Join(errs...)
}

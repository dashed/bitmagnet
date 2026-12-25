package dhtcrawler

import (
	"context"
	"crypto/sha1"
	"fmt"
	"math/rand"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/metainforequester"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// infoWithFiles returns the info of a torrent whose paths have 40 to 80 characters.
func infoWithFiles(seed int64, files int) string {
	const folder = "some folder"

	random := rand.New(rand.NewSource(seed))

	var b strings.Builder

	b.WriteString("d5:filesl")

	for i := range files {
		name := fmt.Sprintf("/%d-", i)
		name += strings.Repeat("x", 40+random.Intn(41)-len(folder)-len(name))
		_, _ = fmt.Fprintf(&b, "d6:lengthi%de4:pathl%d:%s%d:%see",
			random.Intn(10_000_000), len(folder), folder, len(name)-1, name[1:])
	}

	pieces := strings.Repeat("p", 20_000)
	_, _ = fmt.Fprintf(&b, "e4:name17:some name %07d", seed)
	_, _ = fmt.Fprintf(&b, "12:piece lengthi4194304e6:pieces%d:%se", len(pieces), pieces)

	return b.String()
}

// oneInfoEach has the info of each torrent, and takes the same room for it as the requester does: first for the
// pieces that arrive, and then for the info. It returns no info, so that the test only has to hold the shares.
type oneInfoEach struct {
	t      *testing.T
	budget *untrusted.Budget
	infos  map[protocol.ID]string
}

func (o oneInfoEach) Request(
	ctx context.Context,
	hash protocol.ID,
	_ netip.AddrPort,
) (metainforequester.Response, error) {
	info, share := []byte(o.infos[hash]), o.budget.Share()

	err := share.Resize(ctx, 2*len(info))
	if err == nil {
		_, err = metainfo.ParseMetaInfoWithin(hash, info, func(size int) error { return share.Resize(ctx, size) })
	}

	if err != nil {
		share.Release()

		if ctx.Err() == nil {
			o.t.Error(err)
		}

		return metainforequester.Response{}, err
	}

	return metainforequester.Response{Held: share}, nil
}

// Three batches with five torrents of 30,000 files each fit into the memory at once, and nobody has to wait.
func TestBusyMinutesFit(t *testing.T) {
	t.Parallel()

	const batches, large, ordinary = 3, 5, 45

	requester := metainforequester.New(metainforequester.Params{
		Config: metainforequester.Config{RequestTimeout: time.Minute},
		Logger: zap.NewNop().Sugar(),
	})

	infos := make(map[protocol.ID]string, batches*(large+ordinary))
	c, _ := replyCrawler(replies{})
	c.metainfoRequester = oneInfoEach{t: t, budget: requester.Budget, infos: infos}
	c.banningChecker = banAll{}
	c.requestMetaInfo = concurrency.NewBufferedConcurrentChannel[infoHashWithPeers](100, 5)
	c.persistTorrents = concurrency.NewBatchingChannel[infoHashWithMetaInfo](1_000, large+ordinary, time.Hour)

	hashes := make([]protocol.ID, 0, batches*(large+ordinary))

	for i := range batches * (large + ordinary) {
		files := 1 + i%40
		if i%(large+ordinary) < large {
			files = 30_000
		}

		info := infoWithFiles(int64(i), files)
		hash := protocol.ID(sha1.Sum([]byte(info)))
		infos[hash] = info
		hashes = append(hashes, hash)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.runRequestMetaInfo(ctx)

	for _, hash := range hashes {
		c.requestMetaInfo.In() <- infoHashWithPeers{
			nodeHasPeersForHash: nodeHasPeersForHash{infoHash: hash},
			peers:               []netip.AddrPort{netip.MustParseAddrPort("192.0.2.1:6881")},
		}
	}

	got := make([][]infoHashWithMetaInfo, 0, batches)

	for range batches {
		select {
		case batch := <-c.persistTorrents.Out():
			got = append(got, batch)
		case <-time.After(3 * time.Minute):
			t.Fatalf("batch %d is missing, held %d", len(got), requester.Budget.Held())
		}
	}

	t.Logf("held for %d batches: %d", batches, requester.Budget.Held())
	assert.Greater(t, requester.Budget.Held(), batches*large*30_000*700)
	assert.Zero(t, testutil.ToFloat64(requester.WaitsTotal))

	for _, batch := range got {
		assert.Len(t, batch, large+ordinary)

		for _, torrent := range batch {
			torrent.held.Release()
		}
	}

	assert.Zero(t, testutil.ToFloat64(requester.HeldBytes))
}

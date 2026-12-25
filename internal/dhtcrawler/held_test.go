package dhtcrawler

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/metainforequester"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// holdingRequester answers with a response that has a share of the budget.
type holdingRequester struct {
	budget *untrusted.Budget
}

func (r holdingRequester) Request(
	ctx context.Context,
	_ protocol.ID,
	_ netip.AddrPort,
) (metainforequester.Response, error) {
	share := r.budget.Share()
	return metainforequester.Response{Held: share}, share.Resize(ctx, 100)
}

type banAll struct {
	ban error
}

func (b banAll) Check(metainfo.Info) error { return b.ban }

type noBlocking struct {
	blocking.Manager
}

func (noBlocking) Block(context.Context, []protocol.ID, bool) error { return nil }

func (noBlocking) Filter(_ context.Context, hashes []protocol.ID) ([]protocol.ID, error) {
	return hashes, nil
}

func TestBannedTorrentHoldsNothing(t *testing.T) {
	t.Parallel()

	c, _ := replyCrawler(replies{})
	budget := untrusted.NewBudget(10_000)
	c.metainfoRequester = holdingRequester{budget}
	c.blockingManager = noBlocking{}
	c.banningChecker = banAll{errors.New("banned")}

	_, err := c.doRequestMetaInfo(context.Background(), protocol.ID{}, numberedPeers(3))
	require.Error(t, err)
	assert.Zero(t, budget.Held())

	c.banningChecker = banAll{}
	res, err := c.doRequestMetaInfo(context.Background(), protocol.ID{}, numberedPeers(3))
	require.NoError(t, err)
	assert.Equal(t, 100, budget.Held())
	res.Held.Release()
}

func TestTorrentIsHeldUntilItLeavesTheBatch(t *testing.T) {
	t.Parallel()

	c, _ := replyCrawler(replies{})
	budget := untrusted.NewBudget(10_000)
	c.metainfoRequester = holdingRequester{budget}
	c.banningChecker = banAll{}
	c.requestMetaInfo = concurrency.NewBufferedConcurrentChannel[infoHashWithPeers](10, 10)
	c.persistTorrents = concurrency.NewBatchingChannel[infoHashWithMetaInfo](10, 5, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.runRequestMetaInfo(ctx)

	for range 5 {
		c.requestMetaInfo.In() <- infoHashWithPeers{peers: numberedPeers(1)}
	}

	batch := <-c.persistTorrents.Out()
	require.Len(t, batch, 5)
	assert.Equal(t, 500, budget.Held())

	for _, i := range batch {
		i.held.Release()
	}

	assert.Zero(t, budget.Held())
}

// A batch goes out early only when the budget is filling up.
func TestTorrentsAreSavedEarlyIfTheBudgetFills(t *testing.T) {
	t.Parallel()

	budget := untrusted.NewBudget(10_000)
	persistTorrents := newPersistTorrents(budget)
	held := func() *untrusted.Share {
		share := budget.Share()
		require.NoError(t, share.Resize(context.Background(), 1_300))

		return share
	}

	persistTorrents.In() <- infoHashWithMetaInfo{held: held()}

	select {
	case <-persistTorrents.Out():
		t.Fatal("there was no hurry")
	case <-time.After(2500 * time.Millisecond):
	}

	persistTorrents.In() <- infoHashWithMetaInfo{held: held()}

	// The first one can go out alone, if that is before the second one is there.
	for saved := 0; saved < 2; {
		select {
		case batch := <-persistTorrents.Out():
			saved += len(batch)
		case <-time.After(20 * time.Second):
			t.Fatal("the batch still waits")
		}
	}
}

// If nobody takes the torrent any more, it holds nothing either.
func TestTorrentIsReleasedAtTheEnd(t *testing.T) {
	t.Parallel()

	c, _ := replyCrawler(replies{})
	budget := untrusted.NewBudget(10_000)
	c.metainfoRequester = holdingRequester{budget}
	c.banningChecker = banAll{}
	c.persistTorrents = fullChannel{}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.runRequestMetaInfo(ctx)

	c.requestMetaInfo.In() <- infoHashWithPeers{peers: numberedPeers(1)}

	require.Eventually(t, func() bool { return budget.Held() == 100 }, 10*time.Second, time.Millisecond)
	cancel()
	require.Eventually(t, func() bool { return budget.Held() == 0 }, 10*time.Second, time.Millisecond)
}

// fullChannel never takes anything.
type fullChannel struct{}

func (fullChannel) In() chan<- infoHashWithMetaInfo    { return nil }
func (fullChannel) Out() <-chan []infoHashWithMetaInfo { return nil }

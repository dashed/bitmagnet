package dhtcrawler

import (
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"slices"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/client"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/ktable"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/server"
	"github.com/stretchr/testify/assert"
	boom "github.com/tylertreat/BoomFilters"
)

// replies answers every query with the same reply.
type replies struct {
	peers   []netip.AddrPort
	samples []protocol.ID
	err     error
}

func (r replies) Ping(context.Context, netip.AddrPort) (client.PingResult, error) {
	return client.PingResult{}, r.err
}

func (r replies) FindNode(context.Context, netip.AddrPort, protocol.ID) (client.FindNodeResult, error) {
	return client.FindNodeResult{}, r.err
}

func (r replies) GetPeers(context.Context, netip.AddrPort, protocol.ID) (client.GetPeersResult, error) {
	return client.GetPeersResult{Values: slices.Clone(r.peers)}, r.err
}

func (r replies) GetPeersScrape(
	context.Context,
	netip.AddrPort,
	protocol.ID,
) (client.GetPeersScrapeResult, error) {
	return client.GetPeersScrapeResult{}, r.err
}

func (r replies) SampleInfoHashes(
	context.Context,
	netip.AddrPort,
	protocol.ID,
) (client.SampleInfoHashesResult, error) {
	return client.SampleInfoHashesResult{Samples: slices.Clone(r.samples), Num: len(r.samples)}, r.err
}

// commands is a routing table that passes on what it is told.
type commands struct {
	ktable.Table
	got chan ktable.Command
}

func (c commands) BatchCommand(commands ...ktable.Command) {
	for _, command := range commands {
		c.got <- command
	}
}

func replyCrawler(replies replies) (*crawler, commands) {
	table := commands{got: make(chan ktable.Command, 100)}

	return &crawler{
		client:                   replies,
		kTable:                   table,
		nodesForPing:             concurrency.NewBufferedConcurrentChannel[ktable.Node](1, 1),
		nodesForFindNode:         concurrency.NewBufferedConcurrentChannel[ktable.Node](1, 1),
		nodesForSampleInfoHashes: concurrency.NewBufferedConcurrentChannel[ktable.Node](1, 1),
		infoHashTriage: concurrency.NewBatchingChannel[nodeHasPeersForHash](
			10_000, 10_000, 200*time.Millisecond,
		),
		getPeers:         concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](1, 1),
		scrape:           concurrency.NewBufferedConcurrentChannel[nodeHasPeersForHash](1, 1),
		requestMetaInfo:  concurrency.NewBufferedConcurrentChannel[infoHashWithPeers](1, 1),
		ignoreHashes:     &ignoreHashes{bloom: boom.NewStableBloomFilter(1_000_000, 2, 0.001)},
		soughtNodeID:     &concurrency.AtomicValue[protocol.ID]{},
		oldPeerThreshold: time.Minute,
	}, table
}

var someNode = netip.MustParseAddrPort("192.0.2.1:1")

func TestSamplesOfOneReply(t *testing.T) {
	t.Parallel()

	samples := make([]protocol.ID, 3_000)
	for i := range samples {
		binary.BigEndian.PutUint32(samples[i][:], uint32(i+1))
	}

	c, table := replyCrawler(replies{samples: samples})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.runSampleInfoHashes(ctx)

	// What was left out of the first reply can come with the second.
	seen := map[protocol.ID]bool{}

	for range 2 {
		c.nodesForSampleInfoHashes.In() <- ktable.NewNode(protocol.ID{1}, someNode)
		<-table.got

		got := <-c.infoHashTriage.Out()
		assert.Len(t, got, 20)

		for _, hash := range got {
			assert.False(t, seen[hash.infoHash])
			seen[hash.infoHash] = true
		}
	}

	assert.Len(t, seen, 40)
}

// A node is dropped if it doesn't answer, and stays if we have not asked it.
func TestNodeStaysIfItWasNotAsked(t *testing.T) {
	t.Parallel()

	for _, stage := range []struct {
		name string
		run  func(context.Context, *crawler)
		send func(*crawler)
	}{
		{"ping", func(ctx context.Context, c *crawler) { c.runPing(ctx) }, func(c *crawler) {
			c.nodesForPing.In() <- ktable.NewNode(protocol.ID{1}, someNode)
		}},
		{"find_node", func(ctx context.Context, c *crawler) { c.runFindNode(ctx) }, func(c *crawler) {
			c.nodesForFindNode.In() <- ktable.NewNode(protocol.ID{1}, someNode)
		}},
		{"sample_infohashes", func(ctx context.Context, c *crawler) { c.runSampleInfoHashes(ctx) }, func(c *crawler) {
			c.nodesForSampleInfoHashes.In() <- ktable.NewNode(protocol.ID{1}, someNode)
		}},
		{"get_peers", func(ctx context.Context, c *crawler) { c.runGetPeers(ctx) }, func(c *crawler) {
			c.getPeers.In() <- nodeHasPeersForHash{node: someNode}
		}},
		{"scrape", func(ctx context.Context, c *crawler) { c.runScrape(ctx) }, func(c *crawler) {
			c.scrape.In() <- nodeHasPeersForHash{node: someNode}
		}},
	} {
		t.Run(stage.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			c, table := replyCrawler(replies{err: errors.New("no answer")})

			go stage.run(ctx, c)
			stage.send(c)

			select {
			case <-table.got:
			case <-time.After(10 * time.Second):
				t.Error("the node was not dropped")
			}

			c, table = replyCrawler(replies{err: server.ErrAddrBusy})

			go stage.run(ctx, c)
			// There is one place, so the third is taken when the first is done.
			for range 3 {
				stage.send(c)
			}

			select {
			case command := <-table.got:
				t.Errorf("unexpected %T", command)
			case <-time.After(200 * time.Millisecond):
			}
		})
	}
}

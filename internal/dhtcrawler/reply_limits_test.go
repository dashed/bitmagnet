package dhtcrawler

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/client"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/ktable"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/server"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/metainforequester"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		peersAsked:       newPeersAsked(),
		maxTimePerHash:   maxTimePerHash,
	}, table
}

func numberedPeers(n int) []netip.AddrPort {
	peers := make([]netip.AddrPort, n)
	for i := range peers {
		peers[i] = netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, byte(i >> 8), byte(i)}), 1)
	}

	return peers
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

func TestPeersOfOneReply(t *testing.T) {
	t.Parallel()

	const (
		all      = 8_000
		attempts = 20
	)

	c, table := replyCrawler(replies{peers: numberedPeers(all)})
	late := 0

	for range attempts {
		found, err := c.requestPeersForHash(context.Background(), nodeHasPeersForHash{node: someNode})
		require.NoError(t, err)
		<-table.got

		require.Len(t, found.peers, 200)

		different := map[netip.AddrPort]bool{}

		for _, peer := range found.peers {
			different[peer] = true

			if ip := peer.Addr().As4(); int(ip[2])<<8|int(ip[3]) >= all/2 {
				late++
			}
		}

		assert.Len(t, different, 200)
	}

	// Half of them are from the second half of the reply, more or less.
	assert.InDelta(t, attempts*200/2, late, attempts*200/6)

	c, _ = replyCrawler(replies{peers: numberedPeers(3)})
	found, err := c.requestPeersForHash(context.Background(), nodeHasPeersForHash{node: someNode})
	require.NoError(t, err)
	assert.ElementsMatch(t, numberedPeers(3), found.peers)
}

type requesterFunc func(context.Context) error

func (f requesterFunc) Request(
	ctx context.Context,
	_ protocol.ID,
	_ netip.AddrPort,
) (metainforequester.Response, error) {
	return metainforequester.Response{}, f(ctx)
}

type allowAll struct{}

func (allowAll) Check(metainfo.Info) error { return nil }

func TestPeersAsked(t *testing.T) {
	t.Parallel()

	const (
		peers  = 7
		name   = "bitmagnet_dht_crawler_peers_asked"
		timeUp = "time"
	)

	for result, asked := range map[string]int{"found": 3, "none": peers, timeUp: 4, "stopped": 4} {
		t.Run(result, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			c, _ := replyCrawler(replies{})
			c.banningChecker = allowAll{}
			c.maxTimePerHash = time.Hour

			if result == timeUp {
				c.maxTimePerHash = 200 * time.Millisecond
			}

			calls := 0
			c.metainfoRequester = requesterFunc(func(ctx context.Context) error {
				calls++

				if calls < asked {
					return errors.New("no answer")
				}

				switch result {
				case "found":
					return nil
				case "stopped":
					cancel()
				}

				if result != "none" {
					<-ctx.Done()
				}

				return errors.New("no answer")
			})

			_, err := c.doRequestMetaInfo(ctx, protocol.ID{}, numberedPeers(peers))
			assert.Equal(t, result == "found", err == nil)

			if result == timeUp {
				// If the machine is slow, the time is up before the peer that takes all of it.
				assert.LessOrEqual(t, calls, asked)
				asked = calls
			}

			assert.Equal(t, asked, calls)

			if result == "stopped" {
				assert.Zero(t, testutil.CollectAndCount(c.peersAsked))
				return
			}

			var want strings.Builder

			_, _ = want.WriteString("# HELP " + name +
				" How many peers were asked for the metadata of a torrent, by result.\n" +
				"# TYPE " + name + " histogram\n")

			for _, limit := range []int{1, 2, 5, 10, 20, 30, 60, 100, 200} {
				count := 0
				if asked <= limit {
					count = 1
				}

				_, _ = fmt.Fprintf(&want, name+"_bucket{result=%q,le=\"%d\"} %d\n",
					result, limit, count)
			}

			_, _ = fmt.Fprintf(&want, name+"_bucket{result=%q,le=\"+Inf\"} 1\n"+
				name+"_sum{result=%q} %d\n"+
				name+"_count{result=%q} 1\n", result, result, asked, result)

			require.NoError(t, testutil.CollectAndCompare(c.peersAsked, strings.NewReader(want.String())))
		})
	}
}

func TestTimeForOneHash(t *testing.T) {
	t.Parallel()

	c, _ := replyCrawler(replies{})
	calls := 0
	start := time.Now()
	c.metainfoRequester = requesterFunc(func(ctx context.Context) error {
		calls++

		deadline, ok := ctx.Deadline()
		assert.True(t, ok)
		assert.False(t, deadline.Before(start.Add(5*time.Minute)))
		assert.False(t, deadline.After(time.Now().Add(5*time.Minute)))

		return errors.New("no answer")
	})

	_, err := c.doRequestMetaInfo(context.Background(), protocol.ID{}, numberedPeers(3))
	require.Error(t, err)
	assert.Equal(t, 3, calls)

	// Once the time is up, no other peer is asked.
	ctx, cancel := context.WithCancel(context.Background())
	calls = 0
	c.metainfoRequester = requesterFunc(func(context.Context) error {
		cancel()

		calls++

		return errors.New("no answer")
	})

	_, err = c.doRequestMetaInfo(ctx, protocol.ID{}, numberedPeers(3))
	require.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, 1, calls)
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

			// Nobody will ever ask a node whose address isn't public.
			for _, forGood := range []error{errors.New("no answer"), outbound.ErrRefused} {
				c, table := replyCrawler(replies{err: forGood})

				go stage.run(ctx, c)
				stage.send(c)

				select {
				case command := <-table.got:
					switch command.(type) {
					case ktable.DropNode, ktable.DropAddr:
					default:
						t.Errorf("unexpected %T after %q", command, forGood)
					}
				case <-time.After(time.Minute):
					t.Errorf("the node was not dropped after %q", forGood)
				}
			}

			c, table := replyCrawler(replies{err: server.ErrAddrBusy})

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

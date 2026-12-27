package dhtcrawler

import (
	"context"
	"encoding/binary"
	"math/rand"
	"net/netip"
	"sync"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/client"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/ktable"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/responder"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// busyNetwork answers at once. All nodes know the same few hashes, and new nodes and peers all the time.
type busyNetwork struct {
	hashes []protocol.ID
}

// someAddr is that of one of a few thousand nodes, so that each of them comes again and with another port.
func someAddr() netip.AddrPort {
	var ip [4]byte

	binary.BigEndian.PutUint32(ip[:], uint32(10<<24+rand.Intn(3_000)))

	return netip.AddrPortFrom(netip.AddrFrom4(ip), uint16(1+rand.Intn(60_000)))
}

// idAt is the ID of the node at an address.
func idAt(addr netip.AddrPort) (id protocol.ID) {
	ip := addr.Addr().As4()
	for i := range id {
		id[i] = ip[3-i%4]
	}

	return
}

func (busyNetwork) nodes() []client.NodeInfo {
	nodes := make([]client.NodeInfo, 8)
	for i := range nodes {
		addr := someAddr()
		nodes[i] = client.NodeInfo{ID: idAt(addr), Addr: addr}
	}

	return nodes
}

func (busyNetwork) Ping(_ context.Context, addr netip.AddrPort) (client.PingResult, error) {
	return client.PingResult{ID: idAt(addr)}, nil
}

func (n busyNetwork) FindNode(context.Context, netip.AddrPort, protocol.ID) (client.FindNodeResult, error) {
	return client.FindNodeResult{Nodes: n.nodes()}, nil
}

func (n busyNetwork) GetPeers(_ context.Context, addr netip.AddrPort, _ protocol.ID) (client.GetPeersResult, error) {
	return client.GetPeersResult{
		ID: idAt(addr), Nodes: n.nodes(), Values: []netip.AddrPort{someAddr(), someAddr()},
	}, nil
}

func (busyNetwork) GetPeersScrape(
	context.Context,
	netip.AddrPort,
	protocol.ID,
) (client.GetPeersScrapeResult, error) {
	return client.GetPeersScrapeResult{}, nil
}

func (n busyNetwork) SampleInfoHashes(
	_ context.Context,
	addr netip.AddrPort,
	_ protocol.ID,
) (client.SampleInfoHashesResult, error) {
	return client.SampleInfoHashesResult{
		ID: idAt(addr), Nodes: n.nodes(), Samples: n.hashes, Num: len(n.hashes),
	}, nil
}

// The crawler's workers and the responder have one table together, and all of them work at the same time. Run it
// with -race.
func TestCrawlerAndResponderShareATable(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	network := busyNetwork{hashes: []protocol.ID{{1}, {2}}}
	table := ktable.New(ktable.Params{NodeID: protocol.RandomNodeID()}).Table
	discovered := NewDiscoveredNodes(DiscoveredNodesParams{Config: NewDefaultConfig()}).DiscoveredNodes
	c, _ := replyCrawler(replies{})
	c.client, c.kTable, c.discoveredNodes = network, table, discovered
	c.getOldestNodesInterval, c.oldPeerThreshold = time.Millisecond, time.Millisecond
	c.infoHashTriage = concurrency.NewBatchingChannel[nodeHasPeersForHash](10, 10, time.Millisecond)

	for range 100 {
		addr := someAddr()
		table.PutNode(idAt(addr), addr)
	}

	for _, run := range []func(context.Context){
		c.runDiscoveredNodes, c.getOldNodes, c.runPing, c.getNodesForFindNode, c.runFindNode,
		c.getNodesForSampleInfoHashes, c.runSampleInfoHashes, c.runGetPeers, c.rotateSoughtNodeID,
	} {
		go run(ctx)
	}

	var wait sync.WaitGroup

	// Instead of the database, which knows none of the hashes, and of the peers.
	always := func(do func()) {
		wait.Add(1)

		go func() {
			defer wait.Done()

			for ctx.Err() == nil {
				do()
			}
		}()
	}
	always(func() {
		select {
		case <-ctx.Done():
		case <-c.infoHashTriage.Out():
		}
	})

	// A busy worker may finish only a few lookups. Give each hash a turn.
	next := 0
	always(func() {
		select {
		case <-ctx.Done():
		case c.getPeers.In() <- nodeHasPeersForHash{infoHash: network.hashes[next], node: someAddr()}:
			next = (next + 1) % len(network.hashes)
		}
	})
	always(func() {
		select {
		case <-ctx.Done():
		case c.nodesForSampleInfoHashes.In() <- table.GetClosestNodes(protocol.RandomNodeID())[0]:
		}
	})

	// runGetPeers updates the table before forwarding a hash with its peers.
	// Retain the first handoff of each hash without blocking subsequent ones.
	forwarded := make(map[protocol.ID]chan struct{}, len(network.hashes))
	for _, hash := range network.hashes {
		forwarded[hash] = make(chan struct{}, 1)
	}

	go func() {
		_ = c.requestMetaInfo.Run(ctx, func(item infoHashWithPeers) {
			select {
			case forwarded[item.infoHash] <- struct{}{}:
			default:
			}
		})
	}()

	respond := responder.New(responder.Params{
		KTable: table, DiscoveredNodes: discovered, Logger: zap.NewNop().Sugar(),
	}).Responder
	answered := map[string]int{}

	ask := func(q string, args dht.MsgArgs) {
		time.Sleep(5 * time.Millisecond)

		from := someAddr()
		args.ID = idAt(from)

		if _, err := respond.Respond(ctx, dht.RecvMsg{Msg: dht.Msg{Q: q, A: &args}, From: from}); err == nil {
			answered[q]++
		}
	}

	// Finish a round even if a slow machine has time for only one.
	until := time.Now().Add(3 * time.Second)
	for {
		ask(dht.QFindNode, dht.MsgArgs{Target: protocol.RandomNodeID()})
		ask(dht.QSampleInfohashes, dht.MsgArgs{Target: protocol.RandomNodeID()})
		ask(dht.QGetPeers, dht.MsgArgs{InfoHash: network.hashes[rand.Intn(2)]})

		if !time.Now().Before(until) {
			break
		}
	}

	// Let in-flight lookups finish before cancellation. A stalled worker must fail the test.
	deadline, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()

	for i, hash := range network.hashes {
		select {
		case <-forwarded[hash]:
		case <-deadline.Done():
			// An earlier hash may have used up the wait while this one was ready.
			select {
			case <-forwarded[hash]:
			default:
				t.Errorf("no metadata request for hash %d", i)
			}
		}
	}

	cancel()
	wait.Wait()

	for _, q := range []string{dht.QFindNode, dht.QSampleInfohashes, dht.QGetPeers} {
		assert.NotZero(t, answered[q], q)
	}

	for i, hash := range network.hashes {
		result := table.GetHashOrClosestNodes(hash)
		require.True(t, result.Found, "no table entry for hash %d", i)
		require.NotNil(t, result.Hash)
		require.NotEmpty(t, result.Hash.Peers(), "no peers for hash %d", i)
	}
}

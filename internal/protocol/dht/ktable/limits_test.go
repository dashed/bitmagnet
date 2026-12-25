package ktable

import (
	"encoding/binary"
	"errors"
	"net/netip"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errTest = errors.New("test")

func testAddr(n int) netip.AddrPort {
	var ip [4]byte

	binary.BigEndian.PutUint32(ip[:], uint32(1<<24+n))

	return netip.AddrPortFrom(netip.AddrFrom4(ip), 6881)
}

func newTestTable(t *testing.T) (*table, func(entity string) int) {
	t.Helper()

	result := New(Params{NodeID: protocol.RandomNodeID()})
	made, ok := result.Table.(*table)
	require.True(t, ok)

	overLimit, ok := result.OverLimitCounter.(*prometheus.CounterVec)
	require.True(t, ok)

	return made, func(entity string) int {
		return int(testutil.ToFloat64(overLimit.WithLabelValues(entity)))
	}
}

// What the table has given to somebody is used when the table is no longer locked.
func TestHashStaysAsItWasGiven(t *testing.T) {
	t.Parallel()

	table, _ := newTestTable(t)
	id := protocol.RandomNodeID()
	one, other := HashPeer{Addr: testAddr(1)}, HashPeer{Addr: testAddr(2)}

	table.PutHash(id, []HashPeer{one})
	given := table.GetHashOrClosestNodes(id).Hash
	sampled := table.SampleHashesAndNodes().Hashes[0]

	table.PutHash(id, []HashPeer{other})
	assert.Equal(t, []HashPeer{one}, given.Peers())
	assert.Equal(t, []HashPeer{one}, sampled.Peers())

	now := table.GetHashOrClosestNodes(id).Hash
	assert.Equal(t, []HashPeer{one, other}, now.Peers())

	now.Peers()[0] = other
	assert.Equal(t, []HashPeer{one, other}, now.Peers())

	// A peer that announces itself again moves to the end.
	table.PutHash(id, []HashPeer{one})
	assert.Equal(t, []HashPeer{one, other}, now.Peers())
	assert.Equal(t, []HashPeer{other, one}, table.GetHashOrClosestNodes(id).Hash.Peers())

	assert.True(t, table.hashes.drop(id, errTest))
	assert.False(t, now.Dropped())
	assert.Equal(t, []HashPeer{one, other}, now.Peers())
}

func TestHashKeepsThePeersOfWhichWeHeardLast(t *testing.T) {
	t.Parallel()

	for _, c := range []struct {
		name string
		// atOnce is how many peers come with one command.
		atOnce int
	}{{"one by one", 1}, {"all at once", 3 * maxHashPeers}} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			table, overLimit := newTestTable(t)
			id := protocol.RandomNodeID()
			first := HashPeer{Addr: testAddr(0)}

			var told []HashPeer

			// The first peer comes again and again, with all the others in between.
			for n := range 3 * maxHashPeers {
				told = append(told, HashPeer{Addr: testAddr(n)})

				if n%10 == 9 {
					told = append(told, first)
				}
			}

			for rest := told; len(rest) > 0; {
				n := min(c.atOnce, len(rest))
				table.PutHash(id, rest[:n])
				rest = rest[n:]
			}

			want := []HashPeer{first}
			for n := 2*maxHashPeers + 1; n < 3*maxHashPeers; n++ {
				want = append(want, HashPeer{Addr: testAddr(n)})
			}

			assert.ElementsMatch(t, want, table.hashes.items[id].Peers())
			assert.Equal(t, 2*maxHashPeers, overLimit("peer"))
			assert.Len(t, table.addrs.addrs, maxHashPeers, "addresses of peers that are gone")
		})
	}
}

func TestReplacedPeerStaysKnownForWhatElseItHas(t *testing.T) {
	t.Parallel()

	table, _ := newTestTable(t)
	full, other, node := protocol.RandomNodeID(), protocol.RandomNodeID(), protocol.RandomNodeID()
	atOther, atNode := testAddr(-1), testAddr(-2)

	table.PutHash(other, []HashPeer{{Addr: atOther}})
	table.PutNode(node, atNode)
	table.PutNode(node, atNode, NodeResponded())
	table.PutHash(full, []HashPeer{{Addr: atOther}, {Addr: atNode}})

	for n := range maxHashPeers {
		table.PutHash(full, []HashPeer{{Addr: testAddr(n)}})
	}

	addrs := []netip.Addr{atOther.Addr(), atNode.Addr()}
	assert.Empty(t, table.FilterKnownAddrs(addrs))
	assert.True(t, table.hashes.drop(other, errTest))
	assert.Equal(t, addrs[:1], table.FilterKnownAddrs(addrs))
	assert.True(t, table.hashes.drop(full, errTest))
	assert.Len(t, table.addrs.addrs, 1)
}

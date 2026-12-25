package ktable

import (
	"encoding/binary"
	"errors"
	"math/rand"
	"net/netip"
	"slices"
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
		atOnce   int
		replaced int
	}{{"one by one", 1, 2 * maxHashPeers}, {"all at once", 4 * maxHashPeers, 0}} {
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
			// Only those that had a place are counted.
			assert.Equal(t, c.replaced, overLimit("peer"))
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

// oneByOne puts one peer after the other at the end of the list, and then takes away those that are too many.
func oneByOne(list []HashPeer, told []HashPeer) []HashPeer {
	list = slices.Clone(list)

	for _, p := range told {
		list = slices.DeleteFunc(list, func(known HashPeer) bool { return sameHost(known, p) })
		list = append(list, p)
	}

	return list[max(len(list)-maxHashPeers, 0):]
}

func TestManyPeersAtOnceAreTheSameAsOneByOne(t *testing.T) {
	t.Parallel()

	//nolint:gosec // The same lists each time.
	random := rand.New(rand.NewSource(20261225))

	for range 100 {
		table, overLimit := newTestTable(t)
		id := protocol.RandomNodeID()
		hosts, replaced := 1+random.Intn(3*maxHashPeers), 0

		var want []HashPeer

		for range 6 {
			told := make([]HashPeer, random.Intn(3*maxHashPeers))
			for i := range told {
				port := uint16(1 + random.Intn(3))
				told[i] = HashPeer{Addr: netip.AddrPortFrom(testAddr(random.Intn(hosts)).Addr(), port)}
			}

			before := want
			want = oneByOne(before, told)

			for _, p := range before {
				if !slices.ContainsFunc(want, func(kept HashPeer) bool { return sameHost(kept, p) }) {
					replaced++
				}
			}

			table.PutHash(id, told)
			require.Len(t, table.hashes.items[id].peers, len(want))
			require.True(t, slices.Equal(want, table.hashes.items[id].peers))
			require.Equal(t, replaced, overLimit("peer"))
			require.Len(t, table.addrs.addrs, len(want))

			for _, p := range want {
				// Not Contains, which goes through the whole map.
				require.NotNil(t, table.addrs.addrs[p.Addr.Addr().String()])
			}
		}
	}
}

func TestEachPeerIsOnlyComparedWithThoseThatStay(t *testing.T) {
	t.Parallel()

	const told = 1_000

	for _, c := range []struct {
		name  string
		hosts int
		most  int
	}{
		{"all of them different", told, maxHashPeers * maxHashPeers},
		{"few enough for all to stay", maxHashPeers - 1, maxHashPeers * told},
		{"always the same one", 1, told},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()

			peers := make([]HashPeer, told)
			for n := range peers {
				peers[n] = HashPeer{Addr: testAddr(n % c.hosts)}
			}

			compared := 0
			kept := lastOfEach(peers, maxHashPeers, func(a HashPeer, b HashPeer) bool {
				compared++

				return sameHost(a, b)
			})

			assert.Len(t, kept, min(c.hosts, maxHashPeers))
			assert.LessOrEqual(t, compared, c.most)
		})
	}
}

package ktable

import (
	"net/netip"
	"slices"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

type hashKeyspace struct {
	keyspace[[]HashPeer, HashOption, Hash, *hash]
}

type Hash interface {
	keyspaceItem
	Peers() []HashPeer
	Dropped() bool
}

// maxHashPeers is how many peers the table holds for one hash at most. A reply names all of them. With IPv6
// addresses each takes 21 bytes, so that the reply stays below 1,280 bytes, and is never sent in pieces.
const maxHashPeers = 50

type hash struct {
	id ID
	// peers begins with the one that we haven't heard of for the longest, which is the first to go. A peer that
	// announces itself again moves to the end. The list is replaced and never changed, because a reply reads it
	// when the table is no longer locked.
	peers        []HashPeer
	discoveredAt time.Time
	// lastRequestedAt time.Time
	droppedReason error
	reverseMap    *reverseMap
	replacedPeers prometheus.Counter
}

type HashPeer struct {
	Addr netip.AddrPort
}

type HashOption interface {
	apply(*hash)
}

var _ keyspaceItemPrivate[[]HashPeer, HashOption, Hash] = (*hash)(nil)

func (h *hash) update(peers []HashPeer) {
	updated := slices.Clone(h.peers)

	for _, p := range peers {
		addr := p.Addr.Addr()
		updated = slices.DeleteFunc(updated, func(known HashPeer) bool { return known.Addr.Addr() == addr })
		updated = append(updated, p)

		h.reverseMap.putAddrHashes(addr, h.id)
	}

	if tooMany := len(updated) - maxHashPeers; tooMany > 0 {
		for _, p := range updated[:tooMany] {
			h.reverseMap.dropHashForAddrs(h.id, p.Addr.Addr())
		}

		h.replacedPeers.Add(float64(tooMany))
		// a list of its own, so that nothing holds the longer one
		updated = slices.Clone(updated[tooMany:])
	}

	h.peers = updated
}

func (h *hash) apply(option HashOption) {
	option.apply(h)
}

func (h *hash) drop(reason error) {
	h.droppedReason = reason
	for _, p := range h.peers {
		h.reverseMap.dropHashForAddrs(h.id, p.Addr.Addr())
	}
}

// public returns a copy, because it is used when the table is no longer locked.
func (h *hash) public() Hash {
	c := *h

	return &c
}

func (h *hash) hasPeers() bool {
	return len(h.peers) > 0
}

func (h *hash) ID() ID {
	return h.id
}

func (h *hash) Peers() []HashPeer {
	return slices.Clone(h.peers)
}

func (h *hash) Dropped() bool {
	return h.droppedReason != nil
}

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
	told := lastOfEach(peers, maxHashPeers, sameHost)
	updated := lastOfEach(slices.Concat(h.peers, told), maxHashPeers, sameHost)

	for _, p := range told {
		h.reverseMap.putAddrHashes(p.Addr.Addr(), h.id)
	}

	for _, p := range h.peers {
		if !slices.ContainsFunc(updated, func(kept HashPeer) bool { return sameHost(kept, p) }) {
			h.reverseMap.dropHashForAddrs(h.id, p.Addr.Addr())
			h.replacedPeers.Inc()
		}
	}

	h.peers = updated
}

// sameHost is true for two peers at one IP address, whatever their ports are.
func sameHost(a HashPeer, b HashPeer) bool {
	return a.Addr.Addr() == b.Addr.Addr()
}

// lastOfEach returns the last elements of the list in their order, each of them once, at its last place. It reads the
// list from its end and stops at the limit, so each element is only compared with those that stay.
func lastOfEach[T any](list []T, limit int, same func(T, T) bool) []T {
	kept := make([]T, 0, min(limit, len(list)))

	for i := len(list) - 1; i >= 0 && len(kept) < limit; i-- {
		if !slices.ContainsFunc(kept, func(later T) bool { return same(later, list[i]) }) {
			kept = append(kept, list[i])
		}
	}

	slices.Reverse(kept)

	return kept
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

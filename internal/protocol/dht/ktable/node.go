package ktable

import (
	"net/netip"
	"sync/atomic"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
)

type nodeKeyspace struct {
	keyspace[netip.AddrPort, NodeOption, Node, *node]
}

func (k *nodeKeyspace) getLastRespondedBefore(t time.Time) []Node {
	var peers []Node

	for _, it := range k.items {
		if it.Time().Before(t) {
			peers = append(peers, it)
		}
	}

	return peers
}

func (k *nodeKeyspace) getCandidatesForSampleInfoHashes(n int) []*node {
	//nolint:prealloc
	var candidates []*node

	for _, it := range k.items {
		if !it.IsSampleInfoHashesCandidate() {
			continue
		}

		candidates = append(candidates, it)
		if len(candidates) == n {
			break
		}
	}

	return candidates
}

type Node interface {
	keyspaceItem
	Addr() netip.AddrPort
	Time() time.Time
	Dropped() bool
	IsSampleInfoHashesCandidate() bool
}

type nodeBase struct {
	id   ID
	addr netip.AddrPort
}

func NewNode(id ID, addr netip.AddrPort) Node {
	return nodeBase{
		id:   id,
		addr: addr,
	}
}

func (p nodeBase) ID() protocol.ID {
	return p.id
}

func (p nodeBase) Addr() netip.AddrPort {
	return p.addr
}

func (nodeBase) Time() time.Time {
	return time.Time{}
}

func (nodeBase) Dropped() bool {
	return false
}

func (nodeBase) IsSampleInfoHashesCandidate() bool {
	return true
}

// node is used by others when the table is no longer locked. Two of them wait in between, and need what is known
// by then: the crawler doesn't ping a node that was dropped or has answered since, and doesn't ask for samples a
// second time. So this is no copy, but its state is replaced as a whole and never changed, and nobody sees half
// of a change.
type node struct {
	id         ID
	state      atomic.Pointer[nodeState]
	reverseMap *reverseMap
}

type nodeState struct {
	addr            netip.AddrPort
	discoveredAt    time.Time
	lastRespondedAt time.Time
	dropReason      error

	bep51Support             protocolSupport
	sampledNum               int
	lastDiscoveredNum        int
	totalNum                 int
	nextSampleInfoHashesTime time.Time
}

func newNode(id ID, addr netip.AddrPort, reverseMap *reverseMap) *node {
	n := &node{id: id, reverseMap: reverseMap}
	n.state.Store(&nodeState{addr: addr, discoveredAt: time.Now()})

	return n
}

// change is only called when the table is locked.
func (n *node) change(fn func(*nodeState)) {
	changed := *n.state.Load()
	fn(&changed)
	n.state.Store(&changed)
}

type NodeOption interface {
	apply(*node)
}

type nodeOption struct {
	fn func(*nodeState)
}

func (p nodeOption) apply(peer *node) {
	peer.change(p.fn)
}

type protocolSupport int

const (
	protocolSupportUnknown protocolSupport = iota
	protocolSupportYes
	protocolSupportNo
)

var _ keyspaceItemPrivate[netip.AddrPort, NodeOption, Node] = (*node)(nil)

func (n *node) update(addr netip.AddrPort) {
	if known := n.Addr(); known != addr {
		n.reverseMap.dropAddr(known.Addr())
	}

	n.change(func(s *nodeState) { s.addr = addr })
	n.reverseMap.putAddrPeerID(addr.Addr(), n.id)
}

func (n *node) apply(option NodeOption) {
	option.apply(n)
}

func (n *node) drop(reason error) {
	n.change(func(s *nodeState) { s.dropReason = reason })
	n.reverseMap.dropAddr(n.Addr().Addr())
}

func (n *node) public() Node {
	return n
}

func (n *node) ID() ID {
	return n.id
}

func (n *node) Addr() netip.AddrPort {
	return n.state.Load().addr
}

func (n *node) Time() time.Time {
	return n.state.Load().lastRespondedAt
}

func (n *node) Dropped() bool {
	return n.state.Load().dropReason != nil
}

func (n *node) IsSampleInfoHashesCandidate() bool {
	now := time.Now()
	threshold := now.Add(-(5 * time.Second))
	s := n.state.Load()

	return s.bep51Support != protocolSupportNo &&
		s.nextSampleInfoHashesTime.Before(now) &&
		s.lastRespondedAt.Before(threshold)
}

func (n *node) olderThan(t time.Time) bool {
	return n.Time().Before(t)
}

func NodeResponded() NodeOption {
	return nodeOption{
		fn: func(n *nodeState) {
			n.lastRespondedAt = time.Now()
		},
	}
}

func NodeBep51Support(supported bool) NodeOption {
	return nodeOption{
		fn: func(n *nodeState) {
			s := protocolSupportNo
			if supported {
				s = protocolSupportYes
			}
			n.bep51Support = s
		},
	}
}

func NodeSampleInfoHashesRes(discoveredNum int, totalNum int, nextSampleTime time.Time) NodeOption {
	return nodeOption{
		fn: func(n *nodeState) {
			n.sampledNum += discoveredNum
			n.lastDiscoveredNum = discoveredNum
			n.totalNum += totalNum
			// a crude way of deprioritizing nodes that gave us no new samples:
			if discoveredNum == 0 {
				now := time.Now()
				if nextSampleTime.Before(now) {
					nextSampleTime = now
				}
				nextSampleTime = nextSampleTime.Add(5 * time.Minute)
			}
			n.nextSampleInfoHashesTime = nextSampleTime
		},
	}
}

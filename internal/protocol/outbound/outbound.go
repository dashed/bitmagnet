// Package outbound decides which addresses we send something to on our own.
//
// All that we ask are nodes and peers that others have named, and only those at a public address count. So whatever
// sends a query or opens a connection has a Door, and asks it last.
package outbound

import (
	"errors"
	"net/netip"
	"slices"

	"github.com/prometheus/client_golang/prometheus"
)

// ErrRefused means that nobody of the public network is at the address, and nothing was sent. Whoever has the address
// can forget it: that won't change.
var ErrRefused = errors.New("not an address of the public network")

// notPublic are the ranges of IPv4 that nobody on the public network has. Those for documentation are missing, because
// nobody has them anywhere.
var notPublic = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),      // this network
	netip.MustParsePrefix("10.0.0.0/8"),     // private
	netip.MustParsePrefix("100.64.0.0/10"),  // the inside of a provider, and some VPNs
	netip.MustParsePrefix("127.0.0.0/8"),    // this machine
	netip.MustParsePrefix("169.254.0.0/16"), // link-local
	netip.MustParsePrefix("172.16.0.0/12"),  // private
	netip.MustParsePrefix("192.0.0.0/24"),   // protocol assignments
	netip.MustParsePrefix("192.168.0.0/16"), // private
	netip.MustParsePrefix("198.18.0.0/15"),  // tests of network devices
	netip.MustParsePrefix("224.0.0.0/4"),    // multicast
	netip.MustParsePrefix("240.0.0.0/4"),    // reserved, and broadcast
}

// Public returns the address in its short form, and whether somebody on the public network can have it. We only have
// sockets for IPv4, so no other address counts.
func Public(addr netip.AddrPort) (netip.AddrPort, bool) {
	ip := addr.Addr().Unmap()

	public := ip.Is4() && addr.Port() != 0 &&
		!slices.ContainsFunc(notPublic, func(p netip.Prefix) bool { return p.Contains(ip) })

	return netip.AddrPortFrom(ip, addr.Port()), public
}

// Door is what an address has to pass before something is sent to it. It counts those that it refuses.
type Door struct {
	refused prometheus.Counter
}

// NewDoor returns a door with these names for its metric.
func NewDoor(namespace string, subsystem string) Door {
	return Door{
		refused: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "refused_addresses_total",
			Help:      "Total number of addresses that nothing was sent to, because they are not public.",
		}),
	}
}

// Pass returns the address to send to, or ErrRefused.
func (d Door) Pass(addr netip.AddrPort) (netip.AddrPort, error) {
	to, ok := Public(addr)
	if !ok {
		d.refused.Inc()

		return netip.AddrPort{}, ErrRefused
	}

	return to, nil
}

// Collector has how many addresses were refused.
func (d Door) Collector() prometheus.Collector {
	return d.refused
}

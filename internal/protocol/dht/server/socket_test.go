package server

import (
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An address of numbers comes out of net.ResolveUDPAddr as one of IPv6 that stands for one of IPv4. So it is
// with a bootstrap node that is configured without a name.
func TestSocketSendsToAnAddressOfNumbers(t *testing.T) {
	t.Parallel()

	there, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)

	defer there.Close()

	resolved, err := net.ResolveUDPAddr("udp", there.LocalAddr().String())
	require.NoError(t, err)

	addr := resolved.AddrPort()
	require.True(t, addr.Addr().Is4In6(), "%s would prove nothing", addr)

	socket := NewSocket()

	defer socket.Close()

	require.NoError(t, socket.Open(netip.MustParseAddrPort("127.0.0.1:0")))
	require.NoError(t, socket.Send(addr, []byte("hello")))
	require.NoError(t, there.SetReadDeadline(time.Now().Add(5*time.Second)))

	received := make([]byte, 10)
	n, err := there.Read(received)
	require.NoError(t, err)
	assert.Equal(t, "hello", string(received[:n]))
}

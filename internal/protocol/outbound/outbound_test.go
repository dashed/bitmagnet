package outbound

import (
	"net/netip"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPublic(t *testing.T) {
	t.Parallel()

	// The first and the last address of each range, and those next to them.
	for _, edges := range [][4]string{
		{"", "0.0.0.0", "0.255.255.255", "1.0.0.0"},
		{"9.255.255.255", "10.0.0.0", "10.255.255.255", "11.0.0.0"},
		{"100.63.255.255", "100.64.0.0", "100.127.255.255", "100.128.0.0"},
		{"126.255.255.255", "127.0.0.0", "127.255.255.255", "128.0.0.0"},
		{"169.253.255.255", "169.254.0.0", "169.254.255.255", "169.255.0.0"},
		{"172.15.255.255", "172.16.0.0", "172.31.255.255", "172.32.0.0"},
		{"191.255.255.255", "192.0.0.0", "192.0.0.255", "192.0.1.0"},
		{"192.167.255.255", "192.168.0.0", "192.168.255.255", "192.169.0.0"},
		{"198.17.255.255", "198.18.0.0", "198.19.255.255", "198.20.0.0"},
		{"223.255.255.255", "224.0.0.0", "239.255.255.255", ""},
		{"", "240.0.0.0", "255.255.255.255", ""},
	} {
		for i, addr := range edges {
			if addr == "" {
				continue
			}

			want := i == 0 || i == 3

			for _, form := range []string{addr, "::ffff:" + addr} {
				to, public := Public(netip.AddrPortFrom(netip.MustParseAddr(form), 6881))
				assert.Equal(t, want, public, form)
				assert.Equal(t, addr+":6881", to.String())
			}

			_, public := Public(netip.AddrPortFrom(netip.MustParseAddr(addr), 0))
			assert.False(t, public, addr)
		}
	}

	for _, addr := range []string{"::", "::1", "2001:db8::1", "2a00:1450::1", "fd00::1", "fe80::1", "::1.2.3.4"} {
		_, public := Public(netip.AddrPortFrom(netip.MustParseAddr(addr), 6881))
		assert.False(t, public, addr)
	}

	_, public := Public(netip.AddrPort{})
	assert.False(t, public)
}

func TestDoor(t *testing.T) {
	t.Parallel()

	door := NewDoor("bitmagnet", "test")

	to, err := door.Pass(netip.MustParseAddrPort("[::ffff:1.2.3.4]:80"))
	require.NoError(t, err)
	assert.Equal(t, "1.2.3.4:80", to.String())
	assert.Zero(t, testutil.ToFloat64(door.Collector()))

	for _, addr := range []string{"10.0.0.1:80", "1.2.3.4:0"} {
		to, err = door.Pass(netip.MustParseAddrPort(addr))
		require.ErrorIs(t, err, ErrRefused)
		assert.False(t, to.IsValid())
	}

	assert.InDelta(t, 2, testutil.ToFloat64(door.Collector()), 0)
}

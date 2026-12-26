package metainforequester

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// The requester as it is built opens no connection to this machine, though somebody listens there.
func TestNoConnectionToAPrivateAddress(t *testing.T) {
	t.Parallel()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	port := listener.Addr().(*net.TCPAddr).AddrPort().Port()
	built := New(Params{Config: NewDefaultConfig(), Logger: zap.NewNop().Sugar()})

	for _, addr := range []string{"127.0.0.1", "::ffff:127.0.0.1", "::1", "0.0.0.0"} {
		to := netip.AddrPortFrom(netip.MustParseAddr(addr), port)
		_, err := built.Requester.Request(context.Background(), protocol.ID{}, to)
		require.ErrorIs(t, err, outbound.ErrRefused, addr)
	}

	require.NoError(t, listener.(*net.TCPListener).SetDeadline(time.Now().Add(200*time.Millisecond)))

	_, err = listener.Accept()
	require.Error(t, err)
	assert.InDelta(t, 4, testutil.ToFloat64(built.RefusedAddresses), 0)

	// Without the door somebody would come.
	require.NoError(t, listener.(*net.TCPListener).SetDeadline(time.Now().Add(10*time.Second)))

	conn, err := net.Dial("tcp4", listener.Addr().String())
	require.NoError(t, err)

	defer func() { _ = conn.Close() }()

	heard, err := listener.Accept()
	require.NoError(t, err)
	require.NoError(t, heard.Close())
}

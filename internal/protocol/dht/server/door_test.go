package server

import (
	"context"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// anywhere is a door for all addresses.
func anywhere(addr netip.AddrPort) (netip.AddrPort, error) { return addr, nil }

// hears returns whether a packet comes to the listener soon.
func hears(t *testing.T, listener *net.UDPConn) bool {
	t.Helper()
	require.NoError(t, listener.SetReadDeadline(time.Now().Add(200*time.Millisecond)))

	_, _, err := listener.ReadFromUDPAddrPort(make([]byte, 1_500))

	return err == nil
}

// The server as it is built sends no query to this machine, though somebody listens there.
func TestNoQueryGoesToAPrivateAddress(t *testing.T) {
	t.Parallel()

	listener, err := net.ListenUDP("udp4", net.UDPAddrFromAddrPort(netip.MustParseAddrPort("127.0.0.1:0")))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	port := listener.LocalAddr().(*net.UDPAddr).AddrPort().Port()

	built := New(Params{
		Config:    Config{QueryTimeout: 100 * time.Millisecond},
		Responder: emptyResponder{},
		Logger:    zap.NewNop().Sugar(),
	})
	asks, err := built.Server.Get()
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, built.AppHook.OnStop(context.Background())) })

	for _, addr := range []string{"127.0.0.1", "::ffff:127.0.0.1", "::1", "0.0.0.0"} {
		to := netip.AddrPortFrom(netip.MustParseAddr(addr), port)
		_, err := asks.Query(context.Background(), to, dht.QPing, dht.MsgArgs{})
		require.ErrorIs(t, err, outbound.ErrRefused, addr)
	}

	assert.False(t, hears(t, listener))
	assert.InDelta(t, 4, testutil.ToFloat64(built.RefusedAddresses), 0)

	// Without the door it would hear them.
	socket := NewSocket()
	require.NoError(t, socket.Open(netip.MustParseAddrPort("127.0.0.1:0")))
	t.Cleanup(func() { assert.NoError(t, socket.Close()) })

	open := &server{
		socket:       socket,
		queries:      map[string]pendingQuery{},
		queryTimeout: 10 * time.Second,
		idIssuer:     cryptoIDIssuer{},
		pass:         anywhere,
		logger:       zap.NewNop().Sugar(),
	}

	go func() {
		_, _ = open.Query(context.Background(), netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), port),
			dht.QPing, dht.MsgArgs{})
	}()

	assert.True(t, hears(t, listener))
}

// An address of a bootstrap node can come in the long form, and the socket only takes the short one.
func TestQueryGoesToTheShortForm(t *testing.T) {
	t.Parallel()

	s, _, _ := newTestServer(&scriptedIssuer{ids: []string{"aa"}})
	ctx, cancel := context.WithCancel(context.Background())
	done := runQuery(ctx, s, netip.MustParseAddrPort("[::ffff:1.2.3.4]:6881"), dht.QPing)

	waitForQuery(t, s, "aa")

	s.mutex.Lock()
	addr := s.queries["aa"].addr
	s.mutex.Unlock()

	assert.Equal(t, "1.2.3.4:6881", addr.String())
	cancel()
	require.ErrorIs(t, (<-done).err, context.Canceled)
}

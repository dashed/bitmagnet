package server

import (
	"context"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

const pingPacket = "d1:ad2:id20:aaaaaaaaaaaaaaaaaaaae1:q4:ping1:t2:aa1:y1:qe"

// packetSocket hands the server the packets that it gets, and returns what the server sends.
type packetSocket struct {
	in   chan string
	sent chan string
}

func (*packetSocket) Open(netip.AddrPort) error { return nil }

func (*packetSocket) Close() error { return nil }

func (s *packetSocket) Send(_ netip.AddrPort, data []byte) error {
	s.sent <- string(data)
	return nil
}

func (s *packetSocket) Receive(data []byte) (int, netip.AddrPort, error) {
	packet, ok := <-s.in
	if !ok {
		return 0, netip.AddrPort{}, context.Canceled
	}

	return copy(data, packet), netip.MustParseAddrPort("127.0.0.1:6881"), nil
}

type emptyResponder struct{}

func (emptyResponder) Respond(context.Context, dht.RecvMsg) (dht.Return, error) {
	return dht.Return{}, nil
}

// readPackets has a server read the packets and then a ping, waits for the answer to the ping, and
// returns the errors that it logged. Each packet that it can't read has to be counted.
func readPackets(t *testing.T, packets ...string) []error {
	t.Helper()

	core, logs := observer.New(zapcore.DebugLevel)
	socket := &packetSocket{in: make(chan string), sent: make(chan string, 1)}
	s := &server{
		stopped:          make(chan struct{}),
		socket:           socket,
		queries:          map[string]pendingQuery{},
		responder:        emptyResponder{},
		responderTimeout: time.Second,
		// The queries come from this machine. They are answered all the same.
		pass:       outbound.NewDoor(namespace, subsystem).Pass,
		unreadable: newPrometheusCollector().unreadableTotal,
		logger:     zap.New(core).Sugar(),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		s.read(ctx)
		close(done)
	}()

	for _, packet := range append(packets, pingPacket) {
		socket.in <- packet
	}

	select {
	case <-socket.sent:
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the server doesn't answer a ping any more")
	}

	cancel()
	close(socket.in)
	<-done

	var errs []error

	for _, entry := range logs.All() {
		for _, field := range entry.Context {
			if err, ok := field.Interface.(error); ok {
				errs = append(errs, err)
			}
		}
	}

	assert.InDelta(t, len(errs), testutil.ToFloat64(s.unreadable), 0)

	return errs
}

func TestReadDamagedPackets(t *testing.T) {
	t.Parallel()

	for name, packet := range map[string]string{
		"ip without bytes":     "d2:ip0:1:t2:aa1:y1:qe",
		"ip of one byte":       "d2:ip1:x1:t2:aa1:y1:qe",
		"value without bytes":  "d1:rd6:valuesl0:ee1:t2:aa1:y1:re",
		"value of one byte":    "d1:rd6:valuesl1:xee1:t2:aa1:y1:re",
		"string without bytes": "d1:t134217727:",
		"long integer":         "d1:zi" + strings.Repeat("1", 60000) + "ee",
		"deep lists":           "d1:z" + strings.Repeat("l", 60000),
		"deep dictionaries":    "d1:z" + strings.Repeat("d1:a", 15000),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			errs := readPackets(t, packet)
			require.Len(t, errs, 1)
			assertNoPanic(t, errs[0])
		})
	}
}

// A panic that was caught shows up as an error too. But the checks should have come first.
func assertNoPanic(t *testing.T, err error) {
	t.Helper()

	var panicked interface{ Panicked() any }

	assert.NotErrorAs(t, err, &panicked, "only the recover has stopped this: %s", err)
}

package metainforequester

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

type failingRequester struct {
	err error
}

func (r failingRequester) Request(context.Context, protocol.ID, netip.AddrPort) (Response, error) {
	return Response{}, r.err
}

// However many requests fail because of it, the log says so once a minute.
func TestLogSaysThatThereIsNoMemory(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		err   error
		lines int
	}{
		{err: fmt.Errorf("of this peer: %w", untrusted.ErrNoRoom), lines: 1},
		{err: untrusted.ErrNeverFits},
		{err: errors.New("the peer is gone")},
		{},
	} {
		core, lines := observer.New(zapcore.InfoLevel)
		logger := zap.New(core).Sugar()
		requester := requestLogger{
			requester: failingRequester{err: test.err},
			logger:    linesPerMinute(logger, 10),
			noMemory:  linesPerMinute(logger, 1),
		}

		for range 100 {
			_, err := requester.Request(context.Background(), protocol.ID{}, netip.AddrPort{})
			assert.Equal(t, test.err, err)
		}

		assert.Equal(t, test.lines, lines.Len(), "%v", test.err)
	}
}

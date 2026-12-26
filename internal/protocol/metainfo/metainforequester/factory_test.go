package metainforequester

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"strings"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// Only few can wait for one address, whoever builds the requester.
func TestBusyAddressIsRefused(t *testing.T) {
	t.Parallel()

	built := New(Params{Config: NewDefaultConfig(), Logger: zap.NewNop().Sugar()})
	// It isn't a public address, so nobody connects to it.
	peer := netip.MustParseAddrPort("127.0.0.1:1")
	answers := make(chan error)

	for range 20 {
		go func() {
			_, err := built.Requester.Request(context.Background(), protocol.ID{}, peer)
			answers <- err
		}()
	}

	busy := 0

	for range 20 {
		err := <-answers
		require.Error(t, err)

		if errors.Is(err, concurrency.ErrBusy) {
			busy++
		}
	}

	// Four go at once and two wait for up to a second. A slow machine may let through a few more.
	assert.LessOrEqual(t, busy, 20-6)
	assert.Greater(t, busy, 20-10)
	require.NoError(t, testutil.CollectAndCompare(built.Limiter, strings.NewReader(fmt.Sprintf(`
# HELP bitmagnet_meta_info_requester_limiter_refused_total Total number of those who were refused for a busy address.
# TYPE bitmagnet_meta_info_requester_limiter_refused_total counter
bitmagnet_meta_info_requester_limiter_refused_total %d
# HELP bitmagnet_meta_info_requester_limiter_waiting Number of those who wait for a busy address.
# TYPE bitmagnet_meta_info_requester_limiter_waiting gauge
bitmagnet_meta_info_requester_limiter_waiting 0
`, busy))))
}

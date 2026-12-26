package metainforequester

import (
	"context"
	"errors"
	"net/netip"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type requesterFunc func(context.Context) (Response, error)

func (f requesterFunc) Request(ctx context.Context, _ protocol.ID, _ netip.AddrPort) (Response, error) {
	return f(ctx)
}

func TestRequestsWithoutRoomAreCounted(t *testing.T) {
	t.Parallel()

	budget := untrusted.NewBudget(1_000)

	for range 2 {
		require.NoError(t, budget.Share().Resize(context.Background(), 250))
	}

	asksFor := func(size int) requesterFunc {
		return func(ctx context.Context) (Response, error) {
			return Response{}, budget.Share().Resize(ctx, size)
		}
	}
	fails := func(err error) requesterFunc {
		return func(context.Context) (Response, error) { return Response{}, err }
	}

	for name, test := range map[string]struct {
		requester                         requesterFunc
		waits, full, tooLarge, errorTotal float64
	}{
		"there is room":        {requester: asksFor(5)},
		"nobody gives it back": {requester: asksFor(100), waits: 1, full: 1, errorTotal: 1},
		"more than one gets":   {requester: asksFor(251), tooLarge: 1, errorTotal: 1},
		"more than its size":   {requester: fails(metainfo.ErrTooLarge), tooLarge: 1, errorTotal: 1},
		"something else":       {requester: fails(errors.New("no answer")), errorTotal: 1},
	} {
		waits := budget.Waits()
		collector := newPrometheusCollector(test.requester, budget)
		full := collector.noRoomTotal.WithLabelValues(noRoomFull)
		tooLarge := collector.noRoomTotal.WithLabelValues(noRoomTooLarge)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)

		_, _ = collector.Request(ctx, protocol.ID{}, netip.AddrPort{})

		cancel()
		assert.InDelta(t, test.waits, testutil.ToFloat64(collector.waitsTotal)-float64(waits), 0, name)
		assert.InDelta(t, test.full, testutil.ToFloat64(full), 0, name)
		assert.InDelta(t, test.tooLarge, testutil.ToFloat64(tooLarge), 0, name)
		assert.InDelta(t, test.errorTotal, testutil.ToFloat64(collector.requestErrorTotal), 0, name)
		assert.InDelta(t, float64(budget.Held()), testutil.ToFloat64(collector.heldBytes), 0, name)
	}
}

package dhtcrawlerfx

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/banning"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestOneDecisionPerTorrent(t *testing.T) {
	t.Parallel()
	rules := banning.New(banning.Params{}).Checker
	checker, counts := observePolicy(rules)
	registry := prometheus.NewPedanticRegistry()
	registry.MustRegister(counts.Accepted, counts.Unwanted)
	expect := func(accepted, unwanted int) {
		t.Helper()
		text := fmt.Sprintf(`# HELP bitmagnet_dht_crawler_metadata_policy_accepted_total Decoded torrents accepted by the local metadata rules.
# TYPE bitmagnet_dht_crawler_metadata_policy_accepted_total counter
bitmagnet_dht_crawler_metadata_policy_accepted_total %d
# HELP bitmagnet_dht_crawler_metadata_policy_unwanted_total Decoded torrents rejected by one or more local metadata rules.
# TYPE bitmagnet_dht_crawler_metadata_policy_unwanted_total counter
bitmagnet_dht_crawler_metadata_policy_unwanted_total %d
`, accepted, unwanted)
		require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(text)))
	}
	expect(0, 0)
	allowed := metainfo.Info{Name: "12345678", Length: 1024}
	require.NoError(t, checker.Check(allowed))
	expect(1, 0)
	refused := metainfo.Info{Name: "\xff", Length: 1}
	original := rules.Check(refused)
	var reasons interface{ Unwrap() []error }
	require.True(t, errors.As(original, &reasons))
	require.Len(t, reasons.Unwrap(), 3)
	require.EqualError(t, checker.Check(refused), original.Error())
	expect(1, 1)
	require.NoError(t, checker.Check(allowed))
	expect(2, 1)
	expect(2, 1)
}

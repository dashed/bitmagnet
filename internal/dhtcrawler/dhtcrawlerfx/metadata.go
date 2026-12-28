package dhtcrawlerfx

import (
	"github.com/bitmagnet-io/bitmagnet/internal/dhtcrawler"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/banning"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/fx"
)

func newCrawler(params dhtcrawler.Params) (dhtcrawler.Result, policyMetrics) {
	checker, metrics := observePolicy(params.BanningChecker)
	params.BanningChecker = checker
	return dhtcrawler.New(params), metrics
}

type policyMetrics struct {
	fx.Out
	Accepted prometheus.Collector `group:"prometheus_collectors"`
	Unwanted prometheus.Collector `group:"prometheus_collectors"`
}

type observedPolicy struct {
	checker            banning.Checker
	accepted, unwanted prometheus.Counter
}

func observePolicy(checker banning.Checker) (banning.Checker, policyMetrics) {
	accepted := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "bitmagnet_dht_crawler_metadata_policy_accepted_total",
		Help: "Decoded torrents accepted by the local metadata rules.",
	})
	unwanted := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "bitmagnet_dht_crawler_metadata_policy_unwanted_total",
		Help: "Decoded torrents rejected by one or more local metadata rules.",
	})
	return observedPolicy{checker, accepted, unwanted}, policyMetrics{Accepted: accepted, Unwanted: unwanted}
}

// Count one verdict even if several rules apply. Blocking and saving come later.
func (p observedPolicy) Check(info metainfo.Info) error {
	err := p.checker.Check(info)
	if err != nil {
		p.unwanted.Inc()
	} else {
		p.accepted.Inc()
	}
	return err
}

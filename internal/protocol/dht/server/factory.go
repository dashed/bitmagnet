package server

import (
	"context"
	"fmt"
	"net/netip"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/dht/responder"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/fx"
	"go.uber.org/zap"
)

type Params struct {
	fx.In
	Config    Config
	Responder responder.Responder
	Logger    *zap.SugaredLogger
}

type Result struct {
	fx.Out
	Server               lazy.Lazy[Server]
	LastResponses        *concurrency.AtomicValue[LastResponses] `name:"dht_server_last_responses"`
	AppHook              fx.Hook                                 `group:"app_hooks"`
	QueryDuration        prometheus.Collector                    `group:"prometheus_collectors"`
	QuerySuccessTotal    prometheus.Collector                    `group:"prometheus_collectors"`
	QueryErrorTotal      prometheus.Collector                    `group:"prometheus_collectors"`
	QueryConcurrency     prometheus.Collector                    `group:"prometheus_collectors"`
	ResponseDroppedTotal prometheus.Collector                    `group:"prometheus_collectors"`
	UnreadableTotal      prometheus.Collector                    `group:"prometheus_collectors"`
	RefusedAddresses     prometheus.Collector                    `group:"prometheus_collectors"`
	Limiter              prometheus.Collector                    `group:"prometheus_collectors"`
}

const (
	namespace = "bitmagnet"
	subsystem = "dht_server"
)

func New(p Params) Result {
	lastResponses := &concurrency.AtomicValue[LastResponses]{}
	collector := newPrometheusCollector()
	door := outbound.NewDoor(namespace, subsystem)
	// One sample has up to 20 hashes, and we ask the same node for the peers of each. So the last of them has
	// to wait for about as many seconds.
	limiter := concurrency.NewKeyedLimiter(time.Second, 4, 20*time.Second)
	ls := lazy.New(func() (Server, error) {
		s := queryLimiter{
			server: prometheusServerWrapper{
				prometheusCollector: collector,
				server: healthCollector{
					baseServer: &server{
						stopped: make(chan struct{}),
						localAddr: netip.AddrPortFrom(
							netip.IPv4Unspecified(),
							p.Config.Port,
						),
						socket:           NewSocket(),
						queries:          make(map[string]pendingQuery),
						queryTimeout:     p.Config.QueryTimeout,
						responder:        p.Responder,
						responderTimeout: time.Second * 5,
						idIssuer:         cryptoIDIssuer{},
						pass:             door.Pass,
						responseDropped:  collector.responseDroppedTotal,
						unreadable:       collector.unreadableTotal,
						logger:           p.Logger.Named(subsystem),
					},
					lastResponses: lastResponses,
				},
			},
			queryLimiter: limiter,
		}
		if err := s.start(); err != nil {
			return nil, fmt.Errorf("could not start server: %w", err)
		}

		return s, nil
	})

	return Result{
		Server: ls,
		AppHook: fx.Hook{
			OnStop: func(context.Context) error {
				return ls.IfInitialized(func(s Server) error {
					s.stop()
					return nil
				})
			},
		},
		LastResponses:        lastResponses,
		QueryDuration:        collector.queryDuration,
		QuerySuccessTotal:    collector.querySuccessTotal,
		QueryErrorTotal:      collector.queryErrorTotal,
		QueryConcurrency:     collector.queryConcurrency,
		ResponseDroppedTotal: collector.responseDroppedTotal,
		UnreadableTotal:      collector.unreadableTotal,
		RefusedAddresses:     door.Collector(),
		Limiter:              limiter.Collector(namespace, subsystem),
	}
}

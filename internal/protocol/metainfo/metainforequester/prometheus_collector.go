package metainforequester

import (
	"context"
	"errors"
	"net/netip"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus"
)

type infoChecks struct {
	matched, mismatched prometheus.Counter
}

func newInfoChecks() infoChecks {
	return infoChecks{
		matched: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: subsystem,
			Name: "info_hash_matched_total", Help: "Completed metadata checks where the raw info bytes match the requested hash.",
		}),
		mismatched: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace, Subsystem: subsystem,
			Name: "info_hash_mismatched_total", Help: "Completed metadata checks where the raw info bytes do not match the requested hash.",
		}),
	}
}

func (c infoChecks) record(matched bool) {
	if matched {
		c.matched.Inc()
	} else {
		c.mismatched.Inc()
	}
}

type prometheusCollector struct {
	requester           Requester
	requestDuration     prometheus.Histogram
	requestSuccessTotal prometheus.Counter
	requestErrorTotal   prometheus.Counter
	requestConcurrency  prometheus.Gauge
	heldBytes           prometheus.GaugeFunc
	waitsTotal          prometheus.CounterFunc
	noRoomTotal         *prometheus.CounterVec
}

const (
	namespace = "bitmagnet"
	subsystem = "meta_info_requester"

	// noRoomFull is for a request that found no room in its time, or gave back what it had because another one
	// was waiting already.
	noRoomFull = "full"
	// noRoomTooLarge is for a torrent that takes more than one peer may ever have.
	noRoomTooLarge = "too_large"
)

func newPrometheusCollector(requester Requester, budget *untrusted.Budget) *prometheusCollector {
	noRoomTotal := prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: namespace,
		Subsystem: subsystem,
		Name:      "no_room_total",
		Help:      "Total number of meta info requests that failed because of the limit for memory.",
	}, []string{"reason"})
	// So that both are there from the start, with a zero.
	noRoomTotal.WithLabelValues(noRoomFull)
	noRoomTotal.WithLabelValues(noRoomTooLarge)

	return &prometheusCollector{
		requester: requester,
		requestDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "duration_seconds",
			Help:      "Duration of successful meta info requests in seconds.",
			Buckets:   prometheus.DefBuckets,
		}),
		requestSuccessTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "success_total",
			Help:      "Total number of successful meta info requests.",
		}),
		requestErrorTotal: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "error_total",
			Help:      "Total number of failed meta info requests.",
		}),
		requestConcurrency: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "concurrency",
			Help:      "Number of concurrent meta info requests.",
		}),
		heldBytes: prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "held_bytes",
			Help:      "Memory for meta info that is being read or waits to be saved, as we estimate it.",
		}, func() float64 { return float64(budget.Held()) }),
		waitsTotal: prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: namespace,
			Subsystem: subsystem,
			Name:      "waits_total",
			Help:      "Total number of times that a meta info request had to wait for memory.",
		}, func() float64 { return float64(budget.Waits()) }),
		noRoomTotal: noRoomTotal,
	}
}

func (l prometheusCollector) Request(ctx context.Context, infoHash protocol.ID, addr netip.AddrPort) (Response, error) {
	l.requestConcurrency.Inc()

	start := time.Now()
	resp, err := l.requester.Request(ctx, infoHash, addr)
	l.requestConcurrency.Dec()

	if err == nil {
		l.requestDuration.Observe(time.Since(start).Seconds())
		l.requestSuccessTotal.Inc()
	} else {
		l.requestErrorTotal.Inc()
	}

	switch {
	case errors.Is(err, untrusted.ErrNoRoom):
		l.noRoomTotal.WithLabelValues(noRoomFull).Inc()
	case errors.Is(err, untrusted.ErrNeverFits), errors.Is(err, metainfo.ErrTooLarge):
		l.noRoomTotal.WithLabelValues(noRoomTooLarge).Inc()
	}

	return resp, err
}

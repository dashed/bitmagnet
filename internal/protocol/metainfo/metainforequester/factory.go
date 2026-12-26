package metainforequester

import (
	"net"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/outbound"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/fx"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// heldLimit is how many bytes we hold at most of what all peers have sent, until their torrents are
// saved. A torrent with 30,000 files takes about 32 MiB of it.
const heldLimit = 1024 * 1024 * 1024

type Params struct {
	fx.In
	Config Config
	Logger *zap.SugaredLogger
}

type Result struct {
	fx.Out
	Requester           Requester
	Budget              *untrusted.Budget
	RequestDuration     prometheus.Collector `group:"prometheus_collectors"`
	RequestSuccessTotal prometheus.Collector `group:"prometheus_collectors"`
	RequestErrorTotal   prometheus.Collector `group:"prometheus_collectors"`
	RequestConcurrency  prometheus.Collector `group:"prometheus_collectors"`
	HeldBytes           prometheus.Collector `group:"prometheus_collectors"`
	WaitsTotal          prometheus.Collector `group:"prometheus_collectors"`
	NoRoomTotal         prometheus.Collector `group:"prometheus_collectors"`
	RefusedAddresses    prometheus.Collector `group:"prometheus_collectors"`
	Limiter             prometheus.Collector `group:"prometheus_collectors"`
}

func New(p Params) Result {
	budget := untrusted.NewBudget(heldLimit)
	door := outbound.NewDoor(namespace, subsystem)
	collector := newPrometheusCollector(requester{
		clientID: protocol.RandomPeerID(),
		timeout:  p.Config.RequestTimeout,
		dialer: &net.Dialer{
			Timeout:   3 * time.Second,
			KeepAlive: -1,
		},
		budget: budget,
		pass:   door.Pass,
	}, budget)

	requester, limiter := WithLimit(requestLogger{
		requester: collector,
		// we make way to many requests to usefully log everything, but having a sample is
		// helpful:
		logger:   linesPerMinute(p.Logger, 10),
		noMemory: linesPerMinute(p.Logger, 1),
	}, concurrency.RealClock{})

	return Result{
		Budget:              budget,
		Requester:           requester,
		Limiter:             limiter.Collector(namespace, subsystem),
		RefusedAddresses:    door.Collector(),
		RequestDuration:     collector.requestDuration,
		RequestSuccessTotal: collector.requestSuccessTotal,
		RequestErrorTotal:   collector.requestErrorTotal,
		RequestConcurrency:  collector.requestConcurrency,
		HeldBytes:           collector.heldBytes,
		WaitsTotal:          collector.waitsTotal,
		NoRoomTotal:         collector.noRoomTotal,
	}
}

// linesPerMinute returns a logger that drops all but the first lines of a minute with the same text.
func linesPerMinute(logger *zap.SugaredLogger, lines int) *zap.SugaredLogger {
	return logger.WithOptions(zap.WrapCore(func(core zapcore.Core) zapcore.Core {
		return zapcore.NewSamplerWithOptions(core, time.Minute, lines, 0)
	})).Named("meta_info_requester")
}

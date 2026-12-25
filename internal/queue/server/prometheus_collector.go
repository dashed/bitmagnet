package server

import "github.com/prometheus/client_golang/prometheus"

// Claim modes, the mode label of bitmagnet_queue_jobs_claimed_total.
const (
	claimModeActive  = "active"
	claimModeStandby = "standby"
)

// newJobsClaimedTotal counts the jobs this process's queue server claimed. A
// claim is a row handleJob locked to work on, so a job counts once per attempt,
// whatever the attempt's outcome.
func newJobsClaimedTotal() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "bitmagnet",
		Subsystem: "queue",
		Name:      "jobs_claimed_total",
		Help:      "Number of jobs claimed by this queue server; broken down by queue and mode.",
	}, []string{"queue", "mode"})
}

// newCleanupLastSuccess is when this queue server last deleted what there was to delete, if anything. It
// tells a cleanup that has nothing to do from one that does not work, and is 0 until one got through.
// The Rust worker that takes the cleanup over has the same metric.
func newCleanupLastSuccess() prometheus.Gauge {
	return prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "bitmagnet",
		Subsystem: "queue",
		Name:      "cleanup_last_success_timestamp_seconds",
		Help: "When a cleanup of finished queue jobs last got through, " +
			"whether or not there was anything to delete; 0 if none has since the start.",
	})
}

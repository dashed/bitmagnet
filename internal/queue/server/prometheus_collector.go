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

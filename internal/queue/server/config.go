package server

import "time"

// Config controls which queue handlers the Go queue server owns.
//
// The default preserves the existing behavior: every registered handler is
// realized and started by the Go queue server, and claims any due job.
type Config struct {
	DisabledQueues []string
	// StandbyQueues names queues whose handler runs but claims a job only once
	// its run_after is StandbyLag in the past. Due jobs are left to another
	// consumer of the same queue until they are that overdue.
	StandbyQueues []string
	StandbyLag    time.Duration
}

const defaultStandbyLag = 15 * time.Minute

func NewDefaultConfig() Config {
	return Config{
		StandbyLag: defaultStandbyLag,
	}
}

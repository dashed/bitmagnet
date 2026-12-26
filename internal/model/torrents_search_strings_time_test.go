//go:build unix

package model

import (
	"fmt"
	"math"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// processorTime returns how long the process has used a processor. Unlike the time on the clock, it
// doesn't grow while others use the machine.
func processorTime(t *testing.T) time.Duration {
	t.Helper()

	var usage syscall.Rusage

	require.NoError(t, syscall.Getrusage(syscall.RUSAGE_SELF, &usage))

	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}

// Four times as many files take about four times as long, and not sixteen times. No other test may run
// at the same time, since they would count too.
//
//nolint:paralleltest
func TestFileSearchStringsOfManyFiles(t *testing.T) {
	const few = 5_000

	fastest := func(files int) time.Duration {
		torrent := Torrent{Files: make([]TorrentFile, files)}
		for i := range torrent.Files {
			torrent.Files[i].Path = fmt.Sprintf("some folder/%06d.some-name.jpg", i)
		}

		least := time.Duration(math.MaxInt64)

		for range 5 {
			// Finish any collection triggered by building the input or the previous sample.
			// The process CPU clock includes the collector's work on every thread.
			runtime.GC()

			start := processorTime(t)
			strs := torrent.fileSearchStrings()
			least = min(least, processorTime(t)-start)

			require.Len(t, strs, files)
			require.Equal(t, []string{"some folder/000000.some-name.jpg", "/000001", "/000002"}, strs[:3])

			// One is enough if it takes this long.
			if least > time.Second {
				break
			}
		}

		return least
	}

	one, four := fastest(few), fastest(4*few)
	t.Logf("%d files: %v, %d files: %v", few, one, 4*few, four)
	assert.Less(t, four, 8*one)
}

//go:build unix

package model

import (
	"fmt"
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

// Time both sizes close together and alternate which runs first. Comparing the fastest samples
// from separate runs can pair two very different periods of load. No other test may run at the
// same time, since the process CPU clock includes every thread.
//
//nolint:paralleltest
func TestFileSearchStringsOfManyFiles(t *testing.T) {
	const (
		few   = 5_000
		limit = 8
		pairs = 5
	)

	files := make([]TorrentFile, 4*few)
	for i := range files {
		files[i].Path = fmt.Sprintf("some folder/%06d.some-name.jpg", i)
	}

	measure := func(size int) time.Duration {
		torrent := Torrent{Files: files[:size:size]}

		// Finish any collection triggered by building the input or the previous sample.
		runtime.GC()

		start := processorTime(t)
		strs := torrent.fileSearchStrings()
		elapsed := processorTime(t) - start

		require.Len(t, strs, size)
		require.Equal(t, []string{"some folder/000000.some-name.jpg", "/000001", "/000002"}, strs[:3])

		return elapsed
	}

	// Each pair gets one vote. One unusually fast or slow sample can only change its own vote.
	misses := 0
	for i := range pairs {
		var one, four time.Duration
		if i%2 == 0 {
			one, four = measure(few), measure(4*few)
		} else {
			four, one = measure(4*few), measure(few)
		}

		t.Logf("%d files: %v, %d files: %v", few, one, 4*few, four)

		if four >= limit*one {
			misses++
		}
	}

	assert.Less(t, misses, pairs/2+1, "four times as many files must take less than eight times the CPU time in most pairs")
}

//go:build !race

package dhtcrawler

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"runtime/metrics"
	"strings"
	"testing"
	"time"

	infohashv2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/banning"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A collection for this test must see the live objects at one instant.
// Concurrent marking also retains allocations made while the collector runs.
// Use a fresh process for each info so unrelated buffers cannot disappear
// from the baseline while the info is in use.
//
//nolint:paralleltest
func TestCostIsAboveTheMemory(t *testing.T) {
	const (
		size  = 1_000_000
		child = "measure-info"
	)
	if flag.Arg(0) == child {
		defer debug.SetGCPercent(debug.SetGCPercent(10))

		raw, err := io.ReadAll(os.Stdin)
		require.NoError(t, err)
		cost, peak := costAndPeak(t, raw)
		_, err = fmt.Fprintf(os.Stdout, "info %d, cost %d, at the peak %d, left %d\n", len(raw), cost, peak, cost-peak)
		require.NoError(t, err)
		require.Positive(t, peak)
		assert.Less(t, peak, cost)

		return
	}

	self, err := os.Executable()
	require.NoError(t, err)

	numbered := func(format string, size int) string {
		var b strings.Builder
		for i := 0; b.Len() < size; i++ {
			_, _ = fmt.Fprintf(&b, format, i)
		}

		return b.String()
	}
	v1 := "4:name9:some name12:piece lengthi16384e6:pieces0:e"
	v2 := "12:meta versioni2e4:name9:some name12:piece lengthi16384ee"
	root := "11:pieces root32:0123456789abcdef0123456789abcdef"

	for name, raw := range map[string]string{
		"30,000 files": infoWithFiles(1, 30_000),
		"pieces": fmt.Sprintf("d6:lengthi5000e4:name9:some name12:piece lengthi16384e6:pieces%d:%se",
			size, strings.Repeat("p", size)),
		"smallest files": "d5:filesl" + strings.Repeat("d6:lengthi9e4:pathl0:ee", size/23) + "e" + v1,
		"short names":    "d5:filesl" + numbered("d6:lengthi123456e4:pathl10:%06d.jpgee", size) + "e" + v1,
		"long names": "d5:filesl" +
			numbered("d6:lengthi1234567e4:pathl12:some folder.35:some long name of a file %06d.jpgee", size) + "e" + v1,
		"parts":       "d5:filesld6:lengthi5000e4:pathl" + strings.Repeat("1:a", size/3) + "eee" + v1,
		"empty parts": "d5:filesld6:lengthi5000e4:pathl" + strings.Repeat("0:", size/2) + "eee" + v1,
		"nothing we read": "d1:al" + strings.Repeat("0:lede", size/6) + "e5:filesl" +
			"d6:lengthi5000e4:pathl1:aeed6:lengthi5000e4:pathl1:beee" + v1,
		"v2 smallest": "d9:file treed" + numbered("6:%06dd0:d6:lengthi9eee", size) + "e" + v2,
		"v2":          "d9:file treed" + numbered("10:%06d.jpgd0:d6:lengthi123456e"+root+"ee", size) + "e" + v2,
		"v2, long dir": "d9:file treed200:" + strings.Repeat("x", 200) + "d" +
			numbered("10:%06d.jpgd0:d6:lengthi123456eee", size) + "ee" + v2,
		"v2, small dirs": "d9:file treed" +
			numbered("7:dir%04dd1:ad0:d6:lengthi123456eee1:bd0:d6:lengthi1234eeee", size/2) + "e" + v2,
		"v2, nested dirs": "d9:file treed" +
			numbered("6:%06dd1:ad1:bd1:cd1:dd0:d6:lengthi123456e"+root+"eeeeee", size/2) + "e" + v2,
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()

			cmd := exec.CommandContext(ctx, self, "-test.run=^TestCostIsAboveTheMemory$", "--", child)
			cmd.Env = []string{"GOMAXPROCS=1", "GODEBUG=gcstoptheworld=2"}
			cmd.Stdin = strings.NewReader(raw)
			out, err := cmd.CombinedOutput()
			require.NoError(t, err, "%s", out)

			report, _, _ := strings.Cut(string(out), "\n")
			require.Contains(t, report, fmt.Sprintf("info %d, cost ", len(raw)))
			t.Log(report)
		})
	}
}

// costAndPeak returns the reservation and the largest sampled live heap
// increase through preparing the file rows. The caller already owns info.
func costAndPeak(t *testing.T, info []byte) (cost, peak int) {
	t.Helper()

	// What is compressed leaves buffers behind that are used again.
	for range runtime.GOMAXPROCS(0) {
		_, err := blobmigration.SerializeFiles([]model.TorrentFile{{Path: string(info)}})
		require.NoError(t, err)
	}

	h := infohashv2.HashBytes(info)
	hash := protocol.ID(*h.ToShort())
	checker := banning.New(banning.Params{}).Checker
	// Read what was marked, excluding allocations after the collection.
	live := []metrics.Sample{{Name: "/gc/heap/live:bytes"}}
	inUse := func() int {
		runtime.GC()
		metrics.Read(live)

		return int(live[0].Value.Uint64())
	}

	// Warm the reader and drop temporary pool entries before the baseline.
	inUse()
	before, stop, done := inUse(), make(chan struct{}), make(chan struct{})

	go func() {
		defer close(done)

		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Millisecond):
				peak = max(peak, inUse()-before)
			}
		}
	}()

	parsed, err := metainfo.ParseMetaInfoWithin(hash, info, func(size int) error {
		cost = size
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, checker.Check(parsed.Info))

	torrent, err := createTorrentModel(hash, parsed, true, 500_000)
	require.NoError(t, err)

	rows := make([]*model.TorrentFile, 0, len(torrent.Files))

	for i := range torrent.Files {
		rows = append(rows, &torrent.Files[i])
	}

	torrent.Files = nil

	close(stop)
	<-done

	peak = max(peak, inUse()-before)
	// TotalLength flattens the tree once more after serializing the files.
	// Retain the same expanded view while the model and rows are still live.
	expanded := parsed.Info.UpvertedFiles()
	peak = max(peak, inUse()-before)

	runtime.KeepAlive(expanded)
	runtime.KeepAlive(parsed)
	runtime.KeepAlive(torrent)
	runtime.KeepAlive(rows)
	runtime.KeepAlive(info)

	return cost, peak
}

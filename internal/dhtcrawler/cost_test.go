//go:build !race

package dhtcrawler

import (
	"fmt"
	"runtime"
	"runtime/debug"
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

// The cost that an info is accepted for is more than the memory that it takes until it can be saved. This
// one runs alone, since it measures memory.
//
//nolint:paralleltest
func TestCostIsAboveTheMemory(t *testing.T) {
	const size = 4_000_000

	defer debug.SetGCPercent(debug.SetGCPercent(10))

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
			// What is no longer in use counts until the collector has seen that. This can only make the peak
			// higher, so one run that stays below is enough.
			for try := 1; ; try++ {
				cost, peak := costAndPeak(t, []byte(raw))
				t.Logf("info %d, cost %d, at the peak %d, left %d", len(raw), cost, peak, cost-peak)

				if limit := cost + 2*1024*1024; peak < limit || try == 10 {
					assert.Less(t, peak, limit)
					return
				}
			}
		})
	}
}

// costAndPeak returns what an info is accepted for, and the most memory that it takes until it is saved.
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
	inUse := func() int {
		var now runtime.MemStats

		runtime.GC()
		runtime.ReadMemStats(&now)

		return int(now.HeapAlloc)
	}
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

	runtime.KeepAlive(parsed)
	runtime.KeepAlive(torrent)
	runtime.KeepAlive(rows)
	runtime.KeepAlive(info)

	return cost, peak
}

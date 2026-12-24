package metainfo_test

import (
	"bytes"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"
	"testing"

	"github.com/anacrolix/torrent/bencode"
	ami "github.com/anacrolix/torrent/metainfo"
	infohashv2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// loadInfoBytes reads a .torrent fixture and returns the raw info dictionary
// bytes (exactly what ut_metadata / the DHT fetch would yield).
func loadInfoBytes(t *testing.T, path string) []byte {
	t.Helper()

	b, err := os.ReadFile(path)
	require.NoError(t, err)

	mi, err := ami.Load(bytes.NewReader(b))
	require.NoError(t, err)

	return []byte(mi.InfoBytes)
}

// syntheticV1InfoBytes builds a minimal v1-only single-file info dict.
func syntheticV1InfoBytes(t *testing.T) []byte {
	t.Helper()

	info := ami.Info{
		Name:        "synthetic-single.bin",
		PieceLength: 32768,
		Length:      4096,
		Pieces:      make([]byte, 20),
	}

	b, err := bencode.Marshal(info)
	require.NoError(t, err)

	return b
}

func v1Hash(b []byte) protocol.ID {
	return protocol.ID(ami.HashBytes(b))
}

func v2Full(b []byte) protocol.InfoHashV2 {
	return protocol.InfoHashV2(infohashv2.HashBytes(b))
}

func v2Short(b []byte) protocol.ID {
	v2 := infohashv2.HashBytes(b)
	return protocol.ID(*v2.ToShort())
}

func TestParseMetaInfoBytes(t *testing.T) {
	t.Parallel()

	v1OnlyBytes := syntheticV1InfoBytes(t)
	hybridBytes := loadInfoBytes(t, "testdata/bittorrent-v2-hybrid-test.torrent")
	pureV2Bytes := loadInfoBytes(t, "testdata/bittorrent-v2-test.torrent")

	tests := []struct {
		name            string
		infoBytes       []byte
		discoveryHash   protocol.ID
		wantMetaVersion uint8
		wantV1          bool
		wantV2          bool
	}{
		{
			name:            "v1-only (synthetic)",
			infoBytes:       v1OnlyBytes,
			discoveryHash:   v1Hash(v1OnlyBytes),
			wantMetaVersion: 1,
			wantV1:          true,
			wantV2:          false,
		},
		{
			name:            "hybrid (discovered via v1)",
			infoBytes:       hybridBytes,
			discoveryHash:   v1Hash(hybridBytes),
			wantMetaVersion: 2,
			wantV1:          true,
			wantV2:          true,
		},
		{
			name:            "pure-v2 (discovered via truncated SHA-256)",
			infoBytes:       pureV2Bytes,
			discoveryHash:   v2Short(pureV2Bytes),
			wantMetaVersion: 2,
			wantV1:          false,
			wantV2:          true,
		},
		{
			// A hybrid can be announced on the DHT under its truncated-v2 hash;
			// it must still verify and record BOTH identities.
			name:            "hybrid (discovered via truncated SHA-256)",
			infoBytes:       hybridBytes,
			discoveryHash:   v2Short(hybridBytes),
			wantMetaVersion: 2,
			wantV1:          true,
			wantV2:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parsed, err := metainfo.ParseMetaInfoBytes(tt.discoveryHash, tt.infoBytes)
			require.NoError(t, err)

			assert.Equal(t, tt.wantMetaVersion, parsed.MetaVersion)

			if tt.wantV1 {
				require.NotNil(t, parsed.InfoHashV1)
				assert.Equal(t, v1Hash(tt.infoBytes), *parsed.InfoHashV1)
			} else {
				assert.Nil(t, parsed.InfoHashV1)
			}

			if tt.wantV2 {
				require.NotNil(t, parsed.InfoHashV2)
				assert.Equal(t, v2Full(tt.infoBytes), *parsed.InfoHashV2)
			} else {
				assert.Nil(t, parsed.InfoHashV2)
			}
		})
	}
}

// TestParseMetaInfoBytesTampered flips a byte of each fixture and confirms the
// anti-poisoning hash check rejects it for v1-only, hybrid and pure-v2 alike.
func TestParseMetaInfoBytesTampered(t *testing.T) {
	t.Parallel()

	v1OnlyBytes := syntheticV1InfoBytes(t)
	hybridBytes := loadInfoBytes(t, "testdata/bittorrent-v2-hybrid-test.torrent")
	pureV2Bytes := loadInfoBytes(t, "testdata/bittorrent-v2-test.torrent")

	tests := []struct {
		name          string
		infoBytes     []byte
		discoveryHash protocol.ID
	}{
		{name: "v1-only", infoBytes: v1OnlyBytes, discoveryHash: v1Hash(v1OnlyBytes)},
		{name: "hybrid", infoBytes: hybridBytes, discoveryHash: v1Hash(hybridBytes)},
		{name: "pure-v2", infoBytes: pureV2Bytes, discoveryHash: v2Short(pureV2Bytes)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tampered := append([]byte(nil), tt.infoBytes...)
			tampered[len(tampered)-1] ^= 0xFF

			_, err := metainfo.ParseMetaInfoBytes(tt.discoveryHash, tampered)
			require.Error(t, err)
			assert.Contains(t, err.Error(), "wrong hash")
		})
	}
}

// TestParseMetaInfoBytesWrongRequestedHash confirms valid bytes are rejected
// when the requested hash matches neither the v1 nor the truncated-v2 hash.
func TestParseMetaInfoBytesWrongRequestedHash(t *testing.T) {
	t.Parallel()

	pureV2Bytes := loadInfoBytes(t, "testdata/bittorrent-v2-test.torrent")

	var wrong protocol.ID // zero value matches nothing

	_, err := metainfo.ParseMetaInfoBytes(wrong, pureV2Bytes)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "wrong hash")
}

const (
	v2Head = "d9:file tree"
	v2Tail = "12:meta versioni2e4:name9:some name12:piece lengthi16384ee"
)

// deepFileTree is an info with one file in that many directories inside each other.
func deepFileTree(depth int) []byte {
	return []byte(v2Head + strings.Repeat("d1:a", depth) + "d0:d6:lengthi5000eee" +
		strings.Repeat("e", depth) + v2Tail)
}

func TestParseMetaInfoBytesV2(t *testing.T) {
	t.Parallel()

	root := "11:pieces root32:" + strings.Repeat("r", 32)

	for name, info := range map[string][]byte{
		"a file":              []byte(v2Head + "d1:ad0:d6:lengthi5000e" + root + "eee" + v2Tail),
		"an empty file":       []byte(v2Head + "d1:ad0:d6:lengthi0eeee" + v2Tail),
		"in many directories": deepFileTree(40),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			parsed, err := metainfo.ParseMetaInfoBytes(v2Short(info), info)
			require.NoError(t, err)
			assert.Len(t, parsed.Info.UpvertedFiles(), 1)
		})
	}
}

// The crawler asks for the files and their total length of every info that is accepted.
func TestParseMetaInfoBytesRefuses(t *testing.T) {
	t.Parallel()

	for name, info := range map[string][]byte{
		"no piece length": []byte(v2Head + "d1:ad0:d6:lengthi5000eeee" +
			"12:meta versioni2e4:name9:some namee"),
		"a negative piece length": []byte(v2Head + "d1:ad0:d6:lengthi5000eeee" +
			"12:meta versioni2e4:name9:some name12:piece lengthi-1ee"),
		"no piece length and no files": []byte("d12:meta versioni2e4:name9:some namee"),
		"a short pieces root": []byte(v2Head + "d1:ad0:d6:lengthi5000e" +
			"11:pieces root3:abceee" + v2Tail),
		"a long pieces root": []byte(v2Head + "d1:ad0:d6:lengthi5000e" +
			"11:pieces root33:" + strings.Repeat("r", 33) + "eee" + v2Tail),
		"a short pieces root among others": []byte(v2Head + "d1:ad0:d6:lengthi1e11:pieces root3:abcee" +
			"1:bd0:d6:lengthi1eeee" + v2Tail),
		"a deep file tree": deepFileTree(10_000),
		"a large file tree that is copied often": []byte(v2Head + strings.Repeat("d1:a", 60) +
			"d0:d6:lengthi5000e1:x8000000:" + strings.Repeat("x", 8_000_000) + "ee" +
			strings.Repeat("e", 60) + v2Tail),
		"a v1 file of negative size": []byte("d5:filesld6:lengthi5000e4:pathl1:aeed6:lengthi-1e4:pathl1:beee" +
			"4:name9:some name12:piece lengthi16384e6:pieces0:e"),
		"a v1 info of negative size": []byte("d6:lengthi-1e4:name9:some name12:piece lengthi16384e6:pieces0:e"),
		"v1 files that are too large together": []byte("d5:filesl" +
			strings.Repeat("d6:lengthi4611686018427387904e4:pathl1:aee", 4) +
			"e4:name9:some name12:piece lengthi16384e6:pieces0:e"),
		"a v2 file of negative size": []byte(v2Head + "d1:ad0:d6:lengthi-1eeee" + v2Tail),
		"v2 files that are too large together": []byte(v2Head + "d" +
			"1:ad0:d6:lengthi9223372036854775807eee1:bd0:d6:lengthi1eeee" + v2Tail),
		"a long integer": []byte("d1:zi" + strings.Repeat("1", 100_000) + "e" +
			"6:lengthi5000e4:name9:some name12:piece lengthi16384e6:pieces0:e"),
		"deep lists": []byte("d1:z" + strings.Repeat("l", 10*1024*1024)),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			parsed, err := metainfo.ParseMetaInfoBytes(v2Short(info), info)
			if err == nil {
				parsed.Info.TotalLength()
			}

			require.Error(t, err)

			var panicked interface{ Panicked() any }

			assert.NotErrorAs(t, err, &panicked, "only the recover has stopped this: %s", err)
		})
	}
}

// sharedDirs is the info of files that are all in the same directory, inside of others.
func sharedDirs(dirs []string, files int) []byte {
	var b bytes.Buffer

	_, _ = b.WriteString(v2Head + "d")

	for _, dir := range dirs {
		_, _ = fmt.Fprintf(&b, "%d:%sd", len(dir), dir)
	}

	for i := range files {
		_, _ = fmt.Fprintf(&b, "10:%06d.jpgd0:d6:lengthi123456eee", i)
	}

	_, _ = b.WriteString(strings.Repeat("e", len(dirs)+1) + v2Tail)

	return b.Bytes()
}

// pathSizes returns how much text the paths have once each file has its own.
func pathSizes(info metainfo.Info) (size int) {
	for _, file := range info.UpvertedFiles() {
		for _, part := range file.BestPath() {
			size += len(part) + len("/")
		}
	}

	return size
}

func TestParseMetaInfoBytesSharedDirs(t *testing.T) {
	t.Parallel()

	const files = 10_000

	// One character more in the name of the directory is 10,000 more in the paths.
	info := func(dir int) []byte {
		return sharedDirs([]string{strings.Repeat("x", dir)}, files)
	}
	refused := sort.Search(5_000, func(dir int) bool {
		return files*(dir+1+16+len("000000.jpg")+1+16) > 8*len(info(dir))+4*1024*1024
	})

	// The Rust port has the same number.
	require.Equal(t, 657, refused)

	parsed, err := metainfo.ParseMetaInfoBytes(v2Short(info(refused-1)), info(refused-1))
	require.NoError(t, err)
	assert.Len(t, parsed.Info.UpvertedFiles(), files)
	assert.Less(t, pathSizes(parsed.Info), 8*len(info(refused-1))+4*1024*1024)

	_, err = metainfo.ParseMetaInfoBytes(v2Short(info(refused)), info(refused))
	require.ErrorContains(t, err, "paths")
}

// The largest infos that a peer can send have 10 MiB.
func TestParseMetaInfoBytesManyFiles(t *testing.T) {
	t.Parallel()

	const files = 200_000

	info := sharedDirs([]string{
		"A collection of many small pictures from several years (complete, 2001-2024)",
		"Pictures that somebody has sorted by the place where they were taken",
		"2014 - some city with a long name, second visit",
	}, files)
	require.Less(t, len(info), 10*1024*1024)

	parsed, err := metainfo.ParseMetaInfoBytes(v2Short(info), info)
	require.NoError(t, err)
	assert.Len(t, parsed.Info.UpvertedFiles(), files)
}

// The files of a v1 info share nothing: each has its whole path, however long the name of the info is.
func TestParseMetaInfoBytesLongNameV1(t *testing.T) {
	t.Parallel()

	info := []byte("d5:filesl" + strings.Repeat("d6:lengthi123456e4:pathl8:some dir8:some.jpgee", 10_000) +
		"e4:name1000000:" + strings.Repeat("x", 1_000_000) + "12:piece lengthi16384e6:pieces0:e")

	parsed, err := metainfo.ParseMetaInfoBytes(v1Hash(info), info)
	require.NoError(t, err)
	assert.Len(t, parsed.Info.UpvertedFiles(), 10_000)
}

// This one runs alone, since it measures what is allocated.
//
//nolint:paralleltest
func TestParseMetaInfoBytesRefusesSharedDirsInLittleMemory(t *testing.T) {
	info := sharedDirs([]string{strings.Repeat("x", 5_000_000)}, 20_000)
	hash := v2Short(info)

	var before, after runtime.MemStats

	runtime.ReadMemStats(&before)

	_, err := metainfo.ParseMetaInfoBytes(hash, info)

	runtime.ReadMemStats(&after)
	require.ErrorContains(t, err, "paths")
	assert.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(150<<20))
}

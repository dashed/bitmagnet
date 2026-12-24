package metainfo

import (
	"errors"
	"fmt"
	"math"

	"github.com/anacrolix/torrent/bencode"
	mi "github.com/anacrolix/torrent/metainfo"
	infohashv2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
)

// ParsedInfo is the result of parsing and verifying a raw info dictionary: the
// decoded info plus its BitTorrent v1/v2 (BEP 52) identity.
type ParsedInfo struct {
	Info Info
	// MetaVersion is 1 for v1-only torrents and 2 for v2 / hybrid torrents.
	MetaVersion uint8
	// InfoHashV1 is the 20-byte SHA-1 info hash; set for v1-only and hybrid
	// torrents, nil for pure-v2.
	InfoHashV1 *protocol.ID
	// InfoHashV2 is the full 32-byte SHA-256 info hash; set for hybrid and
	// pure-v2 torrents, nil for v1-only.
	InfoHashV2 *protocol.InfoHashV2
}

// ParseMetaInfoBytes decodes and verifies a raw info dictionary received for the
// given (20-byte) info hash.
//
// The bytes are accepted only if they hash to the requested info hash under
// either the v1 (SHA-1) or the truncated v2 (SHA-256) scheme — preserving the
// anti-poisoning property while no longer silently dropping BitTorrent v2 /
// hybrid (BEP 52) torrents, which previously failed the SHA-1-only check.
func ParseMetaInfoBytes(infoHash protocol.ID, metaInfoBytes []byte) (ParsedInfo, error) {
	// Hash the raw received bytes (never a re-marshal) under both schemes and
	// require a match against the requested hash BEFORE trusting the contents.
	v1 := protocol.ID(mi.HashBytes(metaInfoBytes))
	v2 := infohashv2.HashBytes(metaInfoBytes)
	v2Short := protocol.ID(*v2.ToShort())

	matchedV1 := v1 == infoHash
	matchedV2 := v2Short == infoHash

	if !matchedV1 && !matchedV2 {
		return ParsedInfo{}, errors.New("info bytes have wrong hash")
	}

	if checkErr := untrusted.Check(metaInfoBytes); checkErr != nil {
		return ParsedInfo{}, fmt.Errorf("error checking info bytes: %w", checkErr)
	}

	var info Info
	if unmarshalErr := bencode.Unmarshal(metaInfoBytes, &info); unmarshalErr != nil {
		return ParsedInfo{}, fmt.Errorf("error unmarshaling info bytes: %w", unmarshalErr)
	}

	if lengthErr := checkLengths(&info); lengthErr != nil {
		return ParsedInfo{}, lengthErr
	}

	parsed := ParsedInfo{
		Info:        info,
		MetaVersion: 1,
	}

	if info.HasV1() {
		hashV1 := v1
		parsed.InfoHashV1 = &hashV1
	}

	if info.HasV2() {
		if v2Err := checkV2(&info, len(metaInfoBytes)); v2Err != nil {
			return ParsedInfo{}, v2Err
		}

		hashV2 := protocol.InfoHashV2(v2)
		parsed.InfoHashV2 = &hashV2
		parsed.MetaVersion = 2
	}

	return parsed, nil
}

// checkLengths finds sizes that can't be saved: negative ones, and those that are more than 64 bits
// together.
func checkLengths(info *Info) error {
	ok, v1, v2 := info.Length >= 0, int64(0), int64(0)
	add := func(total *int64, length int64) {
		if length < 0 || length > math.MaxInt64-*total {
			ok = false
			return
		}

		*total += length
	}

	for _, file := range info.Files {
		add(&v1, file.Length)
	}

	info.FileTree.Walk(nil, func(_ []string, entry *mi.FileTree) {
		add(&v2, entry.File.Length)
	})

	if !ok {
		return errors.New("info has a file of a negative size, or too large a size in all")
	}

	return nil
}

const (
	// maxPathsPerByte and freePaths limit the text of all paths of a file tree by the size of its info.
	// The files of a directory share its name there, and each of them gets a copy later. An entry has
	// over 30 bytes besides its name, and 44 more if the file is not empty, so the paths of a real tree
	// are about as long as its info.
	maxPathsPerByte = 8
	freePaths       = 4 * 1024 * 1024
	// pathPartSize is what each part of a path takes besides its text: a separator, and the header of
	// a string.
	pathPartSize = 1 + 16
)

// checkV2 finds the values for which the methods of Info that list the files panic, or need far more
// room than the info has.
func checkV2(info *Info, infoSize int) (err error) {
	if info.PieceLength < 1 {
		return errors.New("info has no piece length")
	}

	paths, maxPaths := 0, freePaths+maxPathsPerByte*infoSize

	info.FileTree.Walk(nil, func(path []string, entry *mi.FileTree) {
		if size := len(entry.File.PiecesRoot); size != 0 && size != 32 {
			err = errors.New("info has a pieces root of the wrong size")
		}

		if entry.IsDir() {
			return
		}

		for _, part := range path {
			// It never gets further above the limit than one part, so it can't overflow.
			if paths <= maxPaths {
				paths += len(part) + pathPartSize
			}
		}
	})

	if paths > maxPaths {
		return errors.New("the paths of the files are much longer than the info")
	}

	return err
}

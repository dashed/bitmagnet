package metainfo

import (
	"errors"
	"fmt"
	"math"

	mi "github.com/anacrolix/torrent/metainfo"
	infohashv2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
)

// ErrRefused is for an info that has the hash that was asked for, and that we don't take. Whoever has the torrent has
// the same info.
var ErrRefused = errors.New("the info of this torrent is refused")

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
	return ParseMetaInfoWithin(infoHash, metaInfoBytes, func(int) error { return nil })
}

// ParseMetaInfoWithin is ParseMetaInfoBytes for bytes that count against a budget. Before anything is
// decoded, it calls reserve with about how much memory the info will take until it is saved.
//
// Any error about an info with the right hash is an ErrRefused, unless there is no room for it at the moment.
func ParseMetaInfoWithin(
	infoHash protocol.ID,
	metaInfoBytes []byte,
	reserve func(size int) error,
) (ParsedInfo, error) {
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

	parsed, err := parseVerified(metaInfoBytes, v1, protocol.InfoHashV2(v2), reserve)
	if err != nil && !errors.Is(err, untrusted.ErrNoRoom) {
		err = fmt.Errorf("%w: %w", ErrRefused, err)
	}

	return parsed, err
}

func parseVerified(
	metaInfoBytes []byte,
	v1 protocol.ID,
	v2 protocol.InfoHashV2,
	reserve func(size int) error,
) (ParsedInfo, error) {
	checked, rest, checkErr := untrusted.Check(metaInfoBytes)
	if checkErr != nil {
		return ParsedInfo{}, fmt.Errorf("error checking info bytes: %w", checkErr)
	}

	if len(rest) > 0 {
		return ParsedInfo{}, untrusted.ErrTrailing
	}

	cost, costErr := infoCost(checked)
	if costErr != nil {
		return ParsedInfo{}, costErr
	}

	if reserveErr := reserve(cost); reserveErr != nil {
		return ParsedInfo{}, reserveErr
	}

	info, decodeErr := decodeInfo(checked)
	if decodeErr != nil {
		return ParsedInfo{}, fmt.Errorf("error unmarshaling info bytes: %w", decodeErr)
	}

	if lengthErr := checkLengths(&info); lengthErr != nil {
		return ParsedInfo{}, lengthErr
	}

	parsed := ParsedInfo{
		Info:        info,
		MetaVersion: 1,
	}

	if info.HasV1() {
		parsed.InfoHashV1 = &v1
	}

	if info.HasV2() {
		// The methods of Info that list the files divide by it.
		if info.PieceLength < 1 {
			return ParsedInfo{}, errors.New("info has no piece length")
		}

		parsed.InfoHashV2 = &v2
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

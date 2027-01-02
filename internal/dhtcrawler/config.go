package dhtcrawler

import (
	"fmt"
	"time"
)

// FileListWriteMode selects how the crawler writes multi-file lists for torrents
// within SaveFilesThreshold. It is intentionally separate from read-side feature
// flags (such as search_features.drop_compatible_reads).
type FileListWriteMode string

const (
	// FileListWriteModeDualWrite persists both the compressed torrents.files_data blob
	// and legacy torrent_files rows. When blob encoding fails, legacy rows, summary,
	// consistent torrents.file_extensions JSONB projection, and same-transaction
	// classification work are committed atomically.
	FileListWriteModeDualWrite FileListWriteMode = "dual_write"
	// FileListWriteModeBlobOnly persists multi-file lists solely in torrents.files_data
	// (never inserting into torrent_files). On blob encoding failure, the torrent is
	// refused atomically without altering prior state or unaffected batch members.
	FileListWriteModeBlobOnly FileListWriteMode = "blob_only"
)

// ParseFileListWriteMode resolves a configured write mode, defaulting empty to
// dual_write and failing closed on unknown values.
func ParseFileListWriteMode(mode FileListWriteMode) (FileListWriteMode, error) {
	switch mode {
	case "", FileListWriteModeDualWrite:
		return FileListWriteModeDualWrite, nil
	case FileListWriteModeBlobOnly:
		return FileListWriteModeBlobOnly, nil
	default:
		return "", fmt.Errorf("invalid dht_crawler.file_list_write_mode %q: want %q or %q",
			mode, FileListWriteModeDualWrite, FileListWriteModeBlobOnly)
	}
}

type Config struct {
	// ScalingFactor is a rough proxy for resource usage of the crawler; concurrency and buffer size of the various
	// pipeline channels are multiplied by this value. Diminishing returns may result from exceeding the
	// default value of 10. Since the software has not been tested on a wide variety of hardware and network
	// conditions; your mileage may vary here...
	ScalingFactor                uint
	BootstrapNodes               []string
	ReseedBootstrapNodesInterval time.Duration
	// SaveFilesThreshold is the largest number of files with which a torrent keeps its list of files. One with
	// more is saved without the list.
	// Some torrents contain thousands of files which can severely impact performance and uses a lot of disk space.
	SaveFilesThreshold uint
	// SavePieces when true, torrent pieces will be persisted to the database.
	// The pieces take up quite a lot of space, and aren't currently very useful,
	// but they may be used by future features.
	SavePieces bool
	// FileListWriteMode controls whether multi-file lists are dual-written (blob + torrent_files)
	// or written as blobs only (never touching torrent_files). Separate from read-side flags.
	FileListWriteMode FileListWriteMode
	// RescrapeThreshold is the amount of time that must pass before a torrent is rescraped
	// to count seeders and leechers.
	RescrapeThreshold time.Duration
}

func NewDefaultConfig() Config {
	return Config{
		ScalingFactor:                10,
		BootstrapNodes:               defaultBootstrapNodes,
		ReseedBootstrapNodesInterval: time.Minute,
		SaveFilesThreshold:           100,
		SavePieces:                   false,
		FileListWriteMode:            FileListWriteModeDualWrite,
		RescrapeThreshold:            time.Hour * 24 * 30,
	}
}

// https://github.com/anacrolix/dht/blob/92b36a3fa7a37a15e08684337b47d8d0fb322ab6/dht.go#L106
var defaultBootstrapNodes = []string{
	"router.utorrent.com:6881",
	"router.bittorrent.com:6881",
	"dht.transmissionbt.com:6881",
	"dht.aelitis.com:6881",     // Vuze
	"router.silotis.us:6881",   // IPv6
	"dht.libtorrent.org:25401", // @arvidn's
}

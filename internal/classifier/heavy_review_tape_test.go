package classifier

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/tape"
)

var heavyReviewTapeDir = flag.String(
	"heavy-review-tape-dir",
	"",
	"write a tape of synthetic many-file torrents to this (new) directory",
)

// heavyFile is one generated file: its path and size.
type heavyFile struct {
	path string
	size uint
}

func heavyTorrent(id int, name string, files []heavyFile) model.Torrent {
	infoHash := protocol.MustParseID(fmt.Sprintf("%040x", 0xbeef0000+id))
	torrent := model.Torrent{
		InfoHash:    infoHash,
		Name:        name,
		FilesStatus: model.FilesStatusMulti,
		FilesCount:  model.NewNullUint(uint(len(files))),
	}
	for index, file := range files {
		torrent.Size += file.size
		torrent.Files = append(torrent.Files, model.TorrentFile{
			InfoHash:  infoHash,
			Index:     uint(index),
			Path:      file.path,
			Extension: model.FileExtensionFromPath(file.path),
			Size:      file.size,
		})
	}
	return torrent
}

// heavyMix generates count files cycling through extensions with the given
// weights; sizes are drawn from [lo, hi).
func heavyMix(rng *rand.Rand, dir string, count int, exts []string, lo, hi uint) []heavyFile {
	files := make([]heavyFile, 0, count)
	for i := range count {
		ext := exts[rng.Intn(len(exts))]
		path := fmt.Sprintf("%s/Disc %02d/Track %05d - Part %d", dir, 1+i/500, i, rng.Intn(9))
		if ext != "" {
			path += "." + ext
		}
		files = append(files, heavyFile{path: path, size: lo + uint(rng.Int63n(int64(hi-lo)))})
	}
	return files
}

// TestHeavyReviewTape records synthetic torrents with thousands of files, so
// the classifier tape-parity gate compares Go and Rust on the many-file
// comprehensions (classifier.core.yml's map/filter over torrent.files).
// Flags are off, so no local search or TMDB observation is needed.
func TestHeavyReviewTape(t *testing.T) {
	if *heavyReviewTapeDir == "" {
		t.Skip("set -heavy-review-tape-dir")
	}
	source, err := yamlSourceProvider{rawSourceProvider: coreSourceProvider{}}.source()
	if err != nil {
		t.Fatalf("load core classifier source: %v", err)
	}
	digest, err := EffectiveConfigDigest(source, "default")
	if err != nil {
		t.Fatalf("effective config digest: %v", err)
	}
	recorder := tape.NewRecorder(digest, 0, tape.Provenance{
		Command:  "go test ./internal/classifier -run TestHeavyReviewTape -heavy-review-tape-dir=DIR",
		Host:     "fixture",
		Database: "none (fixtures, not a database)",
		Notes:    "heavy-review-20261104: synthetic many-file torrents, flags off.",
	})
	runner := newTapeRunner(t, localSearchDeps(&stubContentSearch{}, stubRequester{}), recorder)

	rng := rand.New(rand.NewSource(20261104))
	deleteXXX := Flags{
		"local_search_enabled": false,
		"apis_enabled":         false,
		"tmdb_enabled":         false,
		"delete_xxx":           true,
		"delete_content_types": []any{},
	}

	type fixture struct {
		name  string
		flags Flags
		files []heavyFile
	}
	var fixtures []fixture
	add := func(name string, flags Flags, files []heavyFile) {
		fixtures = append(fixtures, fixture{name, flags, files})
	}

	// Audiobook by extension: thousands of mp3s and one m4b near the end.
	ab := heavyMix(rng, "Author - Great Book", 6000, []string{"mp3"}, 1_000_000, 9_000_000)
	ab[5990].path = "Author - Great Book/Bonus/Chapter.m4b"
	add("Author.Great.Book.Unabridged", testFlagsOff, ab)
	// Audiobook by the filter alone: no audiobook keyword in the name.
	ab2 := heavyMix(rng, "Great Story", 6000, []string{"mp3"}, 1_000_000, 9_000_000)
	ab2[5990].path = "Great Story/Bonus/Chapter.m4b"
	add("Great.Story.Collection", testFlagsOff, ab2)
	// Music by size: flac dominates.
	add("Lossless.Collection", testFlagsOff,
		heavyMix(rng, "Lossless", 12000, []string{"flac", "flac", "flac", "flac", "jpg", "cue"}, 20_000_000, 60_000_000))
	// Audio but not audiobook, so music (and audiobook's filter over files).
	add("Various.Artists.Collection.FLAC", testFlagsOff,
		heavyMix(rng, "Various Artists", 12000, []string{"flac", "flac", "flac", "jpg", "cue", "log"}, 20_000_000, 60_000_000))
	add("Comics.Megapack", testFlagsOff,
		heavyMix(rng, "Comics", 9000, []string{"cbz", "cbr", "cbz", "jpg", "txt"}, 5_000_000, 50_000_000))
	add("Ebook.Library", testFlagsOff,
		heavyMix(rng, "Library", 15000, []string{"epub", "pdf", "mobi", "jpg", "opf", ""}, 100_000, 9_000_000))
	add("Software.Archive", testFlagsOff,
		heavyMix(rng, "Software", 8000, []string{"exe", "dll", "dll", "msi", "iso", "txt"}, 10_000, 90_000_000))
	add("Software.Archive.Deleted", deleteXXX,
		heavyMix(rng, "Software", 8000, []string{"exe", "dll", "dll", "msi", "iso", "txt"}, 10_000, 90_000_000))
	// Nothing matches: sums of mixed signs over many files.
	add("Misc.Dump", testFlagsOff,
		heavyMix(rng, "Misc", 20000, []string{"dat", "bin", "xml", "html", "", "nfo"}, 1_000, 2_000_000))

	// Exactly balanced audio against non-audio: the sum is 0, so not > 0.
	balanced := make([]heavyFile, 0, 4000)
	for i := range 2000 {
		balanced = append(balanced,
			heavyFile{fmt.Sprintf("Balanced/a%04d.flac", i), 30_000_000},
			heavyFile{fmt.Sprintf("Balanced/b%04d.dat", i), 30_000_000})
	}
	add("Balanced.Audio.Zero.Sum", testFlagsOff, balanced)
	// One byte the other way.
	balanced2 := append([]heavyFile{}, balanced...)
	balanced2[0].size++
	add("Balanced.Audio.Plus.One", testFlagsOff, balanced2)

	// A banned keyword in the basePath of a late file: deleted.
	banned := heavyMix(rng, "Archive", 10000, []string{"jpg", "txt", "dat"}, 1_000, 100_000)
	banned[9998].path = "Archive/zz/Synthetic pthc marker.txt"
	add("Holiday.Photos.Archive", testFlagsOff, banned)
	// An xxx keyword in a late file's basePath over a video/image-majority torrent.
	xxx := heavyMix(rng, "Clips", 7000, []string{"mp4", "jpg", "jpg", "txt"}, 1_000_000, 50_000_000)
	xxx[6999].path = "Clips/zz/ass sample.mp4"
	add("Clips.Collection", testFlagsOff, xxx)
	add("Clips.Collection.Deleted", deleteXXX, xxx)

	// A TV season with many subtitles and images, a non-ASCII tree.
	tv := make([]heavyFile, 0, 30000)
	for i := range 30000 {
		season, episode := 1+i/2500, 1+(i/25)%99
		switch i % 25 {
		case 0:
			tv = append(tv, heavyFile{fmt.Sprintf("Show/Season %02d/Show.S%02dE%02d.1080p.WEB-DL.x264.mkv", season, season, episode), 900_000_000})
		case 1, 2, 3:
			tv = append(tv, heavyFile{fmt.Sprintf("Show/Season %02d/Subs/S%02dE%02d/%d_Français.srt", season, season, episode, i), 40_000})
		default:
			tv = append(tv, heavyFile{
				fmt.Sprintf("Show/日本の自然/Ελληνικά/IMG_%06d.jpg", i), //nolint:gosmopolitan // intentional non-ASCII test path
				2_000_000,
			})
		}
	}
	add("Show.S01-S12.1080p.WEB-DL.x264-GROUP", testFlagsOff, tv)

	for index, fixture := range fixtures {
		torrent := heavyTorrent(index, fixture.name, fixture.files)
		ctx := tape.WithSubject(context.Background(), torrent.InfoHash.String())
		start := time.Now()
		result, runErr := runner.Run(ctx, "default", fixture.flags, torrent)
		t.Logf("%s files=%d content_type=%v err=%v in %s",
			fixture.name, len(fixture.files), result.ContentType.ContentType.String(), runErr, time.Since(start))
	}

	if err := recorder.Write(*heavyReviewTapeDir, time.Date(2026, time.November, 4, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("write tape: %v", err)
	}
}

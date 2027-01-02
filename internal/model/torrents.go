package model

import (
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	infohashv2 "github.com/anacrolix/torrent/types/infohash-v2"
	"github.com/bitmagnet-io/bitmagnet/internal/lexer"
	"github.com/facette/natsort"
	"gorm.io/gorm"
)

// FilesDataDeserializer is set by the blobmigration package to break the import cycle.
var FilesDataDeserializer func([]byte) ([]TorrentFile, error)

func (t *Torrent) AfterFind(_ *gorm.DB) error {
	if len(t.FilesData) > 0 && FilesDataDeserializer != nil {
		if files, err := FilesDataDeserializer(t.FilesData); err == nil {
			for i := range files {
				files[i].Extension = files[i].EffectiveExtension()
			}

			t.Files = files
		}
	}

	if t.Files != nil {
		sort.Slice(t.Files, func(i, j int) bool {
			return t.Files[i].Path < t.Files[j].Path
		})
	}

	if t.Tags != nil {
		sort.Slice(t.Tags, func(i, j int) bool {
			return natsort.Compare(t.Tags[i].Name, t.Tags[j].Name)
		})
	}

	return nil
}

// Seeders returns the highest number of seeders from all sources
// todo: Add up bloom filters
func (t Torrent) Seeders() NullUint {
	seeders := NullUint{}

	for _, source := range t.Sources {
		if source.Seeders.Valid {
			seeders.Valid = true
			if source.Seeders.Uint > seeders.Uint {
				seeders.Uint = source.Seeders.Uint
			}
		}
	}

	return seeders
}

// Leechers returns the highest number of leechers from all sources
func (t Torrent) Leechers() NullUint {
	leechers := NullUint{}

	for _, source := range t.Sources {
		if source.Leechers.Valid {
			leechers.Valid = true
			if source.Leechers.Uint > leechers.Uint {
				leechers.Uint = source.Leechers.Uint
			}
		}
	}

	return leechers
}

var cutoff = time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)

func (t Torrent) PublishedAt() time.Time {
	publishedAt := t.CreatedAt

	for _, source := range t.Sources {
		dt := source.CreatedAt
		if source.PublishedAt.Valid && source.PublishedAt.Time.After(cutoff) {
			dt = source.PublishedAt.Time
		}

		if dt.Before(publishedAt) {
			publishedAt = dt
		}
	}

	return publishedAt
}

// MagnetURI builds the magnet link for the torrent. It emits a v1 urn:btih
// exact-topic for v1 and hybrid torrents and a v2 urn:btmh (multihash) exact-topic
// for v2 and hybrid torrents (BEP 52 / BEP 9). A pure-v2 torrent therefore yields a
// valid btmh magnet rather than a bogus btih built from its truncated SHA-256
// primary key.
func (t Torrent) MagnetURI() string {
	xts := make([]string, 0, 2)

	switch {
	case t.InfoHashV1 != nil:
		// v1-only or hybrid: the v1 SHA-1 is the btih topic.
		xts = append(xts, "xt=urn:btih:"+t.InfoHashV1.String())
	case t.InfoHashV2 == nil:
		// Legacy / non-v2-aware rows (e.g. the importer path): the 20-byte primary
		// key is the v1 SHA-1.
		xts = append(xts, "xt=urn:btih:"+t.InfoHash.String())
	}

	if t.InfoHashV2 != nil {
		// v2 or hybrid: the full SHA-256 as a multihash topic.
		xts = append(xts, "xt=urn:btmh:"+infohashv2.ToMultihash(infohashv2.T(*t.InfoHashV2)).HexString())
	}

	return "magnet:?" + strings.Join(xts, "&") +
		"&dn=" + url.QueryEscape(t.Name) +
		"&xl=" + strconv.FormatUint(uint64(t.Size), 10)
}

// HasFilesInfo returns true if we know about the files in this torrent.
func (t Torrent) HasFilesInfo() bool {
	return t.FilesStatus == FilesStatusSingle || t.FilesStatus == FilesStatusMulti || len(t.Files) > 0
}

func (t Torrent) SingleFile() bool {
	return t.FilesStatus == FilesStatusSingle
}

func (t Torrent) BaseName() string {
	baseName := t.Name
	if t.Extension.Valid {
		baseName = baseName[:len(baseName)-len(t.Extension.String)-1]
	}

	return baseName
}

func (t Torrent) FileExtensions() []string {
	switch t.FilesStatus {
	case FilesStatusSingle:
		exts := make([]string, 0, 1)
		ext := FileExtensionFromPath(t.Name)

		if ext.Valid {
			exts = append(exts, ext.String)
		}

		return exts
	default:
		exts := make([]string, 0, len(t.Files))
		extMap := make(map[string]struct{})

		for _, file := range t.Files {
			ext := FileExtensionFromPath(file.Path)
			if ext.Valid {
				if _, ok := extMap[ext.String]; !ok {
					extMap[ext.String] = struct{}{}

					exts = append(exts, ext.String)
				}
			}
		}

		return exts
	}
}

func (t Torrent) FileType() NullFileType {
	if t.Extension.Valid {
		return FileTypeFromExtension(t.Extension.String)
	}

	return NullFileType{}
}

func (t Torrent) FileTypes() []FileType {
	exts := t.FileExtensions()
	typesMap := make(map[FileType]struct{})
	types := make([]FileType, 0, len(exts))

	for _, ext := range exts {
		if ft := FileTypeFromExtension(ext); ft.Valid {
			if _, ok := typesMap[ft.FileType]; !ok {
				typesMap[ft.FileType] = struct{}{}

				types = append(types, ft.FileType)
			}
		}
	}

	return types
}

func (t Torrent) HasFileType(fts ...FileType) NullBool {
	for _, thisFt := range t.FileTypes() {
		for _, ft := range fts {
			if ft == thisFt {
				return NewNullBool(true)
			}
		}
	}

	return NewNullBool(false)
}

func (t Torrent) TagNames() []string {
	tagNames := make([]string, 0, len(t.Tags))
	for _, tag := range t.Tags {
		tagNames = append(tagNames, tag.Name)
	}

	return tagNames
}

// longestEarlierSuffixes returns for each string how long the longest suffix is that it has in common
// with one of those before it.
//
// If the strings are ordered by their reversed bytes, those with the longest common suffix are next to
// each other. The strings are taken out of that order from the last to the first, so the neighbours of
// each one are the nearest of those before it.
func longestEarlierSuffixes(strs []string) []int {
	order := make([]int, len(strs))
	for i := range order {
		order[i] = i
	}

	slices.SortFunc(order, func(a, b int) int {
		x, y := strs[a], strs[b]

		l := commonSuffixLength(x, y)
		if l == len(x) || l == len(y) {
			return len(x) - len(y)
		}

		return int(x[len(x)-l-1]) - int(y[len(y)-l-1])
	})

	previous, next := make([]int, len(strs)), make([]int, len(strs))

	for at, i := range order {
		previous[i], next[i] = -1, -1

		if at > 0 {
			previous[i] = order[at-1]
		}

		if at < len(order)-1 {
			next[i] = order[at+1]
		}
	}

	lengths := make([]int, len(strs))

	for i := len(strs) - 1; i >= 0; i-- {
		before, after := previous[i], next[i]

		if before >= 0 {
			lengths[i] = commonSuffixLength(strs[i], strs[before])
			next[before] = after
		}

		if after >= 0 {
			lengths[i] = max(lengths[i], commonSuffixLength(strs[i], strs[after]))
			previous[after] = before
		}
	}

	return lengths
}

func commonSuffixLength(a, b string) (l int) {
	for l < len(a) && l < len(b) && a[len(a)-l-1] == b[len(b)-l-1] {
		l++
	}

	return l
}

// fileSearchStrings returns a list of strings extracted from file paths, for inclusion in the text search vector.
// To reduce duplication, common prefixes and suffixes are deduplicated.
func (t Torrent) fileSearchStrings() []string {
	firstPass := make([]string, 0, len(t.Files))

	var prevPath string
outer:
	for _, f := range t.Files {
		i := 0
		for {
			if i >= len(f.Path) {
				continue outer
			}
			if i >= len(prevPath) || prevPath[i] != f.Path[i] {
				break
			}
			i++
		}
		for i != 0 && lexer.IsWordChar(rune(f.Path[i])) {
			i--
		}
		firstPass = append(firstPass, f.Path[i:])
		prevPath = f.Path
	}

	searchStrings := make([]string, 0, len(firstPass))

	suffixLengths := longestEarlierSuffixes(firstPass)

	for i := range firstPass {
		longestSuffixLength := suffixLengths[i]

		for longestSuffixLength != 0 &&
			lexer.IsWordChar(rune(firstPass[i][len(firstPass[i])-longestSuffixLength])) {
			longestSuffixLength--
		}

		str := strings.TrimSpace(firstPass[i][:len(firstPass[i])-longestSuffixLength])
		if str != "" {
			searchStrings = append(searchStrings, str)
		}
	}

	return searchStrings
}

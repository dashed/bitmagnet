package importer

import (
	"bufio"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/stretchr/testify/require"
)

// liveImportEnv makes the test binary answer questions instead of testing.
const liveImportEnv = "BITMAGNET_LIVE_IMPORT_SERVE"

// TestLiveImport says what the importer makes of a line, for as many lines as it gets. The Rust
// property tests (bitmagnet-rs/crates/bitmagnet-live-parity) compare their importer with it.
//
// Each line of the input is a line of an import, in hexadecimal, since that can hold any bytes.
func TestLiveImport(t *testing.T) {
	if os.Getenv(liveImportEnv) == "" {
		t.Skipf("set %s to serve", liveImportEnv)
	}

	require.NoError(t, serveLiveImport(os.Stdin, os.Stdout))
}

// TestLiveImportAnswers keeps the oracle working in the ordinary test run.
func TestLiveImportAnswers(t *testing.T) {
	const hash = "0123456789abcdef0123456789abcdef01234567"

	for line, want := range map[string]string{
		`{`:            `null`,
		`{"name":"a"}`: `null`,
		`{"infohash":"` + hash + `","contentType":"movie","title":"b","size":2}`: `{"info_hash":"` + hash +
			`","name":"","size":2,"private":false,"source":"","published_at":null,"hint":{"content_type":"movie",` +
			`"content_source":null,"content_id":null,"title":"b","release_year":null,"episodes":null,` +
			`"video_resolution":null,"video_source":null,"video_codec":null,"video_3d":null,` +
			`"video_modifier":null,"release_group":null}}`,
	} {
		var out strings.Builder

		require.NoError(t, serveLiveImport(strings.NewReader(hex.EncodeToString([]byte(line))+"\n"), &out), line)
		require.JSONEq(t, want, out.String(), line)
	}
}

type liveImportItem struct {
	InfoHash    string          `json:"info_hash"`
	Name        string          `json:"name"`
	Size        uint            `json:"size"`
	Private     bool            `json:"private"`
	Source      string          `json:"source"`
	PublishedAt *time.Time      `json:"published_at"`
	Hint        *liveImportHint `json:"hint"`
}

type liveImportHint struct {
	ContentType     model.ContentType         `json:"content_type"`
	ContentSource   model.NullString          `json:"content_source"`
	ContentID       model.NullString          `json:"content_id"`
	Title           model.NullString          `json:"title"`
	ReleaseYear     *model.Year               `json:"release_year"`
	Episodes        model.Episodes            `json:"episodes"`
	VideoResolution model.NullVideoResolution `json:"video_resolution"`
	VideoSource     model.NullVideoSource     `json:"video_source"`
	VideoCodec      model.NullVideoCodec      `json:"video_codec"`
	Video3D         model.NullVideo3D         `json:"video_3d"`
	VideoModifier   model.NullVideoModifier   `json:"video_modifier"`
	ReleaseGroup    model.NullString          `json:"release_group"`
}

func serveLiveImport(r io.Reader, w io.Writer) error {
	lines := bufio.NewReader(r)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)

	for {
		line, err := lines.ReadString('\n')
		if errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}

		bytes, err := hex.DecodeString(strings.TrimSuffix(line, "\n"))
		if err != nil {
			return err
		}

		if err := enc.Encode(liveImportAnswer(bytes)); err != nil {
			return err
		}
	}
}

// liveImportAnswer is what the importer would save, or nil for a line that it refuses.
func liveImportAnswer(line []byte) *liveImportItem {
	var item Item
	// The server puts the text together from runes, so it never sees a byte that is not UTF-8.
	text := string([]rune(string(line)))
	//nolint:musttag
	if err := json.Unmarshal([]byte(text), &item); err != nil || item.InfoHash.IsZero() {
		return nil
	}

	t := createTorrentModel(Info{}, item)
	source := t.Sources[0]
	answer := &liveImportItem{
		InfoHash: t.InfoHash.String(),
		Name:     t.Name,
		Size:     t.Size,
		Private:  t.Private,
		Source:   source.Source,
	}

	if source.PublishedAt.Valid {
		published := source.PublishedAt.Time.UTC()
		answer.PublishedAt = &published
	}

	if !t.Hint.InfoHash.IsZero() {
		answer.Hint = &liveImportHint{
			ContentType:     t.Hint.ContentType,
			ContentSource:   t.Hint.ContentSource,
			ContentID:       t.Hint.ContentID,
			Title:           t.Hint.Title,
			Episodes:        t.Hint.Episodes,
			VideoResolution: t.Hint.VideoResolution,
			VideoSource:     t.Hint.VideoSource,
			VideoCodec:      t.Hint.VideoCodec,
			Video3D:         t.Hint.Video3D,
			VideoModifier:   t.Hint.VideoModifier,
			ReleaseGroup:    t.Hint.ReleaseGroup,
		}

		if year := t.Hint.ReleaseYear; year != 0 {
			answer.Hint.ReleaseYear = &year
		}
	}

	return answer
}

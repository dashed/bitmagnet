package classifier

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/agnivade/levenshtein"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier/classification"
	"github.com/bitmagnet-io/bitmagnet/internal/classifier/parsers"
	"github.com/bitmagnet-io/bitmagnet/internal/database/fts"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/tmdb"
	"github.com/stretchr/testify/require"
)

// liveOracleEnv makes the test binary answer questions instead of testing.
const liveOracleEnv = "BITMAGNET_LIVE_ORACLE_SERVE"

// TestLiveOracle answers parity questions with the real Go code: one JSON
// request per input line, one JSON answer per output line, until end of input.
//
// Recorded fixtures only cover inputs that somebody thought of. This lets the
// Rust property tests (bitmagnet-rs/crates/bitmagnet-live-parity) compare both
// languages on generated ones. It is a test because the classifier's compiler
// and dependencies are private to this package. TestLiveOracleAnswers covers it
// in the ordinary test run.
func TestLiveOracle(t *testing.T) {
	if os.Getenv(liveOracleEnv) == "" {
		t.Skipf("set %s to serve", liveOracleEnv)
	}

	require.NoError(t, serveLiveOracle(os.Stdin, os.Stdout))
}

// TestLiveOracleAnswers keeps the oracle working in the ordinary test run.
func TestLiveOracleAnswers(t *testing.T) {
	const flags = `{"local_search_enabled":false,"apis_enabled":false,"tmdb_enabled":false}`

	for request, want := range map[string]string{
		`{"op":"extension","text":"x.\u212a"}`:                       `"k"`,
		`{"op":"tokens","text":""}`:                                  `[]`,
		`{"op":"tsquery","text":"a\"\"|b"}`:                          `"a & b"`,
		`{"op":"normalize","text":"Am\u00e9lie!"}`:                   `"amelie!"`,
		`{"op":"distance","text":"abc","other":["abd"]}`:             `1`,
		`{"op":"best_match","text":"matrix","other":["x","matrox"]}`: `["matrox"]`,
		`{"op":"best_match","text":"matrix","other":["unrelated"]}`:  `[]`,
	} {
		var out strings.Builder

		require.NoError(t, serveLiveOracle(strings.NewReader(request), &out), request)
		require.JSONEq(t, want, out.String(), request)
	}

	for request, want := range map[string]string{
		`{"op":"video_content","text":"Movie.2020.mkv"}`: "Movie",
		`{"op":"classify","flags":` + flags + `,"torrent":{"id":"a","name":"Movie.2020.mkv",` +
			`"size":200000000,"filesStatus":"single","extension":"mkv"}}`: "Movie",
	} {
		var out strings.Builder

		require.NoError(t, serveLiveOracle(strings.NewReader(request), &out), request)
		require.Contains(t, out.String(), want, request)
	}

	require.ErrorIs(t, serveLiveOracle(strings.NewReader(`{"op":"other"}`), io.Discard), errLiveOracleOp)
}

type liveOracleRequest struct {
	Op        string           `json:"op"`
	Text      string           `json:"text"`
	Other     []string         `json:"other"`
	Hint      string           `json:"hint"`
	DateValid bool             `json:"date_valid"`
	Flags     Flags            `json:"flags"`
	Torrent   *classifierInput `json:"torrent"`
}

type liveOracleVideoContent struct {
	OK              bool     `json:"ok"`
	ContentType     *string  `json:"content_type"`
	BaseTitle       *string  `json:"base_title"`
	Year            uint16   `json:"year"`
	Episodes        string   `json:"episodes"`
	EpisodesNil     bool     `json:"episodes_nil"`
	Languages       []string `json:"languages"`
	LanguageMulti   bool     `json:"language_multi"`
	VideoResolution *string  `json:"video_resolution"`
	VideoSource     *string  `json:"video_source"`
	VideoCodec      *string  `json:"video_codec"`
	Video3D         *string  `json:"video_3d"`
	VideoModifier   *string  `json:"video_modifier"`
	ReleaseGroup    *string  `json:"release_group"`
}

var errLiveOracleOp = errors.New("unknown op")

func serveLiveOracle(r io.Reader, w io.Writer) error {
	workflow, err := liveOracleWorkflow()
	if err != nil {
		return err
	}

	dec := json.NewDecoder(bufio.NewReader(r))
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)

	for {
		var req liveOracleRequest
		if err := dec.Decode(&req); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}

		answer, err := req.answer(workflow)
		if err != nil {
			return err
		}

		if err := enc.Encode(answer); err != nil {
			return err
		}
	}
}

func (req liveOracleRequest) answer(workflow Runner) (any, error) {
	switch req.Op {
	case "classify":
		return normalizeClassifierResult(
			workflow.Run(context.Background(), "default", req.Flags, toTorrent(*req.Torrent)),
		), nil
	case "extension":
		return model.FileExtensionFromPath(req.Text).String, nil
	case "video_content":
		return req.videoContent()
	case "tokens":
		return append([]string{}, fts.TokenizeFlat(req.Text)...), nil
	case "tsquery":
		return fts.AppQueryToTsquery(req.Text), nil
	case "normalize":
		return levenshteinNormalizeString(req.Text), nil
	case "distance":
		return levenshtein.ComputeDistance(req.Text, req.Other[0]), nil
	case "best_match":
		best, ok := levenshteinFindBestMatch(req.Text, req.Other, func(item string) []string {
			return []string{item}
		})
		if !ok {
			return []string{}, nil
		}

		return []string{best}, nil
	default:
		return nil, fmt.Errorf("%w: %q", errLiveOracleOp, req.Op)
	}
}

// liveOracleWorkflow compiles the embedded classifier. Nothing is found in the
// local content table, and a call to TMDB panics: a question may not reach it.
func liveOracleWorkflow() (Runner, error) {
	source, err := yamlSourceProvider{rawSourceProvider: coreSourceProvider{}}.source()
	if err != nil {
		return nil, err
	}

	return compiler{
		options: []compilerOption{compilerFeatures(defaultFeatures), celEnvOption},
		dependencies: dependencies{
			search:     liveOracleSearch{},
			tmdbClient: struct{ tmdb.Client }{},
		},
	}.Compile(source)
}

type liveOracleSearch struct{ LocalSearch }

func (liveOracleSearch) ContentByID(context.Context, model.ContentRef) (model.Content, error) {
	return model.Content{}, classification.ErrUnmatched
}

func (req liveOracleRequest) videoContent() (liveOracleVideoContent, error) {
	result := classification.Result{}

	if req.Hint != "" {
		contentType, err := model.ParseContentType(req.Hint)
		if err != nil {
			return liveOracleVideoContent{}, err
		}

		result.ContentType = model.NewNullContentType(contentType)
	}

	if req.DateValid {
		result.Date = model.Date{Year: 2020, Month: 1, Day: 2}
	}

	attrs, err := parsers.ParseVideoContent(model.Torrent{Name: req.Text}, result)
	if errors.Is(err, classification.ErrUnmatched) {
		return liveOracleVideoContent{Languages: []string{}}, nil
	}

	if err != nil {
		return liveOracleVideoContent{}, err
	}

	languages := make([]string, 0, len(attrs.Languages))
	for _, language := range attrs.Languages.Slice() {
		languages = append(languages, language.ID())
	}

	return liveOracleVideoContent{
		OK:              true,
		ContentType:     liveOracleOptional(attrs.ContentType.Valid, attrs.ContentType.ContentType.String()),
		BaseTitle:       liveOracleOptional(attrs.BaseTitle.Valid, attrs.BaseTitle.String),
		Year:            uint16(attrs.Date.Year),
		Episodes:        attrs.Episodes.String(),
		EpisodesNil:     attrs.Episodes == nil,
		Languages:       languages,
		LanguageMulti:   attrs.LanguageMulti,
		VideoResolution: liveOracleOptional(attrs.VideoResolution.Valid, attrs.VideoResolution.VideoResolution.String()),
		VideoSource:     liveOracleOptional(attrs.VideoSource.Valid, attrs.VideoSource.VideoSource.String()),
		VideoCodec:      liveOracleOptional(attrs.VideoCodec.Valid, attrs.VideoCodec.VideoCodec.String()),
		Video3D:         liveOracleOptional(attrs.Video3D.Valid, attrs.Video3D.Video3D.String()),
		VideoModifier:   liveOracleOptional(attrs.VideoModifier.Valid, attrs.VideoModifier.VideoModifier.String()),
		ReleaseGroup:    liveOracleOptional(attrs.ReleaseGroup.Valid, attrs.ReleaseGroup.String),
	}, nil
}

func liveOracleOptional(valid bool, value string) *string {
	if !valid {
		return nil
	}

	return &value
}

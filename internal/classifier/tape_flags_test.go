package classifier

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/classifier/classification"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protobuf"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/tape"
	"github.com/stretchr/testify/require"
)

// deleteContentTypesFixture is one classification run under a non-empty
// delete_content_types, and how it has to end.
type deleteContentTypesFixture struct {
	subject     string
	deleteTypes []any
	torrent     model.Torrent
	outcome     tape.RecordOutcomeKind
}

var updateTapeRerunDeleteContentTypes = flag.Bool(
	"update-tape-rerun-delete-content-types",
	false,
	"regenerate testdata/parity/classifier-tape-rerun/delete-content-types/tape",
)

const tapeRerunDeleteContentTypesDir = "../../testdata/parity/classifier-tape-rerun/delete-content-types/tape"

// crossLanguageDeleteContentTypesFixtures delete a movie by its own type, keep
// it under a list without it, and delete a TV show from a list where it is not
// first. "unknown" is left out: Go records and replays it, but Rust's tape
// readers refuse it, since Rust's ContentType has no unknown member.
var crossLanguageDeleteContentTypesFixtures = []deleteContentTypesFixture{
	{
		subject:     "00000000000000000000000000000000de1e7e01",
		deleteTypes: []any{"movie"},
		torrent:     movieTorrent("Cinderella.1950.1080p.BluRay.x264"),
		outcome:     tape.RecordDeleted,
	},
	{
		subject:     "00000000000000000000000000000000de1e7e02",
		deleteTypes: []any{"tv_show", "music"},
		torrent:     movieTorrent("Cinderella.1950.1080p.BluRay.x264"),
		outcome:     tape.RecordCompleted,
	},
	{
		subject:     "00000000000000000000000000000000de1e7e03",
		deleteTypes: []any{"music", "tv_show"},
		torrent:     movieTorrent("Bluey.S01E02.1080p.WEB.h264"),
		outcome:     tape.RecordDeleted,
	},
}

func deleteContentTypesFlags(deleteTypes []any) Flags {
	flags := Flags{"delete_content_types": deleteTypes}
	for name, value := range testFlagsOff {
		flags[name] = value
	}

	return flags
}

func subjectTorrent(subject string, torrent model.Torrent) model.Torrent {
	torrent.InfoHash = protocol.MustParseID(subject)

	return torrent
}

// recordDeleteContentTypesFixtures classifies each fixture with the recorder
// on. The enrichment flags are off, so no fixture consults a dependency and
// the tape is exact without canned search or TMDB answers.
func recordDeleteContentTypesFixtures(
	t *testing.T,
	recorder *tape.Recorder,
	fixtures []deleteContentTypesFixture,
) {
	t.Helper()

	runner := newTapeRunner(
		t,
		localSearchDeps(forbiddenContentSearch{t}, forbiddenRequester{t}),
		recorder,
	)
	for _, fixture := range fixtures {
		_, err := runner.Run(
			context.Background(),
			"default",
			deleteContentTypesFlags(fixture.deleteTypes),
			subjectTorrent(fixture.subject, fixture.torrent),
		)

		switch fixture.outcome {
		case tape.RecordDeleted:
			require.ErrorIsf(t, err, classification.ErrDeleteTorrent,
				"%s: want the torrent deleted", fixture.subject)
		case tape.RecordCompleted:
			require.NoErrorf(t, err, "%s", fixture.subject)
		default:
			t.Fatalf("%s: fixture outcome %q is not covered", fixture.subject, fixture.outcome)
		}
	}
}

// recordedFlagBytes reads each record's delete_content_types exactly as the
// tape file holds it, keyed by subject.
func recordedFlagBytes(t *testing.T, dir string) map[string]string {
	t.Helper()

	file, err := os.Open(filepath.Join(dir, tape.TapeFileName))
	require.NoError(t, err)
	defer file.Close()

	recorded := make(map[string]string)
	scanner := bufio.NewScanner(file)
	scanner.Buffer(nil, 1<<20)
	for scanner.Scan() {
		var line struct {
			Subject string                     `json:"subject"`
			Flags   map[string]json.RawMessage `json:"flags"`
		}
		require.NoError(t, json.Unmarshal(scanner.Bytes(), &line))
		recorded[line.Subject] = string(line.Flags["delete_content_types"])
	}
	require.NoError(t, scanner.Err())

	return recorded
}

// TestTapeReplaysRecordedDeleteContentTypes records classifications under a
// non-empty delete_content_types and replays the tape from disk the way the
// parity gates do: with the flags the record carries, not the test's.
//
// The recorder used to write the flag's CEL value, a list of protobuf enum
// numbers. JSON hands those back as float64s, which Go's flag parser rejects
// ("could not convert type float64 to content type") and Rust's tape readers
// reject as non-strings. The classifier config, job payloads and both
// languages' tape readers all spell content types by name, so the tape has to
// as well.
func TestTapeReplaysRecordedDeleteContentTypes(t *testing.T) {
	// Every content type the CEL list can hold, unknown included, in enum
	// order: the names have to survive the trip for all of them.
	everyName := make([]any, len(protobuf.Classification_ContentType_name))
	for number, name := range protobuf.Classification_ContentType_name {
		everyName[number] = name
	}

	fixtures := append([]deleteContentTypesFixture{}, crossLanguageDeleteContentTypesFixtures...)
	fixtures = append(fixtures, deleteContentTypesFixture{
		subject:     "00000000000000000000000000000000de1e7e04",
		deleteTypes: everyName,
		torrent:     movieTorrent("Cinderella.1950.1080p.BluRay.x264"),
		outcome:     tape.RecordDeleted,
	})

	recorder := tape.NewRecorder(testDigest, 0, tape.Provenance{Command: "test"})
	recordDeleteContentTypesFixtures(t, recorder, fixtures)
	dir := writeTapeTo(t, recorder)

	recorded := recordedFlagBytes(t, dir)
	for _, fixture := range fixtures {
		want, err := json.Marshal(fixture.deleteTypes)
		require.NoError(t, err)
		require.Equalf(t, string(want), recorded[fixture.subject],
			"%s: the tape must spell delete_content_types by name", fixture.subject)
	}

	replay := loadTape(t, dir)
	replayer, err := NewTapeReplayer(replay)
	require.NoError(t, err)

	records := replay.Subjects()
	require.Len(t, records, len(fixtures))

	outcomes := make(map[string]tape.RecordOutcomeKind, len(records))
	for _, record := range records {
		result, err := replayer.Run(context.Background(), record)
		require.NoErrorf(t, err, "%s#%d", record.Subject, record.Attempt)
		outcomes[record.Subject] = result.Outcome.Kind
	}
	for _, fixture := range fixtures {
		require.Equalf(t, fixture.outcome, outcomes[fixture.subject], "%s", fixture.subject)
	}
}

// TestTapeRerunDeleteContentTypesGolden generates the cross-language fixture
// for a non-empty delete_content_types. Go's processor rerun golden and Rust's
// two tape readers (bitmagnet-tape-rerun and tape_corpus) read these bytes.
func TestTapeRerunDeleteContentTypesGolden(t *testing.T) {
	source, err := yamlSourceProvider{rawSourceProvider: coreSourceProvider{}}.source()
	require.NoError(t, err)
	digest, err := EffectiveConfigDigest(source, "default")
	require.NoError(t, err)

	recorder := tape.NewRecorder(digest, 0, tape.Provenance{
		Command: "go test ./internal/classifier -run TestTapeRerunDeleteContentTypesGolden " +
			"-update-tape-rerun-delete-content-types",
		Host:     "fixture",
		Database: "none (fixtures, not a database)",
		Notes:    "Generated cross-language fixture: classifications under a non-empty delete_content_types.",
	})
	recordDeleteContentTypesFixtures(t, recorder, crossLanguageDeleteContentTypesFixtures)

	generatedAt := time.Date(2026, time.November, 5, 0, 0, 0, 0, time.UTC)
	requireTapeGolden(t, recorder, tapeRerunDeleteContentTypesDir, generatedAt,
		*updateTapeRerunDeleteContentTypes, "update-tape-rerun-delete-content-types")
}

//go:build integration

package importer

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
)

// Ways to break the driven system on purpose, for the tests that must fail.
const (
	driveFaithful       = "faithful"
	driveNotesEarly     = "notes-before-the-commit"
	driveDropsLastGroup = "drops-the-last-group"
)

// TestSpockDrive isn't a test of its own. `spock test` starts it through
// docs/dev/rust-rewrite/spec/drive-go-importer.sh, and names the steps of import_stream.spock.
func TestSpockDrive(t *testing.T) {
	variant := os.Getenv("SPOCK_DRIVE")

	switch variant {
	case "":
		t.Skip("SPOCK_DRIVE not set, run by spock test")
	case driveFaithful, driveNotesEarly, driveDropsLastGroup:
	default:
		t.Fatalf("unknown SPOCK_DRIVE %q", variant)
	}

	// GROUP in import_stream.spock. The driver takes the timer's place.
	d := &importDrive{t: t, variant: variant, fixture: newFixture(t, 2, never)}

	// Storage that breaks lets a transaction write everything but its job.
	if err := d.exec(`
		CREATE FUNCTION refuse_job() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'broken'; END $$;
		CREATE TRIGGER refuse BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION refuse_job();
		CREATE TABLE noted (key text);
		CREATE FUNCTION skip_noted() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
			RETURN CASE WHEN NOT EXISTS (SELECT FROM noted WHERE key = NEW.key) THEN NEW END;
		END $$;
		CREATE TRIGGER skip_noted BEFORE INSERT ON torrent_sources FOR EACH ROW EXECUTE FUNCTION skip_noted()`,
	); err != nil {
		t.Fatal(err)
	}

	spockdrive.Serve(t, d.answer)
}

// importDrive is one import and what surrounds it: its caller, its timer and its database.
type importDrive struct {
	fixture
	t       *testing.T
	variant string

	active    *activeImport
	cancel    context.CancelFunc
	broken    bool
	cancelled bool
	accepted  map[[2]any]struct{}
	answered  string
}

func (d *importDrive) exec(sql string, args ...any) error {
	_, err := d.reader.Exec(sql, args...)

	return err
}

func (d *importDrive) answer(request spockdrive.Request) (map[string]any, error) {
	var err error

	switch request.Op {
	case spockdrive.Reset:
		err = d.reset()
	case spockdrive.Step:
		err = d.step(request.Action, request.Args)
	default:
		err = fmt.Errorf("unknown op %q", request.Op)
	}

	if err != nil {
		return nil, err
	}

	return d.state()
}

func (d *importDrive) reset() error {
	if d.cancel != nil {
		d.cancel()
	}

	if err := d.exec("TRUNCATE torrents, torrent_sources, queue_jobs, noted CASCADE"); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	d.active, _ = d.importer.New(ctx, Info{ID: "import"}).(*activeImport)
	d.cancel, d.cancelled, d.answered = cancel, false, "NotYet"
	d.accepted = map[[2]any]struct{}{}

	return d.breakStorage(false)
}

func (d *importDrive) breakStorage(broken bool) error {
	d.broken = broken

	return d.exec(fmt.Sprintf("ALTER TABLE queue_jobs %s TRIGGER refuse",
		map[bool]string{true: "ENABLE", false: "DISABLE"}[broken]))
}

func (d *importDrive) step(action string, args []json.RawMessage) error {
	switch action {
	case "State::accept":
		var (
			item   [2]json.RawMessage
			source string
			n      int
		)

		if err := spockdrive.Args(args, &item); err != nil {
			return err
		}

		if err := spockdrive.Args(item[:], &source, &n); err != nil {
			return err
		}

		// a and b in import_stream.spock.
		number := int(source[0])<<8 + n
		if err := d.active.Import(testItem(number, source)); err != nil {
			return err
		}

		d.accepted[driveItem(number)] = struct{}{}

		return nil
	case "State::pause":
		d.active.flush()

		return nil
	case "State::cancel":
		d.dropLastGroup()
		d.cancel()
		d.cancelled = true
		eventually(d.t, "the cancel closes the import", d.active.Closed)

		return nil
	case "State::close":
		d.dropLastGroup()

		d.answered = "Saved"
		if d.active.Close() != nil {
			d.answered = "Failed"
		}

		return nil
	case "State::storage_breaks":
		return d.breakStorage(true)
	case "State::storage_works":
		return d.breakStorage(false)
	default:
		return fmt.Errorf("unknown action %q", action)
	}
}

func (d *importDrive) dropLastGroup() {
	if d.variant == driveDropsLastGroup {
		d.active.mutex.Lock()
		defer d.active.mutex.Unlock()

		d.active.itemBuffer = nil
	}
}

func driveItem(n int) [2]any {
	return [2]any{string(rune(n >> 8)), n & 0xff}
}

// state reads what is saved from PostgreSQL, and the rest from the import.
func (d *importDrive) state() (map[string]any, error) {
	buffer, reported, links, jobs := [][2]any{}, [][2]any{}, [][2]any{}, [][][2]any{}

	d.active.mutex.RLock()
	for _, item := range d.active.itemBuffer {
		buffer = append(buffer, driveItem(itemNumber(item.InfoHash)))
	}
	d.active.mutex.RUnlock()

	accepted := [][2]any{}
	for i := range d.accepted {
		accepted = append(accepted, i)
	}

	seen := map[[2]any]struct{}{}

	for _, e := range importErrors(d.t, d.active.Err()) {
		for _, item := range e.Items {
			i := driveItem(itemNumber(item.InfoHash))
			if _, ok := seen[i]; !ok {
				reported, seen[i] = append(reported, i), struct{}{}
			}

			if d.variant == driveNotesEarly {
				if err := d.exec("INSERT INTO noted VALUES ($1)", item.Source); err != nil {
					return nil, err
				}
			}
		}
	}

	for _, link := range d.links(d.t) {
		var n int
		if _, err := fmt.Sscanf(link[1:], ":%d", &n); err != nil {
			return nil, err
		}

		i := driveItem(n)
		if i[0] != link[:1] {
			return nil, fmt.Errorf("link %q has another item's source", link)
		}

		links = append(links, i)
	}

	for _, group := range d.groups(d.t) {
		job := [][2]any{}
		for _, n := range group {
			job = append(job, driveItem(n))
		}

		jobs = append(jobs, job)
	}

	return map[string]any{
		"broken":    d.broken,
		"cancelled": d.cancelled,
		"open":      !d.active.Closed(),
		"accepted":  accepted,
		"buffer":    buffer,
		// The code keeps none.
		"noted":    []string{},
		"sources":  d.strings(d.t, "SELECT key FROM torrent_sources ORDER BY 1"),
		"links":    links,
		"jobs":     jobs,
		"reported": reported,
		"answer":   d.answered,
	}, nil
}

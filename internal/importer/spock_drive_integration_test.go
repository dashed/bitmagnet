//go:build integration

package importer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
)

// Ways to break the driven system on purpose, for the tests that must fail.
const (
	driveFaithful          = "faithful"
	driveNotesEarly        = "notes-before-the-commit"
	driveHandsOver         = "hands-over-with-the-lock"
	driveDropsLastGroup    = "drops-the-last-group"
	driveRefusesEverything = "refuses-everything"
)

// drivenImport is what the driver needs of an import, today's or the one before #54.
type drivenImport interface {
	ActiveImport
	flush()
	buffered() []Item
	dropBuffer()
}

func (i *activeImport) buffered() []Item {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.itemBuffer
}

func (i *activeImport) dropBuffer() {
	i.mutex.Lock()
	defer i.mutex.Unlock()

	i.itemBuffer = nil
}

type refusingImport struct{ drivenImport }

func (refusingImport) Import(...Item) error { return ErrImportClosed }

// TestSpockDrive isn't a test of its own. `spock test` starts it through
// docs/dev/rust-rewrite/spec/drive-go-importer.sh, and names the steps of import_stream.spock.
func TestSpockDrive(t *testing.T) {
	variant := os.Getenv("SPOCK_DRIVE")

	switch variant {
	case "":
		t.Skip("SPOCK_DRIVE not set, run by spock test")
	case driveFaithful, driveNotesEarly, driveHandsOver, driveDropsLastGroup, driveRefusesEverything:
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

	active    drivenImport
	cancel    context.CancelFunc
	broken    bool
	cancelled bool
	accepted  map[[2]any]struct{}
	stuck     [][2]any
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

	if err != nil && !errors.Is(err, spockdrive.ErrRefused) {
		return nil, err
	}

	// A blocked call keeps the lock, so the import can't be asked for the rest.
	if len(d.stuck) > 0 {
		return map[string]any{"stuck": d.stuck}, nil
	}

	state, stateErr := d.state()

	return state, errors.Join(err, stateErr)
}

func (d *importDrive) reset() error {
	if d.cancel != nil {
		d.cancel()
	}

	if err := d.exec("TRUNCATE torrents, torrent_sources, queue_jobs, noted CASCADE"); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(context.Background())
	d.cancel, d.cancelled, d.answered = cancel, false, "NotYet"
	d.accepted, d.stuck = map[[2]any]struct{}{}, nil

	if d.variant == driveHandsOver {
		d.active = newHandOverImport(ctx, d.importer, Info{ID: "import"})
	} else {
		d.active, _ = d.importer.New(ctx, Info{ID: "import"}).(*activeImport)
	}

	if d.variant == driveRefusesEverything {
		d.active = refusingImport{d.active}
	}

	return d.breakStorage(false)
}

func (d *importDrive) breakStorage(broken bool) error {
	d.broken = broken

	return d.exec(fmt.Sprintf("ALTER TABLE queue_jobs %s TRIGGER refuse",
		map[bool]string{true: "ENABLE", false: "DISABLE"}[broken]))
}

func (d *importDrive) step(action string, args []json.RawMessage) error {
	switch action {
	case "State::accept", "State::refuse":
		items, err := driveItems(args, 1)
		if err != nil {
			return err
		}

		err = d.took(items[0], d.active.Import(items[0]))
		d.drain()

		if action == "State::refuse" && errors.Is(err, spockdrive.ErrRefused) {
			return nil
		}

		return err
	case "State::cancel_during_a_save":
		items, err := driveItems(args, 2)
		if err != nil {
			return err
		}

		return d.cancelDuringASave(items[0], items[1])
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

// took notes what Import answered for an item.
func (d *importDrive) took(item Item, err error) error {
	if errors.Is(err, ErrImportClosed) {
		return spockdrive.ErrRefused
	}

	if err == nil {
		d.accepted[driveItem(itemNumber(item.InfoHash))] = struct{}{}
	}

	return err
}

// drain waits until what Import took is in a group, which needs a call only before #54.
func (d *importDrive) drain() {
	if i, ok := d.active.(interface{ Drain() }); ok {
		i.Drain()
	}
}

// cancelDuringASave cancels while the first item's group waits in PostgreSQL and a second sender
// waits for the import. Then it gives both calls time to return.
func (d *importDrive) cancelDuringASave(first, second Item) error {
	release := d.holdTorrents(d.t)
	defer release()

	type answer struct {
		item Item
		err  error
	}

	answers := make(chan answer, 2)
	send := func(item Item) { answers <- answer{item, d.active.Import(item)} }

	go send(first)

	refused := false

	eventually(d.t, "the first group waits in PostgreSQL", func() bool {
		select {
		case a := <-answers:
			// The import before #54 answers at once, and saves the group in the background.
			refused = d.took(a.item, a.err) != nil
			first = Item{}
		default:
		}

		return refused || d.groupWaitsInPostgreSQL(d.t)
	})

	if refused {
		return spockdrive.ErrRefused
	}

	go send(second)

	eventually(d.t, "the second call waits for the first", senderWaitsForTheLock)
	d.cancel()
	d.cancelled = true

	pending := []Item{second}
	if first.Name != "" {
		pending = append(pending, first)
	}

	patience := testDeadline
	if d.variant == driveHandsOver {
		patience = 2 * time.Second
	}

	for deadline := time.After(patience); len(pending) > 0; {
		select {
		case a := <-answers:
			if err := d.took(a.item, a.err); err != nil && !errors.Is(err, spockdrive.ErrRefused) {
				return err
			}

			pending = slices.DeleteFunc(pending, func(item Item) bool { return item.InfoHash == a.item.InfoHash })
		case <-deadline:
			for _, item := range pending {
				d.stuck = append(d.stuck, driveItem(itemNumber(item.InfoHash)))
			}

			return nil
		}
	}

	eventually(d.t, "the cancel closes the import", d.active.Closed)

	return nil
}

func (d *importDrive) dropLastGroup() {
	if d.variant == driveDropsLastGroup {
		d.active.dropBuffer()
	}
}

// driveItems reads a step's arguments, items of the sources a and b.
func driveItems(args []json.RawMessage, count int) ([]Item, error) {
	if len(args) != count {
		return nil, fmt.Errorf("got %d items, want %d", len(args), count)
	}

	items := make([]Item, 0, count)

	for _, arg := range args {
		var (
			item   [2]json.RawMessage
			source string
			n      int
		)

		if err := json.Unmarshal(arg, &item); err != nil {
			return nil, err
		}

		if err := spockdrive.Args(item[:], &source, &n); err != nil {
			return nil, err
		}

		items = append(items, testItem(int(source[0])<<8+n, source))
	}

	return items, nil
}

func driveItem(n int) [2]any {
	return [2]any{string(rune(n >> 8)), n & 0xff}
}

// state reads what is saved from PostgreSQL, and the rest from the import.
func (d *importDrive) state() (map[string]any, error) {
	buffer, reported, links, jobs := [][2]any{}, [][2]any{}, [][2]any{}, [][][2]any{}

	for _, item := range d.active.buffered() {
		buffer = append(buffer, driveItem(itemNumber(item.InfoHash)))
	}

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
		"stuck":    [][2]any{},
	}, nil
}

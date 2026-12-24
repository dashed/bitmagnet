//go:build integration

package importer

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

const (
	testDeadline = 20 * time.Second
	// A group with one of these fails after its sources are written: at once, or in its commit.
	badTorrent  = "refused by a trigger"
	badAtCommit = "refused at commit"
	// A pause that no test waits for.
	never = time.Hour
)

type fixture struct {
	importer importer
	// Connections of its own, which see only what is committed.
	reader *sql.DB
	url    string
}

func newFixture(t *testing.T, bufferSize uint, maxWaitTime time.Duration) fixture {
	t.Helper()

	url := databasetest.New(t, "bitmagnet_importer_test")
	db, err := gorm.Open(postgres.Open(url), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	require.NoError(t, err)

	reader, err := sql.Open("pgx", url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close() })

	_, err = reader.Exec(`
		CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE '%', NEW.name; END $$;
		CREATE TRIGGER refuse BEFORE INSERT ON torrents FOR EACH ROW
			WHEN (NEW.name = '` + badTorrent + `') EXECUTE FUNCTION refuse();
		CREATE CONSTRAINT TRIGGER refuse_commit AFTER INSERT ON torrents DEFERRABLE INITIALLY DEFERRED
			FOR EACH ROW WHEN (NEW.name = '` + badAtCommit + `') EXECUTE FUNCTION refuse();
		CREATE TABLE saved (n integer);
		CREATE FUNCTION note_saved() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
			INSERT INTO saved VALUES (get_byte(NEW.info_hash, 18) * 256 + get_byte(NEW.info_hash, 19));
			RETURN NULL;
		END $$;
		CREATE TRIGGER note_saved AFTER INSERT OR UPDATE ON torrents_torrent_sources
			FOR EACH ROW EXECUTE FUNCTION note_saved()`)
	require.NoError(t, err)

	return fixture{
		importer: importer{
			logger:      zap.NewNop().Sugar(),
			dao:         dao.Use(db),
			bufferSize:  bufferSize,
			maxWaitTime: maxWaitTime,
		},
		reader: reader,
		url:    url,
	}
}

// testItem has the number n in its hash, which itemNumber reads. The first byte keeps the hash of
// item 0 from being all zeros.
func testItem(n int, source string) Item {
	var hash protocol.ID
	hash[0], hash[18], hash[19] = 1, byte(n>>8), byte(n)

	return Item{Source: source, InfoHash: hash, Name: fmt.Sprintf("torrent %d", n), Size: 42}
}

func itemNumber(hash protocol.ID) int {
	return int(hash[18])<<8 | int(hash[19])
}

func (f fixture) strings(t *testing.T, query string) []string {
	t.Helper()

	rows, err := f.reader.Query(query)
	require.NoError(t, err)

	defer func() { _ = rows.Close() }()

	result := []string{}

	for rows.Next() {
		var s string
		require.NoError(t, rows.Scan(&s))
		result = append(result, s)
	}

	require.NoError(t, rows.Err())

	return result
}

// links names each saved torrent by its source and number.
func (f fixture) links(t *testing.T) []string {
	t.Helper()

	return f.strings(t, `SELECT source || ':' || get_byte(info_hash, 18) * 256 + get_byte(info_hash, 19)
		FROM torrents_torrent_sources JOIN torrents USING (info_hash) ORDER BY 1`)
}

// saved has the number of an item for each time that it was saved.
func (f fixture) saved(t *testing.T) []int {
	t.Helper()

	rows := f.strings(t, "SELECT n FROM saved")
	result := make([]int, 0, len(rows))

	for _, s := range rows {
		n, err := strconv.Atoi(s)
		require.NoError(t, err)

		result = append(result, n)
	}

	return result
}

// groups lists the torrents of each job, in the order of the jobs.
func (f fixture) groups(t *testing.T) [][]int {
	t.Helper()

	result := [][]int{}

	for _, payload := range f.strings(t, `SELECT payload::text FROM queue_jobs
		WHERE queue = 'process_torrent' AND status = 'pending' AND priority = 20 ORDER BY created_at, id`) {
		var message processor.MessageParams
		require.NoError(t, json.Unmarshal([]byte(payload), &message))

		group := []int{}
		for _, hash := range message.InfoHashes {
			group = append(group, itemNumber(hash))
		}

		slices.Sort(group)
		result = append(result, group)
	}

	return result
}

func stacks() string {
	buf := make([]byte, 1<<22)

	return string(buf[:runtime.Stack(buf, true)])
}

// finishes fails with the stack of every goroutine if fn outlasts the deadline.
func finishes(t *testing.T, what string, fn func()) {
	t.Helper()

	done := make(chan struct{})

	go func() {
		defer close(done)
		fn()
	}()

	select {
	case <-done:
	case <-time.After(testDeadline):
		t.Fatalf("%s did not finish in %s\n%s", what, testDeadline, stacks())
	}
}

func eventually(t *testing.T, what string, reached func() bool) {
	t.Helper()

	for start := time.Now(); !reached(); time.Sleep(5 * time.Millisecond) {
		if time.Since(start) > testDeadline {
			t.Fatalf("not reached in %s: %s\n%s", testDeadline, what, stacks())
		}
	}
}

// senderWaitsForTheLock tells whether a call of Import waits for the import's mutex.
func senderWaitsForTheLock() bool {
	return slices.ContainsFunc(strings.Split(stacks(), "\n\n"), func(stack string) bool {
		return strings.Contains(stack, "Import).Import(") && strings.Contains(stack, "Mutex).Lock(")
	})
}

// holdTorrents lets no group be saved until it is released.
func (f fixture) holdTorrents(t *testing.T) (release func()) {
	t.Helper()

	blocker, err := f.reader.Begin()
	require.NoError(t, err)
	_, err = blocker.Exec("LOCK TABLE torrents IN ACCESS EXCLUSIVE MODE")
	require.NoError(t, err)

	return func() { _ = blocker.Rollback() }
}

func (f fixture) groupWaitsInPostgreSQL(t *testing.T) bool {
	t.Helper()

	return len(f.strings(t, `SELECT pid::text FROM pg_stat_activity
		WHERE datname = current_database() AND wait_event_type = 'Lock'`)) == 1
}

func importErrors(t *testing.T, err error) ImportErrors {
	t.Helper()

	var result ImportErrors
	if err != nil {
		require.ErrorAs(t, err, &result)
	}

	return result
}

func TestGroupsAreSaved(t *testing.T) {
	const pause = 300 * time.Millisecond

	f := newFixture(t, 3, pause)
	ai := f.importer.New(context.Background(), Info{ID: "import"})

	require.NoError(t, ai.Import())
	require.NoError(t, ai.Import(testItem(1, "s"), testItem(2, "s"), testItem(3, "s"), testItem(4, "s")))
	eventually(t, "a full group is saved", func() bool { return len(f.groups(t)) >= 1 })
	require.Equal(t, []int{1, 2, 3}, f.groups(t)[0])

	eventually(t, "a pause saves the rest", func() bool { return len(f.groups(t)) == 2 })

	require.NoError(t, ai.Import(testItem(5, "s")))
	require.False(t, ai.Closed())
	require.NoError(t, ai.Close())
	require.Equal(t, []string{"s:1", "s:2", "s:3", "s:4", "s:5"}, f.links(t))
	require.Equal(t, [][]int{{1, 2, 3}, {4}, {5}}, f.groups(t))

	require.True(t, ai.Closed())
	require.ErrorIs(t, ai.Import(testItem(6, "s")), ErrImportClosed)
	require.NoError(t, ai.Close())
	time.Sleep(2 * pause)
	require.Len(t, f.links(t), 5)
}

// Close must not answer while an item that Import took is on its way to a group.
// recycledContext is like gin's: it never ends, and it is given to another request afterwards.
type recycledContext struct {
	context.Context
	reads *atomic.Int32
}

func (c recycledContext) Err() error {
	c.reads.Add(1)
	return c.Context.Err()
}

func TestTheCallersContextIsLeftAlone(t *testing.T) {
	f := newFixture(t, 2, never)
	ctx := recycledContext{context.Background(), &atomic.Int32{}}
	ai := f.importer.New(ctx, Info{ID: "import"})

	for n := range 10 {
		require.NoError(t, ai.Import(testItem(n, "s")))
	}

	require.NoError(t, ai.Close())
	// database/sql reads a context in a goroutine of its own.
	time.Sleep(200 * time.Millisecond)
	require.Zero(t, ctx.reads.Load())
}

func TestCloseSavesWhatImportTook(t *testing.T) {
	const imports = 50

	f := newFixture(t, 100, never)

	for n := range imports {
		ai := f.importer.New(context.Background(), Info{ID: "import"})
		require.NoError(t, ai.Import(testItem(n, "s")))
		require.NoError(t, ai.Close())
	}

	require.Len(t, f.links(t), imports)
}

// A group waits in PostgreSQL, a sender waits for the import, and then the context ends. This is
// bug_before_a_cancel_blocks_the_sender in docs/dev/rust-rewrite/spec/import_close.
func TestCancelWhileASenderWaits(t *testing.T) {
	f := newFixture(t, 2, never)

	release := f.holdTorrents(t)
	defer release()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ai := f.importer.New(ctx, Info{ID: "import"})
	first, second := make(chan error, 1), make(chan error, 1)

	go func() { first <- ai.Import(testItem(1, "s"), testItem(2, "s")) }()

	eventually(t, "the first group waits in PostgreSQL", func() bool { return f.groupWaitsInPostgreSQL(t) })

	go func() { second <- ai.Import(testItem(3, "s")) }()

	eventually(t, "the second call waits for the first", senderWaitsForTheLock)
	cancel()

	want := []int{1, 2, 3}

	finishes(t, "Import, after a cancel", func() {
		require.NoError(t, <-first)

		if secondErr := <-second; secondErr != nil {
			require.ErrorIs(t, secondErr, ErrImportClosed)

			want = want[:2]
		}
	})
	eventually(t, "the cancel closes the import", ai.Closed)

	var closeErr error

	finishes(t, "Close, after a cancel", func() { closeErr = ai.Close() })
	release()

	reported := []int{}

	for _, e := range importErrors(t, closeErr) {
		require.ErrorContains(t, e, context.Canceled.Error())

		for _, item := range e.Items {
			reported = append(reported, itemNumber(item.InfoHash))
		}
	}

	require.Equal(t, want, reported)
	require.Empty(t, f.links(t))
	require.Empty(t, f.groups(t))
}

// isCancel tells whether err is one of the three ways in which pgx reports that the context ended.
// It has one for a query it can send again, one for a query whose values it was sending, and one
// for all other times. Nothing else here sets a deadline.
func isCancel(err error) bool {
	return errors.Is(err, driver.ErrBadConn) ||
		errors.Is(err, os.ErrDeadlineExceeded) ||
		strings.Contains(err.Error(), context.Canceled.Error())
}

// cancellingConn ends the import's context while pgx sends the values of testItem(1).
type cancellingConn struct {
	net.Conn
	once   *sync.Once
	cancel context.CancelFunc
	isCut  chan struct{}
}

func (c cancellingConn) SetDeadline(deadline time.Time) error {
	err := c.Conn.SetDeadline(deadline)

	if !deadline.IsZero() {
		select {
		case c.isCut <- struct{}{}:
		default:
		}
	}

	return err
}

func (c cancellingConn) Write(message []byte) (int, error) {
	if bytes.Contains(message, []byte(testItem(1, "s").Name)) {
		c.once.Do(func() {
			c.cancel()
			<-c.isCut
		})
	}

	return c.Conn.Write(message)
}

func TestCancelWhileAQueryIsSent(t *testing.T) {
	f := newFixture(t, 1, never)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	config, err := pgx.ParseConfig(f.url)
	require.NoError(t, err)

	once, isCut := &sync.Once{}, make(chan struct{}, 1)
	config.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, dialErr := (&net.Dialer{}).DialContext(ctx, network, address)

		return cancellingConn{conn, once, cancel, isCut}, dialErr
	}

	connections := stdlib.OpenDB(*config)

	defer func() { _ = connections.Close() }()

	db, err := gorm.Open(
		postgres.New(postgres.Config{Conn: connections}),
		&gorm.Config{Logger: logger.Default.LogMode(logger.Silent)},
	)
	require.NoError(t, err)

	f.importer.dao = dao.Use(db)
	ai := f.importer.New(ctx, Info{ID: "import"})

	finishes(t, "Import, with a cancel", func() { require.NoError(t, ai.Import(testItem(1, "s"))) })

	failed := importErrors(t, ai.Close())
	require.Len(t, failed, 1)
	require.ErrorContains(t, failed[0], "write failed")
	require.True(t, isCancel(failed[0].Err), "%v", failed[0].Err)
	require.Empty(t, f.links(t))
	require.Empty(t, f.groups(t))
}

func TestARolledBackSourceIsCreatedAgain(t *testing.T) {
	bad := testItem(1, "new")
	bad.Name = badTorrent
	late := testItem(1, "new")
	late.Name = badAtCommit

	for name, test := range map[string]struct {
		first Item
		err   string
	}{
		"after an error":             {first: bad, err: badTorrent},
		"after an error in a commit": {first: late, err: badAtCommit},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, 1, never)
			ai := f.importer.New(context.Background(), Info{ID: "import"})
			require.NoError(t, ai.Import(test.first))
			eventually(t, "the first group fails", func() bool { return ai.Err() != nil })
			require.NotContains(t, f.strings(t, "SELECT key FROM torrent_sources"), "new")

			require.NoError(t, ai.Import(testItem(2, "new")))
			require.NoError(t, ai.Import(testItem(3, "new")))

			failed := importErrors(t, ai.Close())
			require.Equal(t, []string{"new:2", "new:3"}, f.links(t))
			require.Equal(t, [][]int{{2}, {3}}, f.groups(t))
			require.Len(t, failed, 1)
			require.ErrorContains(t, failed[0], test.err)
			require.Equal(t, []Item{test.first}, failed[0].Items)
		})
	}
}

// Two transactions that make sure of the same jobs can deadlock, and PostgreSQL ends one of them. The
// other goes on, so the same group succeeds the next time.
func TestADeadlockIsNoLostGroup(t *testing.T) {
	f := newFixture(t, 2, never)
	// A rollback does not take back what a sequence has counted.
	_, err := f.reader.Exec(`
		CREATE SEQUENCE attempts;
		CREATE FUNCTION deadlock_once() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN
			IF nextval('public.attempts') = 1 THEN
				RAISE deadlock_detected;
			END IF;
			RETURN NEW;
		END $$;
		CREATE TRIGGER deadlock_once BEFORE INSERT ON queue_jobs FOR EACH ROW EXECUTE FUNCTION deadlock_once()`)
	require.NoError(t, err)

	ai := f.importer.New(context.Background(), Info{ID: "import"})
	require.NoError(t, ai.Import(testItem(1, "s"), testItem(2, "s")))
	require.NoError(t, ai.Close())
	require.Equal(t, []string{"s:1", "s:2"}, f.links(t))
	require.Equal(t, [][]int{{1, 2}}, f.groups(t))
	require.Equal(t, []string{"2"}, f.strings(t, "SELECT last_value FROM attempts"))
}

// The same torrents come again while their job is active. If it waits, it reads what the second
// import has written. If it runs, it may have read the torrents before.
func TestAGroupThatMeetsAnActiveJob(t *testing.T) {
	for name, test := range map[string]struct {
		runs   bool
		groups [][]int
	}{
		"that waits": {groups: [][]int{{1, 2}}},
		"that runs":  {runs: true, groups: [][]int{{1, 2}, {1, 2}}},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t, 2, never)
			send := func(source string) {
				ai := f.importer.New(context.Background(), Info{ID: source})
				require.NoError(t, ai.Import(testItem(1, source), testItem(2, source)))
				require.NoError(t, ai.Close())
			}

			send("old")

			if test.runs {
				claim, err := f.reader.Begin()
				require.NoError(t, err)

				defer func() { _ = claim.Rollback() }()

				_, err = claim.Exec("SELECT FROM queue_jobs FOR UPDATE")
				require.NoError(t, err)
			}

			finishes(t, "the second import", func() { send("new") })
			require.Equal(t, []string{"new:1", "new:2", "old:1", "old:2"}, f.links(t))
			require.Equal(t, test.groups, f.groups(t))
		})
	}
}

// TestGeneratedImports runs streams with several senders, faults, pauses, a cancel and a Close, in
// any order. IMPORT_TESTS sets how many, and IMPORT_SEED names the first of them.
func TestGeneratedImports(t *testing.T) {
	count, seed := envInt(t, "IMPORT_TESTS", 150), envInt(t, "IMPORT_SEED", 1)
	f := newFixture(t, 1, never)
	seen := map[string]int{}

	for n := range count {
		s := newSchedule(uint64(seed + n))
		if !t.Run(fmt.Sprintf("IMPORT_SEED=%d", seed+n), func(t *testing.T) { s.run(t, f, seen) }) {
			break
		}
	}

	t.Log(seen)

	if count >= 150 {
		for _, situation := range []string{
			"full group", "partly filled group", "fault", "cancelled group", "shared job", "repeated item",
			"refused call", "clean answer", "saved after a rollback of its source",
			"items refused beside one without a hash",
		} {
			require.NotZero(t, seen[situation], "no stream had a %s", situation)
		}
	}
}

func envInt(t *testing.T, name string, fallback int) int {
	t.Helper()

	value := os.Getenv(name)
	if value == "" {
		return fallback
	}

	n, err := strconv.Atoi(value)
	require.NoError(t, err)

	return n
}

type call struct {
	wait  time.Duration
	items []Item
}

type schedule struct {
	bufferSize  uint
	maxWaitTime time.Duration
	senders     [][]call
	cancelAfter time.Duration
	closeAfter  time.Duration
}

func newSchedule(seed uint64) schedule {
	r := rand.New(rand.NewPCG(seed, 0))
	chance := func(percent int) bool { return r.IntN(100) < percent }
	soon := func() time.Duration { return time.Duration(r.IntN(12_000)) * time.Microsecond }
	s := schedule{
		bufferSize:  uint(1 + r.IntN(4)),
		maxWaitTime: never,
		senders:     make([][]call, 1+r.IntN(3)),
		cancelAfter: never,
		closeAfter:  never,
	}

	if chance(40) {
		s.maxWaitTime = time.Duration(1+r.IntN(4)) * time.Millisecond
	}

	if chance(40) {
		s.cancelAfter = soon()
	}

	if chance(25) {
		s.closeAfter = soon()
	}

	faults, number := chance(50), 0

	for i := range s.senders {
		for range r.IntN(8) {
			c := call{}
			if chance(40) {
				c.wait = time.Duration(r.IntN(6_000)) * time.Microsecond
			}

			for range r.IntN(6) {
				n := number
				if number > 0 && chance(6) {
					n = r.IntN(number)
				} else {
					number++
				}

				// Which source an item has follows from its number.
				item := testItem(n, fmt.Sprintf("source %d", n%3))

				if faults && chance(12) {
					item.Name = []string{badTorrent, badAtCommit}[r.IntN(2)]
				}

				c.items = append(c.items, item)
			}

			if chance(5) {
				c.items = slices.Insert(c.items, r.IntN(len(c.items)+1), Item{Source: "source 0", Name: "no hash"})
			}

			s.senders[i] = append(s.senders[i], c)
		}
	}

	return s
}

func (s schedule) run(t *testing.T, f fixture, seen map[string]int) {
	t.Helper()

	_, err := f.reader.Exec("TRUNCATE torrents, torrent_sources, queue_jobs, saved CASCADE")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	i := f.importer
	i.bufferSize, i.maxWaitTime = s.bufferSize, s.maxWaitTime
	ai := i.New(ctx, Info{ID: "import"})

	var (
		mutex    sync.Mutex
		accepted []int
		refused  int
		group    sync.WaitGroup
	)

	start := func(fn func()) {
		group.Add(1)

		go func() {
			defer group.Done()
			fn()
		}()
	}

	for _, calls := range s.senders {
		start(func() {
			for _, c := range calls {
				time.Sleep(c.wait)

				callErr := ai.Import(c.items...)
				unnamed := slices.ContainsFunc(c.items, func(item Item) bool { return item.InfoHash.IsZero() })

				mutex.Lock()
				switch {
				case unnamed && errors.Is(callErr, ErrNoInfoHash):
					// None of its items is accepted, so check finds each one that is saved all the same.
					if len(c.items) > 1 {
						seen["items refused beside one without a hash"]++
					}
				case unnamed && !errors.Is(callErr, ErrImportClosed):
					t.Errorf("Import of an item without a hash: %v", callErr)
				case callErr == nil:
					for _, item := range c.items {
						accepted = append(accepted, itemNumber(item.InfoHash))
					}
				case errors.Is(callErr, ErrImportClosed):
					refused++
				default:
					t.Errorf("Import: %v", callErr)
				}
				mutex.Unlock()
			}
		})
	}

	if s.cancelAfter != never {
		start(func() {
			time.Sleep(s.cancelAfter)
			cancel()
		})
	}

	if s.closeAfter != never {
		start(func() {
			time.Sleep(s.closeAfter)

			_ = ai.Close()
		})
	}

	finishes(t, "a call of Import or Close", group.Wait)

	if s.cancelAfter != never {
		eventually(t, "the cancel closes the import", ai.Closed)
	}

	finishes(t, "the last Close", func() { err = ai.Close() })

	groups, links, saved, failed := f.groups(t), f.links(t), f.saved(t), importErrors(t, err)

	s.check(t, seen, accepted, groups, links, saved, failed, s.cancelAfter != never)

	if refused > 0 {
		seen["refused call"]++
	}

	if len(failed) == 0 && len(accepted) > 0 {
		seen["clean answer"]++
	}

	time.Sleep(min(2*s.maxWaitTime, 10*time.Millisecond))
	require.Equal(t, groups, f.groups(t), "a group was saved after Close")
	require.Len(t, f.saved(t), len(saved), "a group was saved after Close")
}

// check wants one outcome for each accepted item, and a reason for each group that failed.
func (s schedule) check(
	t *testing.T,
	seen map[string]int,
	accepted []int,
	groups [][]int,
	links []string,
	saved []int,
	failed ImportErrors,
	cancelled bool,
) {
	t.Helper()

	named := slices.Concat(groups...)
	// Nil if nothing was saved, like the accepted items if there are none.
	outcomes, wantLinks := append([]int(nil), saved...), map[string]struct{}{}

	for _, n := range saved {
		wantLinks[fmt.Sprintf("source %d:%d", n%3, n)] = struct{}{}

		require.Contains(t, named, n, "no job names a saved torrent")
	}

	// A group with the torrents of one before it needs no job of its own.
	if len(named) < len(saved) {
		seen["shared job"]++
	}

	for _, group := range groups {
		require.LessOrEqual(t, len(group), int(s.bufferSize))

		if len(group) == int(s.bufferSize) {
			seen["full group"]++
		} else {
			seen["partly filled group"]++
		}
	}

	for _, e := range failed {
		numbers := []int{}
		reason := ""

		for _, item := range e.Items {
			n := itemNumber(item.InfoHash)

			switch {
			case item.Name == badTorrent || item.Name == badAtCommit:
				reason = "fault"

				if slices.ContainsFunc(outcomes, func(saved int) bool { return saved%3 == n%3 }) {
					seen["saved after a rollback of its source"]++
				}
			case reason == "" && slices.Contains(numbers, n):
				// One INSERT .. ON CONFLICT DO UPDATE can't change a link twice.
				reason = "repeated item"
			}

			numbers = append(numbers, n)
		}

		switch {
		case reason != "":
		case cancelled && isCancel(e.Err):
			reason = "cancelled group"
		default:
			t.Errorf("group %v failed for no reason of its own: %v", numbers, e.Err)
		}

		seen[reason]++

		require.LessOrEqual(t, len(numbers), int(s.bufferSize))
		outcomes = append(outcomes, numbers...)
	}

	slices.Sort(accepted)
	slices.Sort(outcomes)
	require.Equal(t, accepted, outcomes, "each accepted item is saved or reported, once")
	require.Len(t, links, len(wantLinks))

	for _, link := range links {
		require.Contains(t, wantLinks, link)
	}
}

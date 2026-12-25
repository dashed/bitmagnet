//go:build integration

package dhtcrawler

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/anacrolix/torrent/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/database/databasetest"
	"github.com/bitmagnet-io/bitmagnet/internal/lazy"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	pmetainfo "github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/spockdrive"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	boom "github.com/tylertreat/BoomFilters"
	"gorm.io/gorm"
)

// Ways to break the driven system on purpose, for the tests that must fail.
const (
	driveRight             = "right"
	driveRefusesEverything = "refuses-everything"
	driveTriageOneName     = "the-triage-knows-one-name"
	driveSaveOneName       = "the-save-asks-about-one-name"
	driveBlocksRows        = "blocks-although-there-is-a-row"
)

// drivenHash is a Hash of the model.
type drivenHash struct {
	Torrent string `json:"torrent"`
	Name    string `json:"name"`
}

const (
	nameOne   = "One"
	nameOther = "Other"
)

// drivenLane hands over one batch at a time. Once it has taken the next one, the crawler is done with the last.
type drivenLane[T any] struct{ batches chan []T }

func (drivenLane[T]) In() chan<- T         { panic("the driver makes the batches") }
func (l drivenLane[T]) Out() <-chan []T    { return l.batches }
func (l drivenLane[T]) handOver(batch []T) { l.batches <- batch; l.batches <- nil }

// drivenPeers remembers what the triage sends to its next stage.
type drivenPeers struct{ hashes chan nodeHasPeersForHash }

func (p drivenPeers) In() chan<- nodeHasPeersForHash { return p.hashes }

func (drivenPeers) Run(context.Context, func(nodeHasPeersForHash)) error {
	panic("the driver is all peers")
}

func (p drivenPeers) take() (hashes []protocol.ID) {
	for {
		select {
		case req := <-p.hashes:
			hashes = append(hashes, req.infoHash)
		default:
			return hashes
		}
	}
}

// drivenManager is the real blocking.Manager, but the driver can make its filter wrong about a hash.
type drivenManager struct {
	blocking.Manager
	drive *namesDrive
}

func (m drivenManager) Filter(ctx context.Context, hashes []protocol.ID) ([]protocol.ID, error) {
	allowed, err := m.Manager.Filter(ctx, hashes)
	if len(hashes) == 0 {
		// This is the end of a batch, and the driver goes on meanwhile.
		return allowed, err
	}

	allowed = slices.DeleteFunc(allowed, func(hash protocol.ID) bool {
		return slices.Contains(m.drive.wrongAbout, hash)
	})

	if err != nil || !m.drive.saving {
		return allowed, err
	}

	switch m.drive.mistake {
	case driveSaveOneName:
		return hashes, nil
	case driveBlocksRows:
		for _, i := range m.drive.batch {
			if !allIn(setOf(allowed), i.hashes()) {
				err = errors.Join(err, m.Block(ctx, []protocol.ID{i.infoHash}, false))
			}
		}
	}

	return allowed, err
}

func setOf(hashes []protocol.ID) map[protocol.ID]struct{} {
	set := make(map[protocol.ID]struct{}, len(hashes))
	for _, hash := range hashes {
		set[hash] = struct{}{}
	}

	return set
}

// namesDrive is the crawler with what surrounds it: nodes that name hashes, peers that have every torrent, somebody
// who deletes torrents, and the database.
type namesDrive struct {
	t       *testing.T
	mistake string
	db      *gorm.DB
	pool    *pgxpool.Pool

	// Each run has torrents of its own, so what others have left behind doesn't matter.
	run      int
	torrents []string

	crawler  *crawler
	manager  blocking.Manager
	stop     context.CancelFunc
	triage   drivenLane[nodeHasPeersForHash]
	save     drivenLane[infoHashWithMetaInfo]
	getPeers drivenPeers
	scrape   drivenPeers

	waiting    []drivenHash
	written    []drivenHash
	wrongAbout []protocol.ID
	saving     bool
	batch      []infoHashWithMetaInfo
}

// TestSpockDriveTwoNames isn't a test of its own. `spock test` starts it through
// docs/dev/rust-rewrite/spec/drive-two-names.sh and names the steps of torrent_two_names.spock.
//
//nolint:paralleltest // It talks to spock on stdin and stdout.
func TestSpockDriveTwoNames(t *testing.T) {
	mistake := os.Getenv("SPOCK_DRIVE_TWO_NAMES")

	switch mistake {
	case "":
		t.Skip("SPOCK_DRIVE_TWO_NAMES not set, run by spock test")
	case driveRight, driveRefusesEverything, driveTriageOneName, driveSaveOneName, driveBlocksRows:
	default:
		t.Fatalf("unknown mistake %q", mistake)
	}

	dsn := databasetest.New(t, "two_names")

	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(pool.Close)

	if err := saveSmallFilter(context.Background(), pool); err != nil {
		t.Fatal(err)
	}

	drive := &namesDrive{t: t, mistake: mistake, db: openGorm(t, dsn, nil), pool: pool, torrents: []string{"a", "b"}}

	spockdrive.Serve(t, func(request spockdrive.Request) (map[string]any, error) {
		var err error

		switch request.Op {
		case spockdrive.Reset:
			err = drive.reset()
		case spockdrive.Step:
			if mistake == driveRefusesEverything {
				err = spockdrive.ErrRefused
			} else {
				err = drive.step(request)
			}
		default:
			err = fmt.Errorf("unknown request %q", request.Op)
		}

		if err != nil && !errors.Is(err, spockdrive.ErrRefused) {
			return nil, err
		}

		state, stateErr := drive.state()

		return state, errors.Join(err, stateErr)
	})

	if drive.stop != nil {
		drive.stop()
	}
}

// saveSmallFilter saves a list of blocked hashes that is still empty. The manager goes on with the size that it finds.
// Its own takes 25 MB, and is written at each start and each deletion, which is most of the time of a run.
func saveSmallFilter(ctx context.Context, pool *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		objects := tx.LargeObjects()

		oid, err := objects.Create(ctx, 0)
		if err != nil {
			return err
		}

		object, err := objects.Open(ctx, oid, pgx.LargeObjectModeWrite)
		if err != nil {
			return err
		}

		if _, err := boom.NewStableBloomFilter(1_000_000, 2, 0.001).WriteTo(object); err != nil {
			return err
		}

		_, err = tx.Exec(ctx, "INSERT INTO bloom_filters (key, oid, created_at, updated_at) "+
			"VALUES ('blocked_torrents', $1, now(), now())", oid)

		return err
	})
}

func (d *namesDrive) reset() error {
	d.run++
	d.wrongAbout, d.written = nil, nil

	return d.start()
}

// start is a new process. The one before has ended without a farewell.
func (d *namesDrive) start() error {
	if d.stop != nil {
		d.stop()
	}

	ctx, stop := context.WithCancel(context.Background())
	d.stop, d.waiting = stop, nil

	manager, err := d.newManager()
	if err != nil {
		return err
	}

	d.manager = manager
	d.triage = drivenLane[nodeHasPeersForHash]{make(chan []nodeHasPeersForHash)}
	d.save = drivenLane[infoHashWithMetaInfo]{make(chan []infoHashWithMetaInfo)}
	d.getPeers = drivenPeers{make(chan nodeHasPeersForHash, 100)}
	d.scrape = drivenPeers{make(chan nodeHasPeersForHash, 100)}

	c, _ := newPersistingCrawler(d.db, 1)
	c.infoHashTriage, c.persistTorrents = d.triage, d.save
	c.getPeers, c.scrape = d.getPeers, d.scrape
	c.blockingManager = drivenManager{manager, d}
	d.crawler = c

	go c.runInfoHashTriage(ctx)
	go c.runPersistTorrents(ctx)

	return nil
}

func (d *namesDrive) newManager() (blocking.Manager, error) {
	return blocking.New(blocking.Params{
		Pool:        lazy.New(func() (*pgxpool.Pool, error) { return d.pool, nil }),
		PgxPoolWait: &sync.WaitGroup{},
	}).Manager.Get()
}

func (d *namesDrive) info(torrent string) pmetainfo.ParsedInfo {
	// The first 20 bytes of the second are what the DHT uses of it.
	v1Bytes := sha256.Sum256(fmt.Appendf(nil, "%d %s v1", d.run, torrent))
	v1 := protocol.ID(v1Bytes[:20])
	v2 := protocol.InfoHashV2(sha256.Sum256(fmt.Appendf(nil, "%d %s v2", d.run, torrent)))

	return pmetainfo.ParsedInfo{
		MetaVersion: 2, InfoHashV1: &v1, InfoHashV2: &v2,
		Info: metainfo.Info{
			Name: "torrent " + torrent, PieceLength: 256 * 1024,
			Files: []metainfo.FileInfo{
				{Length: 1_000, Path: []string{"a file"}}, {Length: 100, Path: []string{"another"}},
			},
		},
	}
}

func (d *namesDrive) hash(of drivenHash) protocol.ID {
	info := d.info(of.Torrent)
	if of.Name == nameOne {
		return *info.InfoHashV1
	}

	return info.InfoHashV2.ToShort()
}

func (d *namesDrive) all() []drivenHash {
	hashes := make([]drivenHash, 0, 2*len(d.torrents))
	for _, torrent := range d.torrents {
		hashes = append(hashes, drivenHash{torrent, nameOne}, drivenHash{torrent, nameOther})
	}

	return hashes
}

// rows returns the status of the files of those that are in the database.
func (d *namesDrive) rows() (map[drivenHash]model.FilesStatus, error) {
	rows := map[drivenHash]model.FilesStatus{}

	for _, of := range d.all() {
		hash := d.hash(of)

		var status []model.FilesStatus
		if err := d.db.Raw("SELECT files_status FROM torrents WHERE info_hash = ?", hash[:]).
			Scan(&status).Error; err != nil {
			return nil, err
		}

		if len(status) > 0 {
			rows[of] = status[0]
		}
	}

	return rows, nil
}

// blockedBy returns which hashes the manager doesn't let through.
func (d *namesDrive) blockedBy(manager blocking.Manager) ([]drivenHash, error) {
	blocked := []drivenHash{}

	for _, of := range d.all() {
		allowed, err := manager.Filter(context.Background(), []protocol.ID{d.hash(of)})
		if err != nil {
			return nil, err
		}

		if len(allowed) == 0 {
			blocked = append(blocked, of)
		}
	}

	return blocked, nil
}

func (d *namesDrive) state() (map[string]any, error) {
	rows, err := d.rows()
	if err != nil {
		return nil, err
	}

	now, err := d.blockedBy(d.manager)
	if err != nil {
		return nil, err
	}

	saved, incomplete := []drivenHash{}, []drivenHash{}
	blocked, inMemory := slices.Clone(d.written), []drivenHash{}

	for _, of := range d.all() {
		if status, ok := rows[of]; ok {
			saved = append(saved, of)

			if status == model.FilesStatusNoInfo {
				incomplete = append(incomplete, of)
			}
		}

		switch {
		case slices.Contains(d.written, of):
		case slices.Contains(d.wrongAbout, d.hash(of)):
			blocked = append(blocked, of)
		case slices.Contains(now, of):
			inMemory = append(inMemory, of)
		}
	}

	return map[string]any{
		"rows": saved, "incomplete": incomplete, "waiting": append([]drivenHash{}, d.waiting...),
		"blocked": append([]drivenHash{}, blocked...), "blocked_in_memory": inMemory, "remembered": []drivenHash{},
	}, nil
}

func (d *namesDrive) step(request spockdrive.Request) error {
	args := request.Args

	switch action := strings.TrimPrefix(request.Action, "State::"); action {
	case "hears_of":
		var of drivenHash
		if err := spockdrive.Args(args, &of.Torrent, &of.Name); err != nil {
			return err
		}

		return d.hearsOf(of)
	case "saves":
		var first string
		if err := spockdrive.Args(args, &first); err != nil {
			return err
		}

		return d.saves(first)
	case "fails_to_save":
		if len(d.waiting) == 0 {
			return spockdrive.ErrRefused
		}

		// Its database is gone.
		gone, cancel := context.WithCancel(context.Background())
		cancel()
		d.crawler.persistTorrentsInParts(gone, d.crawler.withoutBlocked(gone, d.takeBatch(nameOne)))

		return nil
	case "misses_files":
		var of drivenHash
		if err := spockdrive.Args(args, &of); err != nil {
			return err
		}

		hash := d.hash(of)

		return refusedUnless(d.db.Exec(
			"UPDATE torrents SET files_status = 'no_info' WHERE info_hash = ? AND files_status <> 'no_info'", hash[:]))
	case "is_deleted":
		var (
			torrent string
			blocks  bool
		)

		if err := spockdrive.Args(args, &torrent, &blocks); err != nil {
			return err
		}

		return d.isDeleted(torrent, blocks)
	case "filter_is_wrong_about":
		var of drivenHash
		if err := spockdrive.Args(args, &of); err != nil {
			return err
		}

		return d.filterIsWrongAbout(of)
	case "starts_again":
		return d.start()
	default:
		return fmt.Errorf("unknown action %q", action)
	}
}

func refusedUnless(result *gorm.DB) error {
	if result.Error == nil && result.RowsAffected == 0 {
		return spockdrive.ErrRefused
	}

	return result.Error
}

func (d *namesDrive) hearsOf(of drivenHash) error {
	if slices.Contains(d.waiting, of) {
		return spockdrive.ErrRefused
	}

	hash := d.hash(of)

	// Then the triage can't find the other hash, and goes on as it did before.
	if d.mistake == driveTriageOneName {
		if err := d.db.Exec("ALTER TABLE torrents RENAME info_hash_v1 TO hidden").Error; err != nil {
			return err
		}
	}

	d.triage.handOver([]nodeHasPeersForHash{{infoHash: hash}})
	d.scrape.take()

	if d.mistake == driveTriageOneName {
		if err := d.db.Exec("ALTER TABLE torrents RENAME hidden TO info_hash_v1").Error; err != nil {
			return err
		}
	}

	if slices.Contains(d.getPeers.take(), hash) {
		d.waiting = append(d.waiting, of)
	}

	return nil
}

// takeBatch returns all that waits. If a torrent is there under both names, this one comes first.
func (d *namesDrive) takeBatch(first string) []infoHashWithMetaInfo {
	slices.SortStableFunc(d.waiting, func(a, b drivenHash) int {
		switch a.Name {
		case b.Name:
			return 0
		case first:
			return -1
		default:
			return 1
		}
	})

	batch := make([]infoHashWithMetaInfo, 0, len(d.waiting))
	for _, of := range d.waiting {
		batch = append(batch, itemDiscoveredAs(d.hash(of), d.info(of.Torrent)))
	}

	d.waiting = nil

	return batch
}

func (d *namesDrive) saves(first string) error {
	if len(d.waiting) == 0 {
		return spockdrive.ErrRefused
	}

	d.batch = d.takeBatch(first)
	d.saving = true
	d.save.handOver(d.batch)
	d.saving = false
	d.scrape.take()

	return nil
}

func (d *namesDrive) isDeleted(torrent string, blocks bool) error {
	rows, err := d.rows()
	if err != nil {
		return err
	}

	var hashes []protocol.ID

	for of := range rows {
		if of.Torrent == torrent {
			hashes = append(hashes, d.hash(of))
		}
	}

	if len(hashes) == 0 {
		return spockdrive.ErrRefused
	}

	if !blocks {
		for _, hash := range hashes {
			if err := d.db.Exec("DELETE FROM torrents WHERE info_hash = ?", hash[:]).Error; err != nil {
				return err
			}
		}

		return nil
	}

	// As the API does it.
	if err := d.manager.Block(context.Background(), hashes, true); err != nil {
		return err
	}

	// What another process reads now is what has been written.
	another, err := d.newManager()
	if err != nil {
		return err
	}

	d.written, err = d.blockedBy(another)

	return err
}

func (d *namesDrive) filterIsWrongAbout(of drivenHash) error {
	hash := d.hash(of)

	allowed, err := drivenManager{d.manager, d}.Filter(context.Background(), []protocol.ID{hash})
	if err != nil {
		return err
	}

	if len(allowed) == 0 {
		return spockdrive.ErrRefused
	}

	d.wrongAbout = append(d.wrongAbout, hash)

	return nil
}

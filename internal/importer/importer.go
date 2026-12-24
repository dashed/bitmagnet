package importer

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/persist"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue"
	"go.uber.org/zap"
	"gorm.io/gorm/clause"
)

type Importer interface {
	New(ctx context.Context, info Info) ActiveImport
}

type Item struct {
	Source          string
	InfoHash        protocol.ID
	Name            string
	Size            uint
	Private         bool
	ContentType     model.NullContentType
	ContentSource   model.NullString
	ContentID       model.NullString
	Title           model.NullString
	ReleaseDate     model.Date
	ReleaseYear     model.Year
	Episodes        model.Episodes
	VideoResolution model.NullVideoResolution
	VideoSource     model.NullVideoSource
	VideoCodec      model.NullVideoCodec
	Video3D         model.NullVideo3D
	VideoModifier   model.NullVideoModifier
	ReleaseGroup    model.NullString
	PublishedAt     time.Time
}

type Info struct {
	ID string
}

type importer struct {
	logger      *zap.SugaredLogger
	dao         *dao.Query
	bufferSize  uint
	maxWaitTime time.Duration
}

var ErrImportClosed = errors.New("import closed")

// ErrNoInfoHash refuses an item without a hash, or with one of zeros, which is the same here. All such
// items would become one torrent, and no batch would ever process it again: a batch from the
// beginning starts after the hash of zeros.
var ErrNoInfoHash = errors.New("an item has no info hash")

func (i importer) New(ctx context.Context, info Info) ActiveImport {
	// database/sql can read a query's context after the query. The caller's may be in use again by
	// then: gin recycles the ones it gives to handlers.
	ctx, release := context.WithCancel(ctx)
	ai := &activeImport{
		importer: i,
		mutex:    &sync.RWMutex{},
		ctx:      ctx,
		release:  release,
		info:     info,
	}

	// Either may fire at once, and then waits for the lock.
	ai.mutex.Lock()
	defer ai.mutex.Unlock()

	ai.timer = time.AfterFunc(i.maxWaitTime, ai.flush)
	ai.unwatch = context.AfterFunc(ctx, func() { _ = ai.Close() })

	return ai
}

// ActiveImport is one stream of items, which it saves in groups. When Close returns, every item
// that Import took is saved, or is in the ImportErrors that Close and Err return.
type ActiveImport interface {
	// Import takes all the items, or none of them if one has no hash or the import is closed.
	Import(items ...Item) error
	Closed() bool
	// Close saves the last group. It can be called again, and also runs when the context ends.
	Close() error
	Err() error
}

type ImportItemsError struct {
	Items []Item
	Err   error
}

type ImportErrors []ImportItemsError

func (ImportErrors) Error() string {
	return "one or more items failed to import"
}

func (e ImportErrors) IsNil() bool {
	return len(e) == 0
}

func (e ImportErrors) OrNil() error {
	if e.IsNil() {
		return nil
	}

	return e
}

func (e ImportItemsError) Error() string {
	return e.Err.Error()
}

// Whoever holds the mutex takes items in, saves a group or closes the import, and waits for
// nothing but the database, and before another attempt, until it lets go.
// docs/dev/rust-rewrite/spec/import_close has the model.
type activeImport struct {
	importer
	mutex   *sync.RWMutex
	ctx     context.Context
	release context.CancelFunc
	info    Info
	stopped bool
	// Saves a partly filled group when no item has come for maxWaitTime.
	timer      *time.Timer
	unwatch    func() bool
	itemBuffer []Item
	errors     ImportErrors
}

func (i *activeImport) flush() {
	i.mutex.Lock()
	defer i.mutex.Unlock()
	i.flushLocked()
}

func (i *activeImport) flushLocked() {
	if len(i.itemBuffer) == 0 {
		return
	}

	err := i.persistItems(i.itemBuffer...)
	if err != nil {
		i.errors = append(i.errors, ImportItemsError{
			Items: i.itemBuffer,
			Err:   err,
		})
	}

	i.itemBuffer = make([]Item, 0, i.bufferSize)
}

func (i *activeImport) persistItems(items ...Item) error {
	// Every group creates its sources, unless they exist. An earlier group's transaction may have
	// been rolled back, and its sources with it.
	var sources []*model.TorrentSource

	sourcesMap := make(map[string]struct{})
	torrents := make([]*model.Torrent, 0, len(items))
	torrentsTorrentSources := make([]*model.TorrentsTorrentSource, 0, len(items))
	torrentHints := make([]*model.TorrentHint, 0, len(items))
	infoHashes := make([]protocol.ID, 0, len(items))

	for _, item := range items {
		if _, ok := sourcesMap[item.Source]; !ok {
			sources = append(sources, &model.TorrentSource{
				Key:  item.Source,
				Name: item.Source,
			})
			sourcesMap[item.Source] = struct{}{}
		}

		torrent := createTorrentModel(i.info, item)
		if !torrent.Hint.IsNil() {
			hint := torrent.Hint
			torrentHints = append(torrentHints, &hint)
			torrent.Hint = model.TorrentHint{}
		}

		for _, s := range torrent.Sources {
			src := s
			torrentsTorrentSources = append(torrentsTorrentSources, &src)
		}

		torrent.Sources = nil
		torrents = append(torrents, &torrent)
		infoHashes = append(infoHashes, item.InfoHash)
	}

	job, jobErr := processor.NewQueueJob(processor.MessageParams{
		InfoHashes: infoHashes,
	}, model.QueueJobPriority(20))
	if jobErr != nil {
		return jobErr
	}

	return persist.Transaction(i.ctx, i.logger, i.dao, func(tx *dao.Query) error {
		if createSourcesErr := tx.TorrentSource.WithContext(i.ctx).Clauses(clause.OnConflict{
			DoNothing: true,
		}).CreateInBatches(sources, 100); createSourcesErr != nil {
			return createSourcesErr
		}

		if createTorrentsErr := tx.Torrent.WithContext(i.ctx).Clauses(clause.OnConflict{
			DoNothing: true,
		}).CreateInBatches(torrents, 100); createTorrentsErr != nil {
			return createTorrentsErr
		}

		if len(torrentHints) > 0 {
			if createTorrentHintsErr := tx.TorrentHint.WithContext(i.ctx).Clauses(clause.OnConflict{
				UpdateAll: true,
			}).CreateInBatches(torrentHints, 100); createTorrentHintsErr != nil {
				return createTorrentHintsErr
			}
		}

		if createTorrentsTorrentSourcesErr := tx.TorrentsTorrentSource.WithContext(i.ctx).Clauses(clause.OnConflict{
			UpdateAll: true,
		}).CreateInBatches(torrentsTorrentSources, 100); createTorrentsTorrentSourcesErr != nil {
			return createTorrentsTorrentSourcesErr
		}

		// A stream may be sent again, perhaps with better hints, while its first jobs wait or run.
		return queue.EnsureJobsAfterCommit(i.ctx, tx, job)
	})
}

func createTorrentModel(info Info, item Item) model.Torrent {
	t := model.Torrent{
		InfoHash:    item.InfoHash,
		Name:        item.Name,
		Size:        item.Size,
		Private:     item.Private,
		FilesStatus: model.FilesStatusNoInfo,
		Sources: []model.TorrentsTorrentSource{
			{
				InfoHash: item.InfoHash,
				Source:   item.Source,
				ImportID: model.NewNullString(info.ID),
				PublishedAt: sql.NullTime{
					Time:  item.PublishedAt,
					Valid: !item.PublishedAt.IsZero(),
				},
			},
		},
	}
	if item.ContentType.Valid {
		t.Hint = model.TorrentHint{
			InfoHash:        item.InfoHash,
			ContentType:     item.ContentType.ContentType,
			ContentSource:   item.ContentSource,
			ContentID:       item.ContentID,
			Title:           item.Title,
			ReleaseYear:     item.ReleaseYear,
			Episodes:        item.Episodes,
			VideoResolution: item.VideoResolution,
			VideoSource:     item.VideoSource,
			VideoCodec:      item.VideoCodec,
			Video3D:         item.Video3D,
			VideoModifier:   item.VideoModifier,
			ReleaseGroup:    item.ReleaseGroup,
		}
	}

	return t
}

func (i *activeImport) Import(items ...Item) error {
	i.mutex.Lock()
	defer i.mutex.Unlock()

	if i.stopped {
		return ErrImportClosed
	}

	if slices.ContainsFunc(items, func(item Item) bool { return item.InfoHash.IsZero() }) {
		return ErrNoInfoHash
	}

	for _, item := range items {
		i.itemBuffer = append(i.itemBuffer, item)
		if len(i.itemBuffer) >= int(i.bufferSize) {
			i.flushLocked()
		}
	}

	i.timer.Reset(i.maxWaitTime)

	return nil
}

func (i *activeImport) Err() error {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.errors.OrNil()
}

func (i *activeImport) ImportErrors() ImportErrors {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.errors
}

func (i *activeImport) Closed() bool {
	i.mutex.RLock()
	defer i.mutex.RUnlock()

	return i.stopped
}

func (i *activeImport) Close() error {
	i.mutex.Lock()
	defer i.mutex.Unlock()

	i.stopped = true
	i.timer.Stop()
	i.unwatch()
	i.flushLocked()
	i.release()

	return i.errors.OrNil()
}

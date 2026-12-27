package processor

import (
	"context"
	"database/sql"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blocking"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/search"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/queue/handler"
	"github.com/bitmagnet-io/bitmagnet/internal/search/tantivy"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// searchIndexTimeout bounds a single background dual-write batch to the Tantivy
// sidecar.
const searchIndexTimeout = 30 * time.Second

type persistPayload struct {
	saves            []replacement
	deleteInfoHashes []protocol.ID
	child            *model.QueueJob
}

// The batches for the four statements that save classifications. Derive them
// together from the same replacements, keeping full rows for the sidecar.
type replacementRows struct {
	contents        []*model.Content
	deleteIDs       []string
	torrentContents []*model.TorrentContent
	tags            []*model.TorrentTag
}

func (p persistPayload) rows() replacementRows {
	seen := make(map[model.ContentRef]struct{}, len(p.saves))
	rows := replacementRows{
		contents:        make([]*model.Content, 0, len(p.saves)),
		torrentContents: make([]*model.TorrentContent, 0, len(p.saves)),
	}

	for i := range p.saves {
		save := &p.saves[i]
		tc := save.content
		tc.Torrent = model.Torrent{}

		if tc.ContentID.Valid && tc.Content.CreatedAt.IsZero() {
			ref := tc.Content.Ref()
			if _, ok := seen[ref]; !ok {
				seen[ref] = struct{}{}
				content := tc.Content
				rows.contents = append(rows.contents, &content)
			}
		}

		tc.Content = model.Content{}
		rows.torrentContents = append(rows.torrentContents, &tc)
		rows.deleteIDs = append(rows.deleteIDs, save.deleteIDs...)
		for tag := range save.tags {
			rows.tags = append(rows.tags, &model.TorrentTag{InfoHash: tc.InfoHash, Name: tag})
		}
	}

	return rows
}

// The processor and every caller of it share this write boundary. A changed
// target invalidates the batch, including any job for a failed subset.
func (c processor) persist(ctx context.Context, payload persistPayload, read map[protocol.ID]search.InputVersion) error {
	targets := classifiedTargets{
		saves:   make([]protocol.ID, len(payload.saves)),
		deletes: payload.deleteInfoHashes,
	}
	for i, save := range payload.saves {
		targets.saves[i] = save.content.InfoHash
	}

	var (
		committed bool
		err       error
	)
	if len(targets.deletes) == 0 {
		committed, err = writeIfCurrent(ctx, c.dao, targets, read, payload.save, nil)
	} else {
		// Lock the local filter before opening the transaction. Only the
		// hashes checked and held by the writer may reach the deletion.
		committed, err = blocking.WithClassifiedDeletion(c.blockingManager, func(remove blocking.DeleteHeld) (bool, error) {
			return writeIfCurrent(ctx, c.dao, targets, read, payload.save, func(
				ctx context.Context, tx *dao.Query, held []protocol.ID,
			) error {
				connection := tx.Torrent.WithContext(ctx).UnderlyingDB().Statement.ConnPool
				current, ok := connection.(*sql.Tx)
				if !ok {
					return gorm.ErrInvalidTransaction
				}

				return remove(ctx, current, held)
			})
		})
	}
	if err != nil {
		return err
	}
	if !committed {
		return handler.ErrInputsChanged
	}

	c.indexToSearchSidecar(ctx, payload)

	return nil
}

// save stages the replacements and the failed subset on the same connection.
// Neither can outlive a rollback, including a refusal of a later deletion.
func (p persistPayload) save(ctx context.Context, tx *dao.Query) error {
	rows := p.rows()
	if len(rows.contents) > 0 {
		if createContentErr := tx.Content.WithContext(ctx).Clauses(
			clause.OnConflict{
				UpdateAll: true,
			}).CreateInBatches(rows.contents, 100); createContentErr != nil {
			return createContentErr
		}
	}

	if len(rows.deleteIDs) > 0 {
		if _, deleteErr := tx.TorrentContent.WithContext(ctx).Where(
			tx.TorrentContent.ID.In(rows.deleteIDs...),
		).Delete(); deleteErr != nil {
			return deleteErr
		}
	}

	if len(rows.torrentContents) > 0 {
		if createErr := tx.TorrentContent.WithContext(ctx).Clauses(
			clause.OnConflict{
				UpdateAll: true,
			},
		).CreateInBatches(rows.torrentContents, 100); createErr != nil {
			return createErr
		}
	}

	if len(rows.tags) > 0 {
		if createErr := tx.TorrentTag.WithContext(ctx).Clauses(
			clause.OnConflict{
				DoNothing: true,
			},
		).CreateInBatches(rows.tags, 100); createErr != nil {
			return createErr
		}
	}

	if p.child != nil {
		return tx.QueueJob.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(p.child)
	}

	return nil
}

// indexToSearchSidecar mirrors a just-committed persist into the Tantivy sidecar:
// it upserts one document per torrent_content and deletes whole torrents by info
// hash. It is fire-and-forget — a no-op when the sidecar is disabled (nil
// indexer), detached from the request context with its own timeout, and never
// returns an error to the caller (a failed dual-write must never fail crawling;
// the periodic backfill reconciles any drift).
//
// Individual torrent_content removals are not deleted
// here — the sidecar deletes by info hash only — so a reclassification that drops
// one of a torrent's contents leaves a stale document until the next backfill.
// Mapping those to per-document deletes is a follow-up.
func (c processor) indexToSearchSidecar(ctx context.Context, payload persistPayload) {
	if c.searchIndexer == nil {
		return
	}

	if len(payload.saves) == 0 && len(payload.deleteInfoHashes) == 0 {
		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), searchIndexTimeout)
		defer cancel()

		c.indexBatch(ctx, payload)
	}()
}

// indexBatch performs the dual-write synchronously: it upserts a document per
// torrent_content and deletes each torrent by info hash. Split from
// indexToSearchSidecar (which owns the goroutine + timeout) so it is directly
// unit-testable. Errors are logged, never returned.
func (c processor) indexBatch(ctx context.Context, payload persistPayload) {
	for i := range payload.saves {
		doc := tantivy.BuildDocument(payload.saves[i].content)
		if _, err := c.searchIndexer.IndexDocument(ctx, doc); err != nil {
			c.logSearchIndexError("index", err)
		}
	}

	for _, infoHash := range payload.deleteInfoHashes {
		if _, err := c.searchIndexer.DeleteDocument(ctx, infoHash.Bytes()); err != nil {
			c.logSearchIndexError("delete", err)
		}
	}
}

func (c processor) logSearchIndexError(op string, err error) {
	if c.logger != nil {
		c.logger.Warnw("search sidecar dual-write failed", "op", op, "error", err)
	}
}

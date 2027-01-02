package dhtcrawler

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/blobmigration"
	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/persist"
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"github.com/bitmagnet-io/bitmagnet/internal/processor"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/bitmagnet-io/bitmagnet/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// newPersistTorrents returns the channel for torrents that wait to be saved, up to a minute. They hold
// memory of the budget meanwhile, so they don't wait that long when it is filling up.
func newPersistTorrents(budget *untrusted.Budget) concurrency.BatchingChannel[infoHashWithMetaInfo] {
	return concurrency.NewHurryingBatchingChannel[infoHashWithMetaInfo](1000, 1000, time.Minute, budget.IsFilling)
}

// runPersistTorrents waits on the persistTorrents channel, and persists torrents to the database in batches.
// After persisting each batch it will publish a message to the classifier,
// and forward the hash on the scrape channel to attempt finding the seeders/leechers.
func (c *crawler) runPersistTorrents(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case is := <-c.persistTorrents.Out():
			c.persistTorrentsInParts(ctx, c.withoutBlocked(ctx, is))

			for _, i := range is {
				i.held.Release()
			}
		}
	}
}

// persistTorrentsInParts persists a batch, and leaves out the torrents that the database refuses.
func (c *crawler) persistTorrentsInParts(ctx context.Context, is []infoHashWithMetaInfo) {
	persist.InParts(is, func(part []infoHashWithMetaInfo) error {
		return c.persistTorrentBatch(ctx, part)
	}, func(part []infoHashWithMetaInfo, err error) {
		code := persist.RefusedData(err)
		if code == "" {
			c.logger.Errorf("error persisting torrents: %s", err)
			return
		}

		for _, i := range part {
			c.torrentsDropped.WithLabelValues("refused_by_database").Inc()
			c.logger.Errorw("torrent refused by the database", "infoHash", i.infoHash, "sqlState", code)
		}
	})
}

// ErrBlobEncodingFailed reports that blob encoding failed for a required multi-file list
// in FileListWriteModeBlobOnly, so the torrent was refused atomically.
var ErrBlobEncodingFailed = errors.New("blob encoding failed in blob-only mode")

// persistTorrentBatch persists the torrents in one transaction.
func (c *crawler) persistTorrentBatch(ctx context.Context, is []infoHashWithMetaInfo) error {
	writeMode, modeErr := ParseFileListWriteMode(c.fileListWriteMode)
	if modeErr != nil {
		return modeErr
	}

	serialize := c.serializeFiles
	if serialize == nil {
		serialize = blobmigration.SerializeFiles
	}

	torrentsToPersist := make([]*model.Torrent, 0, len(is))

	var torrentFilesToPersist []*model.TorrentFile

	var torrentFileSummariesToPersist []*model.TorrentFileSummary

	var torrentSourcesToPersist []*model.TorrentsTorrentSource

	var torrentPiecesToPersist []*model.TorrentPieces

	hashMap := make(map[protocol.ID]infoHashWithMetaInfo, len(is))
	scrapeMap := make(map[protocol.ID]infoHashWithMetaInfo, len(is))

	var hashesToClassify []protocol.ID

	now := time.Now()

	// Collapse hybrid torrents discovered under BOTH their v1 and truncated-v2
	// infohashes into a single row (first-one-wins). Only hybrids can reach this:
	// pure-v2 re-discoveries share one truncated primary key (handled by the
	// ON CONFLICT upsert) and v1-only torrents carry no v2 hash.
	existingV2 := c.lookupExistingV2(ctx, is)

	kept, droppedV2 := filterV2Duplicates(is, existingV2)
	if droppedV2 > 0 {
		c.torrentsDropped.WithLabelValues("v2_duplicate").Add(float64(droppedV2))
	}

	for _, i := range kept {
		if _, ok := hashMap[i.infoHash]; ok {
			continue
		}

		hashMap[i.infoHash] = i

		if t, err := createTorrentModelWithMode(
			i.infoHash, i.metaInfo, c.savePieces, c.saveFilesThreshold, writeMode, serialize); err != nil {
			if errors.Is(err, ErrBlobEncodingFailed) {
				c.torrentsDropped.WithLabelValues("blob_encoding_failed").Inc()
				c.logger.Errorw("refusing multi-file torrent in blob-only mode after blob encoding failure",
					"infoHash", i.infoHash, "error", err)

				continue
			}

			scrapeMap[i.infoHash] = i
			c.logger.Errorf("error creating torrent model: %s", err.Error())
		} else {
			if writeMode == FileListWriteModeDualWrite {
				for _, f := range t.Files {
					fc := f
					torrentFilesToPersist = append(torrentFilesToPersist, &fc)
				}
			}

			if len(t.Files) > 0 {
				// t.FilesData is the exact blob written to torrents.files_data in
				// this same transaction, so compressed_bytes tracks octet_length.
				//
				// Staleness note: a summary is written ONLY when this crawl has
				// files. A re-crawl that transitions a torrent to ZERO files leaves
				// the torrents row's files_data set to NULL (except where
				// torrentPersistQuery keeps a list) but skips this block, so a prior
				// summary row keeps a stale file_count AND compressed_bytes. This is
				// a pre-existing staleness class (it already applied to file_count)
				// and is near-impossible in practice: the infohash is a deterministic
				// digest of the file set, so the same infohash re-crawling with a
				// different file set does not occur.
				summary := buildTorrentFileSummary(i.infoHash, t.Files, t.FilesData, now)
				torrentFileSummariesToPersist = append(torrentFileSummariesToPersist, &summary)
			}

			t.Files = nil
			for _, s := range t.Sources {
				sc := s
				torrentSourcesToPersist = append(torrentSourcesToPersist, &sc)
			}

			t.Sources = nil
			if c.savePieces {
				pc := t.Pieces
				torrentPiecesToPersist = append(torrentPiecesToPersist, &pc)
				t.Pieces = model.TorrentPieces{}
			}

			torrentsToPersist = append(torrentsToPersist, &t)
			scrapeMap[i.infoHash] = i

			hashesToClassify = append(hashesToClassify, i.infoHash)
		}
	}

	if len(torrentsToPersist) == 0 {
		return nil
	}

	jobs, err := classifyJobs(hashesToClassify)
	if err != nil {
		return err
	}

	save := func(tx *dao.Query) error {
		if err := torrentPersistQuery(ctx, tx).CreateInBatches(torrentsToPersist, 100).Error; err != nil {
			return err
		}

		if writeMode == FileListWriteModeDualWrite && len(torrentFilesToPersist) > 0 {
			if err := tx.WithContext(ctx).TorrentFile.Clauses(clause.OnConflict{
				DoNothing: true,
			}).CreateInBatches(torrentFilesToPersist, 100); err != nil {
				return err
			}
		}

		if len(torrentFileSummariesToPersist) > 0 {
			if err := torrentFileSummaryPersistQuery(ctx, tx).
				CreateInBatches(torrentFileSummariesToPersist, 100).Error; err != nil {
				return err
			}
		}

		if err := tx.WithContext(ctx).TorrentsTorrentSource.Clauses(clause.OnConflict{
			DoNothing: true,
		}).CreateInBatches(torrentSourcesToPersist, 100); err != nil {
			return err
		}

		if c.savePieces {
			if err := tx.WithContext(ctx).TorrentPieces.Clauses(clause.OnConflict{
				DoNothing: true,
			}).CreateInBatches(torrentPiecesToPersist, 10); err != nil {
				return err
			}
		}

		return queue.EnsureJobsAfterCommit(ctx, tx, jobs...)
	}

	if persistErr := c.persistBatch(ctx, save); persistErr != nil {
		return persistErr
	}

	c.persistedTotal.With(prometheus.Labels{"entity": "Torrent"}).Add(float64(len(torrentsToPersist)))
	c.logger.Debugw("persisted torrents", "count", len(torrentsToPersist))

	for _, i := range scrapeMap {
		select {
		case <-ctx.Done():
			return nil
		case c.scrape.In() <- i.nodeHasPeersForHash:
			continue
		}
	}

	return nil
}

// persistBatch saves a batch, or nothing of it. If it runs twice, the second time writes the same
// torrents, and the job that waits for them is enough.
func (c *crawler) persistBatch(ctx context.Context, save func(tx *dao.Query) error) error {
	return persist.Transaction(ctx, c.logger, c.dao, save)
}

// torrentPersistQuery updates a torrent that is there already. If it has its list of files and is now over the
// limit, it keeps what it has about files. A torrent from before there was a count gets that, so that the
// triage doesn't ask for it again each time.
//
// The status decides, as for whoever reads the torrent: the list may be in torrent_files alone. So a torrent
// that says `multi` and has no list anywhere stays like that.
func torrentPersistQuery(ctx context.Context, tx *dao.Query) *gorm.DB {
	updates := clause.AssignmentColumns([]string{"name", "updated_at"})

	for _, column := range []string{"files_status", "files_count", "files_data", "file_extensions"} {
		if column == "files_data" {
			updates = append(updates, clause.Assignment{
				Column: clause.Column{Name: column},
				Value: gorm.Expr(
					"CASE WHEN torrents.files_status = 'multi' AND excluded.files_status = 'over_threshold' " +
						"THEN COALESCE(torrents.files_data, excluded.files_data) " +
						"WHEN torrents.files_status = 'multi' AND excluded.files_status = 'multi' " +
						"AND excluded.files_data IS NULL " +
						"AND (torrents.files_count IS NULL OR torrents.files_count = excluded.files_count) " +
						"AND torrents.file_extensions = excluded.file_extensions " +
						"THEN torrents.files_data " +
						"ELSE excluded.files_data END",
				),
			})

			continue
		}

		updates = append(updates, clause.Assignment{Column: clause.Column{Name: column}, Value: gorm.Expr(fmt.Sprintf(
			"CASE WHEN torrents.files_status = 'multi' AND excluded.files_status = 'over_threshold' "+
				"THEN COALESCE(torrents.%[1]s, excluded.%[1]s) ELSE excluded.%[1]s END", column,
		))})
	}

	// tx.Torrent itself refuses any expression in an update.
	return tx.Torrent.UnderlyingDB().WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "info_hash"}},
		DoUpdates: updates,
	})
}

func torrentFileSummaryPersistQuery(ctx context.Context, tx *dao.Query) *gorm.DB {
	updates := clause.AssignmentColumns([]string{
		"file_count",
		"total_size",
		"largest_file_size",
		"extensions",
		"has_video",
		"has_subtitle",
		"has_audio",
		"updated_at",
	})
	updates = append(updates, clause.Assignment{
		Column: clause.Column{Name: "compressed_bytes"},
		Value: gorm.Expr(
			"COALESCE(excluded.compressed_bytes, " +
				"CASE WHEN torrent_file_summary.file_count = excluded.file_count " +
				"AND torrent_file_summary.extensions = excluded.extensions " +
				"THEN torrent_file_summary.compressed_bytes ELSE NULL END)",
		),
	})

	return tx.Torrent.UnderlyingDB().WithContext(ctx).
		Table(model.TableNameTorrentFileSummary).
		Clauses(clause.OnConflict{
			Columns:   []clause.Column{{Name: "info_hash"}},
			DoUpdates: updates,
		})
}

func createTorrentModel(
	hash protocol.ID,
	parsed metainfo.ParsedInfo,
	savePieces bool,
	saveFilesThreshold uint,
) (model.Torrent, error) {
	return createTorrentModelWithMode(
		hash,
		parsed,
		savePieces,
		saveFilesThreshold,
		FileListWriteModeDualWrite,
		blobmigration.SerializeFiles,
	)
}

func createTorrentModelWithMode(
	hash protocol.ID,
	parsed metainfo.ParsedInfo,
	savePieces bool,
	saveFilesThreshold uint,
	writeMode FileListWriteMode,
	serialize func([]model.TorrentFile) ([]byte, error),
) (model.Torrent, error) {
	writeMode, modeErr := ParseFileListWriteMode(writeMode)
	if modeErr != nil {
		return model.Torrent{}, modeErr
	}

	if serialize == nil {
		serialize = blobmigration.SerializeFiles
	}

	info := parsed.Info
	name := info.BestName()

	private := false
	if info.Private != nil {
		private = *info.Private
	}

	var filesCount model.NullUint

	var files []model.TorrentFile

	// Classify single vs multi. For v1, info.IsDir() == (len(info.Files) != 0), so
	// v1 behaviour is unchanged. For v2 (BEP 52) the file tree root is always a
	// directory keyed by the file name, so IsDir() is true even for a single
	// top-level file; treat "exactly one top-level file" as single so v2 / hybrid
	// single-file torrents match v1 single-file behaviour (no file rows; the
	// extension is indexed from the name in the Tantivy document builder).
	filesStatus := model.FilesStatusSingle

	if info.IsDir() {
		// UpvertedFiles yields the file list for both v1 (info.Files) and v2
		// (file tree) torrents.
		upvertedFiles := info.UpvertedFiles()

		count := uint(len(upvertedFiles))

		isV2Single := info.HasV2() &&
			count == 1 &&
			len(upvertedFiles[0].Path) <= 1

		switch {
		case isV2Single:
		case count > saveFilesThreshold:
			// Without its list, as everybody expects who reads one: FilesStatus.HasStoredFileList.
			filesStatus = model.FilesStatusOverThreshold
			filesCount = model.NewNullUint(count)
		default:
			filesStatus = model.FilesStatusMulti
			filesCount = model.NewNullUint(count)
			files = make([]model.TorrentFile, 0, count)

			for i, file := range upvertedFiles {
				files = append(files, model.TorrentFile{
					InfoHash: hash,
					Index:    uint(i),
					Path:     file.DisplayPath(&info),
					Size:     uint(file.Length),
				})
			}
		}
	}

	var filesData []byte

	var fileExts []string

	if len(files) > 0 {
		exts := blobmigration.ExtractUniqueExtensions(files)

		blobData, blobErr := serialize(files)
		if blobErr != nil {
			if writeMode == FileListWriteModeBlobOnly {
				return model.Torrent{}, fmt.Errorf("%w: %w", ErrBlobEncodingFailed, blobErr)
			}
			// DualWrite fallback: keep legacy torrent_files rows, summary (compressed_bytes = NULL),
			// and consistent torrents.file_extensions derived from the exact persisted file list.
			fileExts = exts
		} else {
			filesData = blobData
			fileExts = exts
		}
	}

	var pieces model.TorrentPieces
	if savePieces {
		pieces = model.TorrentPieces{
			InfoHash:    hash,
			PieceLength: info.PieceLength,
			Pieces:      info.Pieces,
		}
		if pieces.Pieces == nil {
			// So it is with a torrent of version 2 alone, and the column takes no NULL.
			pieces.Pieces = []byte{}
		}
	}

	return model.Torrent{
		InfoHash:    hash,
		InfoHashV1:  parsed.InfoHashV1,
		InfoHashV2:  parsed.InfoHashV2,
		MetaVersion: model.NewNullUint16(uint16(parsed.MetaVersion)),
		Name:        name,
		Size:        uint(info.TotalLength()),
		Private:     private,
		Pieces:      pieces,
		Files:       files,
		FilesData:   filesData,
		FileExts:    fileExts,
		FilesStatus: filesStatus,
		FilesCount:  filesCount,
		Sources: []model.TorrentsTorrentSource{
			{
				Source:   "dht",
				InfoHash: hash,
			},
		},
	}, nil
}

func buildTorrentFileSummary(
	infoHash protocol.ID,
	files []model.TorrentFile,
	filesData []byte,
	now time.Time,
) model.TorrentFileSummary {
	summary := blobmigration.BuildFileSummary(infoHash, files, len(filesData))
	// If serialization failed upstream, files_data is written as SQL NULL; keep
	// compressed_bytes NULL too (not 0) so the invariant compressed_bytes ==
	// octet_length(files_data) holds and the L3 read path treats it as a miss.
	if filesData == nil {
		summary.CompressedBytes = model.NullInt{}
	}

	summary.CreatedAt = now
	summary.UpdatedAt = now

	return summary
}

const classifyBatchSize = 100

// classifyJobs makes the jobs that read these torrents, for the transaction that saves them. Without all of
// them nothing may be saved: nobody would look for a torrent that has no job.
func classifyJobs(infoHashes []protocol.ID) ([]model.QueueJob, error) {
	jobs := make([]model.QueueJob, 0, len(infoHashes)/classifyBatchSize+1)

	for part := range slices.Chunk(infoHashes, classifyBatchSize) {
		job, err := processor.NewQueueJob(
			processor.MessageParams{InfoHashes: part},
			// delay the classifier by a minute to allow time for the S/L scrape:
			model.QueueJobDelayBy(time.Minute),
		)
		if err != nil {
			return nil, fmt.Errorf("error creating queue job: %w", err)
		}

		jobs = append(jobs, job)
	}

	return jobs, nil
}

// v2LookupChunkSize bounds the number of v2 hashes per dedup lookup query. The
// persist batch is currently capped at 1000 (factory.go), so this is defensive
// insurance should that cap ever be raised.
const v2LookupChunkSize = 1000

// dropV2Duplicate reports whether a discovery should be dropped as a cross-primary-key
// v2 duplicate: a hybrid torrent already represented under a DIFFERENT primary key
// (first-one-wins). The stored != pk check is essential — it preserves a legitimate
// same-primary-key re-discovery (which must upsert) while dropping only true cross-PK
// collisions.
func dropV2Duplicate(
	v2 protocol.InfoHashV2,
	pk protocol.ID,
	existing, batch map[protocol.InfoHashV2]protocol.ID,
) bool {
	if stored, ok := existing[v2]; ok && stored != pk {
		return true
	}

	if stored, ok := batch[v2]; ok && stored != pk {
		return true
	}

	return false
}

// filterV2Duplicates removes hybrid torrents discovered under a second infohash when
// the same full v2 identity is already represented under another primary key — either
// already in the database (existing) or earlier in this batch. It returns the kept
// items and the number dropped.
func filterV2Duplicates(
	is []infoHashWithMetaInfo,
	existing map[protocol.InfoHashV2]protocol.ID,
) (kept []infoHashWithMetaInfo, dropped int) {
	batch := make(map[protocol.InfoHashV2]protocol.ID)
	kept = make([]infoHashWithMetaInfo, 0, len(is))

	for _, i := range is {
		if v2 := i.metaInfo.InfoHashV2; v2 != nil {
			if dropV2Duplicate(*v2, i.infoHash, existing, batch) {
				dropped++

				continue
			}

			batch[*v2] = i.infoHash
		}

		kept = append(kept, i)
	}

	return kept, dropped
}

// lookupExistingV2 returns, for the full v2 hashes present in the batch, the primary
// key of any torrent already stored under each v2 hash. On error it logs and returns
// what it has (fail-open: dedup is skipped for the batch, never blocking persistence).
func (c *crawler) lookupExistingV2(
	ctx context.Context,
	is []infoHashWithMetaInfo,
) map[protocol.InfoHashV2]protocol.ID {
	v2Set := make(map[protocol.InfoHashV2]struct{})

	for _, i := range is {
		if v2 := i.metaInfo.InfoHashV2; v2 != nil {
			v2Set[*v2] = struct{}{}
		}
	}

	existing := make(map[protocol.InfoHashV2]protocol.ID, len(v2Set))
	if len(v2Set) == 0 {
		return existing
	}

	values := make([]driver.Valuer, 0, len(v2Set))
	for v2 := range v2Set {
		values = append(values, v2)
	}

	t := c.dao.Torrent

	for start := 0; start < len(values); start += v2LookupChunkSize {
		end := min(start+v2LookupChunkSize, len(values))

		rows, err := t.WithContext(ctx).
			Select(t.InfoHash, t.InfoHashV2).
			Where(t.InfoHashV2.In(values[start:end]...)).
			Find()
		if err != nil {
			c.logger.Errorf("error looking up existing v2 infohashes: %s", err.Error())

			return existing
		}

		for _, row := range rows {
			if row.InfoHashV2 != nil {
				existing[*row.InfoHashV2] = row.InfoHash
			}
		}
	}

	return existing
}

// runPersistSources waits on the persistSources channel for scraped torrents, and persists sources
// (which includes discovery date, seeders and leechers) to the database in batches.
func (c *crawler) runPersistSources(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case scrapes := <-c.persistSources.Out():
			srcs := make([]*model.TorrentsTorrentSource, 0, len(scrapes))

			hashSet := make(map[protocol.ID]struct{}, len(scrapes))
			for _, s := range scrapes {
				if _, ok := hashSet[s.infoHash]; ok {
					continue
				}

				hashSet[s.infoHash] = struct{}{}

				if src, err := createTorrentSourceModel(s); err != nil {
					c.logger.Errorf("error creating torrent source model: %s", err.Error())
				} else {
					srcs = append(srcs, &src)
				}
			}

			if persistErr := persistScrapedTorrentSources(ctx, c.dao, srcs); persistErr != nil {
				c.logger.Errorf("error persisting torrent sources: %s", persistErr.Error())
			} else {
				c.persistedTotal.With(prometheus.Labels{"entity": "TorrentsTorrentSource"}).Add(float64(len(srcs)))
				c.logger.Debugw("persisted torrent sources", "count", len(srcs))
			}
		}
	}
}

func persistScrapedTorrentSources(
	ctx context.Context,
	q *dao.Query,
	srcs []*model.TorrentsTorrentSource,
) error {
	const batchSize = 100

	now := time.Now()
	db := q.Torrent.UnderlyingDB().WithContext(ctx)

	for start := 0; start < len(srcs); start += batchSize {
		end := min(start+batchSize, len(srcs))
		batch := srcs[start:end]

		b := strings.Builder{}
		args := make([]any, 0, len(batch)*8)

		_, _ = b.WriteString("INSERT INTO torrents_torrent_sources " +
			"(source, info_hash, seeders, leechers, published_at, seen_count, created_at, updated_at) ")
		_, _ = b.WriteString("SELECT v.source, decode(v.info_hash, 'hex'), v.seeders, v.leechers, " +
			"v.published_at, v.seen_count, v.created_at, v.updated_at FROM (VALUES ")

		for i, src := range batch {
			if i > 0 {
				_, _ = b.WriteString(",")
			}

			_, _ = b.WriteString(
				"(?,?,?::integer,?::integer,?::timestamptz,?::integer,?::timestamptz,?::timestamptz)",
			)

			args = append(
				args,
				src.Source,
				src.InfoHash.String(),
				src.Seeders,
				src.Leechers,
				src.PublishedAt,
				src.SeenCount,
				now,
				now,
			)
		}

		_, _ = b.WriteString(
			") AS v(source, info_hash, seeders, leechers, published_at, seen_count, created_at, updated_at) ",
		)
		_, _ = b.WriteString(
			"WHERE EXISTS (SELECT 1 FROM torrents t WHERE t.info_hash = decode(v.info_hash, 'hex')) ",
		)
		_, _ = b.WriteString("ON CONFLICT (info_hash, source) DO UPDATE SET " +
			"seeders = excluded.seeders, " +
			"leechers = excluded.leechers, " +
			// A scrape supplies counts. Keep an imported date, clearing only Go's zero
			// time on DHT sources from before 0.8.
			"published_at = NULLIF(torrents_torrent_sources.published_at, TIMESTAMPTZ '0001-01-01 00:00:00+00'), " +
			"updated_at = excluded.updated_at, " +
			"seen_count = torrents_torrent_sources.seen_count + 1")

		if err := db.Exec(b.String(), args...).Error; err != nil {
			return err
		}
	}

	return nil
}

func createTorrentSourceModel(
	result infoHashWithScrape,
) (model.TorrentsTorrentSource, error) {
	seeders := model.NewNullUint(uint(result.bfsd.ApproximatedSize()))
	leechers := model.NewNullUint(uint(result.bfpe.ApproximatedSize()))

	return model.TorrentsTorrentSource{
		Source:    "dht",
		InfoHash:  result.infoHash,
		Seeders:   seeders,
		Leechers:  leechers,
		SeenCount: 1,
	}, nil
}

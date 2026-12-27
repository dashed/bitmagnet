package search

import (
	"context"
	"database/sql"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/bitmagnet-io/bitmagnet/internal/database/query"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"gorm.io/gen/field"
	"gorm.io/gorm"
)

// TorrentsForProcessing reads the torrent, preloads and existing matches from
// one PostgreSQL snapshot. The classifier runs only after the connection is free.
func (s search) TorrentsForProcessing(
	ctx context.Context,
	hashes []protocol.ID,
	preloads func(*dao.Query) []field.RelationField,
) (TorrentInputs, error) {
	db := s.q.Torrent.UnderlyingDB().Session(&gorm.Session{NewDB: true, Initialized: true, Context: ctx})
	// A nested GORM transaction uses a savepoint and ignores the new isolation.
	if _, nested := db.Statement.ConnPool.(gorm.TxCommitter); nested {
		return TorrentInputs{}, gorm.ErrInvalidTransaction
	}

	var torrents TorrentInputs
	var contents TorrentContentResult
	err := db.Transaction(func(tx *gorm.DB) error {
		reader := search{q: dao.Use(tx)}

		var err error
		torrents.TorrentsWithMissingInfoHashesResult, err = reader.TorrentsWithMissingInfoHashes(
			ctx, hashes, query.Preload(preloads),
		)
		if err != nil {
			return err
		}

		contents, err = reader.TorrentContent(ctx,
			query.Where(TorrentContentInfoHashCriteria(hashes...)),
			HydrateTorrentContentContent(),
		)
		if err != nil {
			return err
		}

		torrents.Versions, err = ReadInputVersions(ctx, tx, hashes)
		if err != nil {
			return err
		}
		if len(torrents.Versions) != len(torrents.Torrents) {
			return errInputVersions
		}
		for i := range torrents.Torrents {
			if _, ok := torrents.Versions[torrents.Torrents[i].InfoHash]; !ok {
				return errInputVersions
			}
		}

		return nil
	}, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return TorrentInputs{}, err
	}

	for _, tc := range contents.Items {
		for i := range torrents.Torrents {
			torrent := &torrents.Torrents[i]
			if torrent.InfoHash == tc.InfoHash {
				torrent.Contents = append(torrent.Contents, tc.TorrentContent)
				break
			}
		}
	}

	return torrents, nil
}

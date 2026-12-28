package search

import (
	"context"
	"errors"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"gorm.io/gorm"
)

// TorrentInputs pairs the page with one version per present hash.
type TorrentInputs struct {
	TorrentsWithMissingInfoHashesResult
	Versions map[protocol.ID]InputVersion
}

// InputVersion identifies the rows used to classify one torrent. Like
// bitmagnet-blocking's InputVersion, it is for comparing two reads of one
// in-flight job. A missing hint or an empty set of matches has an empty field.
type InputVersion struct {
	Torrent  string
	Hint     string
	Contents string
}

const inputVersionsSQL = `SELECT t.info_hash, t.xmin::text AS torrent,
    coalesce((SELECT h.xmin::text FROM public.torrent_hints h
        WHERE h.info_hash = t.info_hash), '') AS hint,
    coalesce((SELECT string_agg(concat(c.id, '=', c.xmin), ' ' ORDER BY c.id)
        FROM public.torrent_contents c WHERE c.info_hash = t.info_hash), '') AS contents
    FROM public.torrents t WHERE t.info_hash = ANY($1::bytea[])`

var errInputVersions = errors.New("torrent inputs and versions disagree")

// ReadInputVersions reads the present hashes in the caller's transaction.
// It neither takes row locks nor decides which rows may be written.
func ReadInputVersions(
	ctx context.Context, tx *gorm.DB, hashes []protocol.ID,
) (map[protocol.ID]InputVersion, error) {
	if tx == nil || tx.Statement == nil {
		return nil, gorm.ErrInvalidTransaction
	}
	if tx.Error != nil {
		return nil, tx.Error
	}
	pool := tx.Statement.ConnPool
	if _, ok := pool.(gorm.TxCommitter); !ok {
		return nil, gorm.ErrInvalidTransaction
	}

	rows, err := pool.QueryContext(ctx, inputVersionsSQL, idValues(hashes))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	versions := make(map[protocol.ID]InputVersion, len(hashes))
	for rows.Next() {
		var raw []byte
		var v InputVersion
		if err := rows.Scan(&raw, &v.Torrent, &v.Hint, &v.Contents); err != nil {
			return nil, err
		}
		if len(raw) != len(protocol.ID{}) || v.Torrent == "" {
			return nil, errInputVersions
		}

		id := protocol.ID(raw)
		if _, found := versions[id]; found {
			return nil, errInputVersions
		}
		versions[id] = v
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return versions, nil
}

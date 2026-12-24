package query

import (
	"slices"

	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"gorm.io/gorm/clause"
)

// lastOrderColumns names, for a table, the columns that no two of its rows share.
var lastOrderColumns = map[string][]string{
	model.TableNameTorrentContent: {"id"},
	model.TableNameQueueJob:       {"id"},
	model.TableNameTorrentFile:    {"info_hash", "path"},
}

// totalOrder is the order that the caller asked for, and then the row's own key.
//
// PostgreSQL returns equal rows in any order, and in another one after an update. A client that reads
// page by page would then see some rows twice and others never.
//
// A caller that names no order gets none, and so no promise about pages. PostgreSQL can then stop at
// the first rows that match. For a word that is in millions of torrents, sorting them takes far longer.
func (b optionBuilder) totalOrder() []OrderByColumn {
	if len(b.orderBy) == 0 {
		return nil
	}

	columns := slices.Clone(b.orderBy)
	desc := columns[len(columns)-1].Desc

	for _, name := range lastOrderColumns[b.tableName] {
		columns = append(columns, OrderByColumn{
			OrderByColumn: clause.OrderByColumn{
				Column: clause.Column{Table: b.tableName, Name: name},
				Desc:   desc,
			},
		})
	}

	return columns
}

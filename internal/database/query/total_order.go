package query

import (
	"github.com/bitmagnet-io/bitmagnet/internal/model"
	"gorm.io/gorm/clause"
)

// lastOrderColumns names, for a table, a column that no two of its rows share.
var lastOrderColumns = map[string]string{
	model.TableNameTorrentContent: "id",
}

// totalOrder is the order that the caller asked for, and then the row's own key.
//
// PostgreSQL returns equal rows in any order, and in another one after an update. A client that reads
// page by page would then see some rows twice and others never.
//
// A caller that names no order gets none, and so no promise about pages. PostgreSQL can then stop at
// the first rows that match. For a word that is in millions of torrents, sorting them takes far longer.
func (b optionBuilder) totalOrder() []OrderByColumn {
	column, ok := lastOrderColumns[b.tableName]
	if !ok || len(b.orderBy) == 0 {
		return b.orderBy
	}

	return append(b.orderBy[:len(b.orderBy):len(b.orderBy)], OrderByColumn{
		OrderByColumn: clause.OrderByColumn{
			Column: clause.Column{Table: b.tableName, Name: column},
			Desc:   b.orderBy[len(b.orderBy)-1].Desc,
		},
	})
}

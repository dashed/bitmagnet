package persist

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// programLimitExceeded is what PostgreSQL answers if a value is too long for an index.
const programLimitExceeded = "54000"

// RefusedData returns the SQLSTATE if PostgreSQL has refused a value, so that the same rows would be
// refused again, and those without the value would not. It returns nothing for any other error, such as
// a lost connection.
func RefusedData(err error) string {
	var refused *pgconn.PgError
	if !errors.As(err, &refused) {
		return ""
	}

	// Class 22 is data exceptions, and class 23 is violated constraints.
	if strings.HasPrefix(refused.Code, "22") || strings.HasPrefix(refused.Code, "23") ||
		refused.Code == programLimitExceeded {
		return refused.Code
	}

	return ""
}

// InParts saves all. If the database refuses a value in them, each half is saved on its own, down to the
// one with that value: only that one is given up, and not the others with it. For n values there are at
// most 2n-1 calls of save, and at most 1+2*log2(n), rounded up, if one of them is refused. After any
// other error nothing is divided, since more calls would not help.
func InParts[T any](all []T, save func([]T) error, giveUp func([]T, error)) {
	err := save(all)
	if err == nil {
		return
	}

	if len(all) < 2 || RefusedData(err) == "" {
		giveUp(all, err)
		return
	}

	half := len(all) / 2
	InParts(all[:half], save, giveUp)
	InParts(all[half:], save, giveUp)
}

// withoutRefusedValues returns the same database, but a statement with a refused value isn't logged:
// the log line would have the values of all its rows, for each part of the batch again.
func withoutRefusedValues(q *dao.Query) *dao.Query {
	db := q.Torrent.UnderlyingDB()

	// The statement of db knows the table of torrents, and the other tables would get it with the session.
	// So the session starts with a new statement.
	return q.ReplaceDB(db.Session(&gorm.Session{
		NewDB:       true,
		Initialized: true,
		Logger:      quietLogger{db.Logger},
	}))
}

type quietLogger struct {
	logger.Interface
}

func (l quietLogger) Trace(ctx context.Context, begin time.Time, fc func() (string, int64), err error) {
	if RefusedData(err) == "" {
		l.Interface.Trace(ctx, begin, fc, err)
	}
}

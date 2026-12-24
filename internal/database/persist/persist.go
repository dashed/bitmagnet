// Package persist saves what nobody sends again.
package persist

import (
	"context"
	"errors"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/database/dao"
	"github.com/jackc/pgx/v5/pgconn"
	"go.uber.org/zap"
)

const (
	attempts = 3
	pause    = time.Second
)

// Transaction runs save in a transaction, and does so again after an error that may pass.
//
// A broken connection is one, and leaves open whether the transaction was committed. So save must
// change nothing when it meets its own rows.
//
// If PostgreSQL refuses a value, that is only returned and not logged.
func Transaction(
	ctx context.Context,
	logger *zap.SugaredLogger,
	query *dao.Query,
	save func(tx *dao.Query) error,
) error {
	for attempt := 1; ; attempt++ {
		err := withoutRefusedValues(query).Transaction(save)
		if err == nil || ctx.Err() != nil || attempt == attempts || !mayPass(err) {
			return err
		}

		logger.Warnw("running a transaction again", "attempt", attempt, "error", err)

		select {
		case <-ctx.Done():
			return err
		case <-time.After(pause):
		}
	}
}

// mayPass says whether the same transaction may succeed later. If PostgreSQL has refused what is in
// it, it never does.
func mayPass(err error) bool {
	var refused *pgconn.PgError
	if !errors.As(err, &refused) {
		return true
	}

	switch refused.Code[:2] {
	// The connection, a rollback such as a deadlock's, resources, a shutdown and the system.
	case "08", "40", "53", "57", "58":
		return true
	default:
		return false
	}
}

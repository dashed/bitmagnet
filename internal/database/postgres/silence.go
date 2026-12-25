package postgres

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// patience says for how long PostgreSQL may be silent while somebody waits for it.
type patience struct {
	// atWork must be longer than the longest statement that runs without [WithoutLimit].
	atWork time.Duration
	// atRest is for a connection that nobody has taken. The pool asks on it whether the server is still there before
	// it gives it away.
	atRest time.Duration
	// inTransaction is for how long we may be silent while a transaction is open. PostgreSQL keeps it. It must be longer
	// than the longest job of the queue, which may take ten minutes. Its server has a transaction open while the job
	// runs, and nobody else does anything between two statements that takes long.
	inTransaction time.Duration
}

var defaultPatience = patience{atWork: 10 * time.Minute, atRest: 10 * time.Second, inTransaction: 15 * time.Minute}

var errSilent = errors.New("PostgreSQL didn't answer within the time limit, " +
	"so it may or may not have done what it was asked for, a commit included")

type withoutLimit struct{}

// WithoutLimit is for statements that may honestly take longer than the limit, such as those of a migration.
func WithoutLimit(ctx context.Context) context.Context {
	return context.WithValue(ctx, withoutLimit{}, true)
}

// limitSilence makes the pool throw a connection away on which nothing arrives in time.
//
// A server that is gone may never say so, nor a proxy that has lost it. TCP doesn't notice as long as the proxy itself
// answers. The limit is here and not at each question, so that none can be forgotten.
func limitSilence(config *pgxpool.Config, limits patience) {
	dial := config.ConnConfig.DialFunc
	config.ConnConfig.DialFunc = func(ctx context.Context, network, address string) (net.Conn, error) {
		conn, err := dial(ctx, network, address)
		if err != nil {
			return nil, err
		}

		return &limitedConn{Conn: conn, limit: limits.atWork}, nil
	}
	config.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, fmt.Sprintf(endSilentTransactions, limits.inTransaction.Milliseconds()))
		return err
	}
	config.BeforeAcquire = func(_ context.Context, conn *pgx.Conn) bool {
		setLimit(conn, limits.atWork)
		return true
	}
	config.AfterRelease = func(conn *pgx.Conn) bool {
		setLimit(conn, limits.atRest)
		return true
	}
	config.ConnConfig.Tracer = lifter{limits}
}

// endSilentTransactions is for a server that isn't told that we have given up. It would keep the transaction open, and
// everybody else would wait for its locks. A shorter limit that the server has already stays.
const endSilentTransactions = `SELECT set_config(name, '%[1]d', false) FROM pg_settings
WHERE name = 'idle_in_transaction_session_timeout' AND (setting::bigint = 0 OR setting::bigint > %[1]d)`

// lifter gives a statement all the time it needs if its context says so. Whoever takes the connection may have another
// context than the statement, since database/sql hands connections on.
type lifter struct{ patience }

func (lifter) TraceQueryStart(ctx context.Context, conn *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	if ctx.Value(withoutLimit{}) != nil {
		setLimit(conn, 0)
	}

	return ctx
}

func (l lifter) TraceQueryEnd(ctx context.Context, conn *pgx.Conn, _ pgx.TraceQueryEndData) {
	if ctx.Value(withoutLimit{}) != nil {
		setLimit(conn, l.atWork)
	}
}

func setLimit(conn *pgx.Conn, limit time.Duration) {
	if limited, ok := underTLS(conn.PgConn().Conn()).(*limitedConn); ok {
		limited.mutex.Lock()
		defer limited.mutex.Unlock()

		limited.limit = limit
	}
}

func underTLS(conn net.Conn) net.Conn {
	if encrypted, ok := conn.(*tls.Conn); ok {
		return encrypted.NetConn()
	}

	return conn
}

// limitedConn gives up if nothing moves for as long as the limit. pgx sets deadlines too, once a context has ended, and
// the earlier one counts.
type limitedConn struct {
	net.Conn
	mutex sync.Mutex
	// limit is zero if there is none.
	limit time.Duration
	// readBy and writeBy are what pgx has set.
	readBy, writeBy time.Time
}

func (c *limitedConn) Read(b []byte) (int, error) {
	if err := c.set(nil); err != nil {
		return 0, err
	}

	n, err := c.Conn.Read(b)

	return n, c.explain(err, &c.readBy)
}

func (c *limitedConn) Write(b []byte) (int, error) {
	if err := c.set(nil); err != nil {
		return 0, err
	}

	n, err := c.Conn.Write(b)

	return n, c.explain(err, &c.writeBy)
}

func (c *limitedConn) SetDeadline(by time.Time) error {
	return c.set(func() { c.readBy, c.writeBy = by, by })
}

func (c *limitedConn) SetReadDeadline(by time.Time) error {
	return c.set(func() { c.readBy = by })
}

func (c *limitedConn) SetWriteDeadline(by time.Time) error {
	return c.set(func() { c.writeBy = by })
}

// set starts the time anew, after a change if there is one. It counts for a read that is waiting already, too.
func (c *limitedConn) set(change func()) error {
	c.mutex.Lock()
	defer c.mutex.Unlock()

	if change != nil {
		change()
	}

	var ours time.Time
	if c.limit > 0 {
		ours = time.Now().Add(c.limit)
	}

	return errors.Join(
		c.Conn.SetReadDeadline(earlier(c.readBy, ours)),
		c.Conn.SetWriteDeadline(earlier(c.writeBy, ours)),
	)
}

func earlier(one, other time.Time) time.Time {
	if one.IsZero() || (!other.IsZero() && other.Before(one)) {
		return other
	}

	return one
}

// explain tells our limit from a deadline of pgx. After a timeout pgx may go on using the connection, and what it reads
// next would be the answer to an earlier question. After any other error it closes it.
func (c *limitedConn) explain(err error, theirs *time.Time) error {
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		return err
	}

	c.mutex.Lock()
	defer c.mutex.Unlock()

	if !theirs.IsZero() && !time.Now().Before(*theirs) {
		return err
	}

	return errSilent
}

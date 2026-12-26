package postgres

import (
	"crypto/tls"
	"net"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	soon  = 100 * time.Millisecond
	later = 5 * soon
)

func newLimitedConn(t *testing.T, limit time.Duration) (*limitedConn, net.Conn) {
	t.Helper()

	ours, theirs := net.Pipe()

	t.Cleanup(func() {
		_ = ours.Close()
		_ = theirs.Close()
	})

	return &limitedConn{Conn: ours, limit: limit}, theirs
}

func TestSilenceEndsAtTheLimit(t *testing.T) {
	t.Parallel()

	conn, _ := newLimitedConn(t, soon)

	// Nobody reads what we send, and nobody answers.
	for name, wait := range map[string]func([]byte) (int, error){"write": conn.Write, "read": conn.Read} {
		_, err := wait(make([]byte, 1))
		require.ErrorIs(t, err, errSilent, name)
		// After a timeout, pgx would go on using the connection.
		require.NotErrorIs(t, err, os.ErrDeadlineExceeded, name)
	}
}

func TestALongAnswerIsNoSilence(t *testing.T) {
	t.Parallel()

	conn, server := newLimitedConn(t, later)

	go func() {
		for range 10 {
			time.Sleep(soon)

			_, _ = server.Write([]byte{1})
		}
	}()

	for range 10 {
		_, err := conn.Read(make([]byte, 1))
		require.NoError(t, err)
	}
}

func TestAnIdleConnectionCanStillBeUsed(t *testing.T) {
	t.Parallel()

	conn, server := newLimitedConn(t, later)

	for range 2 {
		go func() { _, _ = server.Write([]byte{1}) }()

		_, err := conn.Read(make([]byte, 1))
		require.NoError(t, err)

		time.Sleep(2 * later)
	}
}

func TestADeadlineOfPgxComesFirst(t *testing.T) {
	t.Parallel()

	conn, _ := newLimitedConn(t, time.Hour)

	// As when a context ends while pgx is waiting.
	time.AfterFunc(soon, func() { _ = conn.SetDeadline(time.Now()) })

	_, err := conn.Read(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)

	_, err = conn.Write(make([]byte, 1))
	require.ErrorIs(t, err, os.ErrDeadlineExceeded)
}

func TestALimitThatIsLiftedDoesNotCount(t *testing.T) {
	t.Parallel()

	conn, server := newLimitedConn(t, 0)

	time.AfterFunc(later, func() { _, _ = server.Write([]byte{1}) })

	_, err := conn.Read(make([]byte, 1))
	require.NoError(t, err)
}

func TestTheLimitIsFoundUnderTLS(t *testing.T) {
	t.Parallel()

	conn, _ := newLimitedConn(t, soon)

	require.Same(t, conn, underTLS(conn))
	//nolint:gosec // Nothing is sent.
	require.Same(t, conn, underTLS(tls.Client(conn, &tls.Config{InsecureSkipVerify: true})))
}

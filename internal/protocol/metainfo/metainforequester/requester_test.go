package metainforequester

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// request asks a peer on this machine for the metadata of infoHash. The peer sends the extension
// handshake and then the messages, whatever it is asked for.
func request(t *testing.T, infoHash protocol.ID, handshake string, messages ...string) (Response, error) {
	t.Helper()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)

	done := make(chan struct{})

	go func() {
		defer close(done)

		conn, err := listener.Accept()
		if err != nil {
			return
		}

		defer func() {
			_ = conn.Close()
		}()

		// Our own handshake has everything that the other side has to answer.
		hello := make([]byte, 68)
		if _, err := io.ReadFull(conn, hello); err != nil {
			return
		}

		_, _ = conn.Write(hello)
		_, _ = conn.Write(extensionMessage(0, handshake))

		for _, message := range messages {
			_, _ = conn.Write(extensionMessage(1, message))
		}

		// Until the other side is done.
		_, _ = io.Copy(io.Discard, conn)
	}()

	res, err := requester{
		timeout: 10 * time.Second,
		dialer:  &net.Dialer{},
	}.Request(context.Background(), infoHash, listener.Addr().(*net.TCPAddr).AddrPort())

	_ = listener.Close()

	<-done

	return res, err
}

func extensionMessage(id byte, body string) []byte {
	return append(uintToBigEndian4(uint(len(body)+2)), append([]byte{20, id}, body...)...)
}

func handshake(metadataSize int) string {
	return fmt.Sprintf("d1:md11:ut_metadatai1ee13:metadata_sizei%dee", metadataSize)
}

func data(piece int, bytes string) string {
	return fmt.Sprintf("d8:msg_typei1e5:piecei%dee%s", piece, bytes)
}

func TestRequest(t *testing.T) {
	t.Parallel()

	hashes := strings.Repeat("a", 40_000)
	info := "d6:lengthi65536000e4:name9:some name12:piece lengthi32768e6:pieces40000:" + hashes + "e"
	infoHash := protocol.ID(sha1.Sum([]byte(info)))

	for name, order := range map[string][]int{
		"in order":                            {0, 1, 2},
		"reversed":                            {1, 0, 2},
		"the last one, which is short, first": {2, 1, 0},
		"the last one in the middle":          {0, 2, 1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			messages := make([]string, 0, len(order))

			for _, piece := range order {
				end := min(len(info), (piece+1)*pieceSize)
				messages = append(messages, data(piece, info[piece*pieceSize:end]))
			}

			res, err := request(t, infoHash, handshake(len(info)), messages...)
			require.NoError(t, err)
			assert.Equal(t, "some name", res.Info.Name)
			assert.Equal(t, hashes, string(res.Info.Pieces))
		})
	}
}

func TestRequestRefuses(t *testing.T) {
	t.Parallel()

	const deep = 10*1024*1024 - 100

	hundred := strings.Repeat("x", 100)
	full := strings.Repeat("x", pieceSize)

	for name, c := range map[string]struct {
		handshake string
		messages  []string
	}{
		"a piece after the end":          {handshake(100), []string{data(1, hundred)}},
		"a piece far after the end":      {handshake(100), []string{data(999_999, hundred)}},
		"a piece before the start":       {handshake(100), []string{data(-1, hundred)}},
		"a piece whose offset overflows": {handshake(100), []string{data(1<<50, hundred)}},
		"a piece that reaches past the end": {handshake(pieceSize + 100), []string{
			data(1, strings.Repeat("x", pieceSize)),
		}},
		"a short piece before the last": {handshake(pieceSize + 100), []string{data(0, hundred)}},
		"a last piece that is too long": {handshake(pieceSize + 100), []string{data(1, hundred+"x")}},
		"a piece that comes twice":      {handshake(2*pieceSize + 100), []string{data(0, full), data(0, full)}},
		"a piece in the place of another": {handshake(2*pieceSize + 100), []string{
			data(0, full), data(0, full), data(2, hundred),
		}},
		"a deep handshake": {"d1:z" + strings.Repeat("l", deep), nil},
		"a deep header":    {handshake(100), []string{"d1:z" + strings.Repeat("l", deep)}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := request(t, protocol.ID{1}, c.handshake, c.messages...)
			require.Error(t, err)

			// A panic that was caught shows up as an error too. But the checks should have come first.
			var panicked interface{ Panicked() any }

			require.NotErrorAs(t, err, &panicked, "only the recover has stopped this: %s", err)
			// Nor should it be the connection that ends it.
			require.NotErrorIs(t, err, io.EOF)

			var netErr net.Error

			require.NotErrorAs(t, err, &netErr, "the connection has ended this: %s", err)
			require.NotContains(t, err.Error(), "wrong hash")
		})
	}
}

// failingWriter is the sending half of a connection that is closed for writing.
type failingWriter struct{ err error }

func (w failingWriter) Write([]byte) (int, error) {
	return 0, w.err
}

// A peer that never gets our extension handshake is given up at once. Nobody waits for its answer.
func TestExtensionHandshakeThatCannotBeSent(t *testing.T) {
	t.Parallel()

	errClosed := errors.New("closed for writing")
	answer := bytes.NewReader(extensionMessage(0, handshake(100)))
	unread := answer.Len()

	_, _, err := exHandshake(struct {
		io.Reader
		io.Writer
	}{answer, failingWriter{errClosed}})

	require.ErrorIs(t, err, errClosed)
	assert.Equal(t, unread, answer.Len(), "the answer was read")
}

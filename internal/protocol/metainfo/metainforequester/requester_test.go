package metainforequester

import (
	"bytes"
	"context"
	"crypto/sha1"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/anacrolix/torrent/peer_protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// request asks a peer on this machine for the metadata of infoHash. The peer sends the extension
// handshake and then the messages, whatever it is asked for.
func request(t *testing.T, infoHash protocol.ID, handshake string, messages ...string) (Response, error) {
	t.Helper()

	budget := untrusted.NewBudget(heldLimit)
	res, err := requestWithin(t, 10*time.Second, budget, infoHash, handshake, messages...)

	// What is held belongs to the response, and to nobody if there is none.
	assert.Equal(t, err == nil, budget.Held() > 0)
	res.Held.Release()
	assert.Zero(t, budget.Held())

	return res, err
}

func requestWithin(
	t *testing.T,
	timeout time.Duration,
	budget *untrusted.Budget,
	infoHash protocol.ID,
	handshake string,
	messages ...string,
) (Response, error) {
	t.Helper()

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return Response{}, err
	}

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

	res, err := requesterOfThisMachine(timeout, budget).Request(context.Background(), infoHash, listener.Addr().(*net.TCPAddr).AddrPort())

	_ = listener.Close()

	<-done

	return res, err
}

// requesterOfThisMachine asks peers on this machine too, which the door would refuse.
func requesterOfThisMachine(timeout time.Duration, budget *untrusted.Budget) requester {
	return requester{
		checks:  newInfoChecks(),
		timeout: timeout,
		dialer:  &net.Dialer{},
		budget:  budget,
		pass:    func(addr netip.AddrPort) (netip.AddrPort, error) { return addr, nil },
	}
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

func TestInfoHashChecks(t *testing.T) {
	t.Parallel()

	r := requesterOfThisMachine(time.Second, untrusted.NewBudget(heldLimit))
	expect := func(matched, mismatched float64) {
		t.Helper()
		require.InDelta(t, matched, testutil.ToFloat64(r.checks.matched), 0)
		require.InDelta(t, mismatched, testutil.ToFloat64(r.checks.mismatched), 0)
	}
	ask := func(hash protocol.ID, raw string) error {
		t.Helper()
		hello := append([]byte(peer_protocol.Protocol), myExBits[:]...)
		hello = append(hello, hash[:]...)
		hello = append(hello, r.clientID[:]...)
		answer := bytes.NewBuffer(hello)
		if raw != "" {
			answer.Write(extensionMessage(0, handshake(len(raw))))
			answer.Write(extensionMessage(1, data(0, raw)))
		}

		wire := struct {
			io.Reader
			io.Writer
		}{answer, io.Discard}
		res, err := r.exchange(context.Background(), wire, hash)
		res.Held.Release()
		require.Zero(t, r.budget.Held())

		return err
	}

	const good = "d6:lengthi131072e4:name8:a series12:piece lengthi16384e6:pieces0:e"
	const unreadable = "x"

	hash := protocol.ID(sha1.Sum([]byte(good)))
	expect(0, 0)
	require.Error(t, ask(hash, "")) // Nothing assembled.
	expect(0, 0)
	require.Error(t, ask(hash, unreadable))
	expect(0, 1)
	require.Error(t, ask(protocol.ID(sha1.Sum([]byte(unreadable))), unreadable))
	expect(1, 1)
	require.NoError(t, ask(hash, good))
	expect(2, 1)
}

func TestRequest(t *testing.T) {
	t.Parallel()

	const pieceSize = 16 * 1024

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
	full := strings.Repeat("x", 16*1024)
	wrongHash := map[string]bool{"what is not an info": true}

	for name, c := range map[string]struct {
		handshake string
		messages  []string
	}{
		"a piece after the end":          {handshake(100), []string{data(1, hundred)}},
		"a piece far after the end":      {handshake(100), []string{data(999_999, hundred)}},
		"a piece before the start":       {handshake(100), []string{data(-1, hundred)}},
		"a piece whose offset overflows": {handshake(100), []string{data(1<<50, hundred)}},
		"a piece that reaches past the end": {handshake(16*1024 + 100), []string{
			data(1, strings.Repeat("x", 16*1024)),
		}},
		"a deep handshake":              {"d1:z" + strings.Repeat("l", deep), nil},
		"a deep header":                 {handshake(100), []string{"d1:z" + strings.Repeat("l", deep)}},
		"a long string in a handshake":  {"d1:v134217727:", nil},
		"a long string in a header":     {handshake(100), []string{"d1:v134217727:"}},
		"a handshake that is no dict":   {"le", nil},
		"a handshake with an odd m":     {"d1:mi1e13:metadata_sizei100ee", nil},
		"a handshake with a long size":  {"d1:md11:ut_metadatai1ee13:metadata_size3:100e", nil},
		"a header with an odd number":   {handshake(100), []string{"d8:msg_typei1e5:piece1:0e" + hundred}},
		"a rejected piece":              {handshake(100), []string{"d8:msg_typei2e5:piecei0ee"}},
		"a piece that is too short":     {handshake(100), []string{data(0, hundred[:50])}},
		"a piece that is too long":      {handshake(100), []string{data(0, hundred+"x")}},
		"a short piece before the last": {handshake(16*1024 + 100), []string{data(0, hundred)}},
		"a last piece that is too long": {handshake(16*1024 + 100), []string{data(1, hundred+"x")}},
		"a piece that comes twice":      {handshake(2*16*1024 + 100), []string{data(0, full), data(0, full)}},
		"a piece in the place of another": {handshake(2*16*1024 + 100), []string{
			data(0, full), data(0, full), data(2, hundred),
		}},
		"what is not an info": {handshake(100), []string{data(0, hundred)}},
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
			require.Equal(t, wrongHash[name], strings.Contains(err.Error(), "wrong hash"))
		})
	}
}

// A peer may send other messages in between, and fields that we don't know.
func TestRequestPassesOverTheRest(t *testing.T) {
	t.Parallel()

	info := "d6:lengthi65536e4:name9:some name12:piece lengthi32768e6:pieces0:e"
	hash := protocol.ID(sha1.Sum([]byte(info)))
	unknown := "1:v" + "l" + strings.Repeat("le", 1_000) + "e"

	res, err := request(t, hash,
		"d1:md11:ut_metadatai1e6:ut_pexi2ee13:metadata_sizei"+fmt.Sprint(len(info))+"e"+unknown+"e",
		"d8:msg_typei0e5:piecei7ee",
		"d8:msg_typei1e5:piecei0e10:total_sizei"+fmt.Sprint(len(info))+"e"+unknown+"e"+info,
	)
	require.NoError(t, err)
	assert.Equal(t, "some name", res.Info.Name)
}

// before looks at something before the next reader has its turn.
type before func()

func (look before) Read([]byte) (int, error) {
	look()
	return 0, io.EOF
}

// What has arrived counts before more is read, so a peer cannot make us keep more than there is room for.
func TestPiecesTakeRoomAsTheyArrive(t *testing.T) {
	t.Parallel()

	const pieces = 5

	budget := untrusted.NewBudget(heldLimit)
	share := budget.Share()
	reached := 0

	readers := make([]io.Reader, 0, 2*pieces)

	for piece := range pieces {
		readers = append(readers, before(func() {
			reached++

			assert.Equal(t, 2*piece*pieceSize, budget.Held())
		}), bytes.NewReader(extensionMessage(1, data(piece, strings.Repeat("a", pieceSize)))))
	}

	metadata, err := readAllPieces(context.Background(), io.MultiReader(readers...), pieces*pieceSize, share)
	require.NoError(t, err)
	assert.Len(t, metadata, pieces*pieceSize)
	assert.Equal(t, pieces, reached)
	assert.Equal(t, 2*pieces*pieceSize, budget.Held())
}

func TestRequestWithoutRoom(t *testing.T) {
	t.Parallel()

	info := "d6:lengthi65536e4:name9:some name12:piece lengthi32768e6:pieces20000:" +
		strings.Repeat("p", 20_000) + "e"
	hash := protocol.ID(sha1.Sum([]byte(info)))
	messages := []string{data(0, info[:16*1024]), data(1, info[16*1024:])}

	// It never fits, neither the first piece nor the whole info.
	for _, limit := range []int{1_000, 140_000} {
		budget := untrusted.NewBudget(limit)
		_, err := requestWithin(t, 10*time.Second, budget, hash, handshake(len(info)), messages...)
		require.ErrorIs(t, err, untrusted.ErrNeverFits)
		assert.Zero(t, budget.Held())
	}

	// Two of these fit, the third waits until one is released.
	budget := untrusted.NewBudget(4 * 2 * len(info))

	first, err := requestWithin(t, 10*time.Second, budget, hash, handshake(len(info)), messages...)
	require.NoError(t, err)

	second, err := requestWithin(t, 10*time.Second, budget, hash, handshake(len(info)), messages...)
	require.NoError(t, err)

	released := time.AfterFunc(300*time.Millisecond, first.Held.Release)
	defer released.Stop()

	start := time.Now()
	third, err := requestWithin(t, 10*time.Second, budget, hash, handshake(len(info)), messages...)
	require.NoError(t, err)
	assert.Greater(t, time.Since(start), 200*time.Millisecond)

	second.Held.Release()
	third.Held.Release()
	assert.Zero(t, budget.Held())
}

// Whoever waits for room has no more time than others, neither for a piece nor for the whole info.
func TestWaitingForRoomEnds(t *testing.T) {
	t.Parallel()

	const limit = 1024 * 1024

	info := "d5:filesld6:lengthi5e4:pathl1:aeee4:name9:some name12:piece lengthi32768e6:pieces16000:" +
		strings.Repeat("p", 16_000) + "e"
	hash := protocol.ID(sha1.Sum([]byte(info)))

	for name, free := range map[string]int{"a piece": len(info), "the info": 2*len(info) + 100} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			budget := untrusted.NewBudget(limit)

			// The request is a large one, so it can only grow up to half of the budget.
			held := limit/2 - free

			for left := held; left > 0; left -= limit / 128 {
				require.NoError(t, budget.Share().Resize(context.Background(), min(left, limit/128)))
			}

			ended := make(chan error, 1)
			start := time.Now()

			go func() {
				_, err := requestWithin(t, time.Second, budget, hash,
					handshake(len(info)), data(0, info))
				ended <- err
			}()

			select {
			case err := <-ended:
				require.ErrorIs(t, err, untrusted.ErrNoRoom)
				assert.GreaterOrEqual(t, time.Since(start), time.Second)
				assert.Equal(t, held, budget.Held())
			case <-time.After(30 * time.Second):
				t.Fatal("it still waits")
			}
		})
	}
}

func message(body string) string {
	return string(uintToBigEndian4(uint(len(body)))) + body
}

// A peer that sends slowly has no more time than others, and holds nothing for what it only says that it will send.
func TestSlowPeer(t *testing.T) {
	t.Parallel()

	const (
		timeout = time.Second
		pause   = 50 * time.Millisecond
		pieces  = 600
	)

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, listener.Close()) })

	budget := untrusted.NewBudget(heldLimit)
	peerIsDone := make(chan int)

	go func() {
		conn, err := listener.Accept()
		if err != nil {
			peerIsDone <- 0
			return
		}

		hello := make([]byte, 68)
		_, _ = io.ReadFull(conn, hello)
		_, _ = conn.Write(hello)
		_, _ = conn.Write(extensionMessage(0, handshake(pieces*pieceSize)))

		sent, most := 0, 0

		for ; sent < pieces && err == nil; sent++ {
			time.Sleep(pause)

			most = max(most, budget.Held()-2*sent*pieceSize)
			_, err = conn.Write(extensionMessage(1, data(sent, strings.Repeat("a", pieceSize))))
		}

		_ = conn.Close()

		assert.Zero(t, most)
		peerIsDone <- sent
	}()

	start := time.Now()
	_, err = requesterOfThisMachine(timeout, budget).Request(context.Background(), protocol.ID{}, listener.Addr().(*net.TCPAddr).AddrPort())

	require.Error(t, err)
	assert.GreaterOrEqual(t, time.Since(start), timeout)
	assert.Zero(t, budget.Held())

	// It is cut off long before it has sent all.
	sent := <-peerIsDone
	assert.Greater(t, sent, 1)
	assert.Less(t, sent, pieces/2)
}

func TestReadExMessage(t *testing.T) {
	t.Parallel()

	long := "\x14\x01" + strings.Repeat("x", maxExMessageSize)
	others := message("") + message("\x05") + message("\x14") + message("\x05"+strings.Repeat("\xff", 200_000))

	for _, want := range []string{"\x14\x00", "\x14\x01some text", long} {
		wire := others + message(want)

		for name, reader := range map[string]io.Reader{
			"at once":      strings.NewReader(wire + "next"),
			"byte by byte": iotest.OneByteReader(strings.NewReader(wire + "next")),
			"in halves":    iotest.HalfReader(strings.NewReader(wire + "next")),
		} {
			got, err := readExMessage(reader)
			require.NoError(t, err, name)
			require.Equal(t, want, string(got), name)

			rest, err := io.ReadAll(reader)
			require.NoError(t, err, name)
			require.Equal(t, "next", string(rest), name)
		}

		// It ends before the last byte.
		_, err := readExMessage(strings.NewReader(wire[:len(wire)-1]))
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	}

	_, err := readExMessage(strings.NewReader(message(long + "x")))
	require.ErrorContains(t, err, "too long")

	_, err = readExMessage(strings.NewReader(string(uintToBigEndian4(maxMetadataSize + 1))))
	require.ErrorContains(t, err, "longer than max")
}

// offers remembers how much room it was given at most for what it still has to send.
type offers struct {
	io.Reader
	most int
}

func (o *offers) Read(p []byte) (int, error) {
	o.most = max(o.most, len(p))
	return o.Reader.Read(p)
}

func TestReadExMessageReservesNoRoomForClaims(t *testing.T) {
	t.Parallel()

	for _, kind := range []string{"\x14\x01", "\x05\x01"} {
		claimed := maxExMessageSize
		if kind[0] != 20 {
			claimed = maxMetadataSize
		}

		sent := string(uintToBigEndian4(uint(claimed))) + kind + "some bytes"
		reader := &offers{Reader: strings.NewReader(sent)}
		_, err := readExMessage(reader)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		assert.LessOrEqual(t, reader.most, 32*1024)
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

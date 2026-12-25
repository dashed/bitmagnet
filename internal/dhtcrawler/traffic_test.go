package dhtcrawler

import (
	"context"
	"crypto/sha1"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/netip"
	"strings"
	"testing"
	"time"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo/metainforequester"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// infoWithFiles returns the info of a torrent whose paths have 40 to 80 characters.
func infoWithFiles(seed int64, files int) string {
	const folder = "some folder"

	random := rand.New(rand.NewSource(seed))

	var b strings.Builder

	b.WriteString("d5:filesl")

	for i := range files {
		name := fmt.Sprintf("/%d-", i)
		name += strings.Repeat("x", 40+random.Intn(41)-len(folder)-len(name))
		_, _ = fmt.Fprintf(&b, "d6:lengthi%de4:pathl%d:%s%d:%see",
			random.Intn(10_000_000), len(folder), folder, len(name)-1, name[1:])
	}

	pieces := strings.Repeat("p", 20_000)
	_, _ = fmt.Fprintf(&b, "e4:name17:some name %07d", seed)
	_, _ = fmt.Fprintf(&b, "12:piece lengthi4194304e6:pieces%d:%se", len(pieces), pieces)

	return b.String()
}

// servePeer answers requests for the metadata as a peer does, on an address of this machine.
func servePeer(t *testing.T, addr string, info string) netip.AddrPort {
	t.Helper()

	listener, err := net.Listen("tcp4", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close() })

	message := func(id byte, body string) []byte {
		return append(binary.BigEndian.AppendUint32(nil, uint32(len(body)+2)), string([]byte{20, id})+body...)
	}

	answer := func(conn net.Conn) {
		defer func() { _ = conn.Close() }()

		hello := make([]byte, 68)
		if _, err := io.ReadFull(conn, hello); err != nil {
			return
		}

		_, _ = conn.Write(hello)
		_, _ = conn.Write(message(0, fmt.Sprintf("d1:md11:ut_metadatai1ee13:metadata_sizei%dee", len(info))))

		for piece := 0; piece*16*1024 < len(info); piece++ {
			part := info[piece*16*1024 : min(len(info), (piece+1)*16*1024)]
			_, _ = conn.Write(message(1, fmt.Sprintf("d8:msg_typei1e5:piecei%dee%s", piece, part)))
		}

		_, _ = io.Copy(io.Discard, conn)
	}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}

			go answer(conn)
		}
	}()

	return listener.Addr().(*net.TCPAddr).AddrPort()
}

// forgetful returns what the requester does, without the info. So the test only has to hold the shares. It asks
// until there is an answer, because this machine can be too busy for the time limits of a request. But it never
// asks again for want of memory.
type forgetful struct {
	metainforequester.Requester
	t *testing.T
}

func (f forgetful) Request(
	ctx context.Context,
	hash protocol.ID,
	addr netip.AddrPort,
) (metainforequester.Response, error) {
	for {
		res, err := f.Requester.Request(ctx, hash, addr)
		if err == nil || ctx.Err() != nil {
			res.ParsedInfo = metainfo.ParsedInfo{}
			return res, err
		}

		if errors.Is(err, untrusted.ErrNoRoom) || errors.Is(err, untrusted.ErrNeverFits) {
			f.t.Error(err)
			return res, err
		}

		f.t.Log("asks again:", err)
	}
}

// Three batches with five torrents of 30,000 files each fit into the memory at once, and nobody has to wait.
func TestBusyMinutesFit(t *testing.T) {
	t.Parallel()

	const batches, large, ordinary = 3, 5, 45

	requester := metainforequester.New(metainforequester.Params{
		Config: metainforequester.Config{RequestTimeout: time.Minute},
		Logger: zap.NewNop().Sugar(),
	})
	c, _ := replyCrawler(replies{})
	c.metainfoRequester = forgetful{Requester: requester.Requester, t: t}
	c.banningChecker = banAll{}
	c.requestMetaInfo = concurrency.NewBufferedConcurrentChannel[infoHashWithPeers](100, 5)
	c.persistTorrents = concurrency.NewBatchingChannel[infoHashWithMetaInfo](1_000, large+ordinary, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go c.runRequestMetaInfo(ctx)

	for i := range batches * (large + ordinary) {
		files := 1 + i%40
		if i%(large+ordinary) < large {
			files = 30_000
		}

		info := infoWithFiles(int64(i), files)
		c.requestMetaInfo.In() <- infoHashWithPeers{
			nodeHasPeersForHash: nodeHasPeersForHash{infoHash: sha1.Sum([]byte(info))},
			// Each has an address of its own, since there is a limit for how often we ask one.
			peers: []netip.AddrPort{servePeer(t, fmt.Sprintf("127.0.1.%d:0", i+1), info)},
		}
	}

	got := make([][]infoHashWithMetaInfo, 0, batches)

	for range batches {
		select {
		case batch := <-c.persistTorrents.Out():
			got = append(got, batch)
		case <-time.After(3 * time.Minute):
			t.Fatalf("batch %d is missing, held %d", len(got), requester.Budget.Held())
		}
	}

	t.Logf("held for %d batches: %d", batches, requester.Budget.Held())
	assert.Greater(t, requester.Budget.Held(), batches*large*30_000*700)
	assert.Zero(t, testutil.ToFloat64(requester.WaitsTotal))

	for _, batch := range got {
		assert.Len(t, batch, large+ordinary)

		for _, torrent := range batch {
			torrent.held.Release()
		}
	}

	assert.Zero(t, testutil.ToFloat64(requester.HeldBytes))
}

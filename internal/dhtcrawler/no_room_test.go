package dhtcrawler

import (
	"context"
	"encoding/binary"
	"errors"
	"net/netip"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/concurrency"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var errNoAnswer = errors.New("no answer")

func TestNoRoomIsAResultOfItsOwn(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		answers []error
		result  string
	}{
		"nobody has it":           {[]error{errNoAnswer, errNoAnswer}, "none"},
		"no room for one":         {[]error{errNoAnswer, untrusted.ErrNoRoom, errNoAnswer}, "no_room"},
		"the next one is smaller": {[]error{untrusted.ErrNoRoom, nil}, "found"},
	} {
		c, _ := replyCrawler(replies{})
		c.banningChecker = banAll{}
		asked := 0
		c.metainfoRequester = requesterFunc(func(context.Context) error {
			asked++
			return test.answers[asked-1]
		})

		_, err := c.doRequestMetaInfo(context.Background(), protocol.ID{}, numberedPeers(len(test.answers)))
		assert.Equal(t, test.answers[len(test.answers)-1] == nil, err == nil, name)
		assert.Equal(t, len(test.answers), asked, name)

		// Only the result that has been counted is there.
		assert.Equal(t, 1, testutil.CollectAndCount(c.peersAsked), name)
		c.peersAsked.DeleteLabelValues(test.result)
		assert.Zero(t, testutil.CollectAndCount(c.peersAsked), name)
	}
}

// There was no room for what a peer sent. That says nothing about the torrent, so its hash is taken again.
func TestHashWithoutRoomIsTakenAgain(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		err   error
		again bool
	}{{errNoAnswer, false}, {untrusted.ErrNoRoom, true}, {untrusted.ErrNeverFits, false}} {
		c, table := replyCrawler(replies{})
		c.metainfoRequester = requesterFunc(func(context.Context) error { return test.err })

		hash := protocol.ID{7}
		assert.False(t, c.ignoreHashes.testAndAdd(hash))
		_, err := c.doRequestMetaInfo(context.Background(), hash, numberedPeers(3))
		require.Error(t, err)

		assert.Equal(t, !test.again, c.ignoreHashes.testAndAdd(hash), test.err)
		assert.True(t, c.ignoreHashes.testAndAdd(hash), "only once")
		assert.Empty(t, table.got)
	}
}

// A get_peers query that was never sent because the node was busy says nothing about the torrent,
// so its hash is taken again on the next sample without dropping the node.
func TestBusyGetPeersHashIsTakenAgain(t *testing.T) {
	t.Parallel()

	for _, test := range []struct {
		err   error
		again bool
		drops bool
	}{
		{concurrency.ErrBusy, true, false},
		{errNoAnswer, false, true},
	} {
		c, table := replyCrawler(replies{err: test.err})
		hash := protocol.ID{8}
		req := nodeHasPeersForHash{
			infoHash: hash,
			node:     netip.MustParseAddrPort("198.51.100.8:6881"),
		}
		assert.False(t, c.ignoreHashes.testAndAdd(hash))
		_, err := c.requestPeersForHash(context.Background(), req)
		require.ErrorIs(t, err, test.err)

		assert.Equal(t, !test.again, c.ignoreHashes.testAndAdd(hash), test.err)
		assert.True(t, c.ignoreHashes.testAndAdd(hash), "only once")
		assert.Equal(t, test.drops, len(table.got) == 1, test.err)
	}
}

func TestHashesThatAreTakenAgainHaveALimit(t *testing.T) {
	t.Parallel()

	c, _ := replyCrawler(replies{})
	hash := func(i int) (id protocol.ID) {
		binary.BigEndian.PutUint32(id[:], uint32(i))
		return id
	}

	for i := range maxAgain {
		c.ignoreHashes.takeAgain(hash(i))
	}

	assert.Len(t, c.ignoreHashes.again, maxAgain)
	c.ignoreHashes.takeAgain(hash(maxAgain))
	assert.Len(t, c.ignoreHashes.again, 1)
	assert.False(t, c.ignoreHashes.testAndAdd(hash(maxAgain)))
	assert.Empty(t, c.ignoreHashes.again)
}

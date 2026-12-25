package dhtcrawler

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/metainfo"
	"github.com/bitmagnet-io/bitmagnet/internal/protocol/untrusted"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	errNoAnswer = errors.New("no answer")
	errRefused  = fmt.Errorf("%w: %w", metainfo.ErrRefused, metainfo.ErrTooLarge)
)

func TestNoRoomIsAResultOfItsOwn(t *testing.T) {
	t.Parallel()

	for name, test := range map[string]struct {
		// The peers after the last answer are not asked.
		answers []error
		result  string
	}{
		"refused by us":           {[]error{errNoAnswer, errRefused}, "refused"},
		"refused, after no room":  {[]error{untrusted.ErrNoRoom, errRefused}, "refused"},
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

		peers := len(test.answers)
		if test.result == "refused" {
			peers += 3
		}

		_, err := c.doRequestMetaInfo(context.Background(), protocol.ID{}, numberedPeers(peers))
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
	}{{errNoAnswer, false}, {untrusted.ErrNoRoom, true}, {errRefused, false}} {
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

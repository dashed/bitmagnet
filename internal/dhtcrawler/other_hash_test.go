package dhtcrawler

import (
	"context"
	"slices"
	"testing"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
	"github.com/stretchr/testify/assert"
)

// blockedHashes is a blocking.Manager that never answers wrongly.
type blockedHashes struct {
	hashes []protocol.ID
}

func (b *blockedHashes) Filter(_ context.Context, hashes []protocol.ID) ([]protocol.ID, error) {
	allowed := make([]protocol.ID, 0, len(hashes))

	for _, hash := range hashes {
		if !slices.Contains(b.hashes, hash) {
			allowed = append(allowed, hash)
		}
	}

	return allowed, nil
}

func (b *blockedHashes) Block(_ context.Context, hashes []protocol.ID, _ bool) error {
	b.hashes = append(b.hashes, hashes...)
	return nil
}

func (*blockedHashes) Flush(context.Context) error { return nil }

func TestHashesOfATorrent(t *testing.T) {
	t.Parallel()

	v2 := mkV2(0xAA)
	v1, short := mkPK(0x01), v2.ToShort()

	hybrid := func(asked protocol.ID) infoHashWithMetaInfo {
		item := infoHashWithMetaInfo{nodeHasPeersForHash: nodeHasPeersForHash{infoHash: asked}}
		item.metaInfo.InfoHashV1, item.metaInfo.InfoHashV2 = &v1, &v2

		return item
	}
	onlyV1, onlyV2 := hybrid(v1), hybrid(short)
	onlyV1.metaInfo.InfoHashV2 = nil
	onlyV2.metaInfo.InfoHashV1 = nil

	assert.Equal(t, []protocol.ID{v1, short}, hybrid(v1).hashes())
	assert.Equal(t, []protocol.ID{short, v1}, hybrid(short).hashes())
	assert.Equal(t, []protocol.ID{v1}, onlyV1.hashes())
	assert.Equal(t, []protocol.ID{short}, onlyV2.hashes())
}

package dhtcrawler

import (
	"context"
	"database/sql/driver"
	"strings"

	"github.com/bitmagnet-io/bitmagnet/internal/protocol"
)

// A torrent of versions 1 and 2 at once has two info hashes, and the DHT knows it under both. We save it once, under
// the hash that comes first. How that goes is in docs/dev/rust-rewrite/spec/torrent_two_names.spock.

// hashes returns all info hashes that the DHT knows the torrent under. The first is the one that we have asked for.
func (i infoHashWithMetaInfo) hashes() []protocol.ID {
	hashes := []protocol.ID{i.infoHash}

	if v1 := i.metaInfo.InfoHashV1; v1 != nil && *v1 != i.infoHash {
		hashes = append(hashes, *v1)
	}

	if v2 := i.metaInfo.InfoHashV2; v2 != nil && v2.ToShort() != i.infoHash {
		hashes = append(hashes, v2.ToShort())
	}

	return hashes
}

// savedUnderOtherHash returns those of the hashes that belong to a torrent which we have under its other hash. It
// doesn't matter whether we have its files: what comes for this hash would not be saved.
//
// The row of a torrent has its hash of version 1 and the whole one of version 2, of which the DHT uses the first 20
// bytes. So we look for the first one that is not smaller, and compare these. With the limits PostgreSQL reads one
// entry of an index for each hash. Without them it may decide to read the whole table.
func (c *crawler) savedUnderOtherHash(ctx context.Context, hashes []protocol.ID) (map[protocol.ID]struct{}, error) {
	saved := make(map[protocol.ID]struct{})
	if len(hashes) == 0 {
		return saved, nil
	}

	args := make([]any, 0, len(hashes))
	for _, hash := range hashes {
		args = append(args, hash)
	}

	var found []protocol.ID

	err := c.dao.Torrent.WithContext(ctx).UnderlyingDB().
		Raw(savedUnderOtherHashSQL(len(hashes)), args...).Scan(&found).Error
	if err != nil {
		return nil, err
	}

	for _, hash := range found {
		saved[hash] = struct{}{}
	}

	return saved, nil
}

func savedUnderOtherHashSQL(hashes int) string {
	return "SELECT asked.hash FROM (VALUES (?::bytea)" + strings.Repeat(", (?::bytea)", hashes-1) + ") AS asked(hash) " +
		"WHERE (SELECT true FROM torrents WHERE info_hash_v1 = asked.hash LIMIT 1) " +
		"OR substring((SELECT info_hash_v2 FROM torrents WHERE info_hash_v2 >= asked.hash " +
		"ORDER BY info_hash_v2 LIMIT 1) FROM 1 FOR 20) = asked.hash"
}

// withoutBlocked leaves out the torrents that are blocked under any of their hashes. Whoever deletes and blocks a
// torrent does it under the hash that it has here, and the triage only knows the hash that it was asked about. Without
// this the torrent would come back under the other one.
//
// The hash that we have asked for is blocked too, so that nobody is asked again.
//
// The filter takes about 1 of 1,000 hashes for a blocked one that isn't, and so a torrent with two hashes is left out
// wrongly about twice as often as one with a single hash. We accept that. But blocking also deletes the torrent, so
// that is not done if we have it.
func (c *crawler) withoutBlocked(ctx context.Context, is []infoHashWithMetaInfo) []infoHashWithMetaInfo {
	var hashes []protocol.ID
	for _, i := range is {
		hashes = append(hashes, i.hashes()...)
	}

	allowed, err := c.blockingManager.Filter(ctx, hashes)
	if err != nil {
		// The triage has left out already what is blocked under the hash that we have asked for.
		c.logger.Errorf("failed to filter the infohashes of torrents: %s", err)

		return is
	}

	isAllowed := make(map[protocol.ID]struct{}, len(allowed))
	for _, hash := range allowed {
		isAllowed[hash] = struct{}{}
	}

	var blocked []infoHashWithMetaInfo

	kept := make([]infoHashWithMetaInfo, 0, len(is))

	for _, i := range is {
		if allIn(isAllowed, i.hashes()) {
			kept = append(kept, i)
		} else {
			blocked = append(blocked, i)
		}
	}

	if len(blocked) > 0 {
		c.torrentsDropped.WithLabelValues("blocked").Add(float64(len(blocked)))
		c.blockIfNotSaved(ctx, blocked)
	}

	return kept
}

func (c *crawler) blockIfNotSaved(ctx context.Context, is []infoHashWithMetaInfo) {
	var hashes []driver.Valuer

	for _, i := range is {
		for _, hash := range i.hashes() {
			hashes = append(hashes, hash)
		}
	}

	rows, err := c.dao.Torrent.WithContext(ctx).
		Select(c.dao.Torrent.InfoHash).
		Where(c.dao.Torrent.InfoHash.In(hashes...)).
		Find()
	if err != nil {
		c.logger.Errorf("failed to search blocked torrents: %s", err)
		return
	}

	saved := make(map[protocol.ID]struct{}, len(rows))
	for _, row := range rows {
		saved[row.InfoHash] = struct{}{}
	}

	var toBlock []protocol.ID

	for _, i := range is {
		if !anyIn(saved, i.hashes()) {
			toBlock = append(toBlock, i.infoHash)
		}
	}

	if len(toBlock) == 0 {
		return
	}

	if err := c.blockingManager.Block(ctx, toBlock, false); err != nil {
		c.logger.Errorf("failed to block infohashes: %s", err)
	}
}

func anyIn(set map[protocol.ID]struct{}, hashes []protocol.ID) bool {
	for _, hash := range hashes {
		if _, ok := set[hash]; ok {
			return true
		}
	}

	return false
}

func allIn(set map[protocol.ID]struct{}, hashes []protocol.ID) bool {
	for _, hash := range hashes {
		if _, ok := set[hash]; !ok {
			return false
		}
	}

	return true
}

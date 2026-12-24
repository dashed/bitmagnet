-- +goose NO TRANSACTION
--
-- Drops the index online, so that nobody who writes torrent_contents waits for it.

-- +goose Up

-- Each entry of this btree index held the whole `episodes` value of a row, and an entry has room
-- for 2,704 bytes. A season of about 900 episodes is too much, so a torrent with such a hint
-- could never be saved, and it failed its whole job. No query needs the index: they look inside the
-- value with #> and @>, which a btree doesn't serve.
DROP INDEX CONCURRENTLY IF EXISTS torrent_contents_episodes_idx;

-- +goose Down

-- If a row has too many episodes by now, this fails. The invalid index that it leaves is dropped by
-- the next try.
DROP INDEX CONCURRENTLY IF EXISTS torrent_contents_episodes_idx;
CREATE INDEX CONCURRENTLY torrent_contents_episodes_idx ON torrent_contents (episodes);

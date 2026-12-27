-- The role of the DHT crawler in Rust, with the rights that its statements need and no others.
-- The program contains this file, and does not start if its role has less. `save_pg/rights.rs` of
-- bitmagnet-dht-crawler takes each right away once: then something fails, and the check notices it.
--
-- See process_torrent_batch.sql for how to use a file like this one.

CREATE ROLE {runtime} LOGIN PASSWORD 'test' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT USAGE ON SCHEMA public TO {runtime};

-- The migration that the crawler checks when it starts.
GRANT SELECT ON public.goose_db_version TO {runtime};

-- What it asks before it fetches a torrent, and what it saves. A torrent that exists gets the new name,
-- and what is known of its files. UPDATE is also what PostgreSQL wants for the lock of a scrape.
GRANT
  SELECT,
  INSERT,
  UPDATE (name, files_status, files_count, files_data, file_extensions, updated_at)
ON public.torrents TO {runtime};
GRANT INSERT ON public.torrent_files, public.torrent_pieces TO {runtime};
GRANT
  SELECT,
  INSERT,
  UPDATE (
    file_count, total_size, largest_file_size, extensions,
    has_video, has_subtitle, has_audio, compressed_bytes, updated_at
  )
ON public.torrent_file_summary TO {runtime};
GRANT
  SELECT,
  INSERT,
  UPDATE (seeders, leechers, published_at, updated_at, seen_count)
ON public.torrents_torrent_sources TO {runtime};

-- The jobs that classify what it has saved. It changes none. But it locks one that waits, and for that
-- PostgreSQL wants UPDATE of one column.
GRANT SELECT, INSERT, UPDATE (run_after) ON public.queue_jobs TO {runtime};

-- It blocks a torrent that somebody has blocked under its other hash. That deletes it, if it is there,
-- and a trigger keeps a record of the deletion, with the rights of whoever deletes.
GRANT DELETE ON public.torrents TO {runtime};
GRANT
  SELECT (info_hash),
  INSERT (info_hash, deleted_at),
  UPDATE (deleted_at)
ON public.deleted_torrents TO {runtime};

-- The filter of deleted torrents. Its large object belongs to the role that made it. If another role
-- did, the crawler needs SELECT and UPDATE on that object, and of the table only SELECT.
GRANT
  SELECT (key, oid),
  INSERT,
  UPDATE (oid, updated_at)
ON public.bloom_filters TO {runtime};

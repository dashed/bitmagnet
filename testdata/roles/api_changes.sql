-- The role that bitmagnet-api changes with, with the rights that its statements need and no others.
-- docs/dev/rust-rewrite/json-api.md says what it is for. The server reads with another role, and
-- without this one it refuses every change.
--
-- See process_torrent_batch.sql for how to use a file like this one.

CREATE ROLE {runtime} LOGIN PASSWORD 'test' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT USAGE ON SCHEMA public TO {runtime};

-- The server starts only if the schema is the one that it was told to expect.
GRANT SELECT ON public.goose_db_version TO {runtime};

-- A change locks its torrents, so that nobody deletes them meanwhile. For that PostgreSQL wants UPDATE
-- of one column.
GRANT SELECT (info_hash, created_at), UPDATE (updated_at), DELETE ON public.torrents TO {runtime};

-- A deletion also locks the sources of its torrents, which a crawler writes without a lock on those.
GRANT SELECT (info_hash, source), UPDATE (updated_at) ON public.torrents_torrent_sources TO {runtime};

-- A trigger on torrents keeps a record of each deletion, with the rights of whoever deletes.
GRANT
  SELECT (info_hash),
  INSERT (info_hash, deleted_at),
  UPDATE (deleted_at)
ON public.deleted_torrents TO {runtime};

-- The filter of deleted torrents. Its large object belongs to the role that made it. If that was
-- another one, as Go's, this role needs SELECT and UPDATE on that object too.
GRANT
  SELECT,
  INSERT,
  UPDATE (oid, updated_at)
ON public.bloom_filters TO {runtime};

GRANT SELECT, INSERT, DELETE ON public.torrent_tags TO {runtime};

-- Jobs: add them, make one due that waits, and purge.
GRANT
  SELECT,
  INSERT,
  UPDATE (status, retries, run_after, priority),
  DELETE
ON public.queue_jobs TO {runtime};
-- Durable receipts for bulk reprocess requests: never updated or deleted by the API.
GRANT SELECT, INSERT ON public.reprocess_batch_requests TO {runtime};
GRANT EXECUTE ON FUNCTION public.ensure_process_torrent_jobs(
  text[], timestamptz[], integer[], integer[], timestamptz, boolean, text
) TO {runtime};

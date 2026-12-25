-- The role that bitmagnet-api changes with, with the rights that its statements need and no others.
-- docs/dev/rust-rewrite/json-api.md says what it is for. The server reads with another role, and
-- without this one it refuses every change.
--
-- See process_torrent_batch.sql for how to use a file like this one.

CREATE ROLE {runtime} LOGIN PASSWORD 'test' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT USAGE ON SCHEMA public TO {runtime};

-- A change locks its torrents, so that nobody deletes them meanwhile. For that PostgreSQL wants UPDATE
-- of one column.
GRANT SELECT (info_hash), UPDATE (updated_at) ON public.torrents TO {runtime};
GRANT SELECT, INSERT, DELETE ON public.torrent_tags TO {runtime};

-- Jobs: add them, make one due that waits, and purge.
GRANT
  SELECT,
  INSERT,
  UPDATE (status, retries, run_after, priority),
  DELETE
ON public.queue_jobs TO {runtime};
GRANT EXECUTE ON FUNCTION public.ensure_process_torrent_jobs(
  text[], timestamptz[], integer[], integer[], timestamptz, boolean
) TO {runtime};

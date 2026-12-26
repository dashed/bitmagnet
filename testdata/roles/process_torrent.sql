-- The role of the process_torrent worker, with the rights that its statements need and no others.
-- No migration says what they are. The program contains this file, and does not start if its role has
-- less. The drivers run the worker with this file, so a statement that
-- needs one more right fails there. CONTRACT.md of bitmagnet-processor lists them for whoever
-- deploys the worker.
--
-- See process_torrent_batch.sql for how to use a file like this one.

CREATE ROLE {runtime} LOGIN PASSWORD 'test' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT USAGE ON SCHEMA public TO {runtime};

-- The migration that the worker checks when it starts.
GRANT SELECT ON public.goose_db_version TO {runtime};

-- Jobs: claim and settle them, and add those of a job that is split.
GRANT
  SELECT,
  INSERT,
  UPDATE (status, retries, ran_at, error, run_after)
ON public.queue_jobs TO {runtime};

-- Migration 46: the note that the handler of a job runs.
GRANT EXECUTE ON FUNCTION
  public.queue_job_start(text, uuid),
  public.queue_job_start_undone(text, uuid),
  public.queue_job_start_settled(text),
  public.queue_job_lost_claim(text),
  public.queue_job_pause(text, bigint)
TO {runtime};

-- What it reads of a torrent. A deletion locks the rows, and for that PostgreSQL wants UPDATE of one
-- column.
GRANT SELECT, DELETE, UPDATE (updated_at) ON public.torrents TO {runtime};
GRANT SELECT, UPDATE (updated_at) ON public.torrent_hints TO {runtime};
GRANT SELECT, UPDATE (updated_at) ON public.torrents_torrent_sources TO {runtime};

-- A trigger on torrents keeps a record of each deletion, with the rights of whoever deletes.
GRANT
  SELECT (info_hash),
  INSERT (info_hash, deleted_at),
  UPDATE (deleted_at)
ON public.deleted_torrents TO {runtime};

-- What it writes about a torrent. A row that exists keeps created_at and published_at.
GRANT
  SELECT,
  INSERT,
  DELETE,
  UPDATE (
    content_type, content_source, content_id, languages, episodes,
    video_resolution, video_source, video_codec, video_3d, video_modifier,
    release_group, updated_at, tsv, seeders, leechers, size, files_count
  )
ON public.torrent_contents TO {runtime};
GRANT
  SELECT,
  INSERT,
  UPDATE (
    title, release_date, release_year, adult, original_language, original_title,
    overview, runtime, popularity, vote_average, vote_count, updated_at, tsv
  )
ON public.content TO {runtime};
GRANT SELECT, INSERT ON
  public.content_attributes,
  public.content_collections,
  public.content_collections_content
TO {runtime};

-- The filter of deleted torrents. Its large object belongs to the role that made it. If another role
-- did, the worker needs SELECT and UPDATE on that object, and of the table only SELECT.
GRANT
  SELECT (key, oid),
  INSERT,
  UPDATE (oid, updated_at)
ON public.bloom_filters TO {runtime};

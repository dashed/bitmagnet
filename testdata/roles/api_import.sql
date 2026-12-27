-- Only for a disposable database in the HTTP tests. The reader gets bitmagnet-api/rights.sql.
CREATE ROLE {runtime} LOGIN PASSWORD 'test' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT USAGE ON SCHEMA public TO {runtime};

-- Schema admission, then the writes in bitmagnet-importer/src/rows.rs.
GRANT SELECT (id, version_id, is_applied) ON public.goose_db_version TO {runtime};
GRANT INSERT (key, name, created_at, updated_at) ON public.torrent_sources TO {runtime};

-- The conflict action locks an existing torrent and leaves it alone.
GRANT
  SELECT (info_hash, updated_at),
  INSERT (info_hash, name, size, private, files_status, created_at, updated_at),
  UPDATE (updated_at)
ON public.torrents TO {runtime};

GRANT
  SELECT (
    info_hash, content_type, content_source, content_id, title, release_year, languages,
    episodes, video_resolution, video_source, video_codec, video_3d, video_modifier,
    release_group, updated_at
  ),
  INSERT (
    info_hash, content_type, content_source, content_id, title, release_year, languages,
    episodes, video_resolution, video_source, video_codec, video_3d, video_modifier,
    release_group, created_at, updated_at
  ),
  UPDATE (
    content_type, content_source, content_id, title, release_year, languages, episodes,
    video_resolution, video_source, video_codec, video_3d, video_modifier, release_group, updated_at
  )
ON public.torrent_hints TO {runtime};

GRANT
  SELECT (source, info_hash, import_id, published_at, updated_at),
  INSERT (source, info_hash, import_id, published_at, created_at, updated_at),
  UPDATE (import_id, published_at, updated_at)
ON public.torrents_torrent_sources TO {runtime};

-- ensure_process_torrent_jobs runs with the caller's rights. Locking a waiting job
-- requires UPDATE on one column.
GRANT
  SELECT (fingerprint, status, run_after),
  INSERT (
    fingerprint, queue, status, payload, retries, max_retries, run_after,
    ran_at, error, deadline, archival_duration, created_at, priority
  ),
  UPDATE (run_after)
ON public.queue_jobs TO {runtime};

-- Least-privilege PostgreSQL role for the Rust process_torrent worker
-- (bitmagnet-process-torrent-worker), drafted from the statements it runs.
-- flags_on.sh's RUST_ROLE_SQL mode applies it to each database a Rust phase
-- runs in, as the owner, with
--   psql -v role=<name> -v lo_oid=<blocked_torrents large object> -f this file
-- The role is cluster-wide and created once; every GRANT is per database.
--
-- Statement → privilege (crate source in bitmagnet-rs/crates):
--   goose_db_version         SELECT          startup head gate (bitmagnet-db goose.rs)
--   queue_jobs               SELECT, UPDATE  admitted claim ... FOR UPDATE SKIP LOCKED, settle
--                                            processed/retry/failed (bitmagnet-queue)
--                            INSERT          retry republish: INSERT ... ON CONFLICT (fingerprint)
--                                            DO NOTHING RETURNING id (producer_pg.rs)
--   torrents                 SELECT          loader (load.rs, writer_load.rs); DELETE's WHERE
--                            DELETE          writer and blocking flush (persist.rs, blocking pg.rs);
--                                            ON DELETE CASCADE runs as the owner, so the child
--                                            tables need nothing
--   deleted_torrents         INSERT (info_hash, deleted_at), UPDATE (deleted_at), SELECT (info_hash)
--                                            torrents_deletion_audit, an AFTER DELETE trigger that
--                                            is not SECURITY DEFINER: INSERT ... ON CONFLICT
--                                            (info_hash) DO UPDATE SET deleted_at = now(). The
--                                            arbiter column needs SELECT: without it every
--                                            DELETE FROM torrents fails "permission denied"
--   torrent_hints            SELECT          loader
--   torrents_torrent_sources SELECT          loader (seeders, leechers, published_at)
--   torrent_contents         SELECT          loader; DELETE's WHERE id = ANY(...)
--                            INSERT, UPDATE  upsert ON CONFLICT (id) DO UPDATE
--                            DELETE          stale rows
--   content                  SELECT          loader, local search (bitmagnet-content-search)
--                            INSERT, UPDATE  upsert ON CONFLICT (type, source, id) DO UPDATE
--   content_attributes       SELECT, INSERT  local search; ON CONFLICT DO NOTHING
--   content_collections      SELECT, INSERT  local search; ON CONFLICT DO NOTHING
--   content_collections_content SELECT, INSERT  local search; ON CONFLICT DO NOTHING
--   torrent_tags             INSERT          ON CONFLICT DO NOTHING (nothing reads it)
--   bloom_filters            SELECT          the blocked_torrents row's oid
--   large object <lo_oid>    SELECT, UPDATE  lo_get, lo_put on the object Go created; Go and
--                                            the worker both write it in place, under the
--                                            same advisory lock, and never replace its oid
-- Not granted, because the worker never needs them: torrent_files (the loader
-- reads torrents.files_data only), queue_jobs DELETE (no GC), and every other
-- table. Nor bloom_filters INSERT or UPDATE: the worker writes that row only
-- when it is missing or its oid is NULL, and then creates a large object of its
-- own (lo_create) for Go to share. With the row Go created, as in production,
-- the worker only reads it; without the row, the worker's first deleting job
-- fails loudly instead of bootstrapping the filter.
-- Functions it calls (pg_advisory_xact_lock, hashtextextended, lo_get, lo_put)
-- and the queue_job_status type are usable through PostgreSQL's PUBLIC
-- defaults; USAGE on the type is granted anyway so the role keeps working where
-- PUBLIC's is revoked.

SELECT set_config('worker_role.name', :'role', false);

DO $do$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = current_setting('worker_role.name')) THEN
    EXECUTE format(
      'CREATE ROLE %I LOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS CONNECTION LIMIT 8',
      current_setting('worker_role.name'));
  END IF;
  EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I', current_database(), current_setting('worker_role.name'));
END
$do$;

GRANT USAGE ON SCHEMA public TO :"role";
GRANT USAGE ON TYPE public.queue_job_status TO :"role";

GRANT SELECT ON public.goose_db_version TO :"role";
GRANT SELECT, INSERT, UPDATE ON public.queue_jobs TO :"role";
GRANT SELECT, DELETE ON public.torrents TO :"role";
GRANT SELECT (info_hash), INSERT (info_hash, deleted_at), UPDATE (deleted_at) ON public.deleted_torrents TO :"role";
GRANT SELECT ON public.torrent_hints, public.torrents_torrent_sources TO :"role";
GRANT SELECT, INSERT, UPDATE, DELETE ON public.torrent_contents TO :"role";
GRANT SELECT, INSERT, UPDATE ON public.content TO :"role";
GRANT SELECT, INSERT ON public.content_attributes, public.content_collections,
  public.content_collections_content TO :"role";
GRANT INSERT ON public.torrent_tags TO :"role";
GRANT SELECT ON public.bloom_filters TO :"role";
GRANT SELECT, UPDATE ON LARGE OBJECT :lo_oid TO :"role";

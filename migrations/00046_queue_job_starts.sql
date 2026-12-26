-- +goose Up
-- +goose StatementBegin

-- A note for each job whose handler runs, so that a job whose process has died can
-- be told from one that nobody has tried.
--
-- A claim holds the row of its job in an open transaction. If the process dies, the
-- row is free again and as it was, and comes first again. If that happened each
-- time, no other job would get its turn. So a worker
-- commits a note before the handler starts, on another connection, and the settle
-- removes it. Whoever claims a job and finds the note of another claim knows that
-- this one is gone, as it would still hold the row. Then the job pauses, and no try
-- is counted.
-- docs/dev/rust-rewrite/spec/lost_claims.spock is the model.
--
-- job_id has no foreign key to queue_jobs, and must not get one. The check of a
-- foreign key locks the row of the job (FOR KEY SHARE). The worker's own claim has
-- that row locked, on its other connection, and waits for the note. PostgreSQL sees
-- only one of these two waits, so it would never end them.
-- The cleanup of finished jobs removes the notes of jobs that are gone instead.
--
-- The table is UNLOGGED. So the notes, two for each job, wait for no disk. After a
-- crash of PostgreSQL it is empty, and that is right: every claim has ended then, and
-- no handler is to blame. An immediate stop counts as a crash.

CREATE UNLOGGED TABLE public.queue_job_starts (
  job_id text NOT NULL,
  queue text NOT NULL,
  PRIMARY KEY (job_id, queue),
  -- The claim whose handler runs, or has run when its process died. NULL if there is
  -- none, and the row only says how often the job has paused.
  claim uuid,
  started_at timestamptz NOT NULL,
  -- Asking for the job once more ends its pause, but the next one is longer all the
  -- same, because this is here and not in queue_jobs.
  pauses integer NOT NULL DEFAULT 0 CHECK (pauses >= 0)
);

-- Each worker role gets just the five entry points for its queue. The common
-- statements run with the rights of their caller, the owner of the entry points.
--
-- Check the queue without locking the job. The connection that notes the start
-- would otherwise wait for the connection that holds the claim. Keep the queue
-- in the note too, so a deleted job's ID can never name another queue's note.
CREATE FUNCTION public.queue_job_note_queue(claimed text, expected_queue text)
RETURNS text
LANGUAGE plpgsql
STABLE
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  actual_queue text;
BEGIN
  SELECT job.queue INTO STRICT actual_queue
  FROM public.queue_jobs AS job
  WHERE job.id = claimed AND job.queue = expected_queue;
  RETURN actual_queue;
END;
$function$;

-- The caller names its claim so it can also undo a start when the reply is lost.
CREATE FUNCTION public.queue_job_start_for(claimed text, own_claim uuid, expected_queue text)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $function$
  INSERT INTO public.queue_job_starts (job_id, queue, claim, started_at)
  VALUES (claimed, public.queue_job_note_queue(claimed, expected_queue),
          own_claim, pg_catalog.clock_timestamp())
  ON CONFLICT (job_id, queue) DO UPDATE
    SET claim = excluded.claim, started_at = excluded.started_at;
$function$;

-- A live worker takes back its own note, leaving any later claim alone.
CREATE FUNCTION public.queue_job_start_undone_for(claimed text, own_claim uuid, expected_queue text)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  own_queue text := public.queue_job_note_queue(claimed, expected_queue);
BEGIN
  DELETE FROM public.queue_job_starts
  WHERE job_id = claimed AND queue = own_queue AND claim = own_claim AND pauses = 0;
  UPDATE public.queue_job_starts SET claim = NULL
  WHERE job_id = claimed AND queue = own_queue AND claim = own_claim;
END;
$function$;

-- In the same transaction that settles the job.
CREATE FUNCTION public.queue_job_start_settled_for(claimed text, expected_queue text)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  own_queue text := public.queue_job_note_queue(claimed, expected_queue);
BEGIN
  DELETE FROM public.queue_job_starts WHERE job_id = claimed AND queue = own_queue;
END;
$function$;

-- A statement after the claim sees the preceding transaction's settle too.
-- A worker in Go leaves its note. One older than the last settle says nothing.
CREATE FUNCTION public.queue_job_lost_claim_for(claimed text, expected_queue text)
RETURNS integer
LANGUAGE plpgsql
STABLE
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  own_queue text := public.queue_job_note_queue(claimed, expected_queue);
BEGIN
  RETURN (
    SELECT start.pauses
    FROM public.queue_job_starts AS start
    JOIN public.queue_jobs AS job ON job.id = start.job_id AND job.queue = start.queue
    WHERE start.job_id = claimed AND start.queue = own_queue AND start.claim IS NOT NULL
      AND (job.ran_at IS NULL OR job.ran_at < start.started_at)
  );
END;
$function$;

-- Keep the status and retries. Recheck the queue on the row we actually update.
CREATE FUNCTION public.queue_job_pause_for(claimed text, seconds bigint, expected_queue text)
RETURNS void
LANGUAGE plpgsql
VOLATILE
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  own_queue text := public.queue_job_note_queue(claimed, expected_queue);
BEGIN
  UPDATE public.queue_job_starts SET claim = NULL, pauses = pauses + 1
  WHERE job_id = claimed AND queue = own_queue;
  UPDATE public.queue_jobs
  SET run_after = pg_catalog.clock_timestamp() + pg_catalog.make_interval(secs => seconds)
  WHERE id = claimed AND queue = own_queue AND status IN ('pending', 'retry');
END;
$function$;

-- The five calls for process_torrent.
CREATE FUNCTION public.queue_job_start(claimed text, own_claim uuid)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_start_for(claimed, own_claim, 'process_torrent');
$function$;

CREATE FUNCTION public.queue_job_start_undone(claimed text, own_claim uuid)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_start_undone_for(claimed, own_claim, 'process_torrent');
$function$;

CREATE FUNCTION public.queue_job_start_settled(claimed text)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_start_settled_for(claimed, 'process_torrent');
$function$;

CREATE FUNCTION public.queue_job_lost_claim(claimed text)
RETURNS integer
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_lost_claim_for(claimed, 'process_torrent');
$function$;

CREATE FUNCTION public.queue_job_pause(claimed text, seconds bigint)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_pause_for(claimed, seconds, 'process_torrent');
$function$;

-- The five calls for process_torrent_batch.
CREATE FUNCTION public.process_torrent_batch_queue_job_start(claimed text, own_claim uuid)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_start_for(claimed, own_claim, 'process_torrent_batch');
$function$;

CREATE FUNCTION public.process_torrent_batch_queue_job_start_undone(claimed text, own_claim uuid)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_start_undone_for(claimed, own_claim, 'process_torrent_batch');
$function$;

CREATE FUNCTION public.process_torrent_batch_queue_job_start_settled(claimed text)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_start_settled_for(claimed, 'process_torrent_batch');
$function$;

CREATE FUNCTION public.process_torrent_batch_queue_job_lost_claim(claimed text)
RETURNS integer
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_lost_claim_for(claimed, 'process_torrent_batch');
$function$;

CREATE FUNCTION public.process_torrent_batch_queue_job_pause(claimed text, seconds bigint)
RETURNS void
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  SELECT public.queue_job_pause_for(claimed, seconds, 'process_torrent_batch');
$function$;

-- As in migration 40, and it also removes the notes of the jobs that it deletes, and of
-- those that somebody else has deleted.
CREATE OR REPLACE FUNCTION public.queue_delete_overdue_jobs()
RETURNS TABLE (deleted bigint, more boolean, oldest_overdue_seconds double precision)
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  WITH overdue AS MATERIALIZED (
    SELECT
      job.id,
      EXTRACT(epoch FROM pg_catalog.now() - finished.at)
        - EXTRACT(epoch FROM job.archival_duration) AS seconds
    FROM public.queue_jobs AS job
    CROSS JOIN LATERAL (
      SELECT COALESCE(job.ran_at, GREATEST(job.run_after, job.created_at)) AS at
    ) AS finished
    WHERE job.status IN ('processed', 'failed')
      AND pg_catalog.isfinite(finished.at)
      AND pg_catalog.now() - finished.at > job.archival_duration
    LIMIT 1000
    FOR UPDATE OF job SKIP LOCKED
  ), gone AS (
    DELETE FROM public.queue_jobs AS job
    USING overdue
    WHERE job.id = overdue.id
    RETURNING job.id, overdue.seconds
  ), forgotten AS (
    -- What another cleanup has locked is its own to remove, so the two never wait for each other.
    DELETE FROM public.queue_job_starts AS start
    WHERE (start.job_id, start.queue) IN (
      SELECT note.job_id, note.queue
      FROM public.queue_job_starts AS note
      WHERE note.job_id IN (SELECT gone.id FROM gone)
        OR NOT EXISTS (SELECT FROM public.queue_jobs AS job
                       WHERE job.id = note.job_id AND job.queue = note.queue)
      FOR UPDATE OF note SKIP LOCKED
    )
  )
  SELECT
    pg_catalog.count(*),
    pg_catalog.count(*) = 1000,
    GREATEST(pg_catalog.max(gone.seconds), 0)::pg_catalog.float8
  FROM gone;
$function$;

-- It runs with the rights of its owner, which need not be who made the new table.
-- Without these the cleanup would fail from here on.
DO $grant$
BEGIN
  EXECUTE pg_catalog.format(
    'GRANT SELECT, INSERT, UPDATE, DELETE ON public.queue_job_starts TO %I',
    (
      SELECT pg_catalog.pg_get_userbyid(proowner)
      FROM pg_catalog.pg_proc
      WHERE oid = 'public.queue_delete_overdue_jobs()'::pg_catalog.regprocedure
    )
  );
END;
$grant$;

REVOKE ALL ON FUNCTION
  public.queue_job_note_queue(text, text),
  public.queue_job_start_for(text, uuid, text),
  public.queue_job_start_undone_for(text, uuid, text),
  public.queue_job_start_settled_for(text, text),
  public.queue_job_lost_claim_for(text, text),
  public.queue_job_pause_for(text, bigint, text),
  public.queue_job_start(text, uuid),
  public.queue_job_start_undone(text, uuid),
  public.queue_job_start_settled(text),
  public.queue_job_lost_claim(text),
  public.queue_job_pause(text, bigint),
  public.process_torrent_batch_queue_job_start(text, uuid),
  public.process_torrent_batch_queue_job_start_undone(text, uuid),
  public.process_torrent_batch_queue_job_start_settled(text),
  public.process_torrent_batch_queue_job_lost_claim(text),
  public.process_torrent_batch_queue_job_pause(text, bigint)
FROM PUBLIC;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

CREATE OR REPLACE FUNCTION public.queue_delete_overdue_jobs()
RETURNS TABLE (deleted bigint, more boolean, oldest_overdue_seconds double precision)
LANGUAGE sql
VOLATILE
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
  WITH overdue AS MATERIALIZED (
    SELECT
      job.id,
      EXTRACT(epoch FROM pg_catalog.now() - finished.at)
        - EXTRACT(epoch FROM job.archival_duration) AS seconds
    FROM public.queue_jobs AS job
    CROSS JOIN LATERAL (
      SELECT COALESCE(job.ran_at, GREATEST(job.run_after, job.created_at)) AS at
    ) AS finished
    WHERE job.status IN ('processed', 'failed')
      AND pg_catalog.isfinite(finished.at)
      AND pg_catalog.now() - finished.at > job.archival_duration
    LIMIT 1000
    FOR UPDATE OF job SKIP LOCKED
  ), gone AS (
    DELETE FROM public.queue_jobs AS job
    USING overdue
    WHERE job.id = overdue.id
    RETURNING overdue.seconds
  )
  SELECT
    pg_catalog.count(*),
    pg_catalog.count(*) = 1000,
    GREATEST(pg_catalog.max(gone.seconds), 0)::pg_catalog.float8
  FROM gone;
$function$;

DROP FUNCTION public.process_torrent_batch_queue_job_pause(text, bigint);
DROP FUNCTION public.process_torrent_batch_queue_job_lost_claim(text);
DROP FUNCTION public.process_torrent_batch_queue_job_start_settled(text);
DROP FUNCTION public.process_torrent_batch_queue_job_start_undone(text, uuid);
DROP FUNCTION public.process_torrent_batch_queue_job_start(text, uuid);
DROP FUNCTION public.queue_job_pause(text, bigint);
DROP FUNCTION public.queue_job_lost_claim(text);
DROP FUNCTION public.queue_job_start_settled(text);
DROP FUNCTION public.queue_job_start_undone(text, uuid);
DROP FUNCTION public.queue_job_start(text, uuid);
DROP FUNCTION public.queue_job_pause_for(text, bigint, text);
DROP FUNCTION public.queue_job_lost_claim_for(text, text);
DROP FUNCTION public.queue_job_start_settled_for(text, text);
DROP FUNCTION public.queue_job_start_undone_for(text, uuid, text);
DROP FUNCTION public.queue_job_start_for(text, uuid, text);
DROP FUNCTION public.queue_job_note_queue(text, text);
DROP TABLE public.queue_job_starts;

-- +goose StatementEnd

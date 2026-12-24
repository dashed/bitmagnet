-- +goose Up
-- +goose StatementBegin

-- One batch of the cleanup of queue_jobs, for a role that has no DELETE on the
-- table. The caller chooses neither the jobs nor how many: a job goes if it is
-- finished and has been kept for its archival_duration.
-- docs/dev/rust-rewrite/spec/queue_cleanup.spock models this.
--
-- - It leaves a job that somebody has locked, such as another cleaner. A later
--   batch gets it.
-- - A job that was finished by hand can lack a ran_at. It counts from when it
--   could have run first.
-- - ran_at + archival_duration would fail for all jobs if one of them is to be
--   kept until after the last date that PostgreSQL has.
--
-- `more` says that the batch was full. `oldest_overdue_seconds` is by how much
-- the most overdue of its jobs was late, or 0 without one. It is only to be shown:
-- PostgreSQL has 360 days in a year when it compares two intervals, and 365.25
-- when it counts seconds.

CREATE FUNCTION public.queue_delete_overdue_jobs()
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

REVOKE ALL ON FUNCTION public.queue_delete_overdue_jobs() FROM PUBLIC;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP FUNCTION IF EXISTS public.queue_delete_overdue_jobs();

-- +goose StatementEnd

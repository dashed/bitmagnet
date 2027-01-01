-- +goose Up
-- +goose StatementBegin

-- Enforce legal retry-count transitions against the locked queue_jobs row in
-- every process_torrent_batch settlement capability (migration 30).
--
-- The rule matches Rust's settlement plan (bitmagnet-queue/src/settlement.rs):
--   - A pending job's first run keeps retries unchanged (never increments).
--   - A retry job's run increments retries by 1, provided 0 <= retries < 2^31 - 1
--     and 0 <= max_retries <= 2^31 - 1.
--   - Settling to retry additionally requires the resulting count to stay
--     strictly below max_retries.
--   - Settling to failed on a retry job also permits leaving retries unchanged
--     so expired or miscounted rows (negative or saturated counts) can be
--     terminated as failed without ever decrementing or skipping counts.
--
-- CREATE OR REPLACE retains the existing function owner and grants; PUBLIC
-- remains explicitly revoked.

CREATE OR REPLACE FUNCTION public.process_torrent_batch_settle_processed(
  job_id text,
  job_retries bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  current_status public.queue_job_status;
  current_retries bigint;
  current_max_retries bigint;
  expected_retries bigint;
  changed_rows bigint;
BEGIN
  SELECT
    job.status,
    job.retries::bigint,
    job.max_retries::bigint
  INTO current_status, current_retries, current_max_retries
  FROM public.queue_jobs AS job
  WHERE job.id = job_id
    AND job.queue = 'process_torrent_batch'
    AND job.status IN ('pending', 'retry')
  FOR UPDATE;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;

  IF current_retries < 0
     OR current_retries > 2147483647
     OR current_max_retries < 0
     OR current_max_retries > 2147483647 THEN
    RAISE EXCEPTION
      'process_torrent_batch job % has invalid stored counts (retries=%, max_retries=%)',
      job_id, current_retries, current_max_retries
      USING ERRCODE = '22023';
  END IF;

  IF current_status = 'pending'::public.queue_job_status THEN
    expected_retries := current_retries;
  ELSE
    IF current_retries >= 2147483647 THEN
      RAISE EXCEPTION
        'process_torrent_batch job % cannot increment retries from %',
        job_id, current_retries
        USING ERRCODE = '22023';
    END IF;
    expected_retries := current_retries + 1;
  END IF;

  IF job_retries IS DISTINCT FROM expected_retries THEN
    RAISE EXCEPTION
      'invalid retry transition for process_torrent_batch job %: status=%, retries=%, requested=%',
      job_id, current_status, current_retries, job_retries
      USING ERRCODE = '22023';
  END IF;

  UPDATE public.queue_jobs
  SET status = 'processed',
      retries = expected_retries,
      ran_at = pg_catalog.clock_timestamp()
  WHERE id = job_id
    AND queue = 'process_torrent_batch'
    AND status IN ('pending', 'retry');

  GET DIAGNOSTICS changed_rows = ROW_COUNT;
  IF changed_rows <> 1 THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;
END;
$function$;

CREATE OR REPLACE FUNCTION public.process_torrent_batch_settle_retry(
  job_id text,
  job_retries bigint,
  job_error text,
  delay_seconds bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  current_status public.queue_job_status;
  current_retries bigint;
  current_max_retries bigint;
  expected_retries bigint;
  changed_rows bigint;
BEGIN
  SELECT
    job.status,
    job.retries::bigint,
    job.max_retries::bigint
  INTO current_status, current_retries, current_max_retries
  FROM public.queue_jobs AS job
  WHERE job.id = job_id
    AND job.queue = 'process_torrent_batch'
    AND job.status IN ('pending', 'retry')
  FOR UPDATE;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;

  IF current_retries < 0
     OR current_retries > 2147483647
     OR current_max_retries < 0
     OR current_max_retries > 2147483647 THEN
    RAISE EXCEPTION
      'process_torrent_batch job % has invalid stored counts (retries=%, max_retries=%)',
      job_id, current_retries, current_max_retries
      USING ERRCODE = '22023';
  END IF;

  IF current_status = 'pending'::public.queue_job_status THEN
    expected_retries := current_retries;
  ELSE
    IF current_retries >= 2147483647 THEN
      RAISE EXCEPTION
        'process_torrent_batch job % cannot increment retries from %',
        job_id, current_retries
        USING ERRCODE = '22023';
    END IF;
    expected_retries := current_retries + 1;
  END IF;

  IF job_retries IS DISTINCT FROM expected_retries
     OR expected_retries >= current_max_retries THEN
    RAISE EXCEPTION
      'invalid retry transition for process_torrent_batch job %: status=%, retries=%, max_retries=%, requested=%',
      job_id, current_status, current_retries, current_max_retries, job_retries
      USING ERRCODE = '22023';
  END IF;

  UPDATE public.queue_jobs
  SET status = 'retry',
      retries = expected_retries,
      ran_at = pg_catalog.clock_timestamp(),
      error = job_error,
      run_after = pg_catalog.clock_timestamp()
        + pg_catalog.make_interval(secs => delay_seconds)
  WHERE id = job_id
    AND queue = 'process_torrent_batch'
    AND status IN ('pending', 'retry');

  GET DIAGNOSTICS changed_rows = ROW_COUNT;
  IF changed_rows <> 1 THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;
END;
$function$;

CREATE OR REPLACE FUNCTION public.process_torrent_batch_settle_failed(
  job_id text,
  job_retries bigint,
  job_error text
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  current_status public.queue_job_status;
  current_retries bigint;
  current_max_retries bigint;
  valid_transition boolean;
  changed_rows bigint;
BEGIN
  SELECT
    job.status,
    job.retries::bigint,
    job.max_retries::bigint
  INTO current_status, current_retries, current_max_retries
  FROM public.queue_jobs AS job
  WHERE job.id = job_id
    AND job.queue = 'process_torrent_batch'
    AND job.status IN ('pending', 'retry')
  FOR UPDATE;

  IF NOT FOUND THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;

  IF current_status = 'pending'::public.queue_job_status THEN
    valid_transition := job_retries IS NOT DISTINCT FROM current_retries;
  ELSE
    valid_transition :=
      job_retries IS NOT DISTINCT FROM current_retries
      OR (
        current_retries >= 0
        AND current_retries < 2147483647
        AND current_max_retries >= 0
        AND current_max_retries <= 2147483647
        AND job_retries IS NOT DISTINCT FROM (current_retries + 1)
      );
  END IF;

  IF NOT valid_transition THEN
    RAISE EXCEPTION
      'invalid retry transition for process_torrent_batch job %: status=%, retries=%, max_retries=%, requested=%',
      job_id, current_status, current_retries, current_max_retries, job_retries
      USING ERRCODE = '22023';
  END IF;

  UPDATE public.queue_jobs
  SET status = 'failed',
      retries = job_retries,
      ran_at = pg_catalog.clock_timestamp(),
      error = job_error
  WHERE id = job_id
    AND queue = 'process_torrent_batch'
    AND status IN ('pending', 'retry');

  GET DIAGNOSTICS changed_rows = ROW_COUNT;
  IF changed_rows <> 1 THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;
END;
$function$;

REVOKE ALL ON FUNCTION public.process_torrent_batch_settle_processed(text, bigint)
  FROM PUBLIC;
REVOKE ALL ON FUNCTION public.process_torrent_batch_settle_retry(text, bigint, text, bigint)
  FROM PUBLIC;
REVOKE ALL ON FUNCTION public.process_torrent_batch_settle_failed(text, bigint, text)
  FROM PUBLIC;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- Restore the exact migration-30 settlement bodies when rolling back.

CREATE OR REPLACE FUNCTION public.process_torrent_batch_settle_processed(
  job_id text,
  job_retries bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  changed_rows bigint;
BEGIN
  UPDATE public.queue_jobs
  SET status = 'processed',
      retries = job_retries,
      ran_at = pg_catalog.clock_timestamp()
  WHERE id = job_id
    AND queue = 'process_torrent_batch'
    AND status IN ('pending', 'retry');

  GET DIAGNOSTICS changed_rows = ROW_COUNT;
  IF changed_rows <> 1 THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;
END;
$function$;

CREATE OR REPLACE FUNCTION public.process_torrent_batch_settle_retry(
  job_id text,
  job_retries bigint,
  job_error text,
  delay_seconds bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  changed_rows bigint;
BEGIN
  UPDATE public.queue_jobs
  SET status = 'retry',
      retries = job_retries,
      ran_at = pg_catalog.clock_timestamp(),
      error = job_error,
      run_after = pg_catalog.clock_timestamp()
        + pg_catalog.make_interval(secs => delay_seconds)
  WHERE id = job_id
    AND queue = 'process_torrent_batch'
    AND status IN ('pending', 'retry');

  GET DIAGNOSTICS changed_rows = ROW_COUNT;
  IF changed_rows <> 1 THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;
END;
$function$;

CREATE OR REPLACE FUNCTION public.process_torrent_batch_settle_failed(
  job_id text,
  job_retries bigint,
  job_error text
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  changed_rows bigint;
BEGIN
  UPDATE public.queue_jobs
  SET status = 'failed',
      retries = job_retries,
      ran_at = pg_catalog.clock_timestamp(),
      error = job_error
  WHERE id = job_id
    AND queue = 'process_torrent_batch'
    AND status IN ('pending', 'retry');

  GET DIAGNOSTICS changed_rows = ROW_COUNT;
  IF changed_rows <> 1 THEN
    RAISE EXCEPTION 'process_torrent_batch job is not claimable: %', job_id
      USING ERRCODE = 'P0002';
  END IF;
END;
$function$;

REVOKE ALL ON FUNCTION public.process_torrent_batch_settle_processed(text, bigint)
  FROM PUBLIC;
REVOKE ALL ON FUNCTION public.process_torrent_batch_settle_retry(text, bigint, text, bigint)
  FROM PUBLIC;
REVOKE ALL ON FUNCTION public.process_torrent_batch_settle_failed(text, bigint, text)
  FROM PUBLIC;

-- +goose StatementEnd

-- +goose Up
-- +goose StatementBegin

-- Makes sure that once the calling transaction has committed, a job reads the
-- torrents of each of these process_torrent jobs. Whoever changes a torrent
-- calls this in the same transaction.
--
-- The queue takes no second active job with the same fingerprint, and that there
-- is one is not enough: it may be running, and have read the torrents before the
-- change. So for each job
--   1. insert it. If the queue takes it, done
--   2. otherwise look at it and its copies. If one waits, lock its row until the
--      transaction ends, so no worker claims it before. Done
--   3. otherwise each of them runs, or did so during the look. Insert the next
--      copy: the same payload under sha256(queue || payload || '#2'), then '#3'
--      and so on. If someone else was faster, go to 2
-- Returns how many jobs it added.
--
-- It always ends: after 100 copies of a job with 53400, and after 1,000 rounds of
-- 2 and 3 for one job with QJ001. The transaction has failed then.
--
-- - A payload comes as the exact text that Go and Rust hash. The stored jsonb is
--   normalized, and has another hash.
-- - An insert waits for a transaction that has added the same job and is still
--   open, so the jobs are taken in the order of their fingerprints.
-- - The transaction must not have claimed one of these jobs itself: it does not
--   notice its own lock, and would take the job for one that waits.
-- - Under READ COMMITTED each statement in here sees what others have committed
--   by then, since the function is VOLATILE. Under a stricter level a job that
--   has changed since the snapshot is a serialization failure.
--
-- It runs with the rights of its caller, who needs SELECT, INSERT and, for the
-- lock, UPDATE on one column of queue_jobs. So everyone may execute it: that gives
-- nobody a right they don't have. A SECURITY DEFINER function that calls it needs
-- those rights for its owner, and no grant of its own for this one.
-- docs/dev/rust-rewrite/spec/ensure_job.spock is the model.

CREATE FUNCTION public.ensure_process_torrent_jobs(
  job_payloads text[],
  job_run_afters timestamptz[],
  job_priorities integer[],
  job_max_retries integer[],
  shared_created_at timestamptz
)
RETURNS bigint
LANGUAGE plpgsql
VOLATILE
SECURITY INVOKER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  max_copies CONSTANT integer := 100;
  max_rounds CONSTANT integer := 1000;
  job record;
  copies text[];
  next_fingerprint text;
  one_waits boolean;
  rounds integer;
  added bigint := 0;
BEGIN
  IF job_payloads IS NULL
     OR job_run_afters IS NULL
     OR job_priorities IS NULL
     OR job_max_retries IS NULL THEN
    RAISE EXCEPTION 'job arrays must be non-null'
      USING ERRCODE = '22023';
  END IF;
  IF pg_catalog.array_ndims(job_payloads) > 1
     OR pg_catalog.array_ndims(job_run_afters) > 1
     OR pg_catalog.array_ndims(job_priorities) > 1
     OR pg_catalog.array_ndims(job_max_retries) > 1 THEN
    RAISE EXCEPTION 'job arrays must be one-dimensional'
      USING ERRCODE = '22023';
  END IF;
  IF pg_catalog.cardinality(job_payloads)
       <> pg_catalog.cardinality(job_run_afters)
     OR pg_catalog.cardinality(job_payloads)
       <> pg_catalog.cardinality(job_priorities)
     OR pg_catalog.cardinality(job_payloads)
       <> pg_catalog.cardinality(job_max_retries) THEN
    RAISE EXCEPTION 'job arrays must have equal cardinality'
      USING ERRCODE = '22023';
  END IF;
  IF pg_catalog.array_position(job_payloads, NULL) IS NOT NULL
     OR pg_catalog.array_position(job_run_afters, NULL) IS NOT NULL
     OR pg_catalog.array_position(job_priorities, NULL) IS NOT NULL
     OR pg_catalog.array_position(job_max_retries, NULL) IS NOT NULL THEN
    RAISE EXCEPTION 'job arrays must not contain null elements'
      USING ERRCODE = '22023';
  END IF;
  IF EXISTS (
    SELECT 1
    FROM pg_catalog.unnest(job_payloads) AS wanted(payload)
    WHERE NOT wanted.payload IS JSON OBJECT
  ) THEN
    RAISE EXCEPTION 'every job payload must be a JSON object'
      USING ERRCODE = '22023';
  END IF;
  IF shared_created_at IS NULL THEN
    RAISE EXCEPTION 'shared_created_at must be non-null'
      USING ERRCODE = '22023';
  END IF;

  FOR job IN
    SELECT
      wanted.*,
      pg_catalog.encode(
        pg_catalog.sha256(
          pg_catalog.convert_to('process_torrent' || wanted.payload, 'UTF8')
        ),
        'hex'
      ) COLLATE "C" AS fingerprint
    FROM ROWS FROM (
      pg_catalog.unnest(job_payloads),
      pg_catalog.unnest(job_run_afters),
      pg_catalog.unnest(job_priorities),
      pg_catalog.unnest(job_max_retries)
    ) AS wanted(payload, run_after, priority, max_retries)
    ORDER BY fingerprint
  LOOP
    copies := NULL;
    next_fingerprint := job.fingerprint;
    rounds := 0;

    LOOP
      INSERT INTO public.queue_jobs
        (
          fingerprint, queue, status, payload, retries, max_retries, run_after,
          ran_at, error, deadline, archival_duration, created_at, priority
        )
      VALUES
        (
          next_fingerprint,
          'process_torrent',
          'pending'::public.queue_job_status,
          job.payload::jsonb,
          0,
          job.max_retries,
          job.run_after,
          NULL,
          NULL,
          NULL,
          pg_catalog.make_interval(secs => 604800),
          shared_created_at,
          job.priority
        )
      ON CONFLICT (fingerprint) WHERE status IN ('pending', 'retry') DO NOTHING;
      IF FOUND THEN
        added := added + 1;
        EXIT;
      END IF;

      IF copies IS NULL THEN
        copies := ARRAY(
          SELECT
            CASE copy.number
              WHEN 1 THEN job.fingerprint
              ELSE pg_catalog.encode(
                pg_catalog.sha256(
                  pg_catalog.convert_to(
                    'process_torrent' || job.payload || '#' || copy.number::text,
                    'UTF8'
                  )
                ),
                'hex'
              )
            END
          FROM pg_catalog.generate_series(1, max_copies) AS copy(number)
          ORDER BY copy.number
        );
      END IF;

      -- Of several that wait, the one that is due first.
      WITH waiting AS (
        SELECT
        FROM public.queue_jobs
        WHERE fingerprint = ANY (copies)
          AND status IN ('pending', 'retry')
        ORDER BY run_after
        LIMIT 1
        FOR SHARE SKIP LOCKED
      )
      SELECT
        EXISTS (SELECT FROM waiting),
        (
          SELECT copy.fingerprint
          FROM pg_catalog.unnest(copies) WITH ORDINALITY
            AS copy(fingerprint, number)
          WHERE NOT EXISTS (
            SELECT
            FROM public.queue_jobs AS active
            WHERE active.fingerprint = copy.fingerprint
              AND active.status IN ('pending', 'retry')
          )
          ORDER BY copy.number
          LIMIT 1
        )
      INTO one_waits, next_fingerprint;
      EXIT WHEN one_waits;

      IF next_fingerprint IS NULL THEN
        RAISE EXCEPTION
          'process_torrent job % runs % times at once, which is the limit',
          job.fingerprint, max_copies
          USING ERRCODE = '53400';
      END IF;

      -- If the insert of the next round is refused too, another transaction has
      -- added that copy since this look. Contention can't do that 1,000 times in a
      -- row. So something drops the insert without an error, such as a trigger that
      -- returns NULL, and the caller must not keep its locks forever.
      rounds := rounds + 1;
      IF rounds = max_rounds THEN
        RAISE EXCEPTION
          'process_torrent job % is not in the queue after % rounds',
          job.fingerprint, max_rounds
          USING
            ERRCODE = 'QJ001',
            HINT = 'A trigger on queue_jobs may drop the insert.';
      END IF;
    END LOOP;
  END LOOP;
  RETURN added;
END;
$function$;

GRANT EXECUTE ON FUNCTION public.ensure_process_torrent_jobs(
  text[], timestamptz[], integer[], integer[], timestamptz
) TO PUBLIC;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- A copy that is still in the queue is a job like any other to the programs of
-- migration 37, which read its payload.
DROP FUNCTION IF EXISTS public.ensure_process_torrent_jobs(
  text[], timestamptz[], integer[], integer[], timestamptz
);

-- +goose StatementEnd

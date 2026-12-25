-- +goose Up
-- +goose StatementBegin

-- Lets a caller say that the job must be due as well, not only there: a user who
-- asks for a new classification does not mean the next try of a job that failed,
-- which can be hours away. ensure_process_torrent_jobs of migration 38 gets a last
-- argument for it. Without it, the function does what it did.
--
-- With due_now, a job that waits becomes what a new one would be: pending, with
-- all its tries, and due at the time and with the priority that the caller gives,
-- but never later than it was. It has to be pending, because workers take every
-- pending job before one that has failed. A job that runs is left alone, and gets
-- a copy as before.
--
-- It is only for what a person asks for. A new set of tries is right because
-- somebody wants to know the result now. A program that asked for it with each
-- change would keep a job that always fails from ever ending. So the crawler, the
-- importer and the workers leave the argument out, and their roles should not have
-- the rights that it needs.
--
-- That is in the look, under the lock that finds the job. A statement of its own
-- before or after the call is not enough: if another caller holds the job, it
-- passes it over, and the look takes the job as it is.
--
-- The row has changed then, so whoever asks for the same job meanwhile waits in
-- the insert until this transaction ends.
--
-- A default makes another function of it, so the old one goes first. Otherwise a
-- call without the argument would fit both. DROP takes the grant along.
--
-- The new statement needs UPDATE on status, retries, run_after and priority.
-- Callers that leave the argument out need nothing new.
-- docs/dev/rust-rewrite/spec/job_due_now.spock is the model.

DROP FUNCTION public.ensure_process_torrent_jobs(
  text[], timestamptz[], integer[], integer[], timestamptz
);

CREATE FUNCTION public.ensure_process_torrent_jobs(
  job_payloads text[],
  job_run_afters timestamptz[],
  job_priorities integer[],
  job_max_retries integer[],
  shared_created_at timestamptz,
  due_now boolean DEFAULT false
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
  IF due_now IS NULL THEN
    RAISE EXCEPTION 'due_now must be non-null'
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

      IF due_now THEN
        -- FOR UPDATE, not FOR SHARE: this changes the row. So one that another
        -- transaction holds counts as one that runs, also if it only waits, and
        -- there is a copy. Its holder may leave it due in hours.
        -- It never changes a job that runs: a worker has locked its row until the
        -- job has ended, and an ended one is not pending or retry.
        WITH waiting AS (
          SELECT id
          FROM public.queue_jobs
          WHERE fingerprint = ANY (copies)
            AND status IN ('pending', 'retry')
          ORDER BY run_after
          LIMIT 1
          FOR UPDATE SKIP LOCKED
        ),
        pulled AS (
          UPDATE public.queue_jobs AS one
          SET status = 'pending',
              retries = 0,
              run_after = LEAST(one.run_after, job.run_after),
              priority = LEAST(one.priority, job.priority)
          FROM waiting
          WHERE one.id = waiting.id
          RETURNING 1
        )
        SELECT
          EXISTS (SELECT FROM pulled),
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
      ELSE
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
      END IF;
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
  text[], timestamptz[], integer[], integer[], timestamptz, boolean
) TO PUBLIC;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- As in migration 38.
DROP FUNCTION public.ensure_process_torrent_jobs(
  text[], timestamptz[], integer[], integer[], timestamptz, boolean
);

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

-- What the driver of queue_cleanup.spock puts between the two cleaners and PostgreSQL. A cleaner is
-- known by the name of its connections, and has `drive` in front of its search path.
CREATE SCHEMA drive;
GRANT USAGE ON SCHEMA drive TO PUBLIC;

CREATE TABLE drive.cleaner (
  side text PRIMARY KEY,
  -- What time it is for this cleaner.
  now timestamptz NOT NULL DEFAULT '-infinity',
  -- The number of the sweep that it may make, and since when.
  permitted bigint NOT NULL DEFAULT 0,
  permitted_at timestamptz NOT NULL DEFAULT '-infinity',
  -- That sweep stops once its statement is done, and waits for the driver.
  held boolean NOT NULL DEFAULT false,
  mistake text NOT NULL DEFAULT ''
);
INSERT INTO drive.cleaner (side) VALUES ('Go'), ('Rust');

-- A backend may briefly report no wait event while its lock request is still queued.
-- Read the granted marker and the pending request from the same lock snapshot. The
-- two-key marker belongs to begin_sweep. The one-key barrier belongs to end_sweep.
-- Its bigint key sign-extends the 32-bit hash into the high word (classid).
CREATE VIEW drive.cleaner_locks AS
SELECT c.side, a.pid, a.backend_xid,
       bool_or(l.granted AND l.locktype = 'advisory' AND l.objsubid = 2 AND l.classid = 1
               AND l.mode = 'ShareLock' AND l.database = a.datid
               AND l.objid = hashtext(c.side)::oid) AS opened,
       bool_or(NOT l.granted AND l.locktype = 'advisory' AND l.objsubid = 1
               AND l.mode = 'ShareLock' AND l.database = a.datid
               AND l.classid = (hashtext(c.side) >> 31)::oid
               AND l.objid = hashtext(c.side)::oid) AS sweeping,
       bool_or(NOT l.granted AND l.locktype <> 'advisory') AS stuck,
       bool_or(NOT l.granted) AS waiting
FROM pg_stat_activity AS a
JOIN drive.cleaner AS c ON c.side = a.application_name
JOIN pg_locks AS l USING (pid)
WHERE a.datname = current_database()
GROUP BY c.side, a.pid, a.backend_xid;

-- The sweeps that have committed.
CREATE TABLE drive.sweeps (side text NOT NULL);
-- The sweeps that have begun, whatever became of them: a rollback does not turn a sequence back.
CREATE SEQUENCE drive."begun_Go";
CREATE SEQUENCE drive."begun_Rust";

CREATE FUNCTION drive.begun(side text) RETURNS bigint LANGUAGE sql VOLATILE
RETURN coalesce(pg_sequence_last_value(format('drive.%I', 'begun_' || side)::regclass), 0);

CREATE FUNCTION drive.cleaner() RETURNS drive.cleaner LANGUAGE sql VOLATILE SECURITY DEFINER
RETURN (SELECT c FROM drive.cleaner AS c WHERE c.side = current_setting('application_name'));

-- A sweep that the driver has not asked for fails, before it has done anything. So does one whose
-- statement began earlier, as it does not see what has changed since.
CREATE FUNCTION drive.begin_sweep() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  cleaner drive.cleaner := drive.cleaner();
BEGIN
  IF cleaner.side IS NULL OR pg_trigger_depth() > 1 THEN
    RETURN NULL;
  END IF;
  IF drive.begun(cleaner.side) >= cleaner.permitted OR statement_timestamp() < cleaner.permitted_at THEN
    RAISE EXCEPTION 'the driver has not asked % for a sweep', cleaner.side;
  END IF;
  -- PostgreSQL frees this once the sweep's transaction is over and its result is there to see. It comes
  -- first: a sweep that has begun and has no lock is over.
  PERFORM pg_advisory_xact_lock_shared(1, hashtext(cleaner.side));
  PERFORM nextval(format('drive.%I', 'begun_' || cleaner.side)::regclass);
  RETURN NULL;
END $$;

CREATE FUNCTION drive.end_sweep() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  cleaner drive.cleaner := drive.cleaner();
BEGIN
  IF cleaner.side IS NULL OR pg_trigger_depth() > 1 THEN
    RETURN NULL;
  END IF;
  IF cleaner.mistake = 'ignores-the-status' THEN
    DELETE FROM public.queue_jobs WHERE id IN (
      SELECT id FROM public.queue_jobs WHERE status IN ('pending', 'retry') FOR UPDATE SKIP LOCKED);
  END IF;
  INSERT INTO drive.sweeps (side) VALUES (cleaner.side);
  IF cleaner.held THEN
    PERFORM pg_advisory_xact_lock_shared(hashtext(cleaner.side));
  END IF;
  RETURN NULL;
END $$;

CREATE FUNCTION drive.delete_row() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
BEGIN
  RETURN CASE WHEN (drive.cleaner()).mistake = 'deletes-nothing' THEN NULL ELSE OLD END;
END $$;

CREATE TRIGGER drive_begin BEFORE DELETE ON public.queue_jobs
  FOR EACH STATEMENT EXECUTE FUNCTION drive.begin_sweep();
CREATE TRIGGER drive_end AFTER DELETE ON public.queue_jobs
  FOR EACH STATEMENT EXECUTE FUNCTION drive.end_sweep();
CREATE TRIGGER drive_row BEFORE DELETE ON public.queue_jobs
  FOR EACH ROW EXECUTE FUNCTION drive.delete_row();

-- The clock. A cleaner that asks for the time gets the one that the driver has set.
CREATE FUNCTION drive.now() RETURNS timestamptz LANGUAGE plpgsql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  cleaner drive.cleaner := drive.cleaner();
BEGIN
  RETURN CASE
    WHEN cleaner.side IS NULL THEN now()
    WHEN cleaner.mistake = 'deletes-at-the-cutoff' THEN cleaner.now + interval '1 microsecond'
    ELSE cleaner.now
  END;
END $$;

-- Go's statement finds it by the search path. Rust's function names PostgreSQL's own, so this one word
-- of it is changed. The rest of it, its owner and its grants stay.
DO $$
DECLARE
  sweep text := pg_get_functiondef('public.queue_delete_overdue_jobs()'::regprocedure);
BEGIN
  IF strpos(sweep, 'pg_catalog.now()') = 0 THEN
    RAISE EXCEPTION 'queue_delete_overdue_jobs() does not ask for the time';
  END IF;
  EXECUTE replace(sweep, 'pg_catalog.now()', 'drive.now()');
END $$;

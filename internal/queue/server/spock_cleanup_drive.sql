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

-- The clock. A cleaner that asks whether something is before now gets the answer for the time that
-- the driver has set. It has to ask for now, give or take a minute.
CREATE FUNCTION drive.is_before(what timestamptz, cutoff timestamptz) RETURNS boolean
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
  cleaner drive.cleaner := drive.cleaner();
BEGIN
  IF cleaner.side IS NULL THEN
    RETURN what < cutoff;
  END IF;
  IF cutoff NOT BETWEEN clock_timestamp() - interval '1 minute' AND clock_timestamp() + interval '1 minute' THEN
    RAISE EXCEPTION 'the cutoff % is not now', cutoff;
  END IF;
  IF cleaner.mistake = 'deletes-at-the-cutoff' THEN
    RETURN what <= cleaner.now;
  END IF;
  RETURN what < cleaner.now;
END $$;
CREATE OPERATOR drive.< (LEFTARG = timestamptz, RIGHTARG = timestamptz, FUNCTION = drive.is_before);

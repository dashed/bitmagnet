-- +goose Up
-- +goose StatementBegin

-- Exact daily torrent counts per (source, UTC day, updated) so the dashboard
-- can show the entire history ("All") by reading a few hundred rows instead of
-- scanning all of torrents_torrent_sources.
--
-- Sharded across 16 rows per (source, day, updated) keyed by backend PID so
-- concurrent crawler/importer saves on the same day update disjoint shard rows
-- without blocking each other, while every statement writes in canonical
-- (source, day, updated) order to stay deadlock-free.
--
-- Statement triggers maintain the counts in the transaction of every writer
-- (Rust crawler, Rust importer, Go, deletions, cascading deletes, and
-- TRUNCATE). They run as the owner so writer roles need no new table rights.
--
-- On an already-populated live database, this migration does not scan
-- torrents_torrent_sources while holding a table lock: ready stays false and
-- triggers append deltas keyed by pg_current_xact_id() until
-- CALL public.backfill_torrent_source_daily_counts() completes the online
-- REPEATABLE READ scan and brief atomic cutover. On an empty database (fresh
-- installs and test databases), ready becomes true immediately.
--
-- docs/dev/rust-rewrite/spec/daily_torrent_counts.spock is the model.

CREATE TABLE public.torrent_source_daily_counts (
  source  text     NOT NULL REFERENCES public.torrent_sources (key) ON DELETE CASCADE,
  day     date     NOT NULL,
  updated boolean  NOT NULL,
  shard   smallint NOT NULL CHECK (shard >= 0 AND shard < 16),
  count   bigint   NOT NULL,
  PRIMARY KEY (source, day, updated, shard)
);

CREATE TABLE public.torrent_source_daily_counts_state (
  one_row boolean PRIMARY KEY DEFAULT true CHECK (one_row),
  ready   boolean NOT NULL DEFAULT false
);

INSERT INTO public.torrent_source_daily_counts_state (one_row, ready)
VALUES (true, false);

-- Append-only delta staging used only while ready = false during the one-time
-- online first fill. Empty in steady state.
CREATE TABLE public.torrent_source_daily_counts_deltas (
  xid     xid8    NOT NULL,
  source  text    NOT NULL,
  day     date    NOT NULL,
  updated boolean NOT NULL,
  delta   bigint  NOT NULL
);

CREATE FUNCTION public.maintain_torrent_source_daily_counts()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  is_ready boolean;
  own_shard smallint := (pg_catalog.pg_backend_pid() & 15)::smallint;
BEGIN
  SELECT ready INTO STRICT is_ready
  FROM public.torrent_source_daily_counts_state
  WHERE one_row;

  IF TG_OP = 'INSERT' THEN
    IF is_ready THEN
      INSERT INTO public.torrent_source_daily_counts AS counts
        (source, day, updated, shard, count)
      SELECT
        r.source,
        (r.updated_at AT TIME ZONE 'UTC')::date AS day,
        (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
        own_shard,
        pg_catalog.count(*)::bigint AS delta
      FROM new_rows AS r
      GROUP BY 1, 2, 3
      ORDER BY 1, 2, 3
      ON CONFLICT (source, day, updated, shard) DO UPDATE
        SET count = counts.count + excluded.count;
    ELSE
      INSERT INTO public.torrent_source_daily_counts_deltas
        (xid, source, day, updated, delta)
      SELECT
        pg_catalog.pg_current_xact_id(),
        r.source,
        (r.updated_at AT TIME ZONE 'UTC')::date AS day,
        (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
        pg_catalog.count(*)::bigint AS delta
      FROM new_rows AS r
      GROUP BY 2, 3, 4;
    END IF;

  ELSIF TG_OP = 'DELETE' THEN
    IF is_ready THEN
      INSERT INTO public.torrent_source_daily_counts AS counts
        (source, day, updated, shard, count)
      SELECT
        d.source,
        d.day,
        d.updated,
        own_shard,
        d.delta
      FROM (
        SELECT
          r.source,
          (r.updated_at AT TIME ZONE 'UTC')::date AS day,
          (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
          -pg_catalog.count(*)::bigint AS delta
        FROM old_rows AS r
        GROUP BY 1, 2, 3
      ) AS d
      WHERE EXISTS (
        SELECT 1 FROM public.torrent_sources AS s WHERE s.key = d.source
      )
      ORDER BY 1, 2, 3
      ON CONFLICT (source, day, updated, shard) DO UPDATE
        SET count = counts.count + excluded.count;
    ELSE
      INSERT INTO public.torrent_source_daily_counts_deltas
        (xid, source, day, updated, delta)
      SELECT
        pg_catalog.pg_current_xact_id(),
        r.source,
        (r.updated_at AT TIME ZONE 'UTC')::date AS day,
        (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
        -pg_catalog.count(*)::bigint AS delta
      FROM old_rows AS r
      GROUP BY 2, 3, 4;
    END IF;

  ELSIF TG_OP = 'UPDATE' THEN
    IF is_ready THEN
      INSERT INTO public.torrent_source_daily_counts AS counts
        (source, day, updated, shard, count)
      SELECT
        d.source,
        d.day,
        d.updated,
        own_shard,
        d.delta
      FROM (
        SELECT
          source,
          day,
          updated,
          pg_catalog.sum(delta)::bigint AS delta
        FROM (
          SELECT
            r.source,
            (r.updated_at AT TIME ZONE 'UTC')::date AS day,
            (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
            -1::bigint AS delta
          FROM old_rows AS r
          UNION ALL
          SELECT
            r.source,
            (r.updated_at AT TIME ZONE 'UTC')::date AS day,
            (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
            1::bigint AS delta
          FROM new_rows AS r
        ) AS raw_deltas
        GROUP BY 1, 2, 3
        HAVING pg_catalog.sum(delta) <> 0
      ) AS d
      ORDER BY 1, 2, 3
      ON CONFLICT (source, day, updated, shard) DO UPDATE
        SET count = counts.count + excluded.count;
    ELSE
      INSERT INTO public.torrent_source_daily_counts_deltas
        (xid, source, day, updated, delta)
      SELECT
        pg_catalog.pg_current_xact_id(),
        source,
        day,
        updated,
        pg_catalog.sum(delta)::bigint AS delta
      FROM (
        SELECT
          r.source,
          (r.updated_at AT TIME ZONE 'UTC')::date AS day,
          (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
          -1::bigint AS delta
        FROM old_rows AS r
        UNION ALL
        SELECT
          r.source,
          (r.updated_at AT TIME ZONE 'UTC')::date AS day,
          (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
          1::bigint AS delta
        FROM new_rows AS r
      ) AS raw_deltas
      GROUP BY 2, 3, 4
      HAVING pg_catalog.sum(delta) <> 0;
    END IF;

  ELSIF TG_OP = 'TRUNCATE' THEN
    IF is_ready THEN
      DELETE FROM public.torrent_source_daily_counts;
    ELSE
      INSERT INTO public.torrent_source_daily_counts_deltas
        (xid, source, day, updated, delta)
      SELECT
        pg_catalog.pg_current_xact_id(),
        r.source,
        (r.updated_at AT TIME ZONE 'UTC')::date AS day,
        (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
        -pg_catalog.count(*)::bigint AS delta
      FROM public.torrents_torrent_sources AS r
      GROUP BY 2, 3, 4;
    END IF;
  END IF;

  RETURN NULL;
END;
$function$;

REVOKE ALL ON FUNCTION public.maintain_torrent_source_daily_counts() FROM PUBLIC;

CREATE TRIGGER torrents_torrent_sources_daily_counts_ins
  AFTER INSERT ON public.torrents_torrent_sources
  REFERENCING NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION public.maintain_torrent_source_daily_counts();

CREATE TRIGGER torrents_torrent_sources_daily_counts_upd
  AFTER UPDATE ON public.torrents_torrent_sources
  REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
  FOR EACH STATEMENT EXECUTE FUNCTION public.maintain_torrent_source_daily_counts();

CREATE TRIGGER torrents_torrent_sources_daily_counts_del
  AFTER DELETE ON public.torrents_torrent_sources
  REFERENCING OLD TABLE AS old_rows
  FOR EACH STATEMENT EXECUTE FUNCTION public.maintain_torrent_source_daily_counts();

CREATE TRIGGER torrents_torrent_sources_daily_counts_trunc
  BEFORE TRUNCATE ON public.torrents_torrent_sources
  FOR EACH STATEMENT EXECUTE FUNCTION public.maintain_torrent_source_daily_counts();

-- On an empty table, no first fill is needed: become ready immediately while
-- still holding SHARE ROW EXCLUSIVE from CREATE TRIGGER.
UPDATE public.torrent_source_daily_counts_state
SET ready = true
WHERE one_row
  AND NOT EXISTS (SELECT 1 FROM public.torrents_torrent_sources LIMIT 1);

-- Online first fill for an already-populated database. Invoke outside an
-- explicit transaction (`CALL public.backfill_torrent_source_daily_counts()`).
-- Phase 1 scans torrents_torrent_sources in REPEATABLE READ READ ONLY without
-- blocking concurrent writers. Phase 2 takes a brief ACCESS EXCLUSIVE lock on
-- torrent_source_daily_counts_state to wait out in-flight ready=false writers,
-- merges post-snapshot deltas, clears the staging table, and flips ready=true.
CREATE PROCEDURE public.backfill_torrent_source_daily_counts()
LANGUAGE plpgsql
AS $procedure$
DECLARE
  already_ready boolean;
  snap pg_catalog.pg_snapshot;
  base_sources text[];
  base_days date[];
  base_updated boolean[];
  base_counts bigint[];
BEGIN
  SELECT ready INTO STRICT already_ready
  FROM public.torrent_source_daily_counts_state
  WHERE one_row;
  IF already_ready THEN
    RETURN;
  END IF;

  COMMIT;
  SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY;

  snap := pg_catalog.pg_current_snapshot();

  SELECT
    pg_catalog.array_agg(s.source),
    pg_catalog.array_agg(s.day),
    pg_catalog.array_agg(s.updated),
    pg_catalog.array_agg(s.cnt)
  INTO base_sources, base_days, base_updated, base_counts
  FROM (
    SELECT
      r.source,
      (r.updated_at AT TIME ZONE 'UTC')::date AS day,
      (r.updated_at > r.created_at + INTERVAL '1 hour') AS updated,
      pg_catalog.count(*)::bigint AS cnt
    FROM public.torrents_torrent_sources AS r
    GROUP BY 1, 2, 3
  ) AS s;

  COMMIT;

  LOCK TABLE public.torrent_source_daily_counts_state IN ACCESS EXCLUSIVE MODE;

  SELECT ready INTO STRICT already_ready
  FROM public.torrent_source_daily_counts_state
  WHERE one_row;
  IF already_ready THEN
    COMMIT;
    RETURN;
  END IF;

  DELETE FROM public.torrent_source_daily_counts;

  INSERT INTO public.torrent_source_daily_counts (source, day, updated, shard, count)
  SELECT
    combined.source,
    combined.day,
    combined.updated,
    0::smallint AS shard,
    pg_catalog.sum(combined.delta)::bigint AS count
  FROM (
    SELECT b.source, b.day, b.updated, b.delta
    FROM pg_catalog.unnest(
      COALESCE(base_sources, ARRAY[]::text[]),
      COALESCE(base_days, ARRAY[]::date[]),
      COALESCE(base_updated, ARRAY[]::boolean[]),
      COALESCE(base_counts, ARRAY[]::bigint[])
    ) AS b(source, day, updated, delta)
    UNION ALL
    SELECT d.source, d.day, d.updated, d.delta
    FROM public.torrent_source_daily_counts_deltas AS d
    WHERE NOT pg_catalog.pg_visible_in_snapshot(d.xid, snap)
  ) AS combined
  WHERE EXISTS (
    SELECT 1 FROM public.torrent_sources AS ts WHERE ts.key = combined.source
  )
  GROUP BY 1, 2, 3
  HAVING pg_catalog.sum(combined.delta) <> 0
  ORDER BY 1, 2, 3;

  DELETE FROM public.torrent_source_daily_counts_deltas;

  UPDATE public.torrent_source_daily_counts_state
  SET ready = true
  WHERE one_row;

  COMMIT;
END;
$procedure$;

REVOKE ALL ON PROCEDURE public.backfill_torrent_source_daily_counts() FROM PUBLIC;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP PROCEDURE public.backfill_torrent_source_daily_counts();
DROP TRIGGER torrents_torrent_sources_daily_counts_trunc ON public.torrents_torrent_sources;
DROP TRIGGER torrents_torrent_sources_daily_counts_del ON public.torrents_torrent_sources;
DROP TRIGGER torrents_torrent_sources_daily_counts_upd ON public.torrents_torrent_sources;
DROP TRIGGER torrents_torrent_sources_daily_counts_ins ON public.torrents_torrent_sources;
DROP FUNCTION public.maintain_torrent_source_daily_counts();
DROP TABLE public.torrent_source_daily_counts_deltas;
DROP TABLE public.torrent_source_daily_counts_state;
DROP TABLE public.torrent_source_daily_counts;

-- +goose StatementEnd

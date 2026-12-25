-- +goose Up
-- +goose StatementBegin

-- Remembers how far deleted_torrents was pruned, so that a search index that is
-- further behind can tell that it has missed a deletion. Without this, it keeps
-- the torrent for good, and nothing says so.
--
-- The time is that of the newest row that was pruned. The oldest one that is left
-- does not tell: if nothing was ever pruned, the first deletion can be later than
-- an index is, which has missed nothing. If all rows were pruned, there is none.
--
-- Triggers write it, in the transaction of whoever prunes, so nobody can forget
-- it, and a rollback takes it back. They run as the owner, so that whoever may
-- delete these rows needs no new right.
-- docs/dev/rust-rewrite/spec/index_follow.spock is the model.

-- The followers read this table, so their role needs SELECT on it. This migration
-- grants nothing, on purpose: a grant to PUBLIC, or a function for everybody that
-- runs as the owner, would give every role one more right. Whoever checks a role
-- against an exact list of its rights, or for such functions, would refuse it.
CREATE TABLE public.deleted_torrents_pruned (
  one_row boolean PRIMARY KEY DEFAULT true CHECK (one_row),
  up_to timestamptz NOT NULL
);

-- No index holds a hash that has not 20 bytes, so none misses its deletion.
CREATE FUNCTION public.record_pruned_deletions()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
  newest timestamptz;
BEGIN
  IF TG_OP = 'TRUNCATE' THEN
    SELECT max(deleted_at) INTO newest
    FROM public.deleted_torrents
    WHERE octet_length(info_hash) = 20;
  ELSE
    SELECT max(deleted_at) INTO newest
    FROM pruned
    WHERE octet_length(info_hash) = 20;
  END IF;

  IF newest IS NOT NULL THEN
    INSERT INTO public.deleted_torrents_pruned AS known (up_to)
    VALUES (newest)
    ON CONFLICT (one_row) DO UPDATE
      SET up_to = GREATEST(known.up_to, excluded.up_to);
  END IF;
  RETURN NULL;
END;
$function$;

REVOKE ALL ON FUNCTION public.record_pruned_deletions() FROM PUBLIC;

CREATE TRIGGER deleted_torrents_pruned
  AFTER DELETE ON public.deleted_torrents
  REFERENCING OLD TABLE AS pruned
  FOR EACH STATEMENT EXECUTE FUNCTION public.record_pruned_deletions();

-- Before, because afterwards nobody knows which rows there were.
CREATE TRIGGER deleted_torrents_truncated
  BEFORE TRUNCATE ON public.deleted_torrents
  FOR EACH STATEMENT EXECUTE FUNCTION public.record_pruned_deletions();

-- What was pruned before this migration left no time. It was older than what is
-- left, so the oldest of those is late enough. It is too late only for an index
-- that is further behind than all of them, and that one is told to begin anew.
INSERT INTO public.deleted_torrents_pruned (up_to)
SELECT min(deleted_at)
FROM public.deleted_torrents
WHERE octet_length(info_hash) = 20
HAVING min(deleted_at) IS NOT NULL;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- A follower then works as before, and says that it cannot tell.
DROP TRIGGER deleted_torrents_truncated ON public.deleted_torrents;
DROP TRIGGER deleted_torrents_pruned ON public.deleted_torrents;
DROP FUNCTION public.record_pruned_deletions();
DROP TABLE public.deleted_torrents_pruned;

-- +goose StatementEnd

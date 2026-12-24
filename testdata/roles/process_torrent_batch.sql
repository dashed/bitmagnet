-- What the batch worker (bitmagnet-process-torrent-batch) may do, for tests that run it with these
-- rights and no others. Its own role calls functions and reaches no table. The functions belong to
-- another role, which has what they need and which nobody can log in as.
--
-- Whoever runs this puts the names of two new roles in the place of {owner} and {runtime}, and runs it
-- as a superuser in a migrated database. Roles are the whole server's: drop the database first, and then
-- both of them.

CREATE ROLE {owner} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
CREATE ROLE {runtime} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
GRANT USAGE ON SCHEMA public TO {owner}, {runtime};

GRANT SELECT, INSERT, UPDATE ON public.queue_jobs TO {owner};
GRANT SELECT ON public.torrents, public.torrent_contents TO {owner};
-- Only queue_delete_overdue_jobs() deletes jobs.
GRANT DELETE ON public.queue_jobs TO {owner};

ALTER FUNCTION public.process_torrent_batch_claim_job() OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_settle_processed(text, bigint) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_settle_retry(text, bigint, text, bigint) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_settle_failed(text, bigint, text) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_select_page(
  bytea, timestamptz, text[], boolean, boolean, bigint
) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_enqueue_plan(
  text[], timestamptz[], integer[], text, timestamptz, timestamptz
) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_status_counts() OWNER TO {owner};
ALTER FUNCTION public.queue_delete_overdue_jobs() OWNER TO {owner};

GRANT EXECUTE ON FUNCTION
  public.process_torrent_batch_claim_job(),
  public.process_torrent_batch_settle_processed(text, bigint),
  public.process_torrent_batch_settle_retry(text, bigint, text, bigint),
  public.process_torrent_batch_settle_failed(text, bigint, text),
  public.process_torrent_batch_select_page(
    bytea, timestamptz, text[], boolean, boolean, bigint
  ),
  public.process_torrent_batch_enqueue_plan(
    text[], timestamptz[], integer[], text, timestamptz, timestamptz
  ),
  public.process_torrent_batch_status_counts(),
  public.queue_delete_overdue_jobs()
TO {runtime};

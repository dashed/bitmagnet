-- The roles of the process_torrent_batch worker, with the rights that a deployment gives them.
--
-- Tests usually connect as a superuser, who may do everything. Then a right that the deployed
-- program lacks shows only in production. A test that runs the program with these roles finds it.
--
-- Run this as a superuser in a migrated database that is yours alone: it changes who owns the
-- functions. Roles belong to the whole server, so replace the names in braces with your own. To
-- clean up, drop the database first and then the roles.

-- Migration 30: the functions belong to a role that nobody connects with.
CREATE ROLE {owner} NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT USAGE ON SCHEMA public TO {owner};
GRANT USAGE ON TYPE public.queue_job_status TO {owner};
GRANT SELECT ON public.torrents, public.torrent_contents TO {owner};
GRANT SELECT, INSERT, UPDATE ON public.queue_jobs TO {owner};
-- Migration 40, the cleanup. Only queue_delete_overdue_jobs() deletes jobs.
GRANT DELETE ON public.queue_jobs TO {owner};
-- Migration 46: the notes of the jobs that run. The cleanup removes some of them too.
GRANT SELECT, INSERT, UPDATE, DELETE ON public.queue_job_starts TO {owner};

ALTER FUNCTION public.process_torrent_batch_claim_job() OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_settle_processed(text, bigint) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_settle_retry(text, bigint, text, bigint)
  OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_settle_failed(text, bigint, text) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_select_page(
  bytea, timestamptz, text[], boolean, boolean, bigint
) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_enqueue_plan(
  text[], timestamptz[], integer[], text, timestamptz, timestamptz
) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_status_counts() OWNER TO {owner};
ALTER FUNCTION public.queue_delete_overdue_jobs() OWNER TO {owner};
ALTER FUNCTION public.queue_job_note_queue(text, text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_start_for(text, uuid, text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_start_undone_for(text, uuid, text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_start_settled_for(text, text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_lost_claim_for(text, text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_pause_for(text, bigint, text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_start(text, uuid) OWNER TO {owner};
ALTER FUNCTION public.queue_job_start_undone(text, uuid) OWNER TO {owner};
ALTER FUNCTION public.queue_job_start_settled(text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_lost_claim(text) OWNER TO {owner};
ALTER FUNCTION public.queue_job_pause(text, bigint) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_queue_job_start(text, uuid) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_queue_job_start_undone(text, uuid) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_queue_job_start_settled(text) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_queue_job_lost_claim(text) OWNER TO {owner};
ALTER FUNCTION public.process_torrent_batch_queue_job_pause(text, bigint) OWNER TO {owner};

-- The program itself reads and writes no table.
CREATE ROLE {runtime} LOGIN PASSWORD 'test' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;

GRANT USAGE ON SCHEMA public TO {runtime};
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
  public.queue_delete_overdue_jobs(),
  public.process_torrent_batch_queue_job_start(text, uuid),
  public.process_torrent_batch_queue_job_start_undone(text, uuid),
  public.process_torrent_batch_queue_job_start_settled(text),
  public.process_torrent_batch_queue_job_lost_claim(text),
  public.process_torrent_batch_queue_job_pause(text, bigint)
TO {runtime};

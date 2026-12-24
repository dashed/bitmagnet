-- +goose NO TRANSACTION
--
-- Drop and build the index online, as 00027 does: the queue is written to all
-- the time. A failed concurrent build can leave an invalid index behind;
-- dropping the known name first makes a goose retry self-healing.

-- +goose Up

-- Nothing searches the payload of a job. Every statement chooses jobs by queue,
-- status, id, priority or a time, and has another index for that. This one held
-- every info hash of every job, and each insert and each settle wrote all of
-- them again.
DROP INDEX CONCURRENTLY IF EXISTS queue_jobs_queue_payload_idx;

-- +goose Down

DROP INDEX CONCURRENTLY IF EXISTS queue_jobs_queue_payload_idx;
CREATE INDEX CONCURRENTLY queue_jobs_queue_payload_idx
  ON queue_jobs USING gin (queue, payload);

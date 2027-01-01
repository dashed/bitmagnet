-- +goose Up
-- +goose StatementBegin

-- Durable receipts for bulk reprocess requests (`POST /api/queue/reprocess`).
-- Preserves request identity and the original `updated_before` cutoff after the
-- settled `queue_jobs` row is removed by `queue_delete_overdue_jobs()` or operator
-- `POST /api/queue/purge`, so replaying the same `request_id` never enqueues a
-- second batch job with a later cutoff.

CREATE TABLE public.reprocess_batch_requests (
  request_id text PRIMARY KEY,
  updated_before timestamptz NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE IF EXISTS public.reprocess_batch_requests;

-- +goose StatementEnd

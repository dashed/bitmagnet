use bitmagnet_queue::{
    AdmittedConsumeOutcome, Claim, JobVerdict, QueuePgError, QueueStore, PROCESS_TORRENT_BATCH,
};
use chrono::Utc;

use crate::consume::consume;

/// The next `process_torrent_batch` job, as its worker runs it.
pub(crate) async fn run_batch(
    store: &QueueStore,
    now: impl FnMut() -> chrono::DateTime<Utc> + Send,
) -> Result<AdmittedConsumeOutcome, QueuePgError> {
    consume(
        store,
        Claim::Next(PROCESS_TORRENT_BATCH),
        |job| async move {
            let planned = store.plan_process_torrent_batch_with_clock(&job.payload, now);
            match planned.await {
                Ok(batch) => JobVerdict::Enqueue(batch),
                Err(error) => JobVerdict::Fail(error.to_string()),
            }
        },
    )
    .await
}

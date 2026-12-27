//! Eligibility is absent from both the model and the normalized queue rows.
//! Observe the actual schedule before another poll, including the jobs that
//! follow a partial success. These scenarios have no concurrent torrent edits.

use super::{jobs, Objection, Recorder, Sides};
use serde_json::Value;
use sqlx::{Connection, PgConnection};
use std::collections::BTreeMap;

const MOVED: &str = "the worker moved a waiting job";
const DELAYED: &str = "a new job is not due after the poll";
const BACKOFF: &str = "a first retry does not wait for its backoff";

impl Sides {
    pub(super) fn schedule(
        &self,
        recorder: &Recorder,
        before: &BTreeMap<String, Value>,
    ) -> Option<Objection> {
        let after = jobs(recorder);
        let mut check = Vec::new();
        let mut pending = 0_u32;
        for (id, row) in &after {
            if row["status"] == "pending" {
                pending += 1;
                // A waiting child keeps its delay, even if it is in the future.
                if let Some(old) = before.get(id) {
                    if row["run_after"] != old["run_after"] {
                        return Some(Objection::Schedule(MOVED, row.clone()));
                    }
                } else {
                    check.push(id.clone());
                }
            } else if row["status"] == "retry"
                && before.get(id).is_some_and(|old| old["status"] == "pending")
            {
                check.push(id.clone());
            }
        }
        if check.is_empty() {
            return None;
        }
        // New jobs are due immediately. The queue orders siblings one microsecond
        // apart, including the place of any child already waiting. Check both the
        // stored delay and eligibility on a fresh connection, so a slow reader
        // can't hide an unintended delay. A pending job that failed in full waits
        // 16 seconds from ran_at. Allow the same half second between clock reads
        // as worker_pg. The time the test takes does not enter that comparison.
        let rows = self.runtime.block_on(async {
            let mut reader = PgConnection::connect_with(&recorder.connect_as("reader"))
                .await
                .expect("read the schedule");
            sqlx::query_as::<_, (String, bool, bool)>(
                "SELECT id, run_after <= statement_timestamp() AND \
                        run_after <= created_at + $2::double precision * interval '1 microsecond', \
                        COALESCE(abs(extract(epoch FROM run_after - ran_at) - 16) < 0.5, false) \
                 FROM queue_jobs WHERE id = ANY($1)",
            )
            .bind(&check)
            .bind(f64::from(pending.saturating_sub(1)))
            .fetch_all(&mut reader)
            .await
            .expect("the due times of new jobs and retries")
        });
        assert_eq!(rows.len(), check.len(), "a scheduled job disappeared");
        for (id, due, backoff) in rows {
            let row = &after[&id];
            if row["status"] == "pending" && !due {
                return Some(Objection::Schedule(DELAYED, row.clone()));
            }
            if row["status"] == "retry" && !backoff {
                return Some(Objection::Schedule(BACKOFF, row.clone()));
            }
        }
        None
    }
}

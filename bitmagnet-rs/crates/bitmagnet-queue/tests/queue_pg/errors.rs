//! No error text can keep its job in the queue.

use super::*;

/// A claim writes the error together with the job's new status, and PostgreSQL has
/// no zero byte in a text. If the claim gave up there, no try would be counted, and
/// the job would come first at every poll: the one behind it would never run.
#[tokio::test]
#[ignore = "requires BITMAGNET_QUEUE_TEST_DATABASE_URL pointing at a disposable, fully migrated PostgreSQL"]
async fn an_error_with_a_zero_byte_ends_its_try() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());
    for (answer, polls, stored) in [
        ("fail", ["bad", "good", "bad", "nothing"], "failed after 1"),
        (
            "fail now",
            ["bad", "good", "nothing", "nothing"],
            "failed after 0",
        ),
        ("panic", ["bad", "good", "bad", "nothing"], "failed after 1"),
    ] {
        for queue in ["another_queue", PROCESS_TORRENT_BATCH] {
            reset(&pool).await;
            seed(&pool, "bad", queue, "pending", 0, -1, 0, 1, "{}").await;
            seed(&pool, "good", queue, "pending", 1, -1, 0, 1, "{}").await;
            let mut polled = Vec::new();
            for _ in 0..4 {
                let outcome = consume::consume(&store, Claim::Next(queue), |job| async move {
                    match (job.id.as_str(), answer) {
                        ("good", _) => JobVerdict::Complete,
                        (_, "fail") => JobVerdict::Fail("before\0after".to_owned()),
                        (_, "fail now") => JobVerdict::FailNow("before\0after".to_owned()),
                        _ => panic!("before\0after"),
                    }
                })
                .await;
                polled.push(match outcome {
                    Ok(AdmittedConsumeOutcome::Settled(
                        ConsumeOutcome::Processed { job }
                        | ConsumeOutcome::RetryScheduled { job, .. }
                        | ConsumeOutcome::Failed { job, .. },
                    )) => job.id,
                    Ok(AdmittedConsumeOutcome::Settled(_)) => "nothing".to_owned(),
                    other => format!("{other:?}"),
                });
                // As if the pause after a failure were over.
                sqlx::query("UPDATE queue_jobs SET run_after = created_at WHERE status = 'retry'")
                    .execute(&pool)
                    .await
                    .expect("end the pause");
            }
            assert_eq!(polled, polls, "{answer}, {queue}");
            let (status, retries, error): (String, i32, String) = sqlx::query_as(
                "SELECT status::text, retries, coalesce(error, '') FROM queue_jobs WHERE id = 'bad'",
            )
            .fetch_one(&pool)
            .await
            .expect("read the job back");
            assert_eq!(
                format!("{status} after {retries}"),
                stored,
                "{answer}, {queue}"
            );
            assert!(error.ends_with("before\u{FFFD}after"), "{error:?}");
        }
    }
    pool.close().await;
}

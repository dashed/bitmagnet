//! After a committed split, hand the queue to Go without resubmitting either job.

use super::*;

/// A fresh process with no ID to prefer. A skipped Go test prints PASS alone.
async fn poll(url: &str, mode: &str) -> String {
    let binary = std::env::var_os("BITMAGNET_QUEUE_SERVER_TEST").expect("the Go queue test binary");
    let output = tokio::process::Command::new(binary)
        .env_clear()
        .env(TEST_DATABASE_URL, url)
        .env("BITMAGNET_CHANGED_JOB_POLL", mode)
        .args(["-test.run=^TestChangedJobPoll$", "-test.timeout=45s"])
        .kill_on_drop(true)
        .output()
        .await
        .expect("start Go");
    assert!(output.status.success(), "Go poll failed: {}", output.status);
    let text = String::from_utf8(output.stdout).expect("a Go reply");
    let mut lines = text.lines();
    let id = serde_json::from_str(lines.next().expect("a job ID")).expect("Go's claimed ID");
    assert_eq!(lines.next(), Some("PASS"));
    assert_eq!(lines.next(), None);
    id
}

// The split already set the five-second delay checked by Run::record.
// Move only the child's due time, so progress doesn't depend on test speed.
async fn due(pool: &PgPool, child: &str, minutes: i32) {
    let changed = sqlx::query(
        "UPDATE queue_jobs SET run_after = clock_timestamp() + make_interval(mins => $2) \
         WHERE id = $1 AND status = 'pending'",
    )
    .bind(child)
    .bind(minutes)
    .execute(pool)
    .await
    .expect("set the due time");
    assert_eq!(changed.rows_affected(), 1);
}

/// Rewriting a processed parent or the other torrent's result can leave the
/// same values in place. Check the original row versions too.
async fn versions(pool: &PgPool, parent: &str) -> (String, String) {
    sqlx::query_as(
        "SELECT j.xmin::text, c.xmin::text FROM queue_jobs j CROSS JOIN torrent_contents c \
         WHERE j.id = $1 AND c.info_hash = decode($2, 'hex')",
    )
    .bind(parent)
    .bind(HASH_LOCAL)
    .fetch_one(pool)
    .await
    .expect("the parent and the movie")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires disposable processor PostgreSQL, BITMAGNET_QUEUE_SERVER_TEST and everystate"]
async fn go_finishes_the_delayed_child() {
    let pool = connect().await;
    let url = std::env::var(TEST_DATABASE_URL).expect("a migrated database");
    let go = Model {
        config: "INIT Init\nNEXT GoNext\n".into(),
        ..model()
    };
    let mut record = recording("changed_handoff.jsonl");
    for (end, mode) in [(Fate::ReplyLost, "Active"), (Fate::Acknowledged, "Standby")] {
        let mut run = seed(&pool, &[HASH_DOOMED, HASH_LOCAL, HASH_DOOMED]).await;
        let (roles, worker) = Roles::make(&url, "process_torrent.sql")
            .await
            .expect("the worker role");
        let options = PgConnectOptions::from_str(&worker).expect("the worker address");
        run.record(&pool, "Init", None, "None").await;
        let ends = (Fate::Acknowledged, end);
        let observed = first_poll(&mut run, &pool, &options, ends).await;
        let mut admin = pool.acquire().await.expect("connect");
        roles.drop(&mut admin).await.expect("drop the worker role");
        drop(admin);
        assert_eq!(observed, ends);
        run.first_result(ends).expect("a committed split");
        let child = run.child.clone().expect("a delayed job");
        let original = versions(&pool, &run.parent).await;

        for (minutes, who, action) in [(60, "Active", "Future"), (-1, "Standby", "StandbyWait")] {
            due(&pool, &child, minutes).await;
            let before = job_row(&pool, &child).await;
            assert!(
                poll(&url, who).await.is_empty(),
                "Go claimed early at {action}"
            );
            assert_eq!(job_row(&pool, &child).await, before);
            run.record(&pool, action, None, "Empty").await;
        }
        if mode == "Standby" {
            due(&pool, &child, -60).await;
        }
        assert_eq!(
            poll(&url, mode).await,
            child,
            "{mode} did not claim the child"
        );
        let done = job_row(&pool, &child).await;
        assert_eq!(done.status, "processed", "Go did not settle the child");
        assert!(done.ran_at_set && done.error.is_none());
        run.record(&pool, "GoTakes", None, "Claimed").await;
        assert!(
            poll(&url, "Active").await.is_empty(),
            "Go claimed another job"
        );
        assert_eq!(job_row(&pool, &child).await, done);
        assert_eq!(
            versions(&pool, &run.parent).await,
            original,
            "Go rewrote completed work"
        );
        run.record(&pool, "Drained", None, "Empty").await;

        assert_eq!(run.steps.len(), 8);
        go.allows(&run.steps).expect("the observed handoff");
        record(&run.steps);
        if end == Fate::ReplyLost {
            for (n, field, bad) in [
                (5, "report", json!("Claimed")),
                (6, "child", json!("processed")),
                (7, "kind", json!("ebook")),
                (7, "parent", json!("pending")),
                (8, "notes", json!(1)),
            ] {
                refuses(&go, &run.steps, n, field, bad);
            }
        }
    }
    pool.close().await;
}

//! End-to-end PostgreSQL regression tests verifying that `Claimed::work` binds its reported
//! worker outcome to a confirmed `COMMIT`, across normal success, timeout, cancellation, and a
//! lost commit reply, reading worker return values and committed PostgreSQL state independently.

use std::sync::atomic::{AtomicBool, Ordering};

use bitmagnet_queue::worker::poll_once;
use sqlx::postgres::PgSslMode;

use super::*;

async fn note_exists(pool: &PgPool, id: &str) -> bool {
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS (SELECT 1 FROM queue_job_starts WHERE job_id = $1 AND claim IS NOT NULL)",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .expect("read queue_job_starts")
}

/// Normal committed success reports `Processed` and commits the row; a statement timeout during
/// settlement reports an error, leaves the row pending, and takes back the start note.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn normal_committed_success_and_timeout_report_exact_outcome_and_committed_state() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["ok-job"]).await;

    // 1. Normal committed success.
    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
    let counts = WorkerCounts::new(LOOP_QUEUE);
    let outcome = poll_once(&pool, &queue, &LOOP_PACE, &counts)
        .await
        .expect("committed success must report Ok");
    assert!(
        matches!(
            outcome,
            AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { ref job })
                if job.id == "ok-job"
        ),
        "expected Processed outcome, got {outcome:?}"
    );
    assert_eq!(
        job_row(&pool, "ok-job").await,
        ("processed".to_owned(), 0, true)
    );
    assert!(!note_exists(&pool, "ok-job").await);

    // 2. Timeout (PostgreSQL cancels the settle UPDATE with 57014).
    seed_loop_jobs(&pool, &["timeout-job"]).await;
    sqlx::raw_sql(
        "CREATE FUNCTION cancel_settle_fault() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE query_canceled; END $$; \
         CREATE TRIGGER cancel_settle_fault BEFORE UPDATE ON queue_jobs FOR EACH ROW \
         WHEN (NEW.id = 'timeout-job') EXECUTE FUNCTION cancel_settle_fault();",
    )
    .execute(&pool)
    .await
    .expect("install timeout trigger");

    let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
    let counts = WorkerCounts::new(LOOP_QUEUE);
    let err = poll_once(&pool, &queue, &LOOP_PACE, &counts)
        .await
        .expect_err("timeout during settle must never report completion");

    sqlx::raw_sql("DROP FUNCTION IF EXISTS cancel_settle_fault() CASCADE")
        .execute(&pool)
        .await
        .expect("drop timeout trigger");

    assert!(
        matches!(&err, QueuePgError::Database(sqlx::Error::Io(why))
            if why.kind() == std::io::ErrorKind::TimedOut),
        "expected TimedOut error, got {err:?}"
    );
    assert_eq!(
        job_row(&pool, "timeout-job").await,
        ("pending".to_owned(), 0, true)
    );
    assert!(!note_exists(&pool, "timeout-job").await);
}

/// Shutdown cancellation during a running handler drops the poll without announcing completion,
/// leaves the row pending and unlocked, and removes the start note.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn cancellation_during_handler_never_reports_completion_and_clears_note() {
    let pool = connect().await;
    seed_loop_jobs(&pool, &["cancelled-job"]).await;

    let started = tokio::sync::Notify::new();
    let queue = Recorded::new(|_| async {
        started.notify_one();
        std::future::pending().await
    });
    let pace = Pace {
        stop_grace: Duration::from_millis(150),
        ..LOOP_PACE
    };
    let (dropped, _) = run_loop(&pool, &queue, &pace, started.notified()).await;

    assert_eq!(dropped.as_deref(), Some("cancelled-job"));
    assert_eq!(queue.did(), [claimed("cancelled-job")]);
    is_given_back(&pool, "cancelled-job").await;
    assert!(!note_exists(&pool, "cancelled-job").await);
}

/// A lost `COMMIT` reply must never report `Processed` — whether PostgreSQL committed before
/// the drop (`forward_commit = true`) or rolled back because the drop preceded `COMMIT`
/// (`forward_commit = false`). Both worker return value and committed PostgreSQL state are read
/// independently.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn lost_commit_reply_never_reports_processed() {
    let admin = connect().await;

    for (job_id, forward_commit, expected_status) in [
        ("lost-after-commit", true, "processed"),
        ("lost-before-commit", false, "pending"),
    ] {
        seed_loop_jobs(&admin, &[job_id]).await;
        let proxy = SettleCommitProxy::start(forward_commit).await;

        let queue = Recorded::new(|_| std::future::ready(JobVerdict::Complete));
        let counts = WorkerCounts::new(LOOP_QUEUE);
        let outcome = poll_once(&proxy.pool, &queue, &LOOP_PACE, &counts).await;

        assert!(
            outcome.is_err(),
            "lost commit reply must never report completion (job={job_id}, forward_commit={forward_commit}, outcome={outcome:?})"
        );
        assert_eq!(
            queue.did(),
            [claimed(job_id)],
            "worker must not record a settled outcome on lost commit reply"
        );

        // Read committed PostgreSQL state independently over the admin connection.
        if !forward_commit {
            is_given_back(&admin, job_id).await;
        }
        assert_eq!(
            job_row(&admin, job_id).await,
            (expected_status.to_owned(), 0, true),
            "committed PostgreSQL row mismatch for {job_id}"
        );
        assert!(
            !note_exists(&admin, job_id).await,
            "start note must not remain for {job_id}"
        );

        proxy.close().await;
    }
}

/// The `process_torrent_batch` worker shares `Claimed::work` and must likewise bind its reported
/// `Enqueued` outcome to a confirmed `COMMIT`, publishing parent settlement and child/continuation
/// jobs atomically on commit and leaving parent pending with zero children on rollback or timeout.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn batch_worker_lost_commit_reply_and_timeout_report_exact_outcome_and_atomic_state() {
    const PAYLOAD: &str = r#"{"InfoHashGreaterThan":"0000000000000000000000000000000000000000",
        "UpdatedBefore":"2100-01-01T00:00:00Z","ChunkSize":3,"BatchSize":2}"#;
    let admin = connect().await;

    let seed_world = |admin: &PgPool, job_id: &str| {
        let admin = admin.clone();
        let job_id = job_id.to_owned();
        async move {
            reset(&admin).await;
            for torrent in 1_u8..=5 {
                seed_torrent(&admin, &format!("{torrent:040x}")).await;
            }
            seed_batch(&admin, &job_id, PAYLOAD).await;
        }
    };
    let children_count = |admin: &PgPool, job_id: &str| {
        let admin = admin.clone();
        let job_id = job_id.to_owned();
        async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM queue_jobs WHERE id <> $1")
                .bind(&job_id)
                .fetch_one(&admin)
                .await
                .expect("count batch children")
        }
    };

    // 1. Normal committed batch enqueue reports Enqueued and commits parent + 3 jobs atomically.
    seed_world(&admin, "batch-ok").await;
    let store = QueueStore::new(admin.clone());
    let outcome = run_batch(&store, Utc::now)
        .await
        .expect("committed batch enqueue must succeed");
    assert!(
        matches!(
            outcome,
            AdmittedConsumeOutcome::Enqueued {
                ref job,
                ref report,
                already_active: 0,
            } if job.id == "batch-ok" && report.jobs() == 3
        ),
        "expected Enqueued outcome for batch-ok, got {outcome:?}"
    );
    assert_eq!(
        job_row(&admin, "batch-ok").await,
        ("processed".to_owned(), 0, true)
    );
    assert_eq!(children_count(&admin, "batch-ok").await, 3);
    assert!(!note_exists(&admin, "batch-ok").await);

    // 2. Lost COMMIT reply (both after COMMIT and before COMMIT) must never report Enqueued.
    for (job_id, forward_commit, expected_status, expected_children) in [
        ("batch-lost-after", true, "processed", 3_i64),
        ("batch-lost-before", false, "pending", 0_i64),
    ] {
        seed_world(&admin, job_id).await;
        let proxy = SettleCommitProxy::start(forward_commit).await;
        let proxy_store = QueueStore::new(proxy.pool.clone());
        let outcome = run_batch(&proxy_store, Utc::now).await;

        assert!(
            outcome.is_err(),
            "lost commit reply must never report completion (job={job_id}, forward_commit={forward_commit}, outcome={outcome:?})"
        );
        if !forward_commit {
            is_given_back(&admin, job_id).await;
        }
        assert_eq!(
            job_row(&admin, job_id).await,
            (expected_status.to_owned(), 0, true),
            "committed PostgreSQL parent row mismatch for {job_id}"
        );
        assert_eq!(
            children_count(&admin, job_id).await,
            expected_children,
            "committed PostgreSQL child count mismatch for {job_id}"
        );
        assert!(
            !note_exists(&admin, job_id).await,
            "start note must not remain for {job_id}"
        );
        proxy.close().await;
    }

    // 3. Statement timeout during batch settle leaves parent pending and publishes zero children.
    seed_world(&admin, "batch-timeout").await;
    sqlx::raw_sql(
        "CREATE FUNCTION cancel_batch_settle_fault() RETURNS trigger LANGUAGE plpgsql AS \
         $$ BEGIN RAISE query_canceled; END $$; \
         CREATE TRIGGER cancel_batch_settle_fault BEFORE UPDATE ON queue_jobs FOR EACH ROW \
         WHEN (NEW.id = 'batch-timeout') EXECUTE FUNCTION cancel_batch_settle_fault();",
    )
    .execute(&admin)
    .await
    .expect("install batch timeout trigger");

    let err = run_batch(&store, Utc::now)
        .await
        .expect_err("timeout during batch settle must return an error");

    sqlx::raw_sql("DROP FUNCTION IF EXISTS cancel_batch_settle_fault() CASCADE")
        .execute(&admin)
        .await
        .expect("drop batch timeout trigger");

    assert!(
        matches!(&err, QueuePgError::Database(sqlx::Error::Io(why))
            if why.kind() == std::io::ErrorKind::TimedOut),
        "expected TimedOut error, got {err:?}"
    );
    assert_eq!(
        job_row(&admin, "batch-timeout").await,
        ("pending".to_owned(), 0, true)
    );
    assert_eq!(children_count(&admin, "batch-timeout").await, 0);
    assert!(!note_exists(&admin, "batch-timeout").await);
}

/// Two competing consumers on both `process_torrent` and `process_torrent_batch` never double-settle
/// a job; releasing an abstained retry job preserves its stored retry count; and handler panics and
/// timeouts settle through the retry/failed lifecycle rather than reporting completion.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn two_consumers_never_double_settle_and_abstention_preserves_retries_for_both_workers() {
    let pool = connect().await;
    let store = QueueStore::new(pool.clone());

    for (label, claim) in [
        (
            "process_torrent",
            Claim::ProcessTorrent {
                admission: ProcessTorrentAdmission::Sole,
                excluded_ids: Vec::new(),
            },
        ),
        ("process_torrent_batch", Claim::Next(PROCESS_TORRENT_BATCH)),
    ] {
        // 1. Conflicting claim + abstention preserving stored retry count + second consumer completes.
        reset(&pool).await;
        seed(
            &pool,
            "shared-job",
            claim.queue(),
            "retry",
            0,
            -1,
            1,
            3,
            "{}",
        )
        .await;

        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let entered_clone = Arc::clone(&entered);
        let release_clone = Arc::clone(&release);
        let first_store = store.clone();
        let first_claim = claim.clone();

        let first = tokio::spawn(async move {
            consume::consume(&first_store, first_claim, |job| async move {
                assert_eq!(job.retries, 2, "handler sees the incremented run count");
                entered_clone.notify_one();
                release_clone.notified().await;
                JobVerdict::Abstain("leaving for peer".to_owned())
            })
            .await
        });

        entered.notified().await;

        // Second consumer polls while first holds FOR UPDATE SKIP LOCKED -> must see Empty.
        let competing = consume::consume(&store, claim.clone(), |_| async {
            panic!("competing consumer must not claim a held job ({label})")
        })
        .await
        .expect("competing poll");
        assert!(
            matches!(
                competing,
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
            ),
            "{label}: expected Empty while peer holds claim, got {competing:?}"
        );

        release.notify_one();
        let abstained = first.await.expect("first task").expect("first poll");
        assert!(
            matches!(
                abstained,
                AdmittedConsumeOutcome::Abstained { ref job, ref reason }
                    if job.id == "shared-job" && job.retries == 1 && reason == "leaving for peer"
            ),
            "{label}: abstention must preserve stored retries=1, got {abstained:?}"
        );
        assert_eq!(
            job_row(&pool, "shared-job").await,
            ("retry".to_owned(), 1, true),
            "{label}: PostgreSQL row must keep status='retry' and retries=1 after abstention"
        );
        assert!(!note_exists(&pool, "shared-job").await);

        // Second consumer now claims and completes it once -> retries becomes 2, status='processed'.
        let completed = consume::consume(&store, claim.clone(), |_| async { JobVerdict::Complete })
            .await
            .expect("second consumer poll");
        assert!(
            matches!(
                completed,
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { ref job })
                    if job.id == "shared-job" && job.retries == 2
            ),
            "{label}: expected Processed with retries=2, got {completed:?}"
        );
        assert_eq!(
            job_row(&pool, "shared-job").await,
            ("processed".to_owned(), 2, true)
        );

        // Third poll must see Empty (no double settlement).
        let after_done = consume::consume(&store, claim.clone(), |_| async {
            panic!("settled job must never be claimed twice ({label})")
        })
        .await
        .expect("post-completion poll");
        assert!(
            matches!(
                after_done,
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)
            ),
            "{label}: settled job must not be claimed again, got {after_done:?}"
        );

        // 2. Handler panic on a pending job settles as Retry (retries=0) when max_retries > 0.
        reset(&pool).await;
        seed(
            &pool,
            "panic-job",
            claim.queue(),
            "pending",
            0,
            -1,
            0,
            2,
            "{}",
        )
        .await;
        let panicked = consume::consume(&store, claim.clone(), |_| async {
            panic!("simulated worker panic")
        })
        .await
        .expect("panicked handler must still settle cleanly");
        assert!(
            matches!(
                panicked,
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { ref job, .. })
                    if job.id == "panic-job" && job.retries == 0
            ),
            "{label}: panic with retries left must schedule retry, got {panicked:?}"
        );
        assert_eq!(
            job_row(&pool, "panic-job").await,
            ("retry".to_owned(), 0, true)
        );
        let panic_err: String =
            sqlx::query_scalar("SELECT error FROM queue_jobs WHERE id = 'panic-job'")
                .fetch_one(&pool)
                .await
                .expect("read panic error");
        assert!(
            panic_err.contains("simulated worker panic"),
            "{label}: expected panic text, got {panic_err}"
        );

        // 3. Handler timeout on the last retry settles as terminal Failed (retries=2).
        reset(&pool).await;
        seed(
            &pool,
            "timeout-last",
            claim.queue(),
            "retry",
            0,
            -1,
            1,
            2,
            "{}",
        )
        .await;
        struct SlowQueue<'a>(Claim<'a>);
        impl QueueWork for SlowQueue<'_> {
            fn claim(&self) -> Claim<'_> {
                self.0.clone()
            }
            async fn handle(&self, _job: DequeuedJob) -> JobVerdict {
                std::future::pending().await
            }
        }
        let short_pace = Pace {
            job_timeout: Duration::from_millis(50),
            ..LOOP_PACE
        };
        let counts = WorkerCounts::new(claim.queue());
        let timed_out = poll_once(&pool, &SlowQueue(claim.clone()), &short_pace, &counts)
            .await
            .expect("timed-out handler must settle");
        assert!(
            matches!(
                timed_out,
                AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { ref job, ref error })
                    if job.id == "timeout-last" && job.retries == 2 && error.contains("timeout")
            ),
            "{label}: timeout on final retry must settle Failed with retries=2, got {timed_out:?}"
        );
        assert_eq!(
            job_row(&pool, "timeout-last").await,
            ("failed".to_owned(), 2, true)
        );
    }
}

/// Minimal PostgreSQL TCP proxy that faults the single `COMMIT` following an `UPDATE queue_jobs`,
/// while relaying all other connections (start-note commit and undo) normally.
struct SettleCommitProxy {
    pool: PgPool,
    accepting: tokio::task::JoinHandle<()>,
}

impl SettleCommitProxy {
    async fn start(forward_commit: bool) -> Self {
        let options = PgConnectOptions::from_str(&database_url())
            .expect("parse queue test database URL")
            .ssl_mode(PgSslMode::Disable);
        let server_addr = (options.get_host().to_owned(), options.get_port());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind proxy listener");
        let port = listener.local_addr().expect("proxy addr").port();
        let faulted = Arc::new(AtomicBool::new(false));

        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server_addr = server_addr.clone();
                let faulted = Arc::clone(&faulted);
                tokio::spawn(async move {
                    if let Ok(server) = TcpStream::connect(server_addr).await {
                        relay_connection(client, server, forward_commit, faulted).await;
                    }
                });
            }
        });

        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options.host("127.0.0.1").port(port))
            .await
            .expect("connect pool via proxy");

        Self { pool, accepting }
    }

    async fn close(self) {
        self.pool.close().await;
        self.accepting.abort();
    }
}

fn take_pg_message(buf: &mut Vec<u8>, started: bool) -> Option<Vec<u8>> {
    let tag_len = usize::from(started);
    let len_bytes: [u8; 4] = buf.get(tag_len..tag_len + 4)?.try_into().ok()?;
    let msg_len = u32::from_be_bytes(len_bytes) as usize;
    let total = tag_len + msg_len;
    (buf.len() >= total).then(|| buf.drain(..total).collect())
}

async fn relay_connection(
    mut client: TcpStream,
    mut server: TcpStream,
    forward_commit: bool,
    faulted: Arc<AtomicBool>,
) {
    let _ = client.set_nodelay(true);
    let _ = server.set_nodelay(true);
    let mut cbuf = Vec::with_capacity(64 * 1024);
    let mut sbuf = vec![0_u8; 64 * 1024];
    let mut started = false;
    let mut saw_settle_update = false;

    loop {
        cbuf.reserve(64 * 1024);
        tokio::select! {
            read = client.read_buf(&mut cbuf) => {
                let Ok(n) = read else { return; };
                if n == 0 {
                    return;
                }
                while let Some(msg) = take_pg_message(&mut cbuf, started) {
                    if !started {
                        started = true;
                        if server.write_all(&msg).await.is_err() {
                            return;
                        }
                        continue;
                    }
                    let kind = msg[0];
                    if (kind == b'P' || kind == b'Q')
                        && (msg
                            .windows(b"UPDATE queue_jobs".len())
                            .any(|w| w == b"UPDATE queue_jobs")
                            || msg
                                .windows(b"process_torrent_batch_settle_".len())
                                .any(|w| w == b"process_torrent_batch_settle_"))
                    {
                        saw_settle_update = true;
                    }
                    let is_commit = kind == b'Q'
                        && msg.get(5..).is_some_and(|body| {
                            let sql = body.split(|&b| b == 0).next().unwrap_or_default();
                            sql.eq_ignore_ascii_case(b"COMMIT")
                        });
                    if is_commit
                        && saw_settle_update
                        && faulted
                            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                    {
                        if forward_commit {
                            if server.write_all(&msg).await.is_err() {
                                return;
                            }
                            let mut reply = Vec::new();
                            let mut chunk = vec![0_u8; 4096];
                            while !reply.ends_with(b"Z\0\0\0\x05I") {
                                match server.read(&mut chunk).await {
                                    Ok(0) | Err(_) => break,
                                    Ok(k) => reply.extend_from_slice(&chunk[..k]),
                                }
                            }
                        } else {
                            let _ = server.shutdown().await;
                            let mut drain = vec![0_u8; 1024];
                            while matches!(server.read(&mut drain).await, Ok(k) if k > 0) {}
                        }
                        // Drop both sides without replying to the client.
                        return;
                    }
                    if server.write_all(&msg).await.is_err() {
                        return;
                    }
                }
            }
            read = server.read(&mut sbuf) => {
                let Ok(n) = read else { return; };
                if n == 0 || client.write_all(&sbuf[..n]).await.is_err() {
                    return;
                }
            }
        }
    }
}

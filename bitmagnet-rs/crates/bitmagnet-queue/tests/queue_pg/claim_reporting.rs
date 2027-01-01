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
        ("processed".to_owned(), 0, false)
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

    for (job_id, forward_commit, expected_status, expected_free) in [
        ("lost-after-commit", true, "processed", false),
        ("lost-before-commit", false, "pending", true),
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
            (expected_status.to_owned(), 0, expected_free),
            "committed PostgreSQL row mismatch for {job_id}"
        );
        assert!(
            !note_exists(&admin, job_id).await,
            "start note must not remain for {job_id}"
        );

        proxy.close().await;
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
            .max_connections(3)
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
                        && msg.windows(b"UPDATE queue_jobs".len()).any(|w| w == b"UPDATE queue_jobs")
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

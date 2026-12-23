//! Two real workers on one torrent, whose steps `spock test` picks from
//! `docs/dev/rust-rewrite/spec/same_torrent.spock`.
//!
//! Each stops at its first request to TMDB, after it has read the torrent and
//! before it writes. The state is read over a connection of the driver's own.

use std::io::BufRead as _;

use serde_json::json;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use super::beside_go::{outcome, Paused, Tmdb};
use super::*;

/// Where to write the replies to spock.
const DRIVE_REPLIES: &str = "SPOCK_DRIVE_REPLIES";
/// The spec's names for what a hint makes of the torrent.
const KINDS: [(&str, &str); 2] = [("Movie", "movie"), ("Show", "tv_show")];

struct Side {
    name: &'static str,
    worker: Arc<ProcessTorrentWorker>,
    asks: mpsc::UnboundedReceiver<()>,
    decide: watch::Sender<Tmdb>,
    polling: Option<JoinHandle<Value>>,
    /// The job that it works on.
    holds: Option<String>,
}

impl Side {
    async fn start(name: &'static str, options: PgConnectOptions) -> Self {
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await
            .expect("connect a worker");
        let (asked, asks) = mpsc::unbounded_channel();
        let (decide, tmdb) = watch::channel::<Tmdb>(None);
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool.clone()),
            Materializer::from_core_with_resolver(
                Arc::new(Paused { asked, tmdb }),
                tokio::runtime::Handle::current(),
            )
            .expect("compile embedded classifier"),
            Arc::new(PersistentBlockingManager::new(pool)),
            sole_config(),
        );
        Self {
            name,
            worker: Arc::new(worker),
            asks,
            decide,
            polling: None,
            holds: None,
        }
    }

    /// Polls up to the first request to TMDB, or to the end if there is no job.
    async fn reads(&mut self) {
        self.decide.send_replace(None);
        while self.asks.try_recv().is_ok() {}
        let worker = Arc::clone(&self.worker);
        let mut poll = tokio::spawn(async move { outcome(worker.run_once().await) });
        tokio::select! {
            polled = &mut poll => {
                let polled = polled.expect("the poll");
                assert_eq!(polled["outcome"], "empty", "{}: {polled}", self.name);
            }
            _ = self.asks.recv() => self.polling = Some(poll),
        }
    }

    async fn writes(&mut self) {
        self.decide.send_replace(Some(true));
        let polled = self.polling.take().expect("a poll").await;
        let polled = polled.expect("the poll");
        assert_ne!(polled["outcome"], "error", "{}: {polled}", self.name);
        self.holds = None;
    }
}

struct Drive {
    pool: PgPool,
    options: PgConnectOptions,
    sides: [Side; 2],
    /// Sets the info hashes of a run apart.
    run: u32,
    touches: u32,
}

impl Drive {
    async fn start(options: PgConnectOptions) -> Self {
        Self {
            pool: PgPoolOptions::new()
                .max_connections(2)
                .connect_with(options.clone())
                .await
                .expect("connect the driver"),
            sides: Self::sides(&options).await,
            options,
            run: 0,
            touches: 0,
        }
    }

    async fn sides(options: &PgConnectOptions) -> [Side; 2] {
        [
            Side::start("Rust", options.clone()).await,
            Side::start("OtherRust", options.clone()).await,
        ]
    }

    async fn reset(&mut self) {
        for side in std::mem::replace(&mut self.sides, Self::sides(&self.options).await) {
            if let Some(polling) = side.polling {
                polling.abort();
                let _ = polling.await;
            }
        }
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents, deleted_torrents CASCADE")
            .execute(&self.pool)
            .await
            .expect("empty the tables");
        self.run += 1;
        self.touches = 0;
        let name = "Synthetic Story 1999 1080p BluRay x264.mkv";
        seed_torrent(&self.pool, &self.hash(), name, 4_000_000_000).await;
        let mut tx = self.pool.begin().await.expect("begin");
        self.hint(&mut tx, "Movie").await;
        tx.commit().await.expect("commit");
    }

    fn hash(&self) -> String {
        format!("{:040x}", self.run)
    }

    async fn hint(&self, tx: &mut sqlx::PgConnection, kind: &str) {
        let (_, content_type) = KINDS
            .into_iter()
            .find(|(name, _)| *name == kind)
            .unwrap_or_else(|| panic!("unknown kind {kind}"));
        sqlx::query(
            "INSERT INTO torrent_hints (info_hash, content_type, created_at, updated_at) \
             VALUES (decode($1, 'hex'), $2, now(), now()) \
             ON CONFLICT (info_hash) DO UPDATE \
             SET content_type = excluded.content_type, updated_at = excluded.updated_at",
        )
        .bind(self.hash())
        .bind(content_type)
        .execute(tx)
        .await
        .expect("write the hint");
    }

    /// What the importer does for a torrent that exists: the hint and the job commit together.
    /// The jobs are for the same torrent, so their fingerprints are made up.
    async fn import(&self, job: &str, kind: &str) {
        let payload = serde_json::to_string(&flags_on_params(&[&self.hash()])).expect("JSON");
        let mut tx = self.pool.begin().await.expect("begin");
        self.hint(&mut tx, kind).await;
        sqlx::query(
            "INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, retries, \
             max_retries, run_after, archival_duration, created_at) \
             VALUES ($1, $1, 'process_torrent', 'pending', $2::jsonb, 0, 2, \
                     clock_timestamp() - interval '1 second', interval '168:00:00', \
                     clock_timestamp())",
        )
        .bind(job)
        .bind(payload)
        .execute(&mut *tx)
        .await
        .expect("queue the job");
        tx.commit().await.expect("commit");
    }

    async fn step(&mut self, action: &str, args: &Value) {
        let name = |index: usize| args[index].as_str().expect("a name");
        match action {
            "import" => self.import(name(0), name(1)).await,
            "touch" => {
                sqlx::query("UPDATE torrents SET updated_at = now()")
                    .execute(&self.pool)
                    .await
                    .expect("write the torrent");
                self.touches += 1;
            }
            "reads" | "writes" => {
                let free = self.free_jobs().await;
                sqlx::query(
                    "UPDATE queue_jobs SET run_after = now() - interval '1 second' \
                     WHERE status IN ('pending', 'retry') AND id = ANY($1)",
                )
                .bind(&free)
                .execute(&self.pool)
                .await
                .expect("end every backoff");
                let side = self.sides.iter_mut().find(|side| side.name == name(0));
                let side = side.expect("a worker");
                if action == "writes" {
                    side.writes().await;
                } else {
                    side.reads().await;
                    if side.polling.is_some() {
                        let now_free = self.free_jobs().await;
                        let mut taken = free.into_iter().filter(|job| !now_free.contains(job));
                        let side = self.sides.iter_mut().find(|side| side.name == name(0));
                        side.expect("a worker").holds = taken.next();
                    }
                }
            }
            _ => panic!("the driver has no step {action}"),
        }
    }

    async fn free_jobs(&self) -> Vec<String> {
        let mut tx = self.pool.begin().await.expect("begin");
        let free = sqlx::query_scalar("SELECT id FROM queue_jobs FOR UPDATE SKIP LOCKED")
            .fetch_all(&mut *tx)
            .await
            .expect("read the jobs that are free");
        tx.rollback().await.expect("roll back");
        free
    }

    async fn kinds(&self, table: &str) -> Vec<&'static str> {
        let sql = format!(
            "SELECT content_type FROM {table} WHERE info_hash = decode($1, 'hex') ORDER BY 1"
        );
        let kinds: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .bind(self.hash())
            .fetch_all(&self.pool)
            .await
            .expect("read the content types");
        let name = |kind: &String| {
            let known = KINDS.into_iter().find(|(_, of)| of == kind);
            known.unwrap_or_else(|| panic!("{table} has a {kind}")).0
        };
        kinds.iter().map(name).collect()
    }

    async fn state(&self) -> Value {
        let jobs: Vec<(String, String, i32)> =
            sqlx::query_as("SELECT id, status::text, retries FROM queue_jobs ORDER BY id")
                .fetch_all(&self.pool)
                .await
                .expect("read the jobs");
        let named = |statuses: &[&str]| -> Vec<&str> {
            let jobs = jobs.iter().filter(|job| statuses.contains(&&*job.1));
            jobs.map(|job| &*job.0).collect()
        };
        // The first failure is no retry yet.
        let tries = |job: &(String, String, i32)| job.2 + i32::from(job.1 == "retry");
        let holds = |side: &Side| Some((side.name, side.holds.clone()?));
        json!({
            "kind": self.kinds("torrent_hints").await[0],
            "rows": self.kinds("torrent_contents").await,
            "waiting": named(&["pending", "retry"]),
            "done": named(&["processed"]),
            "failed": named(&["failed"]),
            "tries": Vec::from_iter(jobs.iter().map(|job| (&*job.0, tries(job)))),
            "claimed": Vec::from_iter(self.sides.iter().filter_map(holds)),
            "touches": self.touches,
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-two-rust-workers.sh"]
async fn drive() {
    let Some(replies) = std::env::var_os(DRIVE_REPLIES) else {
        println!("{DRIVE_REPLIES} is not set, run by spock test");
        return;
    };
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let copy = DatabaseCopy::new("bitmagnet_same_torrent").await;
    let mut drive = Drive::start(copy.options.clone()).await;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => drive.reset().await,
            Some("step") => {
                let action = request["action"].as_str().expect("an action");
                let action = action.rsplit("::").next().expect("its name");
                drive.step(action, &request["args"]).await;
            }
            _ => panic!("unknown request {request}"),
        }
        let reply = json!({ "outcome": "took", "state": drive.state().await });
        writeln!(replies, "{reply}").expect("reply");
    }
    copy.drop().await;
}

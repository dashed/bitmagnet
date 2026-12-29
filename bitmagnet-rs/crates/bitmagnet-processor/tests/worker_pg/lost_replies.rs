//! What a job leaves behind when one of its commits fails, or succeeds and the
//! worker never gets the reply.
//!
//! The worker is the real sole worker. All its connections go through
//! [`CommitProxy`], which holds each commit until the test says how it ends.
//! What became of it is read over connections of the test's own.
//!
//! [`each_commit_can_fail_or_go_unheard`] does each of them once. In [`drive`],
//! `spock test` picks them from `docs/dev/rust-rewrite/spec/lost_replies.spock`.

use std::io::BufRead as _;
use std::net::SocketAddr;

use bitmagnet_commit_trace::observer::{self, Observer};
use bitmagnet_commit_trace::process_torrent;
use bitmagnet_queue::QueuePgError;
use serde_json::json;
use sqlx::postgres::PgSslMode;
use sqlx::{Connection as _, PgConnection};
use tokio::task::JoinHandle;

use super::commit_proxy::{Commit, CommitProxy, Fate, Held};
use super::roles::Roles;
use super::*;

#[path = "lost_replies/changed.rs"]
mod changed;

type Polled = Result<AdmittedConsumeOutcome, QueuePgError>;

/// A rename while the handler runs and one lost commit reply before a restart.
#[test]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL, and everystate"]
fn the_changed_torrent_survives_a_lost_reply() {
    changed::check();
}

/// The real worker, and the commit that it waits for, if there is one.
pub(super) struct Driven {
    pub(super) proxy: CommitProxy,
    worker: Arc<ProcessTorrentWorker>,
    polling: Option<JoinHandle<Polled>>,
    held: Option<Held>,
    /// How its commits ended, in order.
    ended: Vec<(Commit, Fate)>,
}

impl Driven {
    pub(super) async fn start(
        options: PgConnectOptions,
        tmdb: Vec<(&'static str, Answer)>,
    ) -> Self {
        Self::with_transport(options, FakeTmdb::new(tmdb)).await
    }

    async fn with_transport(options: PgConnectOptions, tmdb: impl Transport + 'static) -> Self {
        let server: SocketAddr = tokio::net::lookup_host((options.get_host(), options.get_port()))
            .await
            .expect("look up PostgreSQL")
            .next()
            .expect("PostgreSQL's address");
        let proxy = CommitProxy::before(server).await;
        let pool = PgPoolOptions::new().max_connections(4).connect_lazy_with(
            options
                .host(&proxy.address.ip().to_string())
                .port(proxy.address.port())
                .ssl_mode(PgSslMode::Disable),
        );
        let resolver = LiveContentResolver::new(
            Arc::new(PgContentSearch::with_associations(pool.clone())),
            Arc::new(TmdbClient::with_transport(
                TmdbConfig {
                    base_url: "http://tmdb.invalid/3".to_owned(),
                    rate_limit: Duration::ZERO,
                    ..TmdbConfig::new("test-key")
                },
                tmdb,
            )),
        );
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool),
            Materializer::from_core_with_resolver(
                Arc::new(resolver),
                tokio::runtime::Handle::current(),
            )
            .expect("compile embedded classifier"),
            sole_config(),
        );
        Self {
            proxy,
            worker: Arc::new(worker),
            polling: None,
            held: None,
            ended: Vec::new(),
        }
    }

    /// Starts a poll, and goes on as [`Self::go_on`].
    async fn poll(&mut self) -> Option<Polled> {
        let worker = Arc::clone(&self.worker);
        self.polling = Some(tokio::spawn(async move { worker.run_once().await }));
        self.go_on().await
    }

    /// Lets the worker run up to its next commit, or to the end of its poll, and
    /// returns what it says then.
    async fn go_on(&mut self) -> Option<Polled> {
        let polling = self.polling.as_mut().expect("a poll");
        let next = async {
            tokio::select! {
                held = self.proxy.held() => Err(held),
                polled = polling => Ok(polled.expect("the poll")),
            }
        };
        match tokio::time::timeout(Duration::from_secs(60), next).await {
            Ok(Err(held)) => {
                assert_ne!(held.commit, Commit::Other, "{:?}", held.statements);
                self.held = Some(held);
                None
            }
            Ok(Ok(polled)) => {
                self.polling = None;
                Some(polled)
            }
            Err(_) => panic!("the worker neither commits nor returns"),
        }
    }

    async fn end_commit(&mut self, fate: Fate) -> Option<Polled> {
        let held = self.held.take().expect("a commit");
        self.ended.push((held.commit, fate));
        held.end(fate).await;
        self.go_on().await
    }

    /// Runs every job to its end, retries included, without a failure.
    pub(super) async fn run_all(&mut self, pool: &PgPool) -> Vec<Polled> {
        let mut reports = Vec::new();
        for _ in 0..20 {
            sqlx::raw_sql(
                "UPDATE queue_jobs SET run_after = now() - interval '1 second' \
                 WHERE status IN ('pending', 'retry')",
            )
            .execute(pool)
            .await
            .expect("end every backoff");
            let mut polled = self.poll().await;
            while polled.is_none() {
                polled = self.end_commit(Fate::Acknowledged).await;
            }
            if let Some(Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty))) = polled {
                return reports;
            }
            reports.push(polled.expect("a poll"));
        }
        panic!("the queue does not settle");
    }

    /// Drops the worker with all it has in memory, and its connections.
    pub(super) async fn kill(mut self) {
        if let Some(polling) = self.polling.take() {
            polling.abort();
            let _ = polling.await;
        }
        self.proxy.cut().await;
    }
}

/// What a job left behind.
#[derive(Debug, PartialEq)]
struct Left {
    /// Each job's torrents, status and retries.
    jobs: Vec<String>,
    active: Vec<(String, String)>,
    /// The processor's own rows, tags included.
    image: Vec<String>,
    deletions: Vec<String>,
    blocked: bool,
}

async fn left(parent: &str) -> Left {
    let pool = connect().await;
    let rows = stale::queued_besides(&pool, &[]).await;
    let original = rows
        .iter()
        .find(|job| job.id == parent)
        .expect("the parent");
    assert_eq!(original.torrents(), [HASH_FOUND, HASH_A, HASH_MISSING]);
    let active = rows
        .iter()
        .filter(|job| matches!(job.status.as_str(), "pending" | "retry"))
        .map(|job| (job.id.clone(), job.status.clone()))
        .collect();
    let mut jobs: Vec<String> = rows
        .iter()
        .map(|job| {
            let mut names = job.payload["InfoHashes"].to_string();
            for (hash, name) in [
                (HASH_FOUND, "found"),
                (HASH_A, "banned"),
                (HASH_MISSING, "missing"),
            ] {
                names = names.replace(&format!("\"{hash}\""), name);
            }
            format!("{names} {} {}", job.status, job.retries)
        })
        .collect();
    jobs.sort();
    let deletions = sqlx::query_scalar("SELECT encode(info_hash, 'hex') FROM deleted_torrents")
        .fetch_all(&pool)
        .await
        .expect("read the deletions");
    let left = Left {
        jobs,
        active,
        image: live_image(&pool).await,
        deletions,
        blocked: !blocked_now(&[HASH_A]).await.is_empty(),
    };
    pool.close().await;
    left
}

/// What a transaction that committed was for, by the rows that it wrote.
fn purpose(commit: &observer::Commit) -> Commit {
    let changed_a_job =
        |write: &observer::Write| write.relation == "queue_jobs" && write.old.is_some();
    if commit.writes.iter().any(changed_a_job) {
        Commit::Settle
    } else {
        Commit::Persist
    }
}

/// Queues one job, of a torrent with new content, one to delete, and one that is
/// not there. The torrent with new content had another classification, which goes.
pub(super) async fn seed_job(pool: &PgPool) -> String {
    seed_tmdb_fixture(pool).await;
    seed_torrent(pool, HASH_A, BANNED_NAME, 1_000).await;
    for sql in [
        "TRUNCATE deleted_torrents",
        "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
         SELECT info_hash, 'by-hand', now(), now() FROM torrents WHERE name LIKE 'Found%'",
    ] {
        sqlx::raw_sql(sql).execute(pool).await.expect("seed");
    }
    sqlx::query(
        "INSERT INTO torrent_contents (info_hash, content_type, languages, created_at, \
         updated_at, tsv, published_at, size) \
         VALUES (decode($1, 'hex'), 'audiobook', '[]', now(), now(), '', now(), 1)",
    )
    .bind(HASH_FOUND)
    .execute(pool)
    .await
    .expect("seed another classification");
    enqueue(
        &QueueStore::new(pool.clone()),
        &flags_on_params(&[HASH_FOUND, HASH_A, HASH_MISSING]),
    )
    .await
}

/// Runs [`seed_job`]'s job, and ends each `commit` with `fate`. Then drops that
/// worker and lets a second one finish. Checks both polls and returns what each
/// left. If the commit is rolled back, `bloom_filters` has had a row without
/// a filter.
///
/// The observer's triggers say independently of the proxy which of the first
/// worker's transactions committed, and whether anything was rolled back.
async fn run_job(worker: &PgConnectOptions, commit: Commit, fate: Fate) -> (Left, Left) {
    use AdmittedConsumeOutcome::{Settled, Split};
    use Commit::{Persist, Settle};
    use ConsumeOutcome::RetryScheduled;
    use Fate::{Acknowledged, ReplyLost, RolledBack};

    let url = std::env::var(TEST_DATABASE_URL).expect("checked by connect");
    let pool = connect().await;
    let parent = seed_job(&pool).await;
    if fate == Fate::RolledBack {
        sqlx::raw_sql(
            "INSERT INTO bloom_filters (key, created_at, updated_at) \
             VALUES ('blocked_torrents', now(), now())",
        )
        .execute(&pool)
        .await
        .expect("seed a row without a filter");
    }
    let mut observer = Observer::start(&url, TEST_DATABASE_NAME, process_torrent::TABLES)
        .await
        .expect("observe the database");
    let mut first = Driven::start(worker.clone().application_name("first"), found_answers()).await;
    let mut said = first.poll().await;
    while said.is_none() {
        let held = first.held.as_ref().expect("a commit").commit;
        let fate = if held == commit {
            fate
        } else {
            Fate::Acknowledged
        };
        said = first.end_commit(fate).await;
    }
    let ended = std::mem::take(&mut first.ended);
    assert!(ended.contains(&(commit, fate)), "{commit:?} in {ended:?}");
    let by_first = left(&parent).await;
    first.kill().await;
    let look = observer.look().await.expect("what the first one committed");
    let committed: Vec<Commit> = look.commits.iter().map(purpose).collect();
    let lasting = |(commit, fate): &(Commit, Fate)| (*fate != Fate::RolledBack).then_some(*commit);
    let expected: Vec<Commit> = ended.iter().filter_map(lasting).collect();
    assert_eq!(committed, expected, "{ended:?}");
    assert_eq!(
        look.undone.map(|writes| writes > 0),
        Some(fate == Fate::RolledBack),
        "{ended:?}: {look:?}"
    );

    let commits: Vec<_> = ended.iter().map(|(kind, _)| *kind).collect();
    assert_eq!(commits, [Persist, Settle]);
    let mut second =
        Driven::start(worker.clone().application_name("second"), found_answers()).await;
    let resumed = second.run_all(&pool).await;
    second.kill().await;
    observer.finish().await.expect("a whole history");
    pool.close().await;
    let end = left(&parent).await;

    // A cut on either side of COMMIT looks like a lost connection to the worker.
    // If it happened at Persist the worker still heard its retry settlement.
    let said = said.expect("the first poll");
    match (commit, fate, &said) {
        (Settle, Acknowledged, Ok(Split { job, children: 1 }))
        | (Persist, RolledBack | ReplyLost, Ok(Settled(RetryScheduled { job, .. }))) => {
            assert_eq!(job.id, parent, "first poll: {ended:?}");
            assert_eq!(
                job.original_status.as_str(),
                "pending",
                "first poll: {ended:?}"
            );
        }
        (Settle, RolledBack | ReplyLost, Err(QueuePgError::Database(sqlx::Error::Io(_)))) => {}
        _ => panic!("unexpected first poll after {ended:?}: {said:?}"),
    }

    // Only a committed split leaves the missing torrent in a separate active job.
    let [(id, status)] = by_first.active.as_slice() else {
        panic!("expected one active job after {ended:?}: {by_first:?}");
    };
    let split = commit == Settle && fate != RolledBack;
    assert_eq!(id != &parent, split, "active job after {ended:?}");
    let next = match (split, resumed.first()) {
        (true, Some(Ok(Settled(RetryScheduled { job, .. }))))
        | (false, Some(Ok(Split { job, children: 1 }))) => job,
        _ => panic!("unexpected first poll on restart after {ended:?}: {resumed:?}"),
    };
    assert_eq!(&next.id, id, "restart job after {ended:?}");
    assert_eq!(
        next.original_status.as_str(),
        status,
        "restart status after {ended:?}"
    );
    (by_first, end)
}

/// Each commit of a job, rolled back and unheard. The worker can't tell the two
/// apart, so it runs the job again, and that has to be right for both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn each_commit_can_fail_or_go_unheard() {
    use Commit::{Persist, Settle};
    use Fate::{Acknowledged, ReplyLost, RolledBack};

    // It finds content, deletes a torrent and splits a job, so it needs all rights of its role.
    let url = std::env::var(TEST_DATABASE_URL).expect("a migrated database");
    let mut admin = connect().await.acquire().await.expect("connect").detach();
    let (roles, worker) = Roles::make(&url, "process_torrent.sql")
        .await
        .expect("make the worker's role");
    let worker = PgConnectOptions::from_str(&worker).expect("the worker's URL");

    let (by_first, whole) = run_job(&worker, Settle, Acknowledged).await;
    assert_eq!(
        by_first.jobs,
        ["[found,banned,missing] processed 0", "[missing] pending 0"]
    );
    assert_eq!(
        whole.jobs,
        ["[found,banned,missing] processed 0", "[missing] failed 2"]
    );
    let is_old = |row: &String| row.contains("audiobook");
    assert!(!whole.image.iter().any(is_old), "{whole:?}");
    let written = |left: &Left| attached(&left.image, HASH_FOUND, "\"777\"");
    let content = |left: &Left| (left.image.iter()).any(|row| row.contains("\"Found Film\""));
    let tag = format!("tag {HASH_FOUND} by-hand");
    assert!(written(&whole) && content(&whole) && whole.image.contains(&tag));
    assert_eq!(
        (&whole.deletions[..], whole.blocked),
        (&[HASH_A.to_owned()][..], true)
    );

    // After the first worker: what the job and its retry job are, and whether the torrent to
    // keep is written, and the other one deleted and blocked. Never just one of the two.
    for (commit, fate, job, retry_job, is_done) in [
        (Persist, RolledBack, "retry", false, false),
        (Persist, ReplyLost, "retry", false, true),
        (Settle, RolledBack, "pending", false, true),
        (Settle, ReplyLost, "processed", true, true),
    ] {
        let case = format!("{commit:?} {fate:?}");
        let (by_first, end) = run_job(&worker, commit, fate).await;
        let mut jobs = vec![format!("[found,banned,missing] {job} 0")];
        if retry_job {
            jobs.push("[missing] pending 0".to_owned());
        }
        assert_eq!(by_first.jobs, jobs, "{case}");
        assert_eq!(
            (written(&by_first), content(&by_first)),
            (is_done, is_done),
            "{case}"
        );
        assert_eq!(
            (by_first.deletions.len(), by_first.blocked),
            (usize::from(is_done), is_done),
            "{case}"
        );

        let retries = u8::from(job == "retry");
        let jobs = [
            format!("[found,banned,missing] processed {retries}"),
            "[missing] failed 2".to_owned(),
        ];
        assert_eq!(end.jobs, jobs, "{case}");
        // Otherwise it is as if nothing had gone wrong.
        assert_eq!(end.image, whole.image, "{case}");
        assert_eq!(
            (&end.deletions, end.blocked),
            (&whole.deletions, whole.blocked),
            "{case}"
        );
    }
    roles
        .drop(&mut admin)
        .await
        .expect("drop the worker's role");
}

/// Stop the real resolver at the movie search, after its local lookup.
struct SlowSearch {
    answers: Arc<FakeTmdb>,
    waiting: tokio::sync::mpsc::UnboundedSender<tokio::sync::oneshot::Sender<()>>,
}

#[async_trait]
impl Transport for SlowSearch {
    async fn execute(&self, url: &Url) -> Answer {
        if url.path().ends_with("/search/movie") {
            let (answer, wait) = tokio::sync::oneshot::channel();
            self.waiting.send(answer).expect("a search");
            let _ = wait.await; // A failed probe must also release the worker.
        }
        self.answers.execute(url).await
    }
}

/// Require the exact row. NO KEY UPDATE on the torrent lets a foreign key's
/// KEY SHARE through and conflicts with the lock the writer must hold.
async fn check_locks(pool: &PgPool, id: &str, phase: &str, job: bool, rows: bool) {
    let torrent = "SELECT info_hash FROM torrents WHERE info_hash = decode($1, 'hex') \
                   FOR NO KEY UPDATE NOWAIT";
    let association = "SELECT id FROM torrent_contents WHERE info_hash = decode($1, 'hex') \
                       FOR UPDATE NOWAIT";
    let probes = [
        (
            "job",
            id,
            job,
            "SELECT id FROM queue_jobs WHERE id = $1 FOR UPDATE NOWAIT",
        ),
        ("torrent", HASH_FOUND, rows, torrent),
        ("association", HASH_FOUND, rows, association),
    ];
    for (name, value, held, sql) in probes {
        let mut tx = pool.begin().await.expect("begin probe");
        let probe = sqlx::query(sql).bind(value).fetch_all(&mut *tx).await;
        tx.rollback().await.expect("release probe");
        let blocked = match probe {
            Ok(found) => {
                assert_eq!(found.len(), 1, "{phase} {name} row");
                false
            }
            Err(error) => {
                let code = error.as_database_error().and_then(|e| e.code());
                assert_eq!(code.as_deref(), Some("55P03"), "{phase} {name} probe");
                true
            }
        };
        assert_eq!(blocked, held, "{phase} {name} lock");
    }
}

/// A slow lookup holds only the claim. The worker must release the torrent
/// and its answer as soon as the save commits, even before settlement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn the_worker_locks_the_torrent_only_after_the_lookup() {
    use std::time::Instant;

    let pool = connect().await;
    seed_tmdb_fixture(&pool).await;
    seed_association(&pool, HASH_FOUND, "audiobook", None, None).await;
    let prior = associations(&pool, HASH_FOUND).await;
    assert_eq!(prior.len(), 1);
    assert_eq!(prior[0].1["content_type"], "audiobook");
    let id = enqueue(
        &QueueStore::new(pool.clone()),
        &flags_on_params(&[HASH_FOUND]),
    )
    .await;
    let (waiting, mut searches) = tokio::sync::mpsc::unbounded_channel();
    let transport = SlowSearch {
        answers: FakeTmdb::new(found_answers()),
        waiting,
    };
    let mut worker = Driven::with_transport((*pool.connect_options()).clone(), transport).await;

    let delay = async {
        let answer = tokio::time::timeout(Duration::from_secs(30), searches.recv())
            .await
            .expect("the resolver must ask")
            .expect("one search");
        let start = Instant::now();
        check_locks(&pool, &id, "resolving", true, false).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let before = Instant::now();
        check_locks(&pool, &id, "waiting", true, false).await;
        let wait = start.elapsed();
        answer.send(()).expect("answer the search");
        (wait, before)
    };
    let (stopped, (wait, before)) = tokio::join!(worker.poll(), delay);
    assert!(stopped.is_none());
    assert_eq!(
        worker.held.as_ref().expect("persist").commit,
        Commit::Persist
    );

    // Bound the final continuous lock interval. These bounds include the
    // observer's own delay at the commit. Neither is a performance target.
    let locked = Instant::now();
    check_locks(&pool, &id, "persist", true, true).await;
    assert_eq!(associations(&pool, HASH_FOUND).await, prior);
    let lower = locked.elapsed();
    assert!(worker.end_commit(Fate::Acknowledged).await.is_none());
    let upper = before.elapsed();
    assert_eq!(worker.held.as_ref().expect("settle").commit, Commit::Settle);
    check_locks(&pool, &id, "settle", true, false).await;
    assert_eq!(job_status(&pool, &id).await, "pending");
    let movie = associations(&pool, HASH_FOUND).await;
    assert_eq!(movie.len(), 1);
    assert_eq!(movie[0].0.as_deref(), Some("777"));
    assert_eq!(movie[0].1["content_source"], "tmdb");
    assert_eq!(movie[0].1["content_type"], "movie");
    let result = worker.end_commit(Fate::Acknowledged).await;
    let Some(Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job }))) = result
    else {
        panic!("one processed job");
    };
    assert_eq!(job.id, id);
    worker.kill().await;

    check_locks(&pool, &id, "finished", false, false).await;
    let job = job_row(&pool, &id).await;
    assert_eq!(job.status, "processed");
    assert_eq!(job.retries, 0);
    assert!(job.ran_at_set && job.error.is_none());
    assert_eq!(queue_job_count(&pool).await, 1);
    assert_eq!(associations(&pool, HASH_FOUND).await, movie);
    println!(
        "resolver_us={} held_min_us={} held_max_us={}",
        wait.as_micros(),
        lower.as_micros(),
        upper.as_nanos().div_ceil(1_000)
    );
}

const DRIVE_REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const DRIVE_VARIANT: &str = "SPOCK_DRIVE_LOST_REPLIES";

/// The model's torrents and kinds, and the name that makes a torrent of a kind.
const TORRENTS: [&str; 3] = ["a", "b", "c"];
const KINDS: [(&str, Option<&str>); 3] = [
    ("Plain", Some("Synthetic Story.m4b")),
    ("Banned", Some(BANNED_NAME)),
    ("Gone", None),
];

/// Answers `spock test`. Every reply is read back from the database, but for what
/// the driver did itself (`produced`, `faults`), which commit the worker waits for,
/// and what it said.
struct Drive {
    options: PgConnectOptions,
    pool: PgPool,
    /// How the commits end that spock ends in this way.
    ends: fn(Fate) -> Fate,
    driven: Driven,
    /// The torrents of the job that were not there when the worker claimed it, and not
    /// blocked either.
    missing: BTreeSet<String>,
    report: &'static str,
    /// Sets the info hashes of a run apart.
    run: u32,
    produced: u32,
    faults: u32,
}

impl Drive {
    /// The worker connects with rights of its own, and the driver as a superuser.
    async fn start(superuser: PgConnectOptions, options: PgConnectOptions, variant: &str) -> Self {
        Self {
            pool: PgPoolOptions::new()
                .max_connections(2)
                .connect_with(superuser)
                .await
                .expect("connect the driver"),
            ends: match variant {
                "faithful" => |fate| fate,
                "takes-silence-for-success" => |fate| match fate {
                    Fate::RolledBack => Fate::FalselyAcknowledged,
                    _ => Fate::Acknowledged,
                },
                "takes-success-for-silence" => |fate| match fate {
                    Fate::Acknowledged => Fate::ReplyLost,
                    fate => fate,
                },
                "commits-what-failed" => |fate| match fate {
                    Fate::RolledBack => Fate::ReplyLost,
                    fate => fate,
                },
                other => panic!("unknown variant {other}"),
            },
            driven: Driven::start(options.clone(), Vec::new()).await,
            options,
            missing: BTreeSet::new(),
            report: "Nothing",
            run: 0,
            produced: 0,
            faults: 0,
        }
    }

    /// A new run. Its seed picks what each torrent is, so 27 of them have every mix.
    async fn reset(&mut self, seed: u64) {
        self.replace_worker().await;
        sqlx::raw_sql("TRUNCATE queue_jobs, queue_job_starts, torrents, deleted_torrents CASCADE")
            .execute(&self.pool)
            .await
            .expect("empty the tables");
        self.run += 1;
        (self.produced, self.faults) = (0, 0);
        let mut mix = usize::try_from(seed).expect("a small seed");
        for torrent in TORRENTS {
            if let (_, Some(name)) = KINDS[mix % KINDS.len()] {
                seed_torrent(&self.pool, &self.hash(torrent), name, 1_000).await;
            }
            mix /= KINDS.len();
        }
    }

    async fn replace_worker(&mut self) {
        let next = Driven::start(self.options.clone(), Vec::new()).await;
        std::mem::replace(&mut self.driven, next).kill().await;
        self.report = "Nothing";
    }

    fn hash(&self, torrent: &str) -> String {
        format!("{:08x}{torrent:0>32}", self.run)
    }

    fn torrent(&self, hash: &str) -> &'static str {
        let mut torrents = TORRENTS.into_iter();
        torrents
            .find(|torrent| self.hash(torrent) == hash)
            .unwrap_or_else(|| panic!("{hash} is no torrent of this run"))
    }

    /// Takes spock's step, or returns `false` if the worker is not where it is.
    async fn step(&mut self, action: &str, args: &Value) -> bool {
        let torrents = || -> BTreeSet<String> {
            serde_json::from_value(args[0].clone()).expect("a set of torrents")
        };
        match action {
            "enqueue" => {
                self.enqueue(&torrents()).await;
                return true;
            }
            "arrive" => {
                let hash = self.hash(args[0].as_str().expect("a torrent"));
                seed_torrent(&self.pool, &hash, "Synthetic Story.m4b", 1_000).await;
                return true;
            }
            "poll" => {
                self.poll(&torrents()).await;
                return true;
            }
            "kill" => {
                self.replace_worker().await;
                // Its job would pause now, and the model has no pauses. `lost_claims.spock` is
                // about them.
                sqlx::raw_sql("DELETE FROM queue_job_starts")
                    .execute(&self.pool)
                    .await
                    .expect("forget the lost claim");
                self.faults += 1;
                return true;
            }
            _ => {}
        }
        let (commit, end) = action.split_once('_').unwrap_or((action, ""));
        let commit = match commit {
            "persist" => Commit::Persist,
            "settle" => Commit::Settle,
            _ => panic!("the driver has no step {action}"),
        };
        let held = self.driven.held.as_ref().map(|held| held.commit);
        if held != Some(commit) {
            return false;
        }
        let fate = match end {
            "" => Fate::Acknowledged,
            "fails" => Fate::RolledBack,
            "goes_unheard" => Fate::ReplyLost,
            _ => panic!("the driver has no step {action}"),
        };
        let said = self.driven.end_commit((self.ends)(fate)).await;
        self.heard(said);
        self.faults += u32::from(fate != Fate::Acknowledged);
        true
    }

    async fn enqueue(&mut self, job: &BTreeSet<String>) {
        let hashes: Vec<String> = job.iter().map(|torrent| self.hash(torrent)).collect();
        let hashes: Vec<&str> = hashes.iter().map(String::as_str).collect();
        enqueue(
            &QueueStore::new(self.pool.clone()),
            &flags_on_params(&hashes),
        )
        .await;
        self.produced += 1;
    }

    /// Makes this job the only one that is due, and starts a poll.
    async fn poll(&mut self, job: &BTreeSet<String>) {
        let jobs = self.jobs().await;
        let job = jobs
            .iter()
            .find(|row| row.is_active() && row.torrents.iter().eq(job))
            .expect("the job that spock picked is active");
        sqlx::query(
            "UPDATE queue_jobs SET run_after = now() \
             + CASE WHEN id = $1 THEN interval '-1 second' ELSE interval '1 day' END \
             WHERE status IN ('pending', 'retry')",
        )
        .bind(&job.id)
        .execute(&self.pool)
        .await
        .expect("make one job due");
        let (there, blocked) = (self.named_in("torrents").await, self.blocked().await);
        self.missing = (job.torrents.iter())
            .filter(|name| !there.contains(name.as_str()) && !blocked.contains(name.as_str()))
            .cloned()
            .collect();
        self.report = "Nothing";
        let said = self.driven.poll().await;
        self.heard(said);
    }

    fn heard(&mut self, said: Option<Polled>) {
        match said {
            None => {}
            Some(Err(_)) => self.report = "Error",
            Some(Ok(AdmittedConsumeOutcome::Settled(
                ConsumeOutcome::Processed { .. }
                | ConsumeOutcome::RetryScheduled { .. }
                | ConsumeOutcome::Failed { .. },
            )))
            | Some(Ok(AdmittedConsumeOutcome::Split { children: 1, .. })) => {
                self.report = "Settled";
            }
            Some(Ok(other)) => panic!("the model has no such poll: {other:?}"),
        }
    }

    async fn state(&self) -> Value {
        let jobs = self.jobs().await;
        let mut active = BTreeMap::new();
        let mut ended = [("processed", BTreeMap::new()), ("failed", BTreeMap::new())];
        for job in &jobs {
            if job.is_active() {
                let twice = active.insert(&job.torrents, job.failed_runs);
                assert_eq!(twice, None, "two active jobs for {:?}", job.torrents);
            }
            for (status, counts) in &mut ended {
                if job.status == *status {
                    *counts.entry(&job.torrents).or_insert(0) += 1;
                }
            }
        }
        let [(_, processed), (_, failed)] = ended;
        let nothing = BTreeSet::new();
        let names: BTreeMap<String, String> =
            sqlx::query_as("SELECT encode(info_hash, 'hex'), name FROM torrents")
                .fetch_all(&self.pool)
                .await
                .expect("read the torrents")
                .into_iter()
                .collect();
        let kind = |torrent: &str| {
            let name = names.get(&self.hash(torrent)).map(String::as_str);
            let mut kinds = KINDS.into_iter();
            kinds.find(|(_, of)| *of == name).expect("a kind").0
        };
        json!({
            "torrent": TORRENTS.map(|torrent| (torrent, kind(torrent))),
            "written": self.named_in("torrent_contents").await,
            "deleted": self.named_in("deleted_torrents").await,
            "jobs": Vec::from_iter(active),
            "processed": Vec::from_iter(processed),
            "failed": Vec::from_iter(failed),
            "at": self.at(),
            "claimed": self.claimed(&jobs).await,
            "missing": if self.driven.held.is_some() { &self.missing } else { &nothing },
            "report": self.report,
            "filter": self.blocked().await,
            "produced": self.produced,
            "faults": self.faults,
        })
    }

    fn at(&self) -> &'static str {
        let Some(held) = &self.driven.held else {
            return "Idle";
        };
        let completes = |sql: &String| sql.contains("SET status = 'processed'");
        match held.commit {
            Commit::Persist => "Persisting",
            Commit::Settle if held.statements.iter().any(completes) => "Completing",
            Commit::Settle => "Failing",
            Commit::Other => unreachable!("go_on refuses it"),
        }
    }

    async fn blocked(&self) -> BTreeSet<&'static str> {
        let hash = |torrent: &str| -> InfoHash { self.hash(torrent).parse().expect("a hash") };
        let blocked = blocked(soon(&self.pool), &TORRENTS.map(hash))
            .await
            .expect("ask the filter");
        let is_blocked = |torrent: &&str| blocked.contains(&hash(torrent));
        TORRENTS.into_iter().filter(is_blocked).collect()
    }

    async fn named_in(&self, table: &str) -> BTreeSet<&'static str> {
        let sql = format!("SELECT encode(info_hash, 'hex') FROM {table}");
        let hashes: Vec<String> = sqlx::query_scalar(sqlx::AssertSqlSafe(sql))
            .fetch_all(&self.pool)
            .await
            .expect("read a table's torrents");
        hashes.iter().map(|hash| self.torrent(hash)).collect()
    }

    async fn jobs(&self) -> Vec<DrivenJob> {
        sqlx::query(
            "SELECT id, status::text AS status, payload::text AS payload, retries FROM queue_jobs",
        )
        .fetch_all(&self.pool)
        .await
        .expect("read the jobs")
        .iter()
        .map(|row| {
            let payload: Value = serde_json::from_str(row.get("payload")).expect("a payload");
            let hashes = payload["InfoHashes"].as_array().expect("InfoHashes");
            let status: String = row.get("status");
            DrivenJob {
                id: row.get("id"),
                torrents: hashes
                    .iter()
                    .map(|hash| self.torrent(hash.as_str().expect("a hash")).to_owned())
                    .collect(),
                // The first failure is no retry yet.
                failed_runs: row.get::<i32, _>("retries") + i32::from(status == "retry"),
                status,
            }
        })
        .collect()
    }

    /// The torrents of the job that the worker has claimed. It can also have locked one
    /// that waits, `FOR SHARE`, because that job already does what a new one would.
    async fn claimed(&self, jobs: &[DrivenJob]) -> BTreeSet<String> {
        let mut tx = self.pool.begin().await.expect("begin");
        let free: Vec<String> =
            sqlx::query_scalar("SELECT id FROM queue_jobs FOR SHARE SKIP LOCKED")
                .fetch_all(&mut *tx)
                .await
                .expect("read the jobs that are free");
        tx.rollback().await.expect("roll back");
        let mut locked = jobs.iter().filter(|job| !free.contains(&job.id));
        let claimed = locked.next();
        assert!(locked.next().is_none(), "the worker holds two jobs");
        claimed.map_or_else(BTreeSet::new, |job| job.torrents.clone())
    }
}

struct DrivenJob {
    id: String,
    status: String,
    torrents: BTreeSet<String>,
    failed_runs: i32,
}

impl DrivenJob {
    fn is_active(&self) -> bool {
        ["pending", "retry"].contains(&self.status.as_str())
    }
}

/// Works in a copy of the database, so that other tests can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-lost-replies.sh"]
async fn drive() {
    let Some(replies) = std::env::var_os(DRIVE_REPLIES) else {
        println!("{DRIVE_REPLIES} is not set, run by spock test");
        return;
    };
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let variant = std::env::var(DRIVE_VARIANT).expect("a variant");
    let mut copy = DatabaseCopy::new("bitmagnet_lost_replies").await;
    let worker = copy.role("process_torrent.sql").await;
    // The worker makes its own filter. One in the copied database belongs to a superuser.
    let mut inside = PgConnection::connect_with(&copy.options)
        .await
        .expect("connect to the copy");
    sqlx::raw_sql("DELETE FROM bloom_filters")
        .execute(&mut inside)
        .await
        .expect("empty the filters");
    let mut drive = Drive::start(copy.options.clone(), worker, &variant).await;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        let took = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                drive.reset(request["seed"].as_u64().expect("a seed")).await;
                true
            }
            Some("step") => {
                let action = request["action"].as_str().expect("an action");
                let action = action.rsplit("::").next().expect("its name");
                drive.step(action, &request["args"]).await
            }
            _ => panic!("unknown request {request}"),
        };
        let outcome = if took { "took" } else { "refused" };
        let reply = json!({ "outcome": outcome, "state": drive.state().await });
        writeln!(replies, "{reply}").expect("reply");
    }
    copy.drop().await;
}

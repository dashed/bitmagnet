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

use bitmagnet_bloom::{StableBloomFilter, StableBloomGeometry};
use bitmagnet_commit_trace::observer::{self, Observer};
use bitmagnet_commit_trace::process_torrent;
use serde_json::json;
use sqlx::postgres::PgSslMode;
use sqlx::{Connection as _, PgConnection};
use tokio::task::JoinHandle;

use super::commit_proxy::{Commit, CommitProxy, Fate, Held};
use super::roles::Roles;
use super::*;

type Polled = Result<AdmittedConsumeOutcome, String>;

/// The real worker, and the commit that it waits for, if there is one.
struct Driven {
    proxy: CommitProxy,
    worker: Arc<ProcessTorrentWorker>,
    manager: PersistentBlockingManager,
    polling: Option<JoinHandle<Polled>>,
    held: Option<Held>,
    /// How its commits ended, in order.
    ended: Vec<(Commit, Fate)>,
}

impl Driven {
    async fn start(options: PgConnectOptions, tmdb: Vec<(&'static str, Answer)>) -> Self {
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
                FakeTmdb::new(tmdb),
            )),
        );
        let manager = PersistentBlockingManager::new(pool.clone());
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(pool),
            Materializer::from_core_with_resolver(
                Arc::new(resolver),
                tokio::runtime::Handle::current(),
            )
            .expect("compile embedded classifier"),
            Arc::new(manager.clone()),
            sole_config(),
        );
        Self {
            proxy,
            worker: Arc::new(worker),
            manager,
            polling: None,
            held: None,
            ended: Vec::new(),
        }
    }

    /// Starts a poll, and goes on as [`Self::go_on`].
    async fn poll(&mut self) -> Option<Polled> {
        let worker = Arc::clone(&self.worker);
        self.polling = Some(tokio::spawn(async move {
            worker.run_once().await.map_err(|error| error.to_string())
        }));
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

    /// Drops the worker with all it has in memory, and its connections.
    async fn kill(mut self) {
        if let Some(polling) = self.polling.take() {
            polling.abort();
            let _ = polling.await;
        }
        self.proxy.cut().await;
    }
}

/// The persisted filter, read without the blocking manager, which writes it.
async fn persisted_filter(connection: &mut PgConnection) -> Option<StableBloomFilter> {
    let bytes: Vec<u8> =
        sqlx::query_scalar("SELECT lo_get(oid) FROM bloom_filters WHERE oid IS NOT NULL")
            .fetch_optional(connection)
            .await
            .expect("read the persisted filter")?;
    let geometry = StableBloomGeometry::new(100_000_000, 2, 5, 49).expect("Go's geometry");
    Some(StableBloomFilter::from_bytes(&bytes, geometry).expect("decode the persisted filter"))
}

fn has(filter: Option<&StableBloomFilter>, info_hash: &str) -> bool {
    let hash: InfoHash = info_hash.parse().expect("an info hash");
    filter.is_some_and(|filter| filter.test(hash.as_slice()))
}

/// What a job left behind.
#[derive(Debug, PartialEq)]
struct Left {
    /// Each job's torrents, status and retries.
    jobs: Vec<String>,
    /// The processor's own rows, tags included.
    image: Vec<String>,
    deletions: Vec<String>,
    blocked: bool,
}

async fn left() -> Left {
    let pool = connect().await;
    let jobs = sqlx::query(
        "SELECT payload::text AS payload, status::text AS status, retries FROM queue_jobs",
    )
    .fetch_all(&pool)
    .await
    .expect("read the jobs");
    let mut jobs: Vec<String> = jobs
        .iter()
        .map(|row| {
            let payload: Value = serde_json::from_str(row.get("payload")).expect("a payload");
            let mut names = payload["InfoHashes"].to_string();
            for (hash, name) in [
                (HASH_FOUND, "found"),
                (HASH_A, "banned"),
                (HASH_MISSING, "missing"),
            ] {
                names = names.replace(&format!("\"{hash}\""), name);
            }
            let status: String = row.get("status");
            format!("{names} {status} {}", row.get::<i32, _>("retries"))
        })
        .collect();
    jobs.sort();
    let deletions = sqlx::query_scalar("SELECT encode(info_hash, 'hex') FROM deleted_torrents")
        .fetch_all(&pool)
        .await
        .expect("read the deletions");
    let mut connection = pool.acquire().await.expect("a connection").detach();
    let left = Left {
        jobs,
        image: live_image(&pool).await,
        deletions,
        blocked: has(persisted_filter(&mut connection).await.as_ref(), HASH_A),
    };
    connection.close().await.expect("close the connection");
    pool.close().await;
    left
}

/// What a transaction that committed was for, by the rows that it wrote.
fn purpose(commit: &observer::Commit) -> Commit {
    let wrote = |relation: &str| commit.writes.iter().any(|write| write.relation == relation);
    let changed_a_job =
        |write: &observer::Write| write.relation == "queue_jobs" && write.old.is_some();
    if commit.writes.iter().any(changed_a_job) {
        Commit::Settle
    } else if wrote("torrent_contents") {
        Commit::Persist
    } else {
        Commit::Flush
    }
}

/// Runs one job, of a torrent with new content, one to delete, and one that is
/// not there, and ends each `commit` with `fate`. Then drops that worker and
/// lets a second one finish. Returns what the first one said, and what each left.
///
/// The torrent with new content had another classification, which goes. If the
/// commit is rolled back, `bloom_filters` has had a row without a filter.
///
/// The observer's triggers say independently of the proxy which of the first
/// worker's transactions committed, and whether anything was rolled back.
async fn run_job(worker: &PgConnectOptions, commit: Commit, fate: Fate) -> (Polled, Left, Left) {
    let url = std::env::var(TEST_DATABASE_URL).expect("checked by connect");
    let pool = connect().await;
    seed_tmdb_fixture(&pool).await;
    seed_torrent(&pool, HASH_A, BANNED_NAME, 1_000).await;
    for sql in [
        "TRUNCATE deleted_torrents",
        "INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
         SELECT info_hash, 'by-hand', now(), now() FROM torrents WHERE name LIKE 'Found%'",
    ] {
        sqlx::raw_sql(sql).execute(&pool).await.expect("seed");
    }
    sqlx::query(
        "INSERT INTO torrent_contents (info_hash, content_type, languages, created_at, \
         updated_at, tsv, published_at, size) \
         VALUES (decode($1, 'hex'), 'audiobook', '[]', now(), now(), '', now(), 1)",
    )
    .bind(HASH_FOUND)
    .execute(&pool)
    .await
    .expect("seed another classification");
    if fate == Fate::RolledBack {
        sqlx::raw_sql(
            "INSERT INTO bloom_filters (key, created_at, updated_at) \
             VALUES ('blocked_torrents', now(), now())",
        )
        .execute(&pool)
        .await
        .expect("seed a row without a filter");
    }
    enqueue(
        &QueueStore::new(pool.clone()),
        &flags_on_params(&[HASH_FOUND, HASH_A, HASH_MISSING]),
    )
    .await;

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
    let by_first = left().await;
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

    let mut second =
        Driven::start(worker.clone().application_name("second"), found_answers()).await;
    for _ in 0..20 {
        sqlx::raw_sql(
            "UPDATE queue_jobs SET run_after = now() - interval '1 second' \
             WHERE status IN ('pending', 'retry')",
        )
        .execute(&pool)
        .await
        .expect("end every backoff");
        let mut polled = second.poll().await;
        while polled.is_none() {
            polled = second.end_commit(Fate::Acknowledged).await;
        }
        if let Some(Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty))) = polled {
            second.kill().await;
            observer.finish().await.expect("a whole history");
            pool.close().await;
            return (said.expect("the first poll"), by_first, left().await);
        }
    }
    panic!("the queue does not settle");
}

/// Each commit of a job, rolled back and unheard. The worker can't tell the two
/// apart, so it runs the job again, and that has to be right for both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn each_commit_can_fail_or_go_unheard() {
    use Commit::{Flush, Persist, Settle};
    use Fate::{Acknowledged, ReplyLost, RolledBack};

    // It finds content, deletes a torrent and splits a job, so it needs all rights of its role.
    let url = std::env::var(TEST_DATABASE_URL).expect("a migrated database");
    let mut admin = connect().await.acquire().await.expect("connect").detach();
    let (roles, worker) = Roles::make(&url, "process_torrent.sql")
        .await
        .expect("make the worker's role");
    let worker = PgConnectOptions::from_str(&worker).expect("the worker's URL");

    let (said, by_first, whole) = run_job(&worker, Settle, Acknowledged).await;
    assert!(
        matches!(said, Ok(AdmittedConsumeOutcome::Split { children: 1, .. })),
        "{said:?}"
    );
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
    // keep is written and the other one deleted and blocked. After the second worker: whether a
    // job for the deleted torrent failed.
    for (commit, fate, job, retry_job, is_written, is_deleted, deleted_fails) in [
        (Flush, RolledBack, "retry", false, false, false, false),
        (Flush, ReplyLost, "retry", false, false, true, true),
        (Persist, RolledBack, "retry", false, false, true, true),
        (Persist, ReplyLost, "retry", false, true, true, true),
        (Settle, RolledBack, "pending", false, true, true, true),
        (Settle, ReplyLost, "processed", true, true, true, false),
    ] {
        let case = format!("{commit:?} {fate:?}");
        let (said, by_first, end) = run_job(&worker, commit, fate).await;
        assert_eq!(said.is_err(), commit == Settle, "{case}: {said:?}");
        let mut jobs = vec![format!("[found,banned,missing] {job} 0")];
        if retry_job {
            jobs.push("[missing] pending 0".to_owned());
        }
        assert_eq!(by_first.jobs, jobs, "{case}");
        assert_eq!(
            (written(&by_first), content(&by_first)),
            (is_written, is_written),
            "{case}"
        );
        assert_eq!(
            (by_first.deletions.len(), by_first.blocked),
            (usize::from(is_deleted), is_deleted),
            "{case}"
        );

        let retries = u8::from(job == "retry");
        // No torrent is named by two failed jobs.
        let failed = if deleted_fails {
            "[banned,missing]"
        } else {
            "[missing]"
        };
        let mut jobs = vec![
            format!("{failed} failed 2"),
            format!("[found,banned,missing] processed {retries}"),
        ];
        jobs.sort();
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
/// the driver did itself (`produced`, `faults`, `has_flushed`), which commit the
/// worker waits for, what it still has to flush, and what it said.
struct Drive {
    options: PgConnectOptions,
    pool: PgPool,
    /// How the commits end that spock ends in this way.
    ends: fn(Fate) -> Fate,
    driven: Driven,
    /// The torrents of the job that were not there when the worker claimed it.
    missing: BTreeSet<String>,
    report: &'static str,
    /// The worker has heard that a flush of its own was committed.
    has_flushed: bool,
    /// The persisted filter after the last commit that writes it.
    filter: Option<StableBloomFilter>,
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
            has_flushed: false,
            filter: None,
            run: 0,
            produced: 0,
            faults: 0,
        }
    }

    /// A new run. Its seed picks what each torrent is, so 27 of them have every mix.
    async fn reset(&mut self, seed: u64) {
        self.replace_worker().await;
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents, deleted_torrents CASCADE")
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
        self.has_flushed = false;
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
                self.faults += 1;
                return true;
            }
            _ => {}
        }
        let (commit, end) = action.split_once('_').unwrap_or((action, ""));
        let commit = match commit {
            "flush" => Commit::Flush,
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
        if commit == Commit::Flush {
            self.has_flushed |= fate == Fate::Acknowledged;
            let mut connection = self.pool.acquire().await.expect("a connection");
            self.filter = persisted_filter(&mut connection).await;
        }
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
        self.missing = self.gone(&job.torrents).await;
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
        let mut state = json!({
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
            "filter": BTreeSet::from_iter(self.blocked()),
            "has_flushed": self.has_flushed,
            "produced": self.produced,
            "faults": self.faults,
        });
        // Before that, asking the manager would make it flush.
        if self.has_flushed {
            let mut buffer = BTreeSet::new();
            for torrent in TORRENTS {
                let hash = self.hash(torrent).parse().expect("an info hash");
                let left = self.driven.manager.filter(&[hash]).await.expect("filter");
                if left.is_empty() && !self.blocked().any(|blocked| blocked == torrent) {
                    buffer.insert(torrent);
                }
            }
            state["buffer"] = json!(buffer);
        }
        state
    }

    async fn gone(&self, torrents: &BTreeSet<String>) -> BTreeSet<String> {
        let there = self.named_in("torrents").await;
        let gone = torrents
            .iter()
            .filter(|name| !there.contains(name.as_str()));
        gone.cloned().collect()
    }

    fn at(&self) -> &'static str {
        let Some(held) = &self.driven.held else {
            return "Idle";
        };
        let completes = |sql: &String| sql.contains("SET status = 'processed'");
        match held.commit {
            Commit::Flush => "Flushing",
            Commit::Persist => "Persisting",
            Commit::Settle if held.statements.iter().any(completes) => "Completing",
            Commit::Settle => "Failing",
            Commit::Other => unreachable!("go_on refuses it"),
        }
    }

    fn blocked(&self) -> impl Iterator<Item = &'static str> + '_ {
        let blocked = |torrent: &&str| has(self.filter.as_ref(), &self.hash(torrent));
        TORRENTS.into_iter().filter(blocked)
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

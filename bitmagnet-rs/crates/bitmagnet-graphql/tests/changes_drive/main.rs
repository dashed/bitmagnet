//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/user_changes.spock` with
//! the real changes of the web app and the real sole worker, on PostgreSQL. With `--endpoints`
//! these are the requests of the JSON API, and otherwise the mutations of GraphQL.
//! `docs/dev/rust-rewrite/spec/drive-changes.sh` starts it.
//!
//! What stands in: the search for films, which finds one for every name.
//!
//! Each request and the worker have a [`Gate`] of their own in front of PostgreSQL. It holds a
//! request before its first statement, and the worker before it reads the hints (it has read the
//! torrents by then) and before it settles. A request that fails does so in a trigger, or loses
//! its connection. A job fails because the search for films does, or because the worker loses the one
//! connection that it reads with. If it loses all of them, it can't say that the job failed.
//!
//! What the state says is read from the database, from the gates and from the answers. The driver
//! remembers what the worker has read, whether its write wrote anything, and which torrent a user
//! saw, as nobody else can see that.
//!
//! Go's importer is not here. What it leaves in the database is written in its place.
//!
//! With `--each-happens`, it writes the file that `SPOCK_DRIVE_HAPPENED` names, with [`Ways`] at the
//! end of the name, but only if all that [`Happened`] lists came up. With `--puts-back`, the file has
//! `PutsBack` at the end of its name, and only that has to have come up. It removes the file first, so
//! an old one says nothing. After dropping its database it writes one line, `user_changes NAME ok`,
//! where NAME is the suffix. Whoever runs the test has to check it, as Spock can miss a driver's error
//! when it ends.

mod gate;

#[path = "../../../bitmagnet-processor/tests/drive/mod.rs"]
mod drive;

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use async_trait::async_trait;
use axum::Router;
use bitmagnet_api::{Api, Server};
use bitmagnet_blocking::{blocked, delete_and_block, Doomed};
use bitmagnet_classifier::resolver::tmdb;
use bitmagnet_classifier::{ContentResolver, ContentResultItem, ResolveError};
use bitmagnet_db::Reader;
use bitmagnet_graphql::schema::{
    DeleteTagsRequest, PgQueueMutationsRuntime, PgTorrentDeleteMutationsRuntime,
    PgTorrentReprocessMutationsRuntime, PgTorrentTagMutationsRuntime, PurgeJobsRequest,
    PutTagsRequest, QueueMutationsRuntime as _, TorrentDeleteMutationsRuntime as _,
    TorrentDeleteRequest, TorrentReprocessMutationsError, TorrentReprocessMutationsRuntime as _,
    TorrentReprocessRequest, TorrentTagMutationsError, TorrentTagMutationsRuntime as _,
};
use bitmagnet_model::{Content, ContentType, InfoHash};
use bitmagnet_processor::{Materializer, ProcessTorrentWorker, ProcessTorrentWorkerConfig};
use bitmagnet_queue::{
    process_torrent_job, AdmittedConsumeOutcome, ConsumeOutcome, ProcessTorrentParams, ProtocolId,
    QueueJob, QueueJobOptions, QueueStore,
};
use bitmagnet_service::catalog::Catalog;
use bitmagnet_service::health::{Health, HealthConfig};
use bitmagnet_service::present::rfc3339;
use bitmagnet_service::Search;
use chrono::{DateTime, Utc};
use drive::{Database, Drive};
use gate::Gate;
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use tokio::task::JoinHandle;
use tower::ServiceExt as _;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_PROCESSOR_TEST_DATABASE_URL";

// The model's constants, for the steps that it does not allow.
const REQUESTS: [&str; 2] = ["a", "b"];
const REPEATS: u32 = 2;
const IMPORTS: u32 = 1;
const KILLS: u32 = 1;

const NAME: &str = "Unknown Picture 2004 720p WEB-DL x264-GRP.mkv";
const TAG: &str = "favourite";
const READS_THE_HINTS: &str = "FROM torrent_hints";
const REPLACES: &str = "claimed_fingerprint =>";
const SETTLES: &str = "SET status = 'processed'";
const TIMEOUT: Duration = Duration::from_secs(60);

fn main() -> Result<()> {
    // `cargo test` runs this too. Only spock talks to it.
    if std::env::var_os("SPOCK_DRIVE_CHANGES").is_none() {
        println!("SPOCK_DRIVE_CHANGES not set: run by spock test");
        return Ok(());
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(serve())
}

async fn serve() -> Result<()> {
    let args = std::env::var("SPOCK_DRIVE_CHANGES")?;
    let args: Vec<_> = args.split_whitespace().collect();
    let has = |arg| args.contains(&arg);
    let ways = match (has("--endpoints"), has("--read-only")) {
        (false, _) => Ways::Mutations,
        (true, false) => Ways::Endpoints,
        (true, true) => Ways::EndpointsThatOnlyRead,
    };
    let shows = if has("--each-happens") {
        Some(match ways {
            Ways::Mutations => "Mutations",
            Ways::Endpoints => "Endpoints",
            Ways::EndpointsThatOnlyRead => "EndpointsThatOnlyRead",
        })
    } else if has("--puts-back") {
        Some("PutsBack")
    } else {
        None
    };
    let evidence = shows.and_then(|what| {
        let file = std::env::var("SPOCK_DRIVE_HAPPENED").ok()?;
        Some((PathBuf::from(format!("{file}.{what}")), what))
    });
    if let Some((file, _)) = evidence.as_ref().filter(|(file, _)| file.exists()) {
        std::fs::remove_file(file)?;
    }
    let mut database = Database::copy(TEMPLATE_URL, "bitmagnet_changes_drive").await?;
    let answered: Result<()> = async {
        let worker = database.roles("process_torrent.sql").await?;
        let mut world = World::start(&database.url, &worker, ways).await?;
        let answered = drive::answer(&mut world).await;
        world.stop().await?;
        answered?;
        if evidence.is_some() {
            eprintln!("{:?}", world.happened);
            if has("--each-happens") {
                world.happened.each(ways)?;
            } else {
                ensure!(world.happened.put_back, "the worker put nothing back");
            }
        }
        Ok(())
    }
    .await;
    database.drop().await?;
    answered?;
    if let Some((file, what)) = evidence {
        std::fs::write(file, format!("user_changes {what} ok\n"))?;
    }
    Ok(())
}

/// What a test has to come across, or it has shown little.
///
/// That a purge of GraphQL has to wait is not in this list, and can't be. The model of `as_before` does
/// not allow that step, so it comes up only if spock tries it anyway. The test `a_purge_waits` shows it
/// each time.
#[derive(Debug, Default)]
struct Happened {
    /// These were committed between the worker's read and its write.
    between: BTreeSet<Change>,
    /// These were sent again after they were done.
    repeated: BTreeSet<Change>,
    not_found: bool,
    failed: bool,
    /// A deletion was repeated after someone had imported the torrent. A mutation deletes the import,
    /// and the JSON API leaves it alone.
    met_an_import: bool,
    /// A reprocess met a job that waits for its next try.
    met_a_delayed_job: bool,
    /// The worker settled a changed torrent with a replacement, and a fresh one without.
    put_back: bool,
    processed: bool,
    /// A job failed because one connection of the worker broke.
    lost_a_connection: bool,
    /// A job failed because the search for films did.
    found_no_film: bool,
}

impl Happened {
    fn each(&self, ways: Ways) -> Result<()> {
        // The purge of GraphQL can't be committed while a job runs. Its reprocess writes the torrent, and
        // then the worker puts that back. With the endpoints it takes a deletion and an import, which have
        // a test of their own.
        let mutates = ways == Ways::Mutations;
        let between = Change::ALL
            .into_iter()
            .filter(|change| !mutates || *change != Change::Purge);
        ensure!(
            between.clone().all(|change| self.between.contains(&change))
                && Change::ALL
                    .iter()
                    .all(|change| self.repeated.contains(change))
                && self.not_found
                && self.failed
                && self.met_an_import
                && self.met_a_delayed_job
                && self.processed
                && (self.put_back || !mutates)
                && self.lost_a_connection
                && self.found_no_film,
            "something did not come up: {self:?}"
        );
        Ok(())
    }
}

/// Finds a film for every name, unless it is down.
#[derive(Default)]
struct Films {
    down: AtomicBool,
}

fn down<T>() -> Result<T, ResolveError> {
    Err(ResolveError::Tmdb("operation timed out".to_owned()))
}

#[async_trait]
impl ContentResolver for Films {
    async fn content_by_id(
        &self,
        content_type: ContentType,
        _: &str,
        _: &str,
    ) -> Result<Option<Content>, ResolveError> {
        Ok(Some(film(content_type)))
    }

    async fn content_by_search(
        &self,
        content_type: ContentType,
        _: &str,
        _: Option<u16>,
    ) -> Result<Vec<ContentResultItem>, ResolveError> {
        if self.down.load(Ordering::SeqCst) {
            return down();
        }
        Ok(vec![ContentResultItem {
            content: film(content_type),
            query_string_rank: 1.0,
        }])
    }

    async fn tmdb_find_by_external_id(
        &self,
        _: &tmdb::FindByIdRequest,
    ) -> Result<tmdb::FindByIdResponse, ResolveError> {
        down()
    }

    async fn tmdb_movie_details(
        &self,
        _: &tmdb::MovieDetailsRequest,
    ) -> Result<Option<tmdb::MovieDetailsResponse>, ResolveError> {
        down()
    }

    async fn tmdb_tv_details(
        &self,
        _: &tmdb::TvDetailsRequest,
    ) -> Result<Option<tmdb::TvDetailsResponse>, ResolveError> {
        down()
    }

    async fn tmdb_search_movie(
        &self,
        _: &tmdb::SearchMovieRequest,
    ) -> Result<tmdb::SearchMovieResponse, ResolveError> {
        down()
    }

    async fn tmdb_search_tv(
        &self,
        _: &tmdb::SearchTvRequest,
    ) -> Result<tmdb::SearchTvResponse, ResolveError> {
        down()
    }
}

fn film(content_type: ContentType) -> Content {
    let film = json!({
        "type": content_type,
        "source": "tmdb",
        "id": "1",
        "title": "Unknown Picture",
        "release_year": 2004,
    });
    serde_json::from_value(film).expect("a film")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Change {
    Delete,
    Tag,
    Untag,
    Reprocess,
    Purge,
}

impl Change {
    const ALL: [Self; 5] = [
        Self::Delete,
        Self::Tag,
        Self::Untag,
        Self::Reprocess,
        Self::Purge,
    ];

    fn parse(name: &Value) -> Result<Self> {
        let named = Self::ALL
            .into_iter()
            .find(|one| *name == format!("{one:?}"));
        named.with_context(|| format!("unknown change {name}"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Done,
    NotFound,
    /// There is a newer one than the user saw.
    Changed,
    Failed,
}

/// What a client sends, and sends again as it was.
#[derive(Debug, Clone, Copy)]
struct Request {
    change: Change,
    hash: InfoHash,
    /// How often the torrent had been imported when the user saw it, and when it was created.
    saw: u32,
    created: DateTime<Utc>,
}

enum Phase {
    New,
    /// The gate holds it, or the client has its answer already.
    Sent(Request, JoinHandle<Answer>),
    Over(Request, Answer),
    Answered(Change, Answer),
}

/// How a change gets into the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ways {
    /// The mutations of GraphQL.
    Mutations,
    /// The requests of the JSON API.
    Endpoints,
    /// The same, of a server that has no role for changes.
    EndpointsThatOnlyRead,
}

/// Nobody searches here.
struct NoSearch;

impl Search for NoSearch {}

/// The changes as the servers have them, with their own way to the database.
struct Changes {
    /// The JSON API.
    endpoints: Option<Router>,
    delete: PgTorrentDeleteMutationsRuntime,
    tags: PgTorrentTagMutationsRuntime,
    reprocess: PgTorrentReprocessMutationsRuntime,
    queue: PgQueueMutationsRuntime,
}

impl Changes {
    fn new(ways: Ways, pool: PgPool) -> Result<Self> {
        // Nobody asks for it here, so it gets no connection to this database.
        let nobody = PgPool::connect_lazy("postgres://127.0.0.1:1/nobody")?;
        let health = Health::start(nobody, HealthConfig::default());
        let endpoints = (ways != Ways::Mutations).then(|| {
            let changes = bitmagnet_service::Changes::new(pool.clone(), TIMEOUT / 2);
            Api::new().serve(Server {
                search: Arc::new(NoSearch),
                catalog: Catalog::new(pool.clone(), TIMEOUT),
                changes: (ways == Ways::Endpoints).then_some(changes),
                health,
                version: String::new(),
                time_limit: TIMEOUT,
            })
        });
        Ok(Self {
            endpoints,
            delete: PgTorrentDeleteMutationsRuntime::new(pool.clone()),
            tags: PgTorrentTagMutationsRuntime::new(pool.clone()),
            reprocess: PgTorrentReprocessMutationsRuntime::new(pool.clone())?,
            queue: PgQueueMutationsRuntime::new(pool),
        })
    }

    async fn make(&self, request: Request) -> Answer {
        match &self.endpoints {
            Some(api) => ask(api.clone(), request).await,
            None => self.mutate(request).await,
        }
    }

    async fn mutate(&self, Request { change, hash, .. }: Request) -> Answer {
        let info_hashes = vec![hash];
        let tag_names = vec![TAG.to_owned()];
        let error = match change {
            Change::Delete => {
                let request = TorrentDeleteRequest { info_hashes };
                self.delete
                    .delete(request)
                    .await
                    .err()
                    .map(|e| e.to_string())
            }
            Change::Tag => {
                let request = PutTagsRequest {
                    info_hashes,
                    tag_names,
                };
                match self.tags.put_tags(request).await {
                    Err(TorrentTagMutationsError::Database(sqlx::Error::Database(error)))
                        if error.is_foreign_key_violation() =>
                    {
                        return Answer::NotFound;
                    }
                    made => made.err().map(|e| e.to_string()),
                }
            }
            Change::Untag => {
                let request = DeleteTagsRequest {
                    info_hashes,
                    tag_names,
                };
                self.tags
                    .delete_tags(request)
                    .await
                    .err()
                    .map(|e| e.to_string())
            }
            Change::Reprocess => {
                let flags = ["apis_enabled", "local_search_enabled"]
                    .map(|flag| (flag.to_owned(), Value::Bool(false)));
                let params = ProcessTorrentParams {
                    classifier_flags: Some(flags.into_iter().collect()),
                    info_hashes: ProtocolId::from_hex(&hash.to_string())
                        .expect("a hash")
                        .into(),
                    ..ProcessTorrentParams::default()
                };
                match self
                    .reprocess
                    .reprocess(TorrentReprocessRequest { params })
                    .await
                {
                    Err(TorrentReprocessMutationsError::AllFailed(error))
                        if error == "missing 1 info hashes" =>
                    {
                        return Answer::NotFound;
                    }
                    made => made.err().map(|e| e.to_string()),
                }
            }
            Change::Purge => {
                let request = PurgeJobsRequest {
                    queues: Vec::new(),
                    statuses: Vec::new(),
                };
                self.queue
                    .purge_jobs(request)
                    .await
                    .err()
                    .map(|e| e.to_string())
            }
        };
        match error {
            None => Answer::Done,
            Some(error) => {
                eprintln!("{change:?}: {error}");
                Answer::Failed
            }
        }
    }
}

/// Sends a change to the JSON API, as the web app does.
async fn ask(api: Router, request: Request) -> Answer {
    let Request {
        change,
        hash,
        saw,
        created,
    } = request;
    let info_hashes = [hash.to_string()];
    // Both ways to a tag, by turns.
    let tag = if saw.is_multiple_of(2) { "add" } else { "set" };
    let (path, body) = match change {
        Change::Delete => {
            let seen = json!({ "infoHash": info_hashes[0], "createdAt": rfc3339(created) });
            ("/api/torrents/delete", json!({ "torrents": [seen] }))
        }
        Change::Tag => (
            "/api/torrents/tags",
            json!({ "infoHashes": info_hashes, "change": { tag: [TAG] } }),
        ),
        Change::Untag => (
            "/api/torrents/tags",
            json!({ "infoHashes": info_hashes, "change": { "remove": [TAG] } }),
        ),
        // With this search the job is the one that the crawler and the importer ask for.
        Change::Reprocess => (
            "/api/torrents/reprocess",
            json!({ "infoHashes": info_hashes, "search": "apis" }),
        ),
        Change::Purge => (
            "/api/queue/purge",
            json!({ "queues": null, "statuses": null }),
        ),
    };
    let sent = axum::http::Request::post(path)
        .header("Content-Type", "application/json")
        .body(axum::body::Body::from(body.to_string()))
        .expect("a request");
    let answer = api.oneshot(sent).await.expect("it always answers");
    let is_done = answer.status().is_success();
    let answer = axum::body::to_bytes(answer.into_body(), usize::MAX).await;
    let answer: Value =
        serde_json::from_slice(&answer.expect("a body")).expect("the answer is JSON");
    match answer["error"]["code"].as_str() {
        None if is_done && change != Change::Purge => Answer::Done,
        // One request may delete more jobs than there are here.
        None if is_done && answer["done"] == true => Answer::Done,
        Some("torrents_not_found") if answer["error"]["infoHashes"] == json!(info_hashes) => {
            Answer::NotFound
        }
        Some("torrents_replaced") if answer["error"]["infoHashes"] == json!(info_hashes) => {
            Answer::Changed
        }
        _ => {
            eprintln!("{change:?}: {answer}");
            Answer::Failed
        }
    }
}

struct Client {
    name: &'static str,
    gate: Arc<Gate>,
    changes: Arc<Changes>,
    phase: Phase,
}

impl Client {
    async fn start(name: &'static str, database: &PgConnectOptions, ways: Ways) -> Result<Self> {
        let (gate, pool) = behind_a_gate(name, database).await?;
        let changes = Changes::new(ways, pool)?;
        Ok(Self {
            name,
            gate,
            changes: Arc::new(changes),
            phase: Phase::New,
        })
    }

    /// Sends the change, and waits until its first statement is at the gate.
    async fn send(&mut self, request: Request) -> Result<()> {
        self.gate.hold(&[""]);
        let changes = Arc::clone(&self.changes);
        let task = tokio::spawn(async move { changes.make(request).await });
        until("a request came to the gate", async || {
            Ok(self.gate.held().is_some() || task.is_finished())
        })
        .await?;
        self.phase = if self.gate.held().is_some() {
            Phase::Sent(request, task)
        } else {
            Phase::Over(request, task.await?)
        };
        Ok(())
    }

    /// Lets the request go on, and waits until it is over. If it has to wait for someone else, it
    /// is stopped and sent again.
    async fn go_on(&mut self, others: &PgPool) -> Result<bool> {
        let Phase::Sent(request, task) = &self.phase else {
            bail!("{} has not sent anything", self.name);
        };
        let request = *request;
        self.gate.hold(&[]);
        self.gate.pass();
        let mut waits = None;
        until("a request ended", async || {
            waits = waiting(others, self.name).await?;
            Ok(task.is_finished() || waits.is_some())
        })
        .await?;
        if waits.is_some() && !task.is_finished() {
            sqlx::query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
                 WHERE application_name = $1 AND datname = current_database()",
            )
            .bind(self.name)
            .execute(others)
            .await?;
            self.end().await?;
            self.send(request).await?;
            return Ok(false);
        }
        self.end().await?;
        Ok(true)
    }

    async fn end(&mut self) -> Result<()> {
        if let Phase::Sent(request, task) = std::mem::replace(&mut self.phase, Phase::New) {
            let ended = tokio::time::timeout(TIMEOUT, task).await;
            let answer = ended.context("a request does not end")??;
            self.phase = Phase::Over(request, answer);
        }
        Ok(())
    }

    fn state(&self) -> Value {
        let name = |change: &Change| format!("{change:?}");
        match &self.phase {
            Phase::New => json!("New"),
            Phase::Sent(Request { change, saw, .. }, task) => json!({
                "Open": { "change": name(change), "saw": saw, "told": task.is_finished() }
            }),
            Phase::Over(Request { change, saw, .. }, answer) => json!({
                "Over": { "change": name(change), "saw": saw, "answer": format!("{answer:?}") }
            }),
            Phase::Answered(change, answer) => json!({
                "Answered": { "change": name(change), "answer": format!("{answer:?}") }
            }),
        }
    }
}

type Poll = JoinHandle<Result<AdmittedConsumeOutcome, String>>;

/// A job that the worker has.
struct Job {
    poll: Poll,
    /// What was there as it read.
    found: bool,
    read: BTreeSet<&'static str>,
    version: Option<Version>,
    /// Its write is over, and wrote nothing though the torrent was there.
    puts_back: bool,
}

/// Which rows a torrent has in `torrents` and `torrent_contents`. PostgreSQL gives a row another
/// number each time that someone writes it.
#[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
struct Version {
    torrent: String,
    contents: String,
}

/// The IDs of the active jobs, by number.
#[derive(Default)]
struct Jobs {
    waiting: BTreeMap<i32, String>,
    /// Those of them that are not due.
    delayed: BTreeSet<i32>,
    running: BTreeMap<i32, String>,
}

struct World {
    /// The driver's own way to the database.
    pool: PgPool,
    clients: BTreeMap<&'static str, Client>,
    worker: Arc<ProcessTorrentWorker>,
    films: Arc<Films>,
    gate: Arc<Gate>,
    job: Option<Job>,
    /// A server that starts now, and knows only what the database has.
    blocked: bool,
    /// Sets the info hashes of a run apart.
    run: u32,
    imports: u32,
    /// When the last import created the torrent. Whoever has seen it knows that.
    created: DateTime<Utc>,
    repeats: u32,
    kills: u32,
    /// How many steps this run had.
    steps: u32,
    happened: Happened,
}

async fn behind_a_gate(name: &str, database: &PgConnectOptions) -> Result<(Arc<Gate>, PgPool)> {
    let server = tokio::net::lookup_host((database.get_host(), database.get_port()))
        .await?
        .next()
        .context("no address")?;
    let gate = Gate::start(server).await?;
    let options = (database.clone())
        .host(&gate.address.ip().to_string())
        .port(gate.address.port())
        .application_name(name)
        // So that each statement passes the gate with its text.
        .statement_cache_capacity(0);
    let pool = PgPoolOptions::new().max_connections(4);
    Ok((gate, pool.connect_lazy_with(options)))
}

/// The lock that a statement of `name` waits for.
async fn waiting(pool: &PgPool, name: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT l.locktype FROM pg_locks l JOIN pg_stat_activity a USING (pid) \
         WHERE NOT l.granted AND a.application_name = $1 AND a.datname = current_database() \
         LIMIT 1",
    )
    .bind(name)
    .fetch_optional(pool)
    .await?)
}

async fn until(what: &str, mut is_so: impl AsyncFnMut() -> Result<bool>) -> Result<()> {
    let deadline = Instant::now() + TIMEOUT;
    while !is_so().await? {
        ensure!(Instant::now() < deadline, "this did not happen: {what}");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    Ok(())
}

impl World {
    /// The worker connects to `worker`, with its rights in a deployment. The driver and the
    /// requests connect to `url`, as a superuser.
    async fn start(url: &str, worker: &str, ways: Ways) -> Result<Self> {
        let database: PgConnectOptions = url.parse()?;
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .connect_with(database.clone())
            .await?;
        let mut sql = String::from(
            "CREATE TABLE drive_fault (who text); \
             CREATE FUNCTION drive_fault() RETURNS trigger LANGUAGE plpgsql \
             SECURITY DEFINER SET search_path = public AS $$ BEGIN \
               IF EXISTS (SELECT FROM drive_fault WHERE who = current_setting('application_name')) \
               THEN RAISE EXCEPTION 'drive: this statement fails'; END IF; \
               RETURN NULL; END $$;",
        );
        for (table, events) in [
            ("torrents", "INSERT OR UPDATE OR DELETE"),
            ("torrent_tags", "INSERT OR UPDATE OR DELETE"),
            ("torrent_contents", "INSERT OR UPDATE OR DELETE"),
            ("queue_jobs", "INSERT OR UPDATE OR DELETE OR TRUNCATE"),
        ] {
            sql += &format!(
                "CREATE TRIGGER drive_fault AFTER {events} ON {table} \
                 FOR EACH STATEMENT EXECUTE FUNCTION drive_fault();"
            );
        }
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
            .execute(&pool)
            .await?;

        let mut clients = BTreeMap::new();
        for name in REQUESTS {
            clients.insert(name, Client::start(name, &database, ways).await?);
        }
        // Whoever makes the filter of deleted torrents owns its large object. If a request made
        // it, the worker could not ask it what a user has deleted.
        let owner = PgPool::connect(worker).await?;
        delete_and_block(&owner, Doomed::AskedFor(&[InfoHash::new([0; 20])])).await?;
        owner.close().await;
        let (gate, worker_pool) = behind_a_gate("worker", &worker.parse()?).await?;
        let films = Arc::new(Films::default());
        let worker = ProcessTorrentWorker::new(
            QueueStore::new(worker_pool),
            Materializer::from_core_with_resolver(
                Arc::clone(&films) as Arc<dyn ContentResolver>,
                tokio::runtime::Handle::current(),
            )?,
            ProcessTorrentWorkerConfig {
                sole: true,
                ..ProcessTorrentWorkerConfig::default()
            },
        );
        Ok(Self {
            pool,
            clients,
            worker: Arc::new(worker),
            films,
            gate,
            job: None,
            blocked: false,
            run: 0,
            imports: 0,
            created: DateTime::UNIX_EPOCH,
            repeats: 0,
            kills: 0,
            steps: 0,
            happened: Happened::default(),
        })
    }

    /// Ends whatever runs.
    async fn stop(&mut self) -> Result<()> {
        self.lose_the_worker().await?;
        for client in self.clients.values_mut() {
            client.gate.cut();
            client.end().await?;
            client.phase = Phase::New;
        }
        Ok(())
    }

    fn hash(&self) -> String {
        format!("{:08x}{:0>32}", self.run, "a")
    }

    fn info_hash(&self) -> Result<InfoHash> {
        Ok(self.hash().parse()?)
    }

    async fn is_there(&self) -> Result<bool> {
        let there = "SELECT EXISTS (SELECT FROM torrents WHERE info_hash = decode($1, 'hex'))";
        let query = sqlx::query_scalar(there).bind(self.hash());
        Ok(query.fetch_one(&self.pool).await?)
    }

    /// `None` if the torrent is not there.
    async fn version(&self) -> Result<Option<Version>> {
        let query = sqlx::query_as(
            "SELECT xmin::text AS torrent, coalesce((SELECT string_agg(id || c.xmin, ' ' ORDER BY id) \
             FROM torrent_contents c WHERE c.info_hash = t.info_hash), '') AS contents \
             FROM torrents t WHERE info_hash = decode($1, 'hex')",
        );
        Ok(query.bind(self.hash()).fetch_optional(&self.pool).await?)
    }

    async fn contents(&self) -> Result<BTreeSet<&'static str>> {
        let films: Vec<bool> = sqlx::query_scalar(
            "SELECT content_id IS NOT NULL FROM torrent_contents \
             WHERE info_hash = decode($1, 'hex')",
        )
        .bind(self.hash())
        .fetch_all(&self.pool)
        .await?;
        let rows = films.len();
        let contents: BTreeSet<_> = films
            .into_iter()
            .map(|film| if film { "Film" } else { "Unknown" })
            .collect();
        ensure!(contents.len() == rows, "two rows for one content");
        Ok(contents)
    }

    fn job(&self) -> Result<QueueJob> {
        let params = ProcessTorrentParams {
            info_hashes: ProtocolId::from_hex(&self.hash())?.into(),
            ..ProcessTorrentParams::default()
        };
        Ok(process_torrent_job(&params, QueueJobOptions::default())?)
    }

    /// The jobs that wait, and those that a worker has. Each has its number: 1 is the job itself,
    /// the others are its copies.
    async fn jobs(&self) -> Result<Jobs> {
        let mut tx = self.pool.begin().await?;
        let active: Vec<(String, i32)> = sqlx::query_as(
            "SELECT id, coalesce(n, 0) FROM queue_jobs LEFT JOIN generate_series(1, 3) n \
             ON fingerprint = encode(sha256(convert_to( \
               queue || $1 || CASE WHEN n > 1 THEN '#' || n ELSE '' END, 'UTF8')), 'hex') \
             WHERE status IN ('pending', 'retry')",
        )
        .bind(self.job()?.payload)
        .fetch_all(&mut *tx)
        .await?;
        let free: Vec<(String, bool)> = sqlx::query_as(
            "SELECT id, run_after > now() FROM queue_jobs WHERE status IN ('pending', 'retry') \
             FOR UPDATE SKIP LOCKED",
        )
        .fetch_all(&mut *tx)
        .await?;
        tx.rollback().await?;
        let mut jobs = Jobs::default();
        for (id, number) in active {
            ensure!(number > 0, "a job that nobody should have added: {id}");
            if let Some((_, delayed)) = free.iter().find(|(one, _)| *one == id) {
                if *delayed {
                    jobs.delayed.insert(number);
                }
                jobs.waiting.insert(number, id);
            } else {
                jobs.running.insert(number, id);
            }
        }
        Ok(jobs)
    }

    async fn look_at_the_filter(&mut self) -> Result<()> {
        let hash = self.info_hash()?;
        let soon = tokio::time::Instant::now() + Duration::from_secs(60);
        let reader = Reader::until(&self.pool, soon);
        self.blocked = blocked(reader, &[hash]).await?.contains(&hash);
        Ok(())
    }

    fn client(&mut self, name: &Value) -> Result<&mut Client> {
        let client = name.as_str().and_then(|name| self.clients.get_mut(name));
        client.with_context(|| format!("unknown request {name}"))
    }

    async fn commit(&mut self, name: &Value) -> Result<bool> {
        let pool = self.pool.clone();
        let delayed = !self.jobs().await?.delayed.is_empty();
        let there = self.is_there().await?;
        let between = self.gate.held() == Some(READS_THE_HINTS);
        let client = self.client(name)?;
        let Phase::Sent(Request { change, saw, .. }, _) = client.phase else {
            return Ok(false);
        };
        let took = client.go_on(&pool).await?;
        ensure!(
            took || change == Change::Purge,
            "only a purge may have to wait for a worker, and here it is {change:?}"
        );
        let answer = match client.phase {
            Phase::Over(_, answer) => Some(answer),
            _ => None,
        };
        let imports = self.imports;
        let happened = &mut self.happened;
        happened.not_found |= answer == Some(Answer::NotFound);
        happened.met_an_import |= answer == Some(Answer::Changed);
        if answer == Some(Answer::Done) {
            if between {
                happened.between.insert(change);
            }
            happened.met_an_import |= change == Change::Delete && there && saw < imports;
            happened.met_a_delayed_job |= change == Change::Reprocess && delayed;
        }
        if change == Change::Delete {
            self.look_at_the_filter().await?;
        }
        Ok(took)
    }

    async fn roll_back(&mut self, name: &Value) -> Result<bool> {
        let there = self.is_there().await?;
        let runs = self.job.is_some();
        let imports = self.imports;
        let pool = self.pool.clone();
        let client = self.client(name)?;
        let Phase::Sent(Request { change, saw, .. }, _) = client.phase else {
            return Ok(false);
        };
        // These would find nothing to write, or not get to it.
        let writes = match change {
            Change::Tag | Change::Reprocess => there,
            Change::Purge => !runs,
            // The JSON API has looked before it deletes.
            Change::Delete => client.changes.endpoints.is_none() || (there && saw == imports),
            Change::Untag => true,
        };
        if writes {
            sqlx::query("INSERT INTO drive_fault VALUES ($1)")
                .bind(client.name)
                .execute(&pool)
                .await?;
            let ended = client.go_on(&pool).await?;
            ensure!(ended, "a request that fails waits for someone");
            sqlx::raw_sql("TRUNCATE drive_fault").execute(&pool).await?;
        } else {
            client.gate.cut();
            client.end().await?;
        }
        self.happened.failed = true;
        if change == Change::Delete {
            self.look_at_the_filter().await?;
        }
        Ok(true)
    }

    async fn claim(&mut self, number: &Value) -> Result<bool> {
        let jobs = self.jobs().await?;
        let number = i32::try_from(number.as_i64().context("a number")?)?;
        let (Some(id), None) = (jobs.waiting.get(&number), &self.job) else {
            return Ok(false);
        };
        if jobs.delayed.contains(&number) {
            return Ok(false);
        }
        // The worker takes this one, as the others are not due until it has. It never gives up for
        // good.
        let others: Vec<(String, DateTime<Utc>)> = sqlx::query_as(
            "SELECT id, run_after FROM queue_jobs \
             WHERE status IN ('pending', 'retry') AND id <> $1",
        )
        .bind(id)
        .fetch_all(&self.pool)
        .await?;
        sqlx::query(
            "UPDATE queue_jobs SET max_retries = 1000, \
               run_after = CASE WHEN id = $1 THEN run_after ELSE now() + interval '1 day' END \
             WHERE status IN ('pending', 'retry')",
        )
        .bind(id)
        .execute(&self.pool)
        .await?;
        let (version, read) = (self.version().await?, self.contents().await?);
        self.gate.hold(&[READS_THE_HINTS, REPLACES, SETTLES]);
        let worker = Arc::clone(&self.worker);
        let poll = async move { worker.run_once().await.map_err(|error| error.to_string()) };
        let poll = tokio::spawn(poll);
        self.job = Some(Job {
            poll,
            found: version.is_some(),
            read,
            version,
            puts_back: false,
        });
        self.run_to_a_stop().await?;
        for (id, run_after) in others {
            sqlx::query("UPDATE queue_jobs SET run_after = $2 WHERE id = $1")
                .bind(id)
                .bind(run_after)
                .execute(&self.pool)
                .await?;
        }
        ensure!(
            self.gate.held() == Some(READS_THE_HINTS),
            "the worker ended before it had read the torrent"
        );
        Ok(true)
    }

    /// Waits until the worker is at its gate, or its poll has ended.
    async fn run_to_a_stop(&self) -> Result<()> {
        let poll = &self.job.as_ref().context("a job")?.poll;
        until("the worker came to its gate", async || {
            Ok(self.gate.held().is_some() || poll.is_finished())
        })
        .await
    }

    async fn write(&mut self) -> Result<bool> {
        if self.gate.held() != Some(READS_THE_HINTS) {
            return Ok(false);
        }
        let before = self.version().await?;
        self.gate.pass();
        self.run_to_a_stop().await?;
        if self.gate.held().is_none() {
            self.has_failed().await?;
            return Ok(true);
        }
        let wrote = self.version().await? != before;
        let job = self.job.as_mut().context("a job")?;
        // It has nothing to put back if it found no torrent, whatever was imported since.
        job.puts_back = job.found && before.is_some() && !wrote;
        Ok(true)
    }

    /// The job fails, for one of two reasons. The search for films is down. Or the connection breaks
    /// that the worker reads the torrent with, and the one with its claim is still there.
    async fn fail(&mut self) -> Result<bool> {
        let found = self.job.as_ref().is_some_and(|job| job.found);
        if !found || self.kills == KILLS || self.gate.held() != Some(READS_THE_HINTS) {
            return Ok(false);
        }
        let loses_a_connection = self.steps.is_multiple_of(2);
        if loses_a_connection {
            self.gate.drop_held();
        } else {
            self.films.down.store(true, Ordering::SeqCst);
            self.gate.pass();
        }
        self.run_to_a_stop().await?;
        self.films.down.store(false, Ordering::SeqCst);
        ensure!(
            self.gate.held().is_none(),
            "the worker went on without a film, or without what it could not read"
        );
        self.has_failed().await?;
        self.kills += 1;
        self.happened.lost_a_connection |= loses_a_connection;
        self.happened.found_no_film |= !loses_a_connection;
        Ok(true)
    }

    /// Its next try comes when the model says so, and not while this looks elsewhere. Of several, the
    /// one with the smallest number is due first, as in the model.
    async fn has_failed(&mut self) -> Result<()> {
        let job = self.job.take().context("a job")?;
        match job.poll.await? {
            Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { .. })) => {}
            other => bail!("the job ended without a settle: {other:?}"),
        }
        let jobs = self.jobs().await?;
        ensure!(!jobs.delayed.is_empty(), "a job that failed is due at once");
        for number in &jobs.delayed {
            sqlx::query(
                "UPDATE queue_jobs SET run_after = now() + $2 * interval '1 day' WHERE id = $1",
            )
            .bind(&jobs.waiting[number])
            .bind(number)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    async fn wait_for_a_try(&self, number: &Value) -> Result<bool> {
        let jobs = self.jobs().await?;
        let number = i32::try_from(number.as_i64().context("a number")?)?;
        if !jobs.delayed.contains(&number) {
            return Ok(false);
        }
        sqlx::query("UPDATE queue_jobs SET run_after = now() WHERE id = $1")
            .bind(&jobs.waiting[&number])
            .execute(&self.pool)
            .await?;
        Ok(true)
    }

    /// The torrent and a job for it, unless one waits.
    async fn import(&mut self) -> Result<bool> {
        if self.imports == IMPORTS || self.is_there().await? {
            return Ok(false);
        }
        self.imports += 1;
        self.add_the_torrent().await?;
        let store = QueueStore::new(self.pool.clone());
        store.ensure_jobs(&[self.job()?]).await?;
        Ok(true)
    }

    async fn add_the_torrent(&mut self) -> Result<()> {
        self.created = sqlx::query_scalar(
            "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, \
             updated_at) VALUES (decode($1, 'hex'), $2, 1000000000, false, 'single', now(), now()) \
             RETURNING created_at",
        )
        .bind(self.hash())
        .bind(NAME)
        .fetch_one(&self.pool)
        .await?;
        Ok(())
    }

    async fn settle(&mut self) -> Result<bool> {
        // Stop before the first statement of settlement. Asking for a replacement
        // can already lock a waiting copy, which would then look like a second
        // running job to the observer. Let both statements run in this one step.
        let replaces = self.gate.held() == Some(REPLACES);
        if replaces {
            self.gate.pass();
            self.run_to_a_stop().await?;
        }
        if self.gate.held() != Some(SETTLES) {
            return Ok(false);
        }
        self.gate.pass();
        let job = self.job.take().context("a job")?;
        let ended = tokio::time::timeout(TIMEOUT, job.poll).await;
        match (
            job.puts_back,
            ended.context("the worker did not end the job")??,
        ) {
            (false, Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { .. }))) => {
                self.happened.processed |= !replaces;
            }
            // The new job is due in a few seconds, which the model takes for now.
            (true, Ok(AdmittedConsumeOutcome::Split { .. })) => {
                self.happened.put_back |= replaces;
                sqlx::query(
                    "UPDATE queue_jobs SET run_after = now() WHERE status = 'pending' \
                     AND run_after BETWEEN now() AND now() + interval '1 minute'",
                )
                .execute(&self.pool)
                .await?;
            }
            (_, other) => bail!("the job did not settle: {other:?}"),
        }
        Ok(true)
    }

    async fn lose_the_worker(&mut self) -> Result<bool> {
        let Some(job) = self.job.take() else {
            return Ok(false);
        };
        self.gate.cut();
        let ended = tokio::time::timeout(TIMEOUT, job.poll).await;
        let ended = ended.context("the worker goes on without its database")??;
        ensure!(ended.is_err(), "the worker did not notice: {ended:?}");
        until("PostgreSQL gave the job back", async || {
            Ok(self.jobs().await?.running.is_empty())
        })
        .await?;
        Ok(true)
    }
}

impl Drive for World {
    async fn reset(&mut self) -> Result<()> {
        self.stop().await?;
        sqlx::raw_sql("TRUNCATE queue_jobs, torrents, deleted_torrents CASCADE")
            .execute(&self.pool)
            .await?;
        self.run += 1;
        self.blocked = false;
        (self.imports, self.repeats, self.kills, self.steps) = (0, 0, 0, 0);
        self.add_the_torrent().await?;
        let store = QueueStore::new(self.pool.clone());
        store.insert_job_idempotent(&self.job()?).await?;
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &Value) -> Result<&'static str> {
        self.steps += 1;
        let (hash, saw, created) = (self.info_hash()?, self.imports, self.created);
        let took = match action {
            "send" => {
                let change = Change::parse(&args[1])?;
                let client = self.client(&args[0])?;
                let is_new = matches!(client.phase, Phase::New);
                if is_new {
                    let request = Request {
                        change,
                        hash,
                        saw,
                        created,
                    };
                    client.send(request).await?;
                }
                is_new
            }
            "commit" => self.commit(&args[0]).await?,
            "roll_back" => self.roll_back(&args[0]).await?,
            "answer" => {
                let client = self.client(&args[0])?;
                let Phase::Over(request, answer) = client.phase else {
                    return Ok("refused");
                };
                client.phase = Phase::Answered(request.change, answer);
                true
            }
            "repeat" => {
                let left = self.repeats < REPEATS;
                let client = self.client(&args[0])?;
                let Phase::Over(request, answer) = client.phase else {
                    return Ok("refused");
                };
                if left {
                    client.send(request).await?;
                    self.repeats += 1;
                    if answer == Answer::Done {
                        self.happened.repeated.insert(request.change);
                    }
                }
                left
            }
            // One request takes everything here.
            "ask_again" => false,
            "import" => self.import().await?,
            "wait_for_a_try" => self.wait_for_a_try(&args[0]).await?,
            "claim" => self.claim(&args[0]).await?,
            "fail" => self.fail().await?,
            "write" => self.write().await?,
            "settle" => self.settle().await?,
            "lose_the_worker" => {
                let took = self.kills < KILLS && self.lose_the_worker().await?;
                self.kills += u32::from(took);
                took
            }
            // There is no crawler here.
            "find" | "save" => false,
            _ => return Ok("unsupported"),
        };
        Ok(if took { "took" } else { "refused" })
    }

    async fn state(&mut self) -> Result<Value> {
        let jobs = self.jobs().await?;
        let numbers = |jobs: &BTreeMap<i32, String>| jobs.keys().copied().collect::<Vec<_>>();
        let tagged: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT FROM torrent_tags WHERE info_hash = decode($1, 'hex'))",
        )
        .bind(self.hash())
        .fetch_one(&self.pool)
        .await?;
        let worker = match (&self.job, self.gate.held()) {
            (None, None) => json!("Idle"),
            (Some(job), Some(READS_THE_HINTS)) => {
                let changed = job.found && self.version().await? != job.version;
                json!({ "Working": { "found": job.found, "read": job.read, "changed": changed } })
            }
            (Some(job), Some(REPLACES | SETTLES)) => {
                json!({ "Settling": { "puts_back": job.puts_back } })
            }
            (_, held) => bail!("the worker is held at {held:?}"),
        };
        let requests: Vec<_> = (self.clients.iter())
            .map(|(name, client)| json!([name, client.state()]))
            .collect();
        Ok(json!({
            "torrent": self.is_there().await?,
            "imports": self.imports,
            "blocked": self.blocked,
            "tagged": tagged,
            "contents": self.contents().await?,
            "waiting": numbers(&jobs.waiting),
            "delayed": jobs.delayed,
            "running": numbers(&jobs.running),
            "worker": worker,
            "found": false,
            "requests": requests,
            "repeats": self.repeats,
            "finds": 0,
            "kills": self.kills,
        }))
    }
}

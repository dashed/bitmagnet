//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/search_route.spock`
//! with the real searches for torrents and for files. `docs/dev/rust-rewrite/spec/drive-search.sh`
//! starts it.
//!
//! What is real: the search service, the composer, the health check, the clients of all backends,
//! and PostgreSQL with its search and its rows. One torrent has more paths than PostgreSQL's text
//! of it has room for, so only the path index finds it by its last file.
//! What stands in: the path index and the index of files, which answer over the network when spock
//! says so, and the clock. A relay on the network holds each statement of a search, and lets it go or
//! closes its connection when spock says so.
//!
//! The state is read back from the networks: whose question an index has, and which statement of
//! whom waits for PostgreSQL. The driver counts only the time that it lets pass, and the faults
//! that it causes. It also compares the torrents, the files and the facets of each answer with what
//! it wrote.

mod files;
mod index;
pub(crate) mod relay;
mod runtime;
mod torrents;

use std::collections::{BTreeMap, BTreeSet};
use std::net::{SocketAddr, ToSocketAddrs as _};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_model::InfoHash;
use bitmagnet_proto::v1::path_search_health::ServingStatus;
use bitmagnet_proto::v1::{FileHit, PathCandidate, PathCandidatesResponse, PathSearchHealth};
use bitmagnet_search_query::{
    FacetRequest, OrderDirection, SearchResult, TorrentContentFacet, TorrentContentOrder,
    TorrentContentOrderField,
};
use bitmagnet_search_serve::{
    poll_once, FileOrder, FileOrderBy, FilePage, Filters, Missing, Reason, Trust,
};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool};
use tokio::task::JoinHandle;
use tonic::Status;

use files::FileIndex;
use index::Index;
use relay::{Kind, Relay, Verdict};
use runtime::{Bug, Watched};

use crate::error::Error;
use crate::files::FileQuery;
use crate::query::PageSize;
use crate::route::{Answer, Source};
use crate::service::Health;
use crate::spock::{answer, option, stop_the_clock, Args, Driven, Outcome};
use crate::torrents::TorrentQuery;

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";
/// The arguments of drive-search.sh.
const SETUP: &str = "SPOCK_DRIVE_SEARCH";
/// One unit of the model's time. The service's clock stands still but for `pass_time`.
const UNIT: Duration = Duration::from_secs(5);
/// Real time in which each step must have done all that it does.
const PATIENCE: Duration = Duration::from_secs(30);
/// How often nothing may have moved, with a quarter of a millisecond between, before a step is over.
const STILL: u32 = 4;

/// The model's constants, and the bug to put in place of the service's own behaviour.
struct Setup {
    requests: Vec<String>,
    budget: u32,
    route: u32,
    turn: u32,
    check: u32,
    slots: usize,
    faults: u32,
    falls_behind: bool,
    /// Each run begins after a health check. Otherwise only every second one does.
    begins_trusted: bool,
    bug: Option<Bug>,
}

impl Setup {
    fn parse(args: &str) -> Result<Self> {
        let mut args = Args::parse(args)?;
        let setup = Self {
            requests: args.names("requests")?,
            budget: args.take("budget")?,
            route: args.take("route")?,
            turn: args.take("turn")?,
            check: args.take("check")?,
            slots: args.take("slots")?,
            faults: args.take("faults")?,
            falls_behind: args.take("falls_behind")?,
            begins_trusted: args.take("begins_trusted")?,
            bug: args.maybe("bug")?,
        };
        args.end()?;
        ensure!(
            setup.requests.iter().all(|request| request.len() == 1),
            "a request has one letter"
        );
        Ok(setup)
    }
}

/// Does nothing unless `spock test` starts it, with drive-search.sh.
#[test]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-search.sh"]
fn drive() {
    let Some(setup) = std::env::var_os(SETUP) else {
        println!("{SETUP} is not set, run by spock test");
        return;
    };
    let setup = setup.into_string().expect("the setup is text");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime");
    let answered = Setup::parse(&setup).and_then(|setup| runtime.block_on(drive_a_copy(setup)));
    if let Err(error) = answered {
        panic!("{error:#}");
    }
}

/// Works in a copy of the template database, and drops it in the end.
async fn drive_a_copy(setup: Setup) -> Result<()> {
    let url = std::env::var(TEMPLATE_URL).with_context(|| format!("{TEMPLATE_URL} not set"))?;
    let template: PgConnectOptions = url.parse()?;
    let from = template.get_database().context("no database is named")?;
    let copy = format!("bitmagnet_search_drive_{}", std::process::id());
    let drop = format!(r#"DROP DATABASE IF EXISTS "{copy}" WITH (FORCE)"#);
    let create = format!(r#"CREATE DATABASE "{copy}" TEMPLATE "{from}""#);
    // One statement each: neither runs in a transaction.
    run_on_server(&template, &drop).await?;
    run_on_server(&template, &create).await?;
    let answered = answer_all(setup, template.clone().database(&copy)).await;
    let dropped = run_on_server(&template, &drop).await;
    answered.and(dropped)
}

async fn run_on_server(template: &PgConnectOptions, statement: &str) -> Result<()> {
    let mut server = template.clone().database("postgres").connect().await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(statement.to_owned()))
        .execute(&mut server)
        .await
        .with_context(|| statement.to_owned())?;
    Ok(())
}

async fn answer_all(setup: Setup, database: PgConnectOptions) -> Result<()> {
    let direct = PgPool::connect_with(database.clone()).await?;
    for request in &setup.requests {
        torrents::write(&direct, request).await?;
    }
    direct.close().await;

    let host = (database.get_host(), database.get_port());
    let server = host.to_socket_addrs()?.next().context("no address")?;
    let relay = Relay::start(server, torrents::request_of).await?;
    let (index, address) = Index::start(torrents::request_of).await?;
    let (files, files_address) = FileIndex::start(torrents::request_of).await?;
    let through_relay = database
        .host(&relay.address.ip().to_string())
        .port(relay.address.port())
        // Each statement then goes through the relay with its text.
        .statement_cache_capacity(0);
    let pool = PgPoolOptions::new()
        // A search of PostgreSQL's own has five statements at once beside the one for its page.
        .max_connections(5 * u32::try_from(setup.requests.len())?)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect_with(through_relay)
        .await?;

    let _stopped = stop_the_clock();
    let world = World {
        setup,
        relay,
        index,
        address,
        files,
        files_address,
        pool,
    };
    answer(&mut Driver { world, run: None }).await
}

struct Driver {
    world: World,
    run: Option<Run>,
}

impl Driven for Driver {
    async fn reset(&mut self, run: u64) -> Result<()> {
        if let Some(run) = self.run.take() {
            run.stop(&self.world).await?;
        }
        let trusted = self.world.setup.begins_trusted || run % 2 == 1;
        self.run = Some(Run::start(&mut self.world, trusted).await?);
        Ok(())
    }

    async fn step(&mut self, action: &str, args: &[Value]) -> Result<Outcome> {
        let run = self.run.as_mut().context("a step before a reset")?;
        run.step(&self.world, action, args).await
    }

    fn state(&self) -> Result<Value> {
        let run = self.run.as_ref().context("no run")?;
        run.state(&self.world)
    }
}

/// What outlives a run.
struct World {
    setup: Setup,
    relay: Relay,
    index: Index,
    address: SocketAddr,
    files: FileIndex,
    files_address: SocketAddr,
    pool: PgPool,
}

/// What somebody searches for.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Sort {
    TorrentSearch,
    FileSearch,
}

/// Which backends can answer it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Fit {
    Both,
    OnlyPathIndex,
    OnlyTheOther,
}

/// The one of `all` that the model calls `name`.
fn named<T: Copy + std::fmt::Debug>(all: &[T], name: Option<&Value>) -> Result<T> {
    let name = name.and_then(Value::as_str).context("no name")?;
    let mut all = all.iter();
    let one = all.find(|one| format!("{one:?}") == name);
    one.copied().with_context(|| format!("unknown name {name}"))
}

/// What a backend does with the questions that it has.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Condition {
    Up,
    Behind,
    Stalled,
    Broken,
}

impl Condition {
    fn parse(name: &str) -> Result<Self> {
        let all = [Self::Up, Self::Behind, Self::Stalled, Self::Broken];
        let named = all.into_iter().find(|one| format!("{one:?}") == name);
        named.with_context(|| format!("unknown condition {name}"))
    }
}

/// Where a search is, as the networks show it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Idle,
    AskingIndex,
    Counting,
    Waiting,
    Reading {
        some: bool,
    },
    CountingFacets,
    AskingFileIndex,
    Searching,
    Answered,
    /// Between two of the others.
    Moving,
}

struct Search {
    sort: Sort,
    query: String,
    fit: Fit,
    age: u32,
    waited: Option<u32>,
    task: Option<JoinHandle<Result<Answer<Found>, Error>>>,
    answer: Option<Result<Answer<Found>, Error>>,
}

/// What the driver compares of an answer of either kind.
struct Found {
    torrents: Vec<InfoHash>,
    /// The paths of the files, which a search for torrents doesn't have.
    paths: Option<Vec<String>>,
    /// How many torrents are in the facets.
    in_facets: u64,
    total_count: u64,
}

impl From<SearchResult> for Found {
    fn from(result: SearchResult) -> Self {
        let groups = result.aggregations.values();
        let items = groups.flat_map(|group| group.items.values());
        Self {
            in_facets: items.map(|item| item.count).sum(),
            torrents: result.items.iter().map(|item| item.info_hash).collect(),
            paths: None,
            total_count: result.total_count,
        }
    }
}

impl From<FilePage> for Found {
    fn from(page: FilePage) -> Self {
        // Each file comes with its torrent.
        let torrents = page.rows.iter().map(|row| row.torrent_content.info_hash);
        Self {
            torrents: torrents.collect(),
            paths: Some(page.rows.into_iter().map(|row| row.path).collect()),
            in_facets: 0,
            total_count: page.total_count,
        }
    }
}

fn found<T: Into<Found>>(answer: Answer<T>) -> Answer<Found> {
    Answer {
        result: answer.result.into(),
        source: answer.source,
    }
}

struct Check {
    age: u32,
    task: JoinHandle<()>,
}

/// One run of the model: a service of its own, and what the driver did.
struct Run {
    service: Arc<Watched>,
    health: Health,
    index: Condition,
    file_index: Condition,
    database: Condition,
    faults: u32,
    check: Option<Check>,
    searches: BTreeMap<String, Search>,
}

impl Run {
    async fn start(world: &mut World, trusted: bool) -> Result<Self> {
        let (service, health) = runtime::service(
            &world.setup,
            &world.pool,
            world.address,
            world.files_address,
        )?;
        let mut run = Self {
            service: Arc::new(service),
            health,
            index: Condition::Up,
            file_index: Condition::Up,
            database: Condition::Up,
            faults: 0,
            check: None,
            searches: BTreeMap::new(),
        };
        run.settle(world).await?;
        if trusted {
            run.start_check(false);
            run.settle(world).await?;
            run.end_check(world);
            run.settle(world).await?;
        }
        Ok(run)
    }

    async fn stop(mut self, world: &World) -> Result<()> {
        if let Some(check) = self.check.take() {
            check.task.abort();
        }
        for request in world.setup.requests.clone() {
            self.end(&request).await;
        }
        self.settle(world).await?;
        for request in &world.setup.requests {
            let nobody: Result<_, Status> = Err(Status::aborted("the run is over"));
            world.index.reply(request, true, &nobody);
            self.forget(world, request);
        }
        self.settle(world).await
    }

    fn forget(&self, world: &World, request: &str) {
        world.index.forget(request);
        world.files.forget(request);
        world.relay.forget(request);
        world.relay.open(request, false);
    }

    // --- What the driver sees

    /// Waits, in real time, until each search is where it stays until something happens.
    async fn settle(&mut self, world: &World) -> Result<()> {
        let began = Instant::now();
        let (mut last, mut still) = (None, 0);
        while still < STILL {
            self.collect().await?;
            let ended = self.searches.values().filter(|one| one.answer.is_some());
            let now = Some((
                world.relay.moved(),
                world.index.moved(),
                world.files.moved(),
                ended.count(),
            ));
            let requests = &world.setup.requests;
            let rests = world.relay.moved().is_some()
                && (self.check.is_none() || world.index.is_checked())
                && requests.iter().all(|request| self.rests(world, request));
            still = if rests && now == last { still + 1 } else { 0 };
            last = now;
            ensure!(
                began.elapsed() < PATIENCE,
                "a search neither ends nor waits for anything, or a backend still works for one that \
                 is over: {:?}",
                requests
                    .iter()
                    .map(|request| (self.phase(world, request), world.relay.holds(request)))
                    .collect::<Vec<_>>()
            );
            tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_micros(250))).await?;
        }
        for request in &world.setup.requests {
            let waits = self.phase(world, request) == Phase::Waiting;
            if let Some(search) = self.searches.get_mut(request) {
                search.waited = waits.then(|| search.waited.unwrap_or(0));
            }
        }
        Ok(())
    }

    /// Takes the answers of the searches and of the check that have ended.
    async fn collect(&mut self) -> Result<()> {
        for search in self.searches.values_mut() {
            if let Some(task) = search.task.take_if(|task| task.is_finished()) {
                search.answer = Some(task.await.context("a search panicked")?);
            }
        }
        if let Some(check) = self.check.take_if(|check| check.task.is_finished()) {
            check.task.await.context("a check panicked")?;
        }
        Ok(())
    }

    /// Nothing happens to it by itself, and no backend works for it when it is over.
    fn rests(&self, world: &World, request: &str) -> bool {
        match self.phase(world, request) {
            Phase::Moving => false,
            Phase::Idle | Phase::Answered => {
                world.relay.holds(request).is_none()
                    && !world.index.is_asked(request)
                    && world.files.waits_for(request) == 0
            }
            // It asks for the files and for their number.
            Phase::AskingFileIndex => {
                world.relay.holds(request).is_none() && world.files.waits_for(request) == 2
            }
            // PostgreSQL's own search asks for the page, the count and the facets at once, each with
            // a connection of its own. That of the page can still be on its way.
            Phase::Searching if self.searches[request].sort == Sort::TorrentSearch => {
                world.relay.seen(request, Kind::Page) > 0
            }
            _ => true,
        }
    }

    fn phase(&self, world: &World, request: &str) -> Phase {
        let Some(search) = self.searches.get(request) else {
            return Phase::Idle;
        };
        if search.answer.is_some() {
            return Phase::Answered;
        }
        // From then on PostgreSQL only reads the torrents of the files.
        if world.files.seen(request) > 0 {
            return if world.files.waits_for(request) > 0 {
                Phase::AskingFileIndex
            } else if world.relay.holds(request).is_some() {
                Phase::Searching
            } else {
                Phase::Moving
            };
        }
        match world.relay.holds(request) {
            Some(Kind::Counts) => return Phase::Counting,
            Some(Kind::Rows) => {
                return Phase::Reading {
                    some: world.relay.seen(request, Kind::Rows) > 1,
                }
            }
            Some(Kind::Facets) => return Phase::CountingFacets,
            Some(Kind::Page | Kind::Search) => return Phase::Searching,
            None => {}
        }
        if world.index.is_asked(request) {
            return Phase::AskingIndex;
        }
        // Nobody has a question of it. So it waits for its turn, if all turns are taken.
        let reads = |other: &&String| {
            let kind = world.relay.holds(other);
            matches!(kind, Some(Kind::Rows | Kind::Facets))
        };
        if world.setup.requests.iter().filter(reads).count() >= world.setup.slots {
            Phase::Waiting
        } else {
            Phase::Moving
        }
    }

    fn state(&self, world: &World) -> Result<Value> {
        let searches = world.setup.requests.iter().map(|request| {
            let search = self.search_state(world, request)?;
            Ok(json!([request, search]))
        });
        let abandoned = world.setup.requests.iter();
        let abandoned = abandoned.filter(|request| world.index.is_given_up(request));
        Ok(json!({
            "index": format!("{:?}", self.index),
            "file_index": format!("{:?}", self.file_index),
            "database": format!("{:?}", self.database),
            "faults": self.faults,
            "trust": match self.health.state.trust() {
                Trust::Trusted => json!("Trusted"),
                Trust::Unavailable => json!({ "NotTrusted": "IndexUnavailable" }),
                Trust::Behind => json!({ "NotTrusted": "IndexBehind" }),
            },
            "check": option(self.check.as_ref().map(|check| json!(check.age))),
            "searches": searches.collect::<Result<Vec<_>>>()?,
            "abandoned": abandoned.collect::<Vec<_>>(),
        }))
    }

    fn search_state(&self, world: &World, request: &str) -> Result<Value> {
        let Some(search) = self.searches.get(request) else {
            return Ok(json!({
                "kind": "TorrentSearch",
                "query": "Known",
                "fit": "Both",
                "phase": "Idle",
                "fallback": "None",
                "age": 0,
                "index_calls": 0,
                "other_calls": 0,
            }));
        };
        let phase = match self.phase(world, request) {
            Phase::Reading { some } => json!({ "Reading": { "some": some } }),
            Phase::Waiting => {
                let left = world.setup.turn.checked_sub(search.waited.unwrap_or(0));
                json!({ "Waiting": { "left": left.context("it waited too long")? } })
            }
            Phase::Answered => {
                let answer = search.answer.as_ref().context("an answer")?;
                json!({ "Answered": answer_state(answer)? })
            }
            phase => json!(format!("{phase:?}")),
        };
        Ok(json!({
            "kind": format!("{:?}", search.sort),
            "query": search.query,
            "fit": format!("{:?}", search.fit),
            "phase": phase,
            "fallback": option(self.service.declined(request).map(reason_state)),
            "age": search.age,
            "index_calls": world.index.seen(request),
            "other_calls": match search.sort {
                Sort::TorrentSearch => world.relay.seen(request, Kind::Page),
                Sort::FileSearch => world.files.seen(request),
            },
        }))
    }

    // --- What the driver does

    async fn step(&mut self, world: &World, action: &str, args: &[Value]) -> Result<Outcome> {
        // Only now, so that the model could judge what the answer says first.
        for (request, search) in &self.searches {
            if let Some(Ok(answer)) = &search.answer {
                check_content(request, &search.query, answer)?;
            }
        }
        let name = args.first().and_then(Value::as_str).unwrap_or_default();
        let phase = self.phase(world, name);
        let reading = matches!(phase, Phase::Reading { .. });
        let database_up = self.database == Condition::Up;
        let database_broken = self.database == Condition::Broken;
        let index_replies = self.index != Condition::Stalled;

        let can = match action {
            "index_becomes" => {
                let condition = Condition::parse(name)?;
                condition != self.index
                    && self.may_become(&world.setup, condition)
                    && (condition != Condition::Behind || world.setup.falls_behind)
            }
            "file_index_becomes" => {
                let condition = Condition::parse(name)?;
                condition != self.file_index
                    && self.may_become(&world.setup, condition)
                    && (condition != Condition::Behind || world.setup.falls_behind)
            }
            "database_becomes" => {
                let condition = Condition::parse(name)?;
                condition != self.database
                    && self.may_become(&world.setup, condition)
                    && condition != Condition::Behind
            }
            "check_starts" => self.check.is_none(),
            "check_ends" => self.check.is_some() && index_replies,
            "start" => {
                let asked = (named(&SORTS, args.get(1))?, named(&FITS, args.get(3))?);
                // PostgreSQL can search for torrents whatever is asked.
                phase == Phase::Idle && asked != (Sort::TorrentSearch, Fit::OnlyPathIndex)
            }
            "index_replies" => {
                phase == Phase::AskingIndex
                    && matches!(self.index, Condition::Up | Condition::Behind)
            }
            "index_fails" => phase == Phase::AskingIndex && self.index == Condition::Broken,
            "late_reply" => index_replies && world.index.is_given_up(name),
            "counts_arrive" => phase == Phase::Counting && database_up,
            "some_rows_arrive" => phase == Phase::Reading { some: false } && database_up,
            "all_rows_arrive" => reading && database_up,
            "facets_arrive" => phase == Phase::CountingFacets && database_up,
            "facets_fail" => phase == Phase::CountingFacets && database_broken,
            "rows_fail" => (phase == Phase::Counting || reading) && database_broken,
            "file_index_replies" => {
                phase == Phase::AskingFileIndex
                    && matches!(self.file_index, Condition::Up | Condition::Behind)
            }
            "file_index_fails" => {
                phase == Phase::AskingFileIndex && self.file_index == Condition::Broken
            }
            "database_replies" => phase == Phase::Searching && database_up,
            "database_fails" => phase == Phase::Searching && database_broken,
            "leave" => !matches!(phase, Phase::Idle | Phase::Answered),
            "read" => phase == Phase::Answered,
            "pass_time" => {
                let mut searches = self.searches.values();
                self.check.is_some() || searches.any(|search| search.answer.is_none())
            }
            _ => bail!("unknown action {action}"),
        };
        if !can {
            return Ok(Outcome::Refused);
        }

        match action {
            "index_becomes" => {
                self.index = Condition::parse(name)?;
                self.faults += u32::from(self.index != Condition::Up);
            }
            "file_index_becomes" => {
                self.file_index = Condition::parse(name)?;
                self.faults += u32::from(self.file_index != Condition::Up);
            }
            "database_becomes" => {
                self.database = Condition::parse(name)?;
                self.faults += u32::from(self.database != Condition::Up);
            }
            "check_starts" => {
                let bug = world.setup.bug == Some(Bug::NeverTrustsAgain);
                self.start_check(bug);
            }
            "check_ends" => self.end_check(world),
            "start" => {
                let sort = named(&SORTS, args.get(1))?;
                let query = args.get(2).and_then(Value::as_str).context("no query")?;
                let fit = named(&FITS, args.get(3))?;
                self.start_search(world, name, sort, query, fit)?;
            }
            "index_replies" => {
                let query = &self.searches[name].query;
                let finds = query != "New" || self.index == Condition::Up;
                world
                    .index
                    .reply(name, false, &Ok(candidates(name, query, finds)));
            }
            "index_fails" => {
                let broken = Err(Status::unavailable("broken"));
                world.index.reply(name, false, &broken);
            }
            "file_index_replies" => {
                let query = &self.searches[name].query;
                let finds = query != "New" || self.file_index == Condition::Up;
                world.files.reply(name, hits(name, query, finds));
            }
            "file_index_fails" => world.files.fail(name, self.faults % 2 == 1),
            "late_reply" => {
                let late = if self.index == Condition::Broken {
                    Err(Status::unavailable("broken"))
                } else {
                    Ok(candidates(name, "Known", true))
                };
                world.index.reply(name, true, &late);
            }
            "some_rows_arrive" => world.relay.release(name, Verdict::Pass),
            "counts_arrive" | "all_rows_arrive" | "facets_arrive" => {
                let kind = world.relay.holds(name);
                while kind.is_some() && world.relay.holds(name) == kind {
                    world.relay.release(name, Verdict::Pass);
                    self.settle(world).await?;
                    // A wait of no time ends at the next millisecond.
                    tokio::time::advance(Duration::from_millis(1)).await;
                    self.settle(world).await?;
                }
            }
            "database_replies" => {
                world.relay.open(name, true);
                while world.relay.holds(name).is_some() {
                    world.relay.release(name, Verdict::Pass);
                }
                self.until_answered(world, name).await?;
                world.relay.open(name, false);
            }
            "facets_fail" | "rows_fail" => world.relay.release(name, Verdict::Cut),
            "database_fails" => {
                while self.phase(world, name) == Phase::Searching {
                    world.relay.release(name, Verdict::Cut);
                    self.settle(world).await?;
                }
            }
            "leave" | "read" => {
                self.end(name).await;
                self.settle(world).await?;
                self.forget(world, name);
            }
            "pass_time" => {
                // Tokio rounds its limits up to whole milliseconds.
                tokio::time::advance(UNIT + Duration::from_millis(1)).await;
                self.settle(world).await?;
                if let Some(check) = &mut self.check {
                    check.age += 1;
                }
                for search in self.searches.values_mut() {
                    if search.answer.is_none() {
                        search.age = (search.age + 1).min(world.setup.budget);
                        search.waited = search.waited.map(|waited| waited + 1);
                    }
                }
            }
            _ => bail!("nothing to do for {action}"),
        }
        self.settle(world).await?;
        Ok(Outcome::Took)
    }

    /// The model allows only so many faults.
    fn may_become(&self, setup: &Setup, condition: Condition) -> bool {
        condition == Condition::Up || self.faults < setup.faults
    }

    async fn until_answered(&mut self, world: &World, request: &str) -> Result<()> {
        let began = Instant::now();
        while self.phase(world, request) != Phase::Answered {
            ensure!(began.elapsed() < PATIENCE, "PostgreSQL does not answer");
            tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_micros(250))).await?;
            self.collect().await?;
        }
        Ok(())
    }

    /// Asks the index how it is, as the service's poller does. `ignored` is a planted bug.
    fn start_check(&mut self, ignored: bool) {
        let mut health = self.health.clone();
        if ignored {
            health.state = Arc::default();
        }
        let task = tokio::spawn(async move {
            poll_once(health.client.as_ref(), &health.state, &health.config, now()).await;
        });
        self.check = Some(Check { age: 0, task });
    }

    fn end_check(&self, world: &World) {
        let normal_lag = 36;
        let healthy = PathSearchHealth {
            status: ServingStatus::Serving.into(),
            doc_count: 1,
            index_bytes: 1,
            watermark_epoch: now() - normal_lag,
            writable: true,
            ..PathSearchHealth::default()
        };
        world.index.reply_to_check(match self.index {
            Condition::Behind => Ok(PathSearchHealth {
                watermark_epoch: now() - 3_600,
                ..healthy
            }),
            // A broken index can still answer its health check, in one of two ways.
            Condition::Broken => match self.faults % 3 {
                0 => Ok(PathSearchHealth {
                    writable: false,
                    ..healthy
                }),
                1 => Ok(PathSearchHealth {
                    status: ServingStatus::NotServing.into(),
                    ..healthy
                }),
                _ => Err(Status::unavailable("broken")),
            },
            Condition::Up | Condition::Stalled => Ok(healthy),
        });
    }

    fn start_search(
        &mut self,
        world: &World,
        request: &str,
        sort: Sort,
        query: &str,
        fit: Fit,
    ) -> Result<()> {
        self.forget(world, request);
        self.service.forget(request);
        let service = Arc::clone(&self.service);
        let task = match sort {
            Sort::TorrentSearch => {
                let asked = torrent_query(request, query, fit, self.faults % 2 == 1);
                tokio::spawn(async move { service.torrents(asked).await.map(found) })
            }
            Sort::FileSearch => {
                let asked = file_query(request, query, fit)?;
                tokio::spawn(async move { service.files(asked).await.map(found) })
            }
        };
        let search = Search {
            sort,
            query: query.to_owned(),
            fit,
            age: 0,
            waited: None,
            task: Some(task),
            answer: None,
        };
        self.searches.insert(request.to_owned(), search);
        Ok(())
    }

    /// Ends a search: the client has its answer, or goes away.
    async fn end(&mut self, request: &str) {
        self.service.forget(request);
        if let Some(task) = self.searches.remove(request).and_then(|search| search.task) {
            task.abort();
            let _ = task.await;
        }
    }
}

const SORTS: [Sort; 2] = [Sort::TorrentSearch, Sort::FileSearch];
const FITS: [Fit; 3] = [Fit::Both, Fit::OnlyPathIndex, Fit::OnlyTheOther];

/// The path index can answer neither another order nor a short word.
fn torrent_query(request: &str, query: &str, fit: Fit, prefers_short: bool) -> TorrentQuery {
    let short = fit == Fit::OnlyTheOther && prefers_short;
    let field = if fit == Fit::OnlyTheOther && !short {
        TorrentContentOrderField::Size
    } else {
        TorrentContentOrderField::Relevance
    };
    TorrentQuery {
        text: Some(torrents::word(request, query, short)),
        order: vec![TorrentContentOrder {
            field,
            direction: OrderDirection::Descending,
        }],
        facets: vec![FacetRequest {
            facet: TorrentContentFacet::ContentType,
            aggregate: true,
            logic: None,
            filter: BTreeSet::new(),
        }],
        total_count: true,
        has_next_page: true,
        ..TorrentQuery::default()
    }
}

/// The path index can't look for a short word, and the index of files doesn't know the seeders.
fn file_query(request: &str, query: &str, fit: Fit) -> Result<FileQuery> {
    let by = if fit == Fit::OnlyPathIndex {
        FileOrderBy::Seeders
    } else {
        FileOrderBy::Path
    };
    Ok(FileQuery {
        filters: Filters {
            query: torrents::word(request, query, fit == Fit::OnlyTheOther),
            ..Filters::default()
        },
        order: vec![FileOrder {
            by,
            descending: true,
        }],
        limit: PageSize::new(10).context("a small page")?,
        offset: 0,
        total_count: true,
    })
}

/// What the index of files says.
fn hits(request: &str, query: &str, finds: bool) -> Vec<FileHit> {
    if !finds {
        return Vec::new();
    }
    let torrents = torrents::matching(request, query).into_iter();
    torrents
        .map(|info_hash| FileHit {
            info_hash: info_hash.to_string(),
            file_index: 1,
            path: torrents::path(request, query),
            extension: "mkv".to_owned(),
            size: 1,
        })
        .collect()
}

fn candidates(request: &str, query: &str, finds: bool) -> PathCandidatesResponse {
    let found = if finds {
        torrents::matching(request, query)
    } else {
        Vec::new()
    };
    PathCandidatesResponse {
        candidate_total: found.len().try_into().expect("a few"),
        candidates: found
            .iter()
            .map(|id| PathCandidate {
                info_hash: id.as_bytes().to_vec(),
                score: 1.0,
                sort_value: 0,
            })
            .collect(),
        estimated: true,
    }
}

/// An answer as the model writes it.
fn answer_state(answer: &Result<Answer<Found>, Error>) -> Result<Value> {
    let answer = match answer {
        Ok(answer) => answer,
        Err(Error::Busy) => return Ok(json!("Busy")),
        Err(Error::TimedOut) => return Ok(json!("TimedOut")),
        Err(Error::Unavailable(_) | Error::NoPathIndex { .. }) => {
            return Ok(json!("Unavailable"));
        }
        Err(error) => bail!("an unexpected error: {error}"),
    };
    let some = !answer.result.torrents.is_empty();
    Ok(match &answer.source {
        Source::PathIndex { missing } => {
            let names = missing.iter().map(|part| match part {
                Missing::Time => Ok("Torrents"),
                Missing::Facets => Ok("Facets"),
                part => bail!("the answer lacks {part:?}"),
            });
            let names = names.collect::<Result<Vec<_>>>()?;
            json!({ "FromIndex": { "some": some, "missing": names } })
        }
        Source::Other { fallback } => json!({
            "FromTheOther": {
                "some": some,
                "fallback": option((*fallback).map(reason_state)),
            }
        }),
    })
}

/// Fails if an answer has other torrents, files or facets than it should, and does not say so.
fn check_content(request: &str, query: &str, answer: &Answer<Found>) -> Result<()> {
    let Found {
        torrents,
        paths,
        in_facets,
        total_count,
    } = &answer.result;
    let found: BTreeSet<_> = torrents.iter().copied().collect();
    let expected = BTreeSet::from_iter(torrents::matching(request, query));
    ensure!(found.len() == torrents.len(), "a torrent is there twice");
    ensure!(found.is_subset(&expected), "a torrent that doesn't match");

    let lacks = |part| match &answer.source {
        Source::PathIndex { missing } => missing.contains(&part),
        Source::Other { .. } => false,
    };
    ensure!(
        found.is_empty() || lacks(Missing::Time) || found == expected,
        "a torrent is lost"
    );
    // One file of each torrent matches.
    let path = torrents::path(request, query);
    ensure!(
        paths.iter().flatten().all(|other| *other == path),
        "a file that doesn't match: {paths:?}"
    );
    let counted = if paths.is_some() || lacks(Missing::Facets) {
        0
    } else {
        found.len()
    };
    ensure!(
        *in_facets == u64::try_from(counted)?,
        "{in_facets} torrents in the facets"
    );
    ensure!(
        *total_count == u64::try_from(found.len())?,
        "{total_count} in the count"
    );
    Ok(())
}

fn reason_state(reason: Reason) -> Value {
    json!(format!("{reason:?}"))
}

/// The real time, which the health check compares with the index's.
fn now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default().as_secs().try_into().unwrap_or(0)
}

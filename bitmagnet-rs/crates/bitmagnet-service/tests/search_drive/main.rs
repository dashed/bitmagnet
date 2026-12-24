//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/search_route.spock`
//! with the real torrent search. `docs/dev/rust-rewrite/spec/drive-search.sh` starts it.
//!
//! What is real: the search service, the composer, the health check, the clients of both backends,
//! and PostgreSQL with its search and its rows. One torrent has more paths than PostgreSQL's text
//! of it has room for, so only the path index finds it by its last file.
//! What stands in: the path index, which answers over the network when spock says so, and the
//! clock. A relay on the network holds each statement of a search, and lets it go or closes its
//! connection when spock says so.
//!
//! The state is read back from both networks: whose question the index has, and which statement of
//! whom waits for PostgreSQL. The driver counts only the time that it lets pass, and the faults
//! that it causes. It also compares the torrents and the facets of each answer with what it wrote.

mod index;
mod relay;
mod runtime;
mod torrents;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};
use std::net::{SocketAddr, ToSocketAddrs as _};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_proto::v1::path_search_health::ServingStatus;
use bitmagnet_proto::v1::{PathCandidate, PathCandidatesResponse, PathSearchHealth};
use bitmagnet_search_serve::{poll_once, Client, ClientConfig, HealthConfig, HealthState, Trust};
use bitmagnet_service::search::{
    Error, FacetRequest, Missing, OrderDirection, Reason, SearchRuntime, TorrentContentFacet,
    TorrentContentOrder, TorrentContentOrderField,
};
use bitmagnet_service::torrents::{
    search_torrents, Source, TorrentAnswer, TorrentQuery, DEFAULT_AGGREGATION_BUDGET,
};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool};
use tokio::task::JoinHandle;
use tonic::Status;

use index::Index;
use relay::{Kind, Relay, Verdict};
use runtime::{Bug, Watched};

/// Names a migrated database. The driver works in a copy of it.
const TEMPLATE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";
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
    fn from_args(args: impl Iterator<Item = String>) -> Result<Self> {
        let mut values = BTreeMap::new();
        for arg in args {
            let (name, value) = arg
                .split_once('=')
                .with_context(|| format!("{arg}: no `=`"))?;
            values.insert(name.to_owned(), value.to_owned());
        }
        let mut take = |name: &str| values.remove(name).with_context(|| format!("no {name}="));
        let setup = Self {
            requests: take("requests")?.split(',').map(str::to_owned).collect(),
            budget: take("budget")?.parse()?,
            route: take("route")?.parse()?,
            turn: take("turn")?.parse()?,
            check: take("check")?.parse()?,
            slots: take("slots")?.parse()?,
            faults: take("faults")?.parse()?,
            falls_behind: take("falls_behind")?.parse()?,
            begins_trusted: take("begins_trusted")?.parse()?,
            bug: take("bug").ok().map(|bug| bug.parse()).transpose()?,
        };
        ensure!(values.is_empty(), "unknown arguments {values:?}");
        ensure!(
            setup.requests.iter().all(|request| request.len() == 1),
            "a request has one letter"
        );
        Ok(setup)
    }
}

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    match args.next().as_deref() {
        Some("drive") => {}
        // `cargo test` runs this too, without spock.
        _ => {
            println!("spock test runs this; see docs/dev/rust-rewrite/spec/search_route.spock");
            return Ok(());
        }
    }
    let setup = Setup::from_args(args)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(drive(setup))
}

/// Works in a copy of the template database, and drops it in the end.
async fn drive(setup: Setup) -> Result<()> {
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
    let through_relay = database
        .host(&relay.address.ip().to_string())
        .port(relay.address.port())
        // Each statement then goes through the relay with its text.
        .statement_cache_capacity(0);
    let pool = PgPoolOptions::new()
        // A search of PostgreSQL's own has six statements at once.
        .max_connections(6 * u32::try_from(setup.requests.len())?)
        .idle_timeout(None)
        .max_lifetime(None)
        .connect_with(through_relay)
        .await?;

    // Tokio's clock stands still from here on, and does not jump while a blocking task runs.
    tokio::time::pause();
    let (_running, never) = std::sync::mpsc::channel::<()>();
    let _blocks = tokio::task::spawn_blocking(move || never.recv());

    let mut world = World {
        setup,
        relay,
        index,
        address,
        pool,
    };
    let mut run: Option<Run> = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line?)?;
        let took = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => {
                if let Some(run) = run.take() {
                    run.stop(&world).await?;
                }
                let odd = request["run"].as_u64().is_some_and(|run| run % 2 == 1);
                let trusted = world.setup.begins_trusted || odd;
                Run::start(&mut world, trusted).await.map(|started| {
                    run = Some(started);
                    Outcome::Took
                })
            }
            Some("step") => {
                let run = run.as_mut().context("a step before a reset")?;
                run.step(&world, &request).await
            }
            _ => bail!("unknown request {request}"),
        };
        let reply = match (took, &run) {
            (Ok(took), Some(run)) => run.state(&world).map(|state| {
                let outcome = match took {
                    Outcome::Took => "took",
                    Outcome::Refused => "refused",
                };
                json!({ "outcome": outcome, "state": state })
            }),
            (Err(error), _) => Err(error),
            (Ok(_), None) => bail!("no run"),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        let mut stdout = std::io::stdout().lock();
        writeln!(stdout, "{reply}")?;
        stdout.flush()?;
    }
    Ok(())
}

/// What outlives a run.
struct World {
    setup: Setup,
    relay: Relay,
    index: Index,
    address: SocketAddr,
    pool: PgPool,
}

enum Outcome {
    Took,
    Refused,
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
    Searching,
    Answered,
    /// Between two of the others.
    Moving,
}

struct Search {
    query: String,
    suits: bool,
    age: u32,
    waited: Option<u32>,
    task: Option<JoinHandle<Result<TorrentAnswer, Error>>>,
    answer: Option<Result<TorrentAnswer, Error>>,
}

struct Check {
    age: u32,
    task: JoinHandle<()>,
}

/// One run of the model: a service of its own, and what the driver did.
struct Run {
    service: Arc<Watched>,
    client: Arc<Client>,
    health: Arc<HealthState>,
    index: Condition,
    database: Condition,
    faults: u32,
    check: Option<Check>,
    searches: BTreeMap<String, Search>,
}

impl Run {
    async fn start(world: &mut World, trusted: bool) -> Result<Self> {
        let setup = &world.setup;
        let client = Arc::new(Client::connect(ClientConfig {
            address: world.address.to_string(),
            // The search and the health check have their own limits.
            timeout: Duration::ZERO,
        })?);
        let health = Arc::new(HealthState::new());
        let service = runtime::service(setup, &world.pool, &client, &health)?;
        let mut run = Self {
            service: Arc::new(service),
            client,
            health,
            index: Condition::Up,
            database: Condition::Up,
            faults: 0,
            check: None,
            searches: BTreeMap::new(),
        };
        run.settle(world).await?;
        if trusted {
            run.start_check(world, false);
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
            let now = Some((world.relay.moved(), world.index.moved(), ended.count()));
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
                world.relay.holds(request).is_none() && !world.index.is_asked(request)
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
            "database": format!("{:?}", self.database),
            "faults": self.faults,
            "trust": match self.health.trust() {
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
                "query": "Known",
                "suits": true,
                "phase": "Idle",
                "fallback": "None",
                "age": 0,
                "index_calls": 0,
                "database_calls": 0,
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
            "query": search.query,
            "suits": search.suits,
            "phase": phase,
            "fallback": option(self.service.declined(request).map(|reason| reason_state(reason))),
            "age": search.age,
            "index_calls": world.index.seen(request),
            "database_calls": world.relay.seen(request, Kind::Page),
        }))
    }

    // --- What the driver does

    async fn step(&mut self, world: &World, step: &Value) -> Result<Outcome> {
        // Only now, so that the model could judge what the answer says first.
        for (request, search) in &self.searches {
            if let Some(Ok(answer)) = &search.answer {
                check_content(request, &search.query, answer)?;
            }
        }
        let action = step["action"].as_str().context("no action")?;
        let action = action.rsplit("::").next().unwrap_or(action);
        let args = step["args"].as_array().cloned().unwrap_or_default();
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
            "database_becomes" => {
                let condition = Condition::parse(name)?;
                condition != self.database
                    && self.may_become(&world.setup, condition)
                    && condition != Condition::Behind
            }
            "check_starts" => self.check.is_none(),
            "check_ends" => self.check.is_some() && index_replies,
            "start" => phase == Phase::Idle,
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
            "database_becomes" => {
                self.database = Condition::parse(name)?;
                self.faults += u32::from(self.database != Condition::Up);
            }
            "check_starts" => {
                let bug = world.setup.bug == Some(Bug::NeverTrustsAgain);
                self.start_check(world, bug);
            }
            "check_ends" => self.end_check(world),
            "start" => {
                let query = args.get(1).and_then(Value::as_str).context("no query")?;
                let suits = args.get(2).and_then(Value::as_bool).context("no suits")?;
                self.start_search(world, name, query, suits);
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
    fn start_check(&mut self, world: &World, ignored: bool) {
        let config = HealthConfig {
            interval: UNIT * world.setup.check,
            ..HealthConfig::default()
        };
        let health = if ignored {
            Arc::default()
        } else {
            Arc::clone(&self.health)
        };
        let client = Arc::clone(&self.client);
        let task = tokio::spawn(async move {
            poll_once(client.as_ref(), &health, &config, now()).await;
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

    fn start_search(&mut self, world: &World, request: &str, query: &str, suits: bool) {
        self.forget(world, request);
        self.service.forget(request);
        // Another order, or a short word: the index can answer neither.
        let short = !suits && self.faults % 2 == 1;
        let field = if suits || short {
            TorrentContentOrderField::Relevance
        } else {
            TorrentContentOrderField::Size
        };
        let asked = TorrentQuery {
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
            filter: None,
            limit: 10,
            offset: 0,
            total_count: true,
            has_next_page: true,
            aggregation_budget: DEFAULT_AGGREGATION_BUDGET,
        };
        let service = Arc::clone(&self.service);
        let task = tokio::spawn(async move {
            let answer =
                search_torrents(service.as_ref() as &dyn SearchRuntime, asked, false).await;
            service.change(answer)
        });
        let search = Search {
            query: query.to_owned(),
            suits,
            age: 0,
            waited: None,
            task: Some(task),
            answer: None,
        };
        self.searches.insert(request.to_owned(), search);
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
fn answer_state(answer: &Result<TorrentAnswer, Error>) -> Result<Value> {
    let answer = match answer {
        Ok(answer) => answer,
        Err(Error::Busy) => return Ok(json!("Busy")),
        Err(Error::TimedOut) => return Ok(json!("TimedOut")),
        Err(Error::Backend(_)) => return Ok(json!("Unavailable")),
        Err(error) => bail!("an unexpected error: {error}"),
    };
    let some = !answer.result.items.is_empty();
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
        Source::PostgreSql { fallback } => json!({
            "FromPostgreSql": {
                "some": some,
                "fallback": option((*fallback).map(reason_state)),
            }
        }),
    })
}

/// Fails if an answer has other torrents or facets than it should, and does not say so.
fn check_content(request: &str, query: &str, answer: &TorrentAnswer) -> Result<()> {
    let result = &answer.result;
    let found: BTreeSet<_> = result.items.iter().map(|item| item.info_hash).collect();
    let expected = BTreeSet::from_iter(torrents::matching(request, query));
    ensure!(
        found.len() == result.items.len(),
        "a torrent is there twice"
    );
    ensure!(found.is_subset(&expected), "a torrent that doesn't match");

    let lacks = |part| match &answer.source {
        Source::PathIndex { missing } => missing.contains(&part),
        Source::PostgreSql { .. } => false,
    };
    ensure!(
        found.is_empty() || lacks(Missing::Time) || found == expected,
        "a torrent is lost"
    );
    let facets: u64 = result
        .aggregations
        .values()
        .flat_map(|group| group.items.values())
        .map(|item| item.count)
        .sum();
    let counted = if lacks(Missing::Facets) {
        0
    } else {
        found.len()
    };
    ensure!(
        facets == u64::try_from(counted)?,
        "{facets} torrents in the facets"
    );
    ensure!(
        result.total_count == u64::try_from(found.len())?,
        "{} torrents in the count",
        result.total_count
    );
    Ok(())
}

fn reason_state(reason: Reason) -> Value {
    json!(format!("{reason:?}"))
}

fn option(value: Option<Value>) -> Value {
    value.map_or(json!("None"), |value| json!({ "Some": value }))
}

/// The real time, which the health check compares with the index's.
fn now() -> i64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.unwrap_or_default().as_secs().try_into().unwrap_or(0)
}

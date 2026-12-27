//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/health.spock` with the
//! real health check. `docs/dev/rust-rewrite/spec/drive-health.sh` starts it.
//!
//! What is real: the task that asks PostgreSQL, PostgreSQL, the client that asks the other servers,
//! and the answer that is made of it all. What stands in: the other servers, the clock, and a relay
//! on the network that holds PostgreSQL's question until spock says what becomes of it.
//!
//! The state is read back: whether a question waits at the relay, what was heard last and how long
//! ago, whether the task runs, and what the answer says of each server. The driver counts only the
//! time that it lets pass, and what it did to the others. If something does not happen that should,
//! the state shows it, and spock judges that.

mod peers;

use std::collections::BTreeMap;
use std::net::ToSocketAddrs as _;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_db::PgPool;
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use peers::Peers;

use super::{Health, HealthCheck, HealthConfig, HealthReport, HealthStatus, Heard, PEERS};
use crate::search_drive::relay::{Relay, Verdict};
use crate::spock::{answer, option, stop_the_clock, Args, Driven, Outcome};

/// Names a database on the server to ask.
const DATABASE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";
/// The arguments of drive-health.sh.
const SETUP: &str = "SPOCK_DRIVE_HEALTH";
/// One unit of the model's time.
const UNIT: Duration = Duration::from_secs(1);
/// A server's limit ends in the first half of a unit, and that of a check in the second, as the
/// model has it.
const HALF: Duration = Duration::from_millis(500);
/// Real time in which each step must have done all that it does. After it the state is what it is.
const PATIENCE: Duration = Duration::from_secs(20);
/// The same after a step that did not. Something is broken then, and spock takes many more runs to find
/// the fewest steps that show it.
const LESS_PATIENCE: Duration = Duration::from_millis(250);
/// What the relay calls the question whether PostgreSQL is there.
const CHECK: &str = "check";

/// The model's constants.
struct Setup {
    peers: Vec<String>,
    every: u32,
    limit: u32,
    peer_limit: u32,
    faults: u32,
    can_end: bool,
    most: u32,
}

impl Setup {
    fn parse(args: &str) -> Result<Self> {
        let mut args = Args::parse(args)?;
        let setup = Self {
            peers: args.names("peers")?,
            every: args.take("every")?,
            limit: args.take("limit")?,
            peer_limit: args.take("peer_limit")?,
            faults: args.take("faults")?,
            can_end: args.take("can_end")?,
            most: args.take("most")?,
        };
        args.end()?;
        Ok(setup)
    }
}

/// Does nothing unless `spock test` starts it, with drive-health.sh.
#[test]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-health.sh"]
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
    let answered = runtime.block_on(async {
        let mut driver = Driver::start(Setup::parse(&setup)?).await?;
        let _stopped = stop_the_clock();
        answer(&mut driver).await
    });
    if let Err(error) = answered {
        panic!("{error:#}");
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Condition {
    Up,
    Down,
    Stalled,
}

impl Condition {
    fn parse(name: &str) -> Result<Self> {
        let all = [Self::Up, Self::Down, Self::Stalled];
        let named = all.into_iter().find(|one| format!("{one:?}") == name);
        named.with_context(|| format!("unknown condition {name}"))
    }
}

enum Question {
    Nobody,
    Open {
        age: u32,
        /// Servers that have replied, and whether they said that they are up.
        heard: BTreeMap<String, bool>,
        task: JoinHandle<HealthReport>,
    },
    Answered(HealthReport),
}

struct Driver {
    setup: Setup,
    relay: Relay,
    peers: Peers,
    pool: PgPool,
    run: Option<Run>,
    patience: Duration,
}

struct Run {
    health: Arc<Health>,
    /// Tells when something was heard of PostgreSQL.
    news: watch::Receiver<Heard>,
    database: Condition,
    peers: BTreeMap<String, Condition>,
    faults: u32,
    next_check: u32,
    /// The age of the question that has to wait at the relay now.
    check: Option<u32>,
    question: Question,
}

impl Driver {
    async fn start(setup: Setup) -> Result<Self> {
        let url = std::env::var(DATABASE_URL).with_context(|| format!("{DATABASE_URL} not set"))?;
        let database: PgConnectOptions = url.parse()?;
        let host = (database.get_host(), database.get_port());
        let server = host.to_socket_addrs()?.next().context("no address")?;
        let asks = |text: &[u8]| {
            let question = b"SELECT 1";
            let asks = text.windows(question.len()).any(|part| part == question);
            asks.then(|| CHECK.to_owned())
        };
        let relay = Relay::start(server, asks).await?;
        let through_relay = database
            // Another driver copies the named one, which PostgreSQL refuses while anybody is in it.
            .database("postgres")
            .host(&relay.address.ip().to_string())
            .port(relay.address.port())
            // Each statement then goes through the relay with its text.
            .statement_cache_capacity(0);
        // One connection is enough, as long as no check leaves one behind that waits.
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(through_relay)
            .await?;
        let peers = Peers::start(&setup.peers).await?;
        Ok(Self {
            setup,
            relay,
            peers,
            pool,
            run: None,
            patience: PATIENCE,
        })
    }

    fn run(&mut self) -> Result<&mut Run> {
        self.run.as_mut().context("a step before a reset")
    }

    /// Waits, in real time, until all is as it has to stay until something happens.
    async fn settle(&mut self) -> Result<()> {
        let began = std::time::Instant::now();
        loop {
            let run = self.run.as_mut().context("no run")?;
            if let Question::Open { task, .. } = &mut run.question {
                if task.is_finished() {
                    run.question = Question::Answered(task.await.context("the answer panicked")?);
                }
            }
            let checks = self.relay.holds(CHECK).is_some();
            let mut waiting = self
                .setup
                .peers
                .iter()
                .filter(|name| self.peers.is_asked(name));
            let question_rests = match &run.question {
                Question::Open { age, heard, .. } => {
                    let open = |name: &&String| !heard.contains_key(*name);
                    let asked = self.setup.peers.iter().filter(open);
                    let all_wait = asked.clone().all(|name| self.peers.is_asked(name));
                    *age < self.setup.peer_limit && asked.count() > 0 && all_wait
                }
                _ => waiting.next().is_none(),
            };
            if checks == run.check.is_some() && question_rests {
                return Ok(());
            }
            if began.elapsed() > self.patience {
                self.patience = LESS_PATIENCE;
                eprintln!(
                    "PostgreSQL has a question: {checks}, and should have one: {}. The question for \
                     the others is where it stays: {question_rests}",
                    run.check.is_some()
                );
                return Ok(());
            }
            tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_micros(250))).await?;
        }
    }

    /// A check has ended, and the task has to say how.
    async fn hear(&mut self) -> Result<()> {
        let began = std::time::Instant::now();
        let patience = self.patience;
        let run = self.run()?;
        run.check = None;
        let mut is_late = false;
        while !run.news.has_changed()? && !is_late {
            tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_micros(250))).await?;
            is_late = began.elapsed() > patience;
        }
        run.news.mark_unchanged();
        if is_late {
            self.patience = LESS_PATIENCE;
        }
        Ok(())
    }

    async fn pass_time(&mut self) -> Result<()> {
        tokio::time::advance(HALF).await;
        if let Question::Open { age, .. } = &mut self.run()?.question {
            *age += 1;
        }
        self.settle().await?;

        tokio::time::advance(UNIT - HALF).await;
        let (limit, every) = (self.setup.limit, self.setup.every);
        let run = self.run()?;
        run.next_check = run.next_check.saturating_sub(1);
        run.check = run.check.map(|age| age + 1);
        if run.check.is_some_and(|age| age >= limit) {
            self.hear().await?;
        }
        let run = self.run()?;
        if run.runs() && run.check.is_none() && run.next_check == 0 {
            run.check = Some(0);
            run.next_check = every;
        }
        self.settle().await
    }

    /// What the answer says of one of the other servers.
    fn said_of(&self, report: &HealthReport, name: &str) -> Value {
        let named = |key: &str| report.checks.iter().find(|check| check.key == key);
        if let Some(check) = named(name) {
            return status(check.status);
        }
        // Without a word about it, all seems to be well.
        match named(PEERS) {
            Some(HealthCheck {
                status: down,
                error: Some(error),
                ..
            }) if error.contains(self.peers.url(name)) => status(*down),
            _ => status(HealthStatus::Up),
        }
    }

    /// What the model does not have: the status of all, and the workers.
    fn check_the_rest(&self, report: &HealthReport) -> Result<()> {
        let statuses = || report.checks.iter().map(|check| check.status);
        let worst = [HealthStatus::Down, HealthStatus::Unknown, HealthStatus::Up];
        let worst = worst
            .into_iter()
            .find(|one| statuses().any(|status| status == *one));
        ensure!(
            Some(report.status) == worst,
            "{:?} of all: {report:?}",
            report.status
        );

        let up = |name: &&String| report.checks.iter().any(|check| check.key == **name);
        let mut workers = vec!["http_server".to_owned()];
        let peers = self.setup.peers.iter().filter(up);
        workers.extend(peers.map(|name| format!("worker_{name}")));
        workers.sort();
        let named = report.workers.iter().map(|worker| &worker.key);
        ensure!(named.eq(&workers), "other workers: {report:?}");
        ensure!(
            report.workers.iter().all(|worker| worker.started),
            "{report:?}"
        );
        Ok(())
    }
}

impl Run {
    fn runs(&self) -> bool {
        !self.health.asks.is_finished()
    }

    fn may_become(&self, setup: &Setup, now: Condition, condition: Condition) -> bool {
        condition != now && (condition == Condition::Up || self.faults < setup.faults)
    }

    fn is_answered(&self) -> bool {
        matches!(self.question, Question::Answered(_))
    }

    /// Whether somebody waits for this server.
    fn waits_for(&self, name: &str) -> bool {
        match &self.question {
            Question::Open { heard, .. } => !heard.contains_key(name),
            _ => false,
        }
    }
}

impl Driven for Driver {
    async fn reset(&mut self, _: u64) -> Result<()> {
        if let Some(run) = self.run.take() {
            if let Question::Open { task, .. } = &run.question {
                task.abort();
            }
            run.health.asks.abort();
            drop(run);
            // Nobody may have a question of the last run.
            let began = std::time::Instant::now();
            while self.relay.holds(CHECK).is_some()
                || self
                    .setup
                    .peers
                    .iter()
                    .any(|name| self.peers.is_asked(name))
            {
                ensure!(began.elapsed() < PATIENCE, "a question outlives its run");
                tokio::task::spawn_blocking(|| std::thread::sleep(Duration::from_micros(250)))
                    .await?;
            }
        }
        let config = HealthConfig {
            every: UNIT * self.setup.every,
            limit: UNIT * self.setup.limit - Duration::from_millis(10),
            peers: self.peers.urls(),
            peer_limit: UNIT * self.setup.peer_limit - Duration::from_millis(600),
        };
        let health = Health::start(self.pool.clone(), config);
        let mut news = health.postgresql.clone();
        news.mark_unchanged();
        let peers = self.setup.peers.iter();
        self.run = Some(Run {
            health: Arc::new(health),
            news,
            database: Condition::Up,
            peers: peers.map(|name| (name.clone(), Condition::Up)).collect(),
            faults: 0,
            next_check: self.setup.every,
            check: Some(0),
            question: Question::Nobody,
        });
        // The task counts its time from its first moment, which must come before the clock moves.
        tokio::task::yield_now().await;
        // Tokio rounds a due time up to a whole millisecond. So the first check, which is due at
        // once, only begins now, and all that is due at a full unit is over at its end.
        tokio::time::advance(Duration::from_millis(2)).await;
        self.settle().await
    }

    async fn step(&mut self, action: &str, args: &[Value]) -> Result<Outcome> {
        let name = args.first().and_then(Value::as_str).unwrap_or_default();
        let run = self.run.as_ref().context("a step before a reset")?;
        let peer = run.peers.get(name).copied();
        let database_replies = run.check.is_some() && run.database != Condition::Stalled;
        let replies = |(name, condition): (&String, &Condition)| {
            run.waits_for(name) && *condition != Condition::Stalled
        };
        let can = match action {
            "database_becomes" => {
                run.may_become(&self.setup, run.database, Condition::parse(name)?)
            }
            "peer_becomes" => {
                let condition = args
                    .get(1)
                    .and_then(Value::as_str)
                    .context("no condition")?;
                let now = peer.context("no such server")?;
                run.may_become(&self.setup, now, Condition::parse(condition)?)
            }
            "task_ends" => self.setup.can_end && run.runs(),
            "database_answers" => database_replies,
            "ask" => matches!(run.question, Question::Nobody),
            "peer_answers" => {
                let replies = peer.context("no such server")? != Condition::Stalled;
                run.waits_for(name) && replies && self.peers.is_asked(name)
            }
            "read" => run.is_answered(),
            "pass_time" => {
                !database_replies && !run.peers.iter().any(replies) && !run.is_answered()
            }
            _ => bail!("unknown action {action}"),
        };
        if !can {
            return Ok(Outcome::Refused);
        }

        match action {
            "database_becomes" => {
                let condition = Condition::parse(name)?;
                let run = self.run()?;
                run.database = condition;
                run.faults += u32::from(condition != Condition::Up);
            }
            "peer_becomes" => {
                let condition = args.get(1).and_then(Value::as_str).unwrap_or_default();
                let condition = Condition::parse(condition)?;
                let run = self.run()?;
                run.peers.insert(name.to_owned(), condition);
                run.faults += u32::from(condition != Condition::Up);
            }
            "task_ends" => {
                let run = self.run()?;
                run.health.asks.abort();
                run.check = None;
                while run.runs() {
                    tokio::task::yield_now().await;
                }
            }
            "database_answers" => {
                let up = run.database == Condition::Up;
                let verdict = if up { Verdict::Pass } else { Verdict::Cut };
                self.relay.release(CHECK, verdict);
                self.hear().await?;
            }
            "ask" => {
                let health = Arc::clone(&run.health);
                self.run()?.question = Question::Open {
                    age: 0,
                    heard: BTreeMap::new(),
                    task: tokio::spawn(async move { health.report().await }),
                };
            }
            "peer_answers" => {
                let up = peer == Some(Condition::Up);
                if up {
                    self.peers.says_that_it_is_up(name)?;
                } else {
                    self.peers.is_broken(name, run.faults)?;
                }
                if let Question::Open { heard, .. } = &mut self.run()?.question {
                    heard.insert(name.to_owned(), up);
                }
            }
            "read" => self.run()?.question = Question::Nobody,
            "pass_time" => self.pass_time().await?,
            _ => bail!("nothing to do for {action}"),
        }
        self.settle().await?;
        Ok(Outcome::Took)
    }

    fn state(&self) -> Result<Value> {
        let run = self.run.as_ref().context("no run")?;
        let up = |up: bool| json!(if up { "IsUp" } else { "IsDown" });
        let question = match &run.question {
            Question::Nobody => json!("Nobody"),
            Question::Open { age, heard, .. } => {
                let heard = heard.iter().map(|(name, is_up)| json!([name, up(*is_up)]));
                json!({ "Open": { "age": age, "heard": heard.collect::<Vec<_>>() } })
            }
            Question::Answered(report) => {
                self.check_the_rest(report)?;
                let database = report.checks.iter().find(|check| check.key == "postgres");
                let database = database.context("the answer says nothing of PostgreSQL")?;
                let peers = self.setup.peers.iter();
                let peers = peers.map(|name| json!([name, self.said_of(report, name)]));
                json!({ "Answered": {
                    "database": status(database.status),
                    "peers": peers.collect::<Vec<_>>(),
                } })
            }
        };
        // An age that no check may have, if there should be none.
        let check = self
            .relay
            .holds(CHECK)
            .map(|_| run.check.unwrap_or(self.setup.most));
        let heard = run.health.postgresql.borrow().clone();
        let age = heard.at.elapsed().as_millis() / UNIT.as_millis();
        let peers = run.peers.iter();
        let peers = peers.map(|(name, condition)| json!([name, format!("{condition:?}")]));
        Ok(json!({
            "database": format!("{:?}", run.database),
            "peers": peers.collect::<Vec<_>>(),
            "faults": run.faults,
            "runs": run.runs(),
            "next_check": run.next_check,
            "check": option(check.map(|age| json!(age))),
            "last": status(heard.check.status),
            "age": age.min(self.setup.most.into()),
            "question": question,
        }))
    }
}

fn status(status: HealthStatus) -> Value {
    json!(match status {
        HealthStatus::Up => "IsUp",
        HealthStatus::Down => "IsDown",
        HealthStatus::Unknown => "Unknown",
        HealthStatus::Inactive => "Inactive",
    })
}

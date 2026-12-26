//! Has a [`Racer`] take the steps that `spock test` picks from `two_statements.spock`, on PostgreSQL.
//!
//! Its statements wait for locks that this program holds, so they end when a step says so. The time of the
//! `Racer` stands still, and passes when a read has to get late. What runs is what PostgreSQL shows to
//! a connection of its own.

#[path = "../../bitmagnet-common/tests/support/spock.rs"]
mod spock;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant as Real};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_db::{BoundedError, Racer, Second, Statement};
use serde_json::{json, Value};
use spock::{answer_spock, args_of_spock, Run};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{AssertSqlSafe, ConnectOptions as _, PgConnection, PgPool, Row as _};
use tokio::task::{spawn_blocking, JoinHandle};
use tokio::time::Instant;

/// Any database will do, as nothing is saved.
const DATABASE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";

const SECOND_AFTER: Duration = Duration::from_secs(100_000);
/// Passes between two statements that begin, so that they are not late at the same time. It is less if
/// somebody is late soon, see [`Drive::pass`].
const BETWEEN: Duration = Duration::from_secs(10_000);
/// Longer than a run, and not too long for PostgreSQL.
const LIMIT: Duration = Duration::from_secs(2_000_000);

/// How long PostgreSQL may take until it shows what a step leads to. If it never does, the state is what
/// it shows then.
const PATIENCE: Duration = Duration::from_secs(10);
/// Nothing may change for so long after that.
const STILL: Duration = Duration::from_millis(30);

const NAMES: [&str; 2] = ["First", "Second"];

/// What a `Racer` reports. It takes no more than a function for that.
static REPORTS: Mutex<Vec<Second>> = Mutex::new(Vec::new());

fn main() -> Result<()> {
    let Some(given) = args_of_spock()? else {
        return Ok(());
    };
    let number = |name: &str| -> Result<u32> {
        let given = given.get(name).with_context(|| format!("{name}=N"))?;
        Ok(given.parse()?)
    };
    let (reads, connections) = (number("reads")?, number("connections")?);
    let url = std::env::var(DATABASE_URL).with_context(|| format!("{DATABASE_URL} not set"))?;
    let options: PgConnectOptions = url.parse()?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()?;
    let (done, until_done) = std::sync::mpsc::channel::<()>();
    let result = runtime.block_on(async {
        // Tokio lets no time pass by itself as long as such a task runs.
        let stands_still = spawn_blocking(move || until_done.recv());
        let result =
            answer_spock(async || Drive::start(&options, reads.into(), connections).await).await;
        drop(done);
        let _ = stands_still.await;
        result
    });
    result
}

/// A read that has no answer yet.
struct Asked {
    /// Several reads of a run can have the same number, one after another.
    question: i64,
    since: Option<Instant>,
    task: JoinHandle<Result<Answer>>,
}

/// What a reader was told.
struct Answer {
    /// The statement whose rows it got, or nothing if there was an error.
    from: Option<usize>,
    /// The statements of the read that ran in PostgreSQL when it had this answer.
    still_ran: BTreeSet<usize>,
}

struct Drive {
    reads: i64,
    connections: u32,
    /// How PostgreSQL knows the connections of this run.
    name: String,
    pool: PgPool,
    racer: Arc<Racer>,
    /// Holds the locks for which the statements wait, and sees what runs.
    admin: PgConnection,
    /// The read of each question that anybody asked.
    questions: Vec<i64>,
    /// In the order in which they came.
    asked: Vec<(i64, Asked)>,
    late: BTreeSet<i64>,
    failed: BTreeSet<(i64, usize)>,
    answers: BTreeMap<i64, Value>,
    /// The read that has its answer, or its last error, because of the last step.
    is_due: Option<i64>,
    /// What ran for the reads that had their answer in the last step, when they had it.
    still_ran: BTreeSet<(i64, usize)>,
}

/// A statement that waits until its lock is free, and then fails if somebody has the other one.
fn waits(name: &str, question: i64, statement: usize) -> String {
    let [until, fails] = locks(question, statement);
    format!(
        "WITH waited AS MATERIALIZED (SELECT pg_advisory_xact_lock_shared({until})) \
         SELECT {statement} / pg_try_advisory_xact_lock_shared({fails})::int::bigint AS statement \
         FROM waited /* {name} {question} {statement} */"
    )
}

/// The question and the statement that a query of [`waits`] is about.
fn part_of(query: &str) -> Result<(i64, usize)> {
    let (_, ours) = query.rsplit_once("/* ").context("not ours")?;
    let mut parts = ours.split(' ').skip(1);
    let mut part = || parts.next().context("a part");
    Ok((part()?.parse()?, part()?.parse()?))
}

/// Which locks the statement needs.
fn locks(question: i64, statement: usize) -> [i64; 2] {
    let own = i64::from(std::process::id()) << 32;
    let first = 4 * question + 2 * i64::try_from(statement).expect("0 or 1");
    [own + first, own + first + 1]
}

impl Drive {
    async fn start(options: &PgConnectOptions, reads: i64, connections: u32) -> Result<Self> {
        static RUNS: Mutex<u32> = Mutex::new(0);
        let run = {
            let mut runs = RUNS.lock().expect("runs");
            *runs += 1;
            *runs
        };
        let name = format!("racer_drive_{}_{run}", std::process::id());
        let pool = PgPoolOptions::new()
            .max_connections(connections)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(options.clone().application_name(&name))
            .await?;
        REPORTS.lock().expect("reports").clear();
        Ok(Self {
            reads,
            connections,
            name,
            racer: Arc::new(Racer::new(pool.clone(), SECOND_AFTER, |second| {
                REPORTS.lock().expect("reports").push(second);
            })),
            pool,
            admin: options.connect().await?,
            questions: Vec::new(),
            asked: Vec::new(),
            late: BTreeSet::new(),
            failed: BTreeSet::new(),
            answers: BTreeMap::new(),
            is_due: None,
            still_ran: BTreeSet::new(),
        })
    }

    fn question(&self, read: i64) -> Option<i64> {
        let asked = self.asked.iter().find(|(asked, _)| *asked == read);
        asked.map(|(_, asked)| asked.question)
    }

    async fn ask(&mut self, read: i64) -> Result<()> {
        let question = i64::try_from(self.questions.len())?;
        self.questions.push(read);
        for lock in [locks(question, 0), locks(question, 1)].concat() {
            let lock = sqlx::query("SELECT pg_advisory_lock($1)").bind(lock);
            lock.execute(&mut self.admin).await?;
        }
        let racer = Arc::clone(&self.racer);
        let name = self.name.clone();
        let mut sees = self.admin_options().connect().await?;
        let task = tokio::spawn(async move {
            let [first, second] = [0, 1].map(|statement| waits(&name, question, statement));
            let statement = |sql: String| Statement {
                query: sqlx::query(AssertSqlSafe(sql)),
                without: &[],
            };
            let until = Instant::now() + LIMIT;
            let answer = racer
                .fetch_all(until, statement(first), statement(second))
                .await;
            // At once, and while the connection of the answer is still in use.
            let still_ran = sqlx::query_scalar(
                "SELECT query FROM pg_stat_activity WHERE state = 'active' AND application_name = $1",
            );
            let still_ran: Vec<String> = still_ran.bind(&name).fetch_all(&mut sees).await?;
            let still_ran = (still_ran.iter())
                .filter_map(|query| part_of(query).ok())
                .filter(|(of, _)| *of == question)
                .map(|(_, statement)| statement)
                .collect();
            let from = match answer {
                Ok((rows, snapshot)) => {
                    let [row] = &rows[..] else {
                        bail!("{} rows", rows.len());
                    };
                    let statement: i64 = row.try_get("statement")?;
                    snapshot.end().await?;
                    Some(usize::try_from(statement)?)
                }
                Err(BoundedError::Database(sqlx::Error::Database(error)))
                    if error.code().as_deref() == Some("22012") =>
                {
                    None
                }
                Err(error) => return Err(error.into()),
            };
            Ok(Answer { from, still_ran })
        });
        self.late.remove(&read);
        self.failed.retain(|(of, _)| *of != read);
        self.answers.remove(&read);
        let since = None;
        let asked = Asked {
            question,
            since,
            task,
        };
        self.asked.push((read, asked));
        Ok(())
    }

    fn admin_options(&self) -> PgConnectOptions {
        let options = (*self.pool.connect_options()).clone();
        options.application_name("racer_drive_sees")
    }

    async fn unlock(&mut self, question: i64, statement: usize, fails: bool) -> Result<()> {
        let [until, fails_if_locked] = locks(question, statement);
        let locks = if fails {
            [Some(until), None]
        } else {
            [Some(fails_if_locked), Some(until)]
        };
        for lock in locks.into_iter().flatten() {
            let lock = sqlx::query("SELECT pg_advisory_unlock($1)").bind(lock);
            lock.execute(&mut self.admin).await?;
        }
        Ok(())
    }

    /// The statements that wait for their lock, and whether anything of the pool is on its way.
    ///
    /// The locks say which statement waits, and not `query` and `wait_event_type` of
    /// `pg_stat_activity`: PostgreSQL reads those two one after the other. So for a moment, a connection
    /// that waits still has the text of its last statement there, such as `BEGIN`.
    async fn running(&mut self) -> Result<(BTreeSet<(i64, usize)>, bool)> {
        let locks_waited_for: Vec<Option<i64>> = sqlx::query_scalar(
            "SELECT l.classid::bigint << 32 | l.objid::bigint \
             FROM pg_stat_activity a LEFT JOIN pg_locks l \
             ON l.pid = a.pid AND l.locktype = 'advisory' AND l.objsubid = 1 AND NOT l.granted \
             WHERE a.application_name = $1 AND (l.pid IS NOT NULL OR a.state <> 'idle')",
        )
        .bind(&self.name)
        .fetch_all(&mut self.admin)
        .await?;
        let mut statements = BTreeMap::new();
        for (question, read) in (0..).zip(&self.questions) {
            for statement in [0, 1] {
                let [until, _] = locks(question, statement);
                statements.insert(until, (*read, statement));
            }
        }
        // Whoever isn't idle and waits for none of these locks is on its way.
        let moves = locks_waited_for.contains(&None);
        let running = (locks_waited_for.iter().flatten())
            .map(|lock| {
                statements
                    .get(lock)
                    .copied()
                    .context("no statement waits for this lock")
            })
            .collect::<Result<_>>()?;
        Ok((running, moves))
    }

    /// Whether everything that can go on has done so. It only says how long to wait: `state` shows what
    /// there is, also if this never comes true.
    fn looks_done(&self, running: &BTreeSet<(i64, usize)>) -> bool {
        let kept = usize::from(self.connections > 1);
        let places = usize::try_from(self.connections).expect("a few") - kept;
        let has = |read: i64, statement| {
            running.contains(&(read, statement)) || self.failed.contains(&(read, statement))
        };
        let begun = self.asked.iter().filter(|(read, _)| has(*read, 0)).count();
        let wants_a_second =
            (self.asked.iter()).any(|(read, _)| self.late.contains(read) && !has(*read, 1));
        let seconds = running.iter().filter(|(_, statement)| *statement == 1);
        let all_are_asked = (running.iter()).all(|(read, _)| self.question(*read).is_some());
        let has_its_answer = (self.is_due).is_none_or(|read| self.question(read).is_none());
        all_are_asked
            && has_its_answer
            && begun == self.asked.len().min(places)
            && (seconds.count() == kept || !wants_a_second)
    }

    /// Lets time pass, but not so much that another read gets late.
    async fn pass(&self, at_most: Duration) {
        let alone = self
            .asked
            .iter()
            .filter(|(read, _)| !self.late.contains(read));
        let next = alone.filter_map(|(_, asked)| asked.since).min();
        let left = next.map(|since| (since + SECOND_AFTER).duration_since(Instant::now()) / 2);
        tokio::time::advance(at_most.min(left.unwrap_or(at_most))).await;
    }

    /// Lets the `Racer` go on until nothing moves any more.
    async fn settle(&mut self) -> Result<()> {
        let since = Real::now();
        let mut still_since = Real::now();
        let mut last = BTreeSet::new();
        loop {
            // Real time, in which the tasks go on.
            spawn_blocking(|| std::thread::sleep(Duration::from_millis(5))).await?;
            let (running, moves) = self.running().await?;
            let mut is_over = false;
            for at in (0..self.asked.len()).rev() {
                if self.asked[at].1.task.is_finished() {
                    is_over = true;
                    let (read, asked) = self.asked.remove(at);
                    self.answered(read, asked.task.await??)?;
                }
            }
            for (read, asked) in &mut self.asked {
                if asked.since.is_none() && running.contains(&(*read, 0)) {
                    asked.since = Some(Instant::now());
                }
            }
            if is_over || moves || running != last || !self.looks_done(&running) {
                last = running;
                still_since = Real::now();
            }
            if still_since.elapsed() >= STILL || since.elapsed() > PATIENCE {
                break;
            }
            // PostgreSQL ignores a request to cancel that comes too early. Then a `Racer` asks again
            // after a while.
            if since.elapsed() > PATIENCE / 100 {
                self.pass(Duration::from_millis(50)).await;
            }
        }
        Ok(())
    }

    /// What the reader was told, with what was counted for it.
    fn answered(&mut self, read: i64, answer: Answer) -> Result<()> {
        let reports = std::mem::take(&mut *REPORTS.lock().expect("reports"));
        let second = match reports[..] {
            [] => "NotNeeded",
            [Second::Won] => "Won",
            [Second::Lost] => "Lost",
            [Second::NotStarted] => "NotStarted",
            [Second::NoAnswer] => "NoAnswer",
            _ => bail!("counted more than once: {reports:?}"),
        };
        let still_ran = answer.still_ran.into_iter();
        (self.still_ran).extend(still_ran.map(|statement| (read, statement)));
        let from = match answer.from {
            Some(statement) => json!({ "Some": NAMES[statement] }),
            None => json!("None"),
        };
        let answer = json!({ "from": from, "second": second });
        self.answers.insert(read, answer);
        Ok(())
    }
}

impl Run for Drive {
    async fn step(&mut self, action: &str, args: &Value) -> Result<Option<bool>> {
        let read = args[0].as_i64().context("a read")?;
        let statement = args[1].as_str().map(|name| usize::from(name == NAMES[1]));
        let (running, _) = self.running().await?;
        self.still_ran.clear();
        self.is_due = None;
        let now = Instant::now();
        if (self.asked.iter()).any(|(_, asked)| asked.since == Some(now)) {
            self.pass(BETWEEN).await;
        }
        match action {
            "ask" => {
                if self.question(read).is_some() || !(0..self.reads).contains(&read) {
                    return Ok(Some(false));
                }
                self.ask(read).await?;
            }
            "gets_late" => {
                let alone = |(read, _): &&(i64, Asked)| {
                    running.contains(&(*read, 0)) && !self.late.contains(read)
                };
                // The model's step is about the first one that came, and time makes the one late whose
                // statement began first. A place goes to whoever came first, so it's the same.
                match self.asked.iter().find(alone) {
                    Some((first, asked)) if *first == read => {
                        let since = asked.since.context("it runs, and nobody saw it begin")?;
                        let left = (since + SECOND_AFTER).checked_duration_since(Instant::now());
                        let left = left.context("it was late before")?;
                        tokio::time::advance(left + Duration::from_millis(1)).await;
                        self.late.insert(read);
                    }
                    _ => return Ok(Some(false)),
                }
            }
            "answers_it" | "fails" => {
                let statement = statement.context("a statement")?;
                let question = match self.question(read) {
                    Some(question) if running.contains(&(read, statement)) => question,
                    _ => return Ok(Some(false)),
                };
                self.unlock(question, statement, action == "fails").await?;
                if action == "fails" {
                    self.failed.insert((read, statement));
                }
                // An error is the answer if no other statement runs, or can still start.
                let other = 1 - statement;
                let has_another = !self.failed.contains(&(read, other))
                    && (other == 0 || self.late.contains(&read) && self.connections > 1);
                if action == "answers_it" || !has_another {
                    self.is_due = Some(read);
                }
            }
            "leaves" => {
                let Some(at) = self.asked.iter().position(|(asked, _)| *asked == read) else {
                    return Ok(Some(false));
                };
                let (_, asked) = self.asked.remove(at);
                asked.task.abort();
                let _ = asked.task.await;
                // A read that was late is counted, also if nobody waits for its answer.
                let reports = std::mem::take(&mut *REPORTS.lock().expect("reports"));
                let expected =
                    Vec::from_iter(self.late.contains(&read).then_some(Second::NoAnswer));
                ensure!(
                    reports == expected,
                    "counted {reports:?} for a read that left"
                );
            }
            _ => return Ok(None),
        }
        self.settle().await?;
        Ok(Some(true))
    }

    async fn state(&mut self) -> Result<Value> {
        let (mut running, _) = self.running().await?;
        running.extend(&self.still_ran);
        let named = |set: &BTreeSet<(i64, usize)>| -> Vec<Value> {
            let name = |(read, statement): &(i64, usize)| json!([read, NAMES[*statement]]);
            set.iter().map(name).collect()
        };
        let asked = self.asked.iter().map(|(read, _)| *read);
        Ok(json!({
            "asked": asked.collect::<Vec<_>>(),
            "late": self.late,
            "failed": named(&self.failed),
            "running": named(&running),
            "answers": self.answers.iter().collect::<Vec<_>>(),
        }))
    }

    async fn end(self) -> Result<()> {
        for (_, asked) in self.asked {
            asked.task.abort();
        }
        sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = $1",
        )
        .bind(&self.name)
        .execute(&mut { self.admin })
        .await?;
        Ok(())
    }
}

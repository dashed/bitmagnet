//! The real importer, whose lines, transactions and commits the test holds in its hands.
//!
//! All its connections go through [`CommitProxy`], which holds each `BEGIN` until the importer is to go
//! on, and each `COMMIT` until the test says how it ends.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use bitmagnet_importer::{import, Settings, Verdict};
use futures::Stream;
use sqlx::postgres::{PgPoolOptions, PgSslMode};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

use super::commit_proxy::{CommitProxy, Fate, Held};
use super::database::Database;

const TIMEOUT: Duration = Duration::from_secs(60);

type Piece = io::Result<Vec<u8>>;

/// Where an importer has stopped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stop {
    /// It has nothing to do, and asks for the next line.
    Reads,
    /// Its statements have run, and its `COMMIT` is held.
    Commits,
    /// It waits for a transaction that another importer has left open.
    Waits,
    Ended(Verdict),
}

/// The lines, and whether the importer is waiting for the next one.
struct Feed {
    pieces: mpsc::UnboundedReceiver<Piece>,
    is_hungry: Arc<AtomicBool>,
}

impl Stream for Feed {
    type Item = Piece;

    fn poll_next(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Option<Piece>> {
        let next = self.pieces.poll_recv(context);
        if next.is_pending() {
            self.is_hungry.store(true, Ordering::SeqCst);
        }
        next
    }
}

/// Done once somebody says so, and never if nobody can any more.
fn when_told() -> (oneshot::Sender<()>, impl Future<Output = ()>) {
    let (tell, told) = oneshot::channel();
    let told = async {
        if told.await.is_err() {
            std::future::pending().await
        }
    };
    (tell, told)
}

pub(super) struct Importer {
    /// As PostgreSQL knows it.
    pub(super) name: String,
    proxy: CommitProxy,
    held: Option<Held>,
    pieces: Option<mpsc::UnboundedSender<Piece>>,
    is_hungry: Arc<AtomicBool>,
    stop: Option<oneshot::Sender<()>>,
    time_is_up: Option<oneshot::Sender<()>>,
    said: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<Verdict>,
    verdict: Option<Verdict>,
}

impl Importer {
    /// Its import has the ID of its settings, and so has its name.
    pub(super) async fn start(database: &Database, settings: Settings) -> Self {
        let options = database.options.clone();
        let server: SocketAddr = tokio::net::lookup_host((options.get_host(), options.get_port()))
            .await
            .expect("look up PostgreSQL")
            .next()
            .expect("PostgreSQL's address");
        let proxy = CommitProxy::before_transactions(server).await;
        let name = format!("importer {}", settings.id);
        let pool = PgPoolOptions::new().max_connections(2).connect_lazy_with(
            options
                .host(&proxy.address.ip().to_string())
                .port(proxy.address.port())
                .ssl_mode(PgSslMode::Disable)
                .application_name(&name),
        );
        let (pieces, received) = mpsc::unbounded_channel();
        let is_hungry = Arc::new(AtomicBool::new(false));
        let feed = Feed {
            pieces: received,
            is_hungry: Arc::clone(&is_hungry),
        };
        let (stop, stopped) = when_told();
        let (time_is_up, no_time_is_left) = when_told();
        let said = Arc::new(Mutex::new(Vec::new()));
        let hears = Arc::clone(&said);
        let task = tokio::spawn(async move {
            let say = |line| hears.lock().expect("what it has said").push(line);
            import(feed, stopped, no_time_is_left, settings, &pool, say).await
        });
        Self {
            name,
            proxy,
            held: None,
            pieces: Some(pieces),
            is_hungry,
            stop: Some(stop),
            time_is_up: Some(time_is_up),
            said,
            task,
            verdict: None,
        }
    }

    /// Sends it some bytes, or an error in their place.
    pub(super) fn send(&mut self, piece: Piece) {
        self.is_hungry.store(false, Ordering::SeqCst);
        let pieces = self.pieces.as_ref().expect("the lines are not over");
        pieces.send(piece).expect("the importer reads");
    }

    /// The lines are over.
    pub(super) fn end(&mut self) {
        self.is_hungry.store(false, Ordering::SeqCst);
        self.pieces = None;
    }

    pub(super) fn stop(&mut self) {
        self.is_hungry.store(false, Ordering::SeqCst);
        let stop = self.stop.take().expect("it was not stopped before");
        stop.send(()).expect("the importer runs");
    }

    /// The time that the stop leaves is over.
    pub(super) fn time_is_up(&mut self) {
        let time_is_up = self.time_is_up.take().expect("it was not over before");
        time_is_up.send(()).expect("the importer runs");
    }

    /// Lets it run until it stops.
    pub(super) async fn go_on(&mut self, database: &Database) -> Stop {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Ok(held) =
                tokio::time::timeout(Duration::from_millis(2), self.proxy.held()).await
            {
                self.held = Some(held);
                return Stop::Commits;
            }
            if let Some(begin) = self.proxy.begin() {
                begin.go();
                continue;
            }
            if let Some(verdict) = self.verdict {
                return Stop::Ended(verdict);
            }
            if self.task.is_finished() {
                let verdict = (&mut self.task).await.expect("the importer");
                self.verdict = Some(verdict);
                return Stop::Ended(verdict);
            }
            if self.is_hungry.load(Ordering::SeqCst) {
                return Stop::Reads;
            }
            if database.waits_for_another(&self.name).await {
                return Stop::Waits;
            }
            assert!(Instant::now() < deadline, "the importer does not go on");
        }
    }

    /// Waits until it begins a transaction, and breaks all its connections then.
    pub(super) async fn lose_a_begin(&mut self) {
        let deadline = Instant::now() + TIMEOUT;
        while self.proxy.begin().is_none() {
            assert!(Instant::now() < deadline, "the importer does not begin");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        self.proxy.cut().await;
    }

    /// Ends the `COMMIT` that is held. Returns once PostgreSQL has ended the transaction. The importer
    /// may be about to begin the next one then.
    pub(super) async fn commit(&mut self, database: &Database, fate: Fate) {
        let held = self.held.take().expect("a commit is held");
        held.end(fate).await;
        if fate != Fate::Acknowledged {
            database.no_transaction_of(&self.name).await;
        }
    }

    /// Lets it run to its end, with every `COMMIT` that it makes.
    pub(super) async fn run(&mut self, database: &Database) -> Verdict {
        loop {
            match self.go_on(database).await {
                Stop::Commits => self.commit(database, Fate::Acknowledged).await,
                Stop::Ended(verdict) => return verdict,
                other => panic!("it is to end, and {other:?}"),
            }
        }
    }

    pub(super) fn said(&self) -> Vec<String> {
        self.said.lock().expect("what it has said").clone()
    }

    /// Ends it as `SIGKILL` would: at once, with all its connections.
    pub(super) async fn kill(self, database: &Database) {
        if self.verdict.is_none() {
            self.task.abort();
            let _ = self.task.await;
        }
        self.proxy.cut().await;
        database.no_transaction_of(&self.name).await;
    }
}

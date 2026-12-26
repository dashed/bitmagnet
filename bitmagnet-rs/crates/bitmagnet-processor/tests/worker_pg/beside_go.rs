//! The real worker, one poll at a time, for a driver that runs Go's queue
//! server beside it (`internal/queue/server/spock_both_drive_integration_test.go`).
//!
//! The driver writes a command per line on stdin. `poll` starts a poll, which
//! stops where the classifier first asks for content, with the job claimed.
//! `finish up` or `finish down` lets it go on, with TMDB reachable or not.
//! Each reply is a line that starts with [`REPLY`], as libtest prints too.

use serde_json::json;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use super::*;

const DRIVE_DATABASE_URL: &str = "BITMAGNET_BESIDE_GO_DATABASE_URL";
const MAX_PRIORITY: &str = "BITMAGNET_BESIDE_GO_MAX_PRIORITY";
const MAX_EXCLUDED: &str = "BITMAGNET_BESIDE_GO_MAX_EXCLUDED";
const SOLE: &str = "BITMAGNET_BESIDE_GO_SOLE";
const REPLY: &str = "@beside-go ";

/// Whether TMDB is up, once the driver has said so for this job.
pub(super) type Tmdb = Option<bool>;

/// A resolver that knows no content, and answers only when the driver says.
pub(super) struct Paused {
    pub(super) asked: mpsc::UnboundedSender<()>,
    pub(super) tmdb: watch::Receiver<Tmdb>,
}

impl Paused {
    async fn answer<T: Default>(&self) -> Result<T, ResolveError> {
        let _ = self.asked.send(());
        let mut tmdb = self.tmdb.clone();
        let up = tmdb.wait_for(Option::is_some).await.map(|up| *up);
        match up {
            Ok(Some(true)) => Ok(T::default()),
            _ => Err(ResolveError::Tmdb("operation timed out".to_owned())),
        }
    }
}

#[async_trait]
impl ContentResolver for Paused {
    async fn content_by_id(
        &self,
        _: ContentType,
        _: &str,
        _: &str,
    ) -> Result<Option<Content>, ResolveError> {
        self.answer().await
    }

    async fn content_by_search(
        &self,
        _: ContentType,
        _: &str,
        _: Option<u16>,
    ) -> Result<Vec<ContentResultItem>, ResolveError> {
        self.answer().await
    }

    async fn tmdb_find_by_external_id(
        &self,
        _: &tmdb::FindByIdRequest,
    ) -> Result<tmdb::FindByIdResponse, ResolveError> {
        self.answer().await
    }

    async fn tmdb_movie_details(
        &self,
        _: &tmdb::MovieDetailsRequest,
    ) -> Result<Option<tmdb::MovieDetailsResponse>, ResolveError> {
        self.answer().await
    }

    async fn tmdb_tv_details(
        &self,
        _: &tmdb::TvDetailsRequest,
    ) -> Result<Option<tmdb::TvDetailsResponse>, ResolveError> {
        self.answer().await
    }

    async fn tmdb_search_movie(
        &self,
        _: &tmdb::SearchMovieRequest,
    ) -> Result<tmdb::SearchMovieResponse, ResolveError> {
        self.answer().await
    }

    async fn tmdb_search_tv(
        &self,
        _: &tmdb::SearchTvRequest,
    ) -> Result<tmdb::SearchTvResponse, ResolveError> {
        self.answer().await
    }
}

/// What the worker says became of its poll, and the job it names.
pub(super) fn outcome(polled: Result<AdmittedConsumeOutcome, impl std::fmt::Display>) -> Value {
    let (outcome, job) = match polled {
        Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Empty)) => ("empty", None),
        Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Processed { job })) => {
            ("processed", Some(job))
        }
        Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::RetryScheduled { job, .. })) => {
            ("retry", Some(job))
        }
        Ok(AdmittedConsumeOutcome::Settled(ConsumeOutcome::Failed { job, .. })) => {
            ("failed", Some(job))
        }
        Ok(AdmittedConsumeOutcome::Abstained { job, .. }) => ("abstained", Some(job)),
        Ok(AdmittedConsumeOutcome::Split { job, .. }) => ("split", Some(job)),
        Ok(AdmittedConsumeOutcome::Enqueued { .. }) => unreachable!("this queue has no batches"),
        Err(error) => return json!({"outcome": "error", "error": error.to_string()}),
    };
    json!({"outcome": outcome, "job": job.map(|job| job.id)})
}

fn setting<T: FromStr>(name: &str) -> T {
    let value = std::env::var(name).unwrap_or_else(|_| panic!("{name} must be set"));
    value
        .parse()
        .unwrap_or_else(|_| panic!("{name}: bad value {value:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-both-workers.sh"]
async fn drive() {
    let Ok(url) = std::env::var(DRIVE_DATABASE_URL) else {
        println!("{DRIVE_DATABASE_URL} is not set, run by spock test");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect(&url)
        .await
        .expect("connect the driver's database");
    let (asked, mut asks) = mpsc::unbounded_channel();
    let (decide, tmdb) = watch::channel::<Tmdb>(None);
    let worker = Arc::new(ProcessTorrentWorker::new(
        QueueStore::new(pool.clone()),
        Materializer::from_core_with_resolver(
            Arc::new(Paused { asked, tmdb }),
            tokio::runtime::Handle::current(),
        )
        .expect("compile embedded classifier"),
        ProcessTorrentWorkerConfig {
            organic_max_priority: Some(setting(MAX_PRIORITY)),
            sole: setting(SOLE),
            max_excluded: setting(MAX_EXCLUDED),
            // Longer than a run, so a refusal ends only with the process.
            abstain_cooloff: Duration::from_secs(3_600),
            ..ProcessTorrentWorkerConfig::default()
        },
    ));
    println!("{REPLY}{}", json!({"outcome": "ready"}));

    let mut polling: Option<JoinHandle<Value>> = None;
    let mut commands = BufReader::new(tokio::io::stdin()).lines();
    while let Some(command) = commands.next_line().await.expect("read a command") {
        let mut poll = match (command.as_str(), polling.take()) {
            ("poll", None) => {
                decide.send_replace(None);
                while asks.try_recv().is_ok() {}
                let worker = Arc::clone(&worker);
                tokio::spawn(async move { outcome(worker.run_once().await) })
            }
            ("finish up", Some(poll)) => {
                decide.send_replace(Some(true));
                poll
            }
            ("finish down", Some(poll)) => {
                decide.send_replace(Some(false));
                poll
            }
            (command, poll) => panic!("{command:?} while polling={}", poll.is_some()),
        };
        let reply = if decide.borrow().is_some() {
            poll.await.expect("the poll")
        } else {
            tokio::select! {
                polled = &mut poll => polled.expect("the poll"),
                _ = asks.recv() => {
                    polling = Some(poll);
                    json!({"outcome": "holds"})
                }
            }
        };
        println!("{REPLY}{reply}");
    }
}

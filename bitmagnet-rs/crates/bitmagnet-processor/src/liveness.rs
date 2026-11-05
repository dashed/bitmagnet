//! The persisting worker's poll-loop liveness, which the binary serves at
//! `/livez`.
//!
//! The loop waits on one thing at a time, and each wait has its own bound in
//! [`ProcessTorrentWorkerConfig`](crate::ProcessTorrentWorkerConfig). Before
//! each wait the loop arms a deadline: that bound, plus
//! [`liveness_slack`](crate::ProcessTorrentWorkerConfig::liveness_slack) for
//! the database statements and scheduling the bound leaves out. The check is
//! live until the deadline and stale after it, until the loop arms again.
//!
//! | phase | armed | bound |
//! |---|---|---|
//! | `starting` | when the worker is built | none |
//! | `claiming` | before each poll | the pool's acquire timeout |
//! | `job` | when the poll claims a job, naming it | the job timeout |
//! | `idle` | after an empty or failed poll, and again after each flush while idle | until the next poll: at most `check_interval + check_jitter` |
//! | `flushing` | before each timed or shutdown flush | the flush timeout |
//!
//! While a job runs the loop is only awaiting it, so the claim itself is the
//! progress: the job timeout ends the job, and the slack covers the settle.
//! Shutdown needs no phase of its own: it never extends a job past its
//! timeout, and the final flush arms `flushing`. So the check goes stale only
//! when a wait outlives its own bound by the slack: a claim or settle
//! statement that never returns, a job past its timeout that never yields, a
//! timer that never fires, or a loop stuck between waits.

use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// What the poll loop is waiting on; the check's text names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerPhase {
    /// Built, and the loop has not polled yet.
    Starting,
    /// Claiming a job, or settling an empty or expired claim.
    Claiming,
    /// Running a claimed job, then settling it.
    Job,
    /// Sleeping until the next poll.
    Idle,
    /// Flushing the blocking manager, on its timer or at shutdown.
    Flushing,
}

impl WorkerPhase {
    /// The phase's name in the check's text.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Claiming => "claiming",
            Self::Job => "job",
            Self::Idle => "idle",
            Self::Flushing => "flushing",
        }
    }
}

/// The poll loop's liveness (see the module docs); shared with the HTTP
/// listener through [`crate::ProcessTorrentWorker::liveness`].
#[derive(Debug)]
pub struct WorkerLiveness {
    slack: Duration,
    armed: Mutex<Armed>,
}

/// The phase the loop is in, and the latest time it may stay there; `None`
/// is beyond any representable instant.
#[derive(Debug, Clone)]
struct Armed {
    phase: WorkerPhase,
    /// The claimed job's id, in `job`.
    job_id: Option<String>,
    deadline: Option<Instant>,
}

impl Armed {
    fn status_at(&self, now: Instant) -> Result<String, String> {
        let phase = match &self.job_id {
            Some(job_id) => format!("{} {job_id}", self.phase.label()),
            None => self.phase.label().to_owned(),
        };
        match self.deadline {
            None => Ok(format!("ok: {phase}\n")),
            Some(deadline) if now <= deadline => Ok(format!(
                "ok: {phase}, progress due within {}s\n",
                deadline.duration_since(now).as_secs()
            )),
            Some(deadline) => Err(format!(
                "stale: {phase}, progress overdue by {}s\n",
                now.duration_since(deadline).as_secs()
            )),
        }
    }
}

impl WorkerLiveness {
    /// Armed as `starting`: the loop must poll within `slack`.
    pub(crate) fn new(slack: Duration) -> Self {
        let now = Instant::now();
        Self {
            slack,
            armed: Mutex::new(Armed {
                phase: WorkerPhase::Starting,
                job_id: None,
                deadline: now.checked_add(slack),
            }),
        }
    }

    /// Enter `phase`, which ends within `bound` from now.
    pub(crate) fn arm(&self, phase: WorkerPhase, bound: Duration) {
        self.arm_until(phase, Instant::now().checked_add(bound));
    }

    /// Enter `phase`, which ends by `end` (`None`: never representable).
    pub(crate) fn arm_until(&self, phase: WorkerPhase, end: Option<Instant>) {
        self.set(phase, None, end);
    }

    /// Enter `job` for the claimed job `job_id`, which ends within `bound`
    /// from now. The check's text names the job.
    pub(crate) fn arm_job(&self, job_id: &str, bound: Duration) {
        self.set(
            WorkerPhase::Job,
            Some(job_id.to_owned()),
            Instant::now().checked_add(bound),
        );
    }

    fn set(&self, phase: WorkerPhase, job_id: Option<String>, end: Option<Instant>) {
        let deadline = end.and_then(|end| end.checked_add(self.slack));
        *self.armed.lock().expect("liveness lock") = Armed {
            phase,
            job_id,
            deadline,
        };
    }

    /// The phase the loop is in.
    #[must_use]
    pub fn phase(&self) -> WorkerPhase {
        self.armed.lock().expect("liveness lock").phase
    }

    /// The check `/livez` serves: `Ok` while the loop is within its current
    /// phase's deadline, `Err` once past it. Each text is one line that starts
    /// `ok:` or `stale:` and names the phase, and in `job` the job's id. A
    /// stale check is logged at error, with that id, once per call.
    ///
    /// # Errors
    ///
    /// The loop is past its deadline.
    pub fn check(&self) -> Result<String, String> {
        let armed = self.armed();
        let status = armed.status_at(Instant::now());
        if let Err(text) = &status {
            tracing::error!(
                status = text.trim_end(),
                job_id = armed.job_id.as_deref().map(tracing::field::display),
                "process_torrent worker loop is stale; failing its liveness check"
            );
        }
        status
    }

    fn armed(&self) -> Armed {
        self.armed.lock().expect("liveness lock").clone()
    }

    #[cfg(test)]
    fn status_at(&self, now: Instant) -> Result<String, String> {
        self.armed().status_at(now)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    const SLACK: Duration = Duration::from_secs(60);

    /// A phase is live through its end plus the slack, and stale after that,
    /// until the loop arms again; re-arming moves the deadline either way.
    #[test]
    fn a_phase_is_live_through_its_end_plus_the_slack() {
        let liveness = WorkerLiveness::new(SLACK);
        let base = Instant::now();
        let job_timeout = Duration::from_secs(600);
        liveness.arm_until(WorkerPhase::Job, Some(base + job_timeout));
        assert_eq!(liveness.phase(), WorkerPhase::Job);
        // A job is live for its whole timeout, then for the settle's slack.
        assert_eq!(
            liveness.status_at(base),
            Ok("ok: job, progress due within 660s\n".to_owned())
        );
        assert!(liveness.status_at(base + job_timeout).is_ok());
        assert_eq!(
            liveness.status_at(base + job_timeout + SLACK - Duration::from_secs(5)),
            Ok("ok: job, progress due within 5s\n".to_owned())
        );
        assert!(liveness.status_at(base + job_timeout + SLACK).is_ok());
        assert_eq!(
            liveness.status_at(base + job_timeout + SLACK + Duration::from_millis(1)),
            Err("stale: job, progress overdue by 0s\n".to_owned())
        );
        assert_eq!(
            liveness.status_at(base + job_timeout + SLACK + Duration::from_secs(10)),
            Err("stale: job, progress overdue by 10s\n".to_owned())
        );

        // An earlier end makes the same instant stale.
        let poll_at = base + Duration::from_secs(157);
        liveness.arm_until(WorkerPhase::Idle, Some(poll_at));
        assert!(liveness.status_at(poll_at + SLACK).is_ok());
        assert_eq!(
            liveness.status_at(poll_at + SLACK + Duration::from_secs(1)),
            Err("stale: idle, progress overdue by 1s\n".to_owned())
        );
        assert!(liveness.status_at(base + job_timeout).is_err());
    }

    /// `new` and `arm` time the bound from the moment they are called.
    #[test]
    fn a_bound_runs_from_when_it_is_armed() {
        let before = Instant::now();
        let liveness = WorkerLiveness::new(SLACK);
        let after = Instant::now();
        assert_eq!(liveness.phase(), WorkerPhase::Starting);
        assert!(liveness.status_at(before + SLACK).is_ok());
        assert_eq!(
            liveness.status_at(after + SLACK + Duration::from_secs(2)),
            Err("stale: starting, progress overdue by 2s\n".to_owned())
        );

        let flush_timeout = Duration::from_secs(15);
        let before = Instant::now();
        liveness.arm(WorkerPhase::Flushing, flush_timeout);
        let after = Instant::now();
        assert_eq!(liveness.phase(), WorkerPhase::Flushing);
        assert!(liveness.status_at(before + flush_timeout + SLACK).is_ok());
        assert!(liveness
            .status_at(after + flush_timeout + SLACK + Duration::from_millis(1))
            .is_err());
    }

    /// A bound past any representable instant never goes stale.
    #[test]
    fn an_unrepresentable_deadline_is_always_live() {
        let liveness = WorkerLiveness::new(SLACK);
        liveness.arm(WorkerPhase::Job, Duration::MAX);
        let far = Instant::now() + Duration::from_secs(100 * 365 * 24 * 3_600);
        assert_eq!(liveness.status_at(far), Ok("ok: job\n".to_owned()));
        liveness.arm_until(WorkerPhase::Idle, None);
        assert_eq!(liveness.status_at(far), Ok("ok: idle\n".to_owned()));
    }

    /// A writer the log capture below appends to.
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("capture lock")
                .extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A claimed job is named in both texts and in the stale check's log;
    /// the next phase drops the name.
    #[test]
    fn the_job_phase_names_its_job() {
        let liveness = WorkerLiveness::new(SLACK);
        let job_timeout = Duration::from_secs(600);
        let before = Instant::now();
        liveness.arm_job("job-41", job_timeout);
        let after = Instant::now();
        assert_eq!(liveness.phase(), WorkerPhase::Job);
        assert_eq!(
            liveness.status_at(before),
            Ok("ok: job job-41, progress due within 660s\n".to_owned())
        );
        assert_eq!(
            liveness.status_at(after + job_timeout + SLACK + Duration::from_secs(9)),
            Err("stale: job job-41, progress overdue by 9s\n".to_owned())
        );

        let buffer = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&buffer);
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || Capture(Arc::clone(&sink)))
            .finish();
        let stale = tracing::subscriber::with_default(subscriber, || {
            // A callsite's interest cached before this subscriber existed, on
            // another test's thread, would hide its lines.
            tracing::callsite::rebuild_interest_cache();
            let stale = WorkerLiveness::new(Duration::ZERO);
            stale.arm_job("job-42", Duration::ZERO);
            std::thread::sleep(Duration::from_millis(2));
            stale.check()
        });
        assert_eq!(
            stale,
            Err("stale: job job-42, progress overdue by 0s\n".to_owned())
        );
        let text = String::from_utf8(buffer.lock().expect("capture lock").clone()).unwrap();
        assert_eq!(
            text.lines().map(str::trim_start).collect::<Vec<_>>(),
            [
                "ERROR bitmagnet_processor::liveness: process_torrent worker loop is stale; \
                 failing its liveness check status=\"stale: job job-42, progress overdue by 0s\" \
                 job_id=job-42"
            ]
        );

        liveness.arm(WorkerPhase::Claiming, Duration::from_secs(5));
        assert!(liveness
            .status_at(before)
            .is_ok_and(|text| text.starts_with("ok: claiming, ")));
    }

    #[test]
    fn phases_are_labelled() {
        assert_eq!(
            [
                WorkerPhase::Starting,
                WorkerPhase::Claiming,
                WorkerPhase::Job,
                WorkerPhase::Idle,
                WorkerPhase::Flushing,
            ]
            .map(WorkerPhase::label),
            ["starting", "claiming", "job", "idle", "flushing"]
        );
    }
}

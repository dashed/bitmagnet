//! Verdicts and outcomes for a persisting Rust `process_torrent` worker.
//!
//! All `queue_jobs` claim statements live in [`crate::claim`].

use crate::pg::{ConsumeOutcome, DequeuedJob};
use crate::{BatchReport, PlannedBatch, QueueJob};

/// A handler's decision for one claimed job.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobVerdict {
    /// The job succeeded; settle it `processed`.
    Complete,
    /// The job failed with this exact error text; settle it through Go's
    /// retry/failed lifecycle.
    Fail(String),
    /// The job can never succeed: settle it failed now, with this exact error
    /// text, whatever retries it has left. Of the handlers, only that of a
    /// worker that is the queue's only consumer gives it
    /// ([`Sole`](crate::ProcessTorrentAdmission::Sole)), for a job no consumer will
    /// process. Go's have no such verdict. Every claim, in Go too, ends a job
    /// past its deadline this way, without its handler.
    FailNow(String),
    /// The job is replaced by these jobs. The claim transaction makes sure that
    /// each of them runs, as
    /// [`ensure_jobs_after_commit`](crate::ensure_jobs_after_commit) does, and then
    /// settles the job `processed`. One that waits already does run, and one that
    /// runs now, or is the job itself, does not, so there is a copy.
    /// All of it commits together or not at all, so a crash leaves the job to be
    /// claimed again and no replacement behind. Any admission may use it. Go has
    /// no such verdict.
    Split(Vec<QueueJob>),
    /// A batch job has planned these jobs, and is done once they are there. The claim
    /// transaction adds them and then settles the job `processed`, so there are
    /// neither jobs of a batch job that runs again nor one that is done without
    /// them. If PostgreSQL refuses them, none is there, and the job has failed as
    /// with [`Self::Fail`]. Go adds them in a transaction of their own.
    Enqueue(PlannedBatch),
    /// The handler cannot reproduce Go for this job and has caused no side
    /// effect. Roll back the claim and leave the row to another worker.
    Abstain(String),
}

/// Result of one admitted claim attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdmittedConsumeOutcome {
    /// The job was settled as a job of any other queue is.
    Settled(ConsumeOutcome),
    /// The handler abstained; the row was left untouched and unlocked.
    Abstained { job: DequeuedJob, reason: String },
    /// The handler split the job into `children` others ([`JobVerdict::Split`]),
    /// and it settled `processed`.
    Split { job: DequeuedJob, children: usize },
    /// The handler planned the jobs in `report` ([`JobVerdict::Enqueue`]). They are
    /// there, `already_active` of them from before, and the job settled `processed`.
    Enqueued {
        job: DequeuedJob,
        report: BatchReport,
        already_active: u64,
    },
}

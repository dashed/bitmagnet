//! How the queue ends a job when it is planned what becomes of its torrents.

use std::fmt::Display;

use bitmagnet_job_plan::{Child, Plan, Verdict};

use crate::{JobVerdict, QueueJob};

/// What the queue does with a job that has this plan. This is the only place that
/// says it.
///
/// `text` is the error, or why the job is left to others. The plan has none, and a
/// job that is done needs none. `job_of` makes the job of a child. If it can't make
/// one of them, no child runs, and the job itself has another try, as the plan
/// holds only as a whole.
#[must_use]
pub fn verdict_of<O, E: Display>(
    plan: &Plan<O>,
    text: String,
    job_of: impl Fn(&Child, &O) -> Result<QueueJob, E>,
) -> JobVerdict {
    let children = match plan.verdict() {
        Verdict::Done(children) => children,
        Verdict::Again => return JobVerdict::Fail(text),
        Verdict::Leave => return JobVerdict::Abstain(text),
        Verdict::Failed => return JobVerdict::FailNow(text),
    };
    let jobs = children.iter().map(|child| job_of(child, plan.options()));
    match jobs.collect::<Result<Vec<_>, _>>() {
        Ok(jobs) if jobs.is_empty() => JobVerdict::Complete,
        Ok(jobs) => JobVerdict::Split(jobs),
        Err(error) => JobVerdict::Fail(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use bitmagnet_job_plan::{Consumer, Job, Refusal, Seen, Stop};

    use super::*;
    use crate::{new_queue_job, QueueJobOptions, PROCESS_TORRENT};

    const A: [u8; 20] = [1; 20];
    const B: [u8; 20] = [2; 20];

    fn job() -> Job<&'static str> {
        Job::new(&[A, B], 7, "the options")
    }

    /// The torrents by their first byte, the priority and the options.
    fn job_of(child: &Child, options: &&str) -> Result<QueueJob, String> {
        let torrents: Vec<u8> = child.torrents().iter().map(|hash| hash[0]).collect();
        if torrents == [9] {
            return Err("this child has no job".to_owned());
        }
        let payload = (torrents, child.priority(), *options);
        new_queue_job(PROCESS_TORRENT, &payload, QueueJobOptions::default())
            .map_err(|error| error.to_string())
    }

    fn of(plan: &Plan<&'static str>) -> JobVerdict {
        verdict_of(plan, "the text".to_owned(), job_of)
    }

    #[test]
    fn a_job_ends_as_its_plan_says() {
        let text = || "the text".to_owned();
        let saved = job().after_write(&[(A, Seen::Saved), (B, Seen::Deleted)]);
        assert_eq!(of(&saved), JobVerdict::Complete);
        let failed = job().after_write(&[(A, Seen::Failed), (B, Seen::Failed)]);
        assert_eq!(of(&failed), JobVerdict::Fail(text()));
        for (stop, verdict) in [
            (Stop::Transient, JobVerdict::Fail(text())),
            (Stop::Unknown, JobVerdict::Fail(text())),
            (Stop::NotNow, JobVerdict::Abstain(text())),
            (Stop::Refused(Refusal::Payload), JobVerdict::FailNow(text())),
        ] {
            assert_eq!(of(&job().stopped(stop, Consumer::Sole)), verdict);
        }
        let shared = job().stopped(Stop::Refused(Refusal::Payload), Consumer::Shared);
        assert_eq!(of(&shared), JobVerdict::Abstain(text()));
    }

    #[test]
    fn each_child_is_a_job() {
        let split = job().stopped(Stop::Refused(Refusal::Unnamed), Consumer::Sole);
        let JobVerdict::Split(jobs) = of(&split) else {
            panic!("two torrents make two jobs");
        };
        let payloads: Vec<&str> = jobs.iter().map(|job| job.payload.as_str()).collect();
        assert_eq!(
            payloads,
            [r#"[[1],7,"the options"]"#, r#"[[2],7,"the options"]"#]
        );
    }

    /// The first child has a job. It must not run without the other one.
    #[test]
    fn a_child_without_a_job_lets_none_run() {
        let job = Job::new(&[A, [9; 20]], 7, "the options");
        let split = job.stopped(Stop::Refused(Refusal::Unnamed), Consumer::Sole);
        assert_eq!(
            of(&split),
            JobVerdict::Fail("this child has no job".to_owned())
        );
    }
}

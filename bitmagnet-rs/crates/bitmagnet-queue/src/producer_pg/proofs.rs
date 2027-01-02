//! Proofs about the Rust enqueue producer decisions in [`super`], run by Kani.
//!
//! Each harness directly exercises the production functions executed by
//! `ensure_jobs_statement`, `ensure_jobs_beside_claim`, `ensure_jobs_due_now`,
//! `prepare_pg_queue_job_values`, and `BatchInsert`, with zero stubs.
//! The SQL locking loop inside `ensure_process_torrent_jobs` (migration 45)
//! stays in PostgreSQL and is checked separately by Lean (`EnsureJob.lean`),
//! Spock (`ensure_job.spock`, `job_due_now.spock`, `job_splits.spock`), and
//! PostgreSQL conformance/mutation tests.

use std::time::Duration;

use super::*;

const fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    if needle.len() > haystack.len() {
        return false;
    }
    let mut i = 0;
    while i + needle.len() <= haystack.len() {
        let mut j = 0;
        let mut matched = true;
        while j < needle.len() {
            if haystack[i + j] != needle[j] {
                matched = false;
                break;
            }
            j += 1;
        }
        if matched {
            return true;
        }
        i += 1;
    }
    false
}

fn any_duration() -> Duration {
    let secs: u64 = kani::any();
    let nanos: u32 = kani::any_where(|&n| n < 1_000_000_000);
    Duration::new(secs, nanos)
}

fn any_status() -> QueueJobStatus {
    match kani::any::<u8>() % 4 {
        0 => QueueJobStatus::Pending,
        1 => QueueJobStatus::Retry,
        2 => QueueJobStatus::Processed,
        _ => QueueJobStatus::Failed,
    }
}

fn job_with_delay(delay: Duration) -> QueueJob {
    QueueJob {
        fingerprint: String::new(),
        queue: String::new(),
        status: QueueJobStatus::Pending,
        payload: String::new(),
        max_retries: 2,
        priority: 0,
        archival_duration: DEFAULT_ARCHIVAL_DURATION,
        delay,
    }
}

/// Each `EnsureMode` dispatches to `public.ensure_process_torrent_jobs` with
/// the exact `due_now` / `claimed_fingerprint` arguments of its contract:
/// normal producers never pass `due_now` or `claimed_fingerprint`, splits beside
/// a claim pass `claimed_fingerprint => $6::text` and never `due_now`, and
/// user immediate runs pass `due_now => true` and never `claimed_fingerprint`.
#[kani::proof]
fn ensure_mode_sql_matches_due_now_and_claimed_fingerprint_contract() {
    const AFTER_SQL: &[u8] = EnsureMode::AfterCommit.sql().as_bytes();
    const BESIDE_SQL: &[u8] = EnsureMode::BesideClaim.sql().as_bytes();
    const DUE_SQL: &[u8] = EnsureMode::DueNow.sql().as_bytes();

    const AFTER_OK: bool = contains_bytes(AFTER_SQL, b"SELECT public.ensure_process_torrent_jobs(")
        && !contains_bytes(AFTER_SQL, b"due_now")
        && !contains_bytes(AFTER_SQL, b"claimed_fingerprint")
        && !contains_bytes(AFTER_SQL, b", true");
    const BESIDE_OK: bool =
        contains_bytes(BESIDE_SQL, b"SELECT public.ensure_process_torrent_jobs(")
            && contains_bytes(BESIDE_SQL, b"claimed_fingerprint => $6::text")
            && !contains_bytes(BESIDE_SQL, b"due_now");
    const DUE_OK: bool = contains_bytes(DUE_SQL, b"SELECT public.ensure_process_torrent_jobs(")
        && contains_bytes(DUE_SQL, b"due_now => true")
        && !contains_bytes(DUE_SQL, b"claimed_fingerprint");

    let mode = match kani::any::<u8>() % 3 {
        0 => EnsureMode::AfterCommit,
        1 => EnsureMode::BesideClaim,
        _ => EnsureMode::DueNow,
    };
    let sql = mode.sql().as_bytes();
    match mode {
        EnsureMode::AfterCommit => {
            assert!(
                sql.as_ptr() == AFTER_SQL.as_ptr() && AFTER_OK,
                "normal producer SQL must not pass due_now or claimed_fingerprint"
            );
            kani::cover!(true, "normal producer SQL");
        }
        EnsureMode::BesideClaim => {
            assert!(
                sql.as_ptr() == BESIDE_SQL.as_ptr() && BESIDE_OK,
                "split beside claim SQL must pass claimed_fingerprint and not due_now"
            );
            kani::cover!(true, "split beside claim SQL");
        }
        EnsureMode::DueNow => {
            assert!(
                sql.as_ptr() == DUE_SQL.as_ptr() && DUE_OK,
                "user due-now SQL must pass due_now => true and not claimed_fingerprint"
            );
            kani::cover!(true, "user due-now SQL");
        }
    }
}

/// `ensure_jobs_due_now` accepts a batch of up to three jobs with arbitrary
/// durations if and only if every job has zero delay.
#[kani::proof]
#[kani::unwind(5)]
fn due_now_refuses_any_nonzero_delay_and_accepts_all_zero_delays() {
    let d0 = any_duration();
    let d1 = any_duration();
    let d2 = any_duration();
    let len = kani::any_where(|&n: &usize| n <= 3);
    let jobs = [job_with_delay(d0), job_with_delay(d1), job_with_delay(d2)];
    let slice = &jobs[..len];

    let all_zero =
        (len == 0 || d0.is_zero()) && (len <= 1 || d1.is_zero()) && (len <= 2 || d2.is_zero());

    match reject_due_now_delays(slice) {
        Ok(()) => {
            assert!(all_zero, "due_now must refuse any nonzero delay");
            kani::cover!(len == 0, "empty batch");
            kani::cover!(len == 3, "three zero-delay jobs");
        }
        Err(ProducerCheckError::DueNowHasDelay) => {
            assert!(!all_zero);
            kani::cover!(
                len >= 1 && d0.as_secs() == 0 && d0.subsec_nanos() > 0,
                "subsecond delay refused"
            );
            kani::cover!(
                len == 3 && d0.is_zero() && d1.is_zero() && !d2.is_zero(),
                "late nonzero delay refused"
            );
        }
        Err(_) => unreachable!(),
    }
}

/// `duration_interval` never truncates sub-microsecond nanoseconds, never
/// emits months or days (required by Go's queue worker), and succeeds if and
/// only if the duration is an exact non-negative `i64` microsecond count.
#[kani::proof]
fn duration_interval_is_exact_microseconds_without_days_months_or_truncation() {
    // Cover every sub-microsecond remainder (`0..1_000`) at boundary microsecond
    // offsets and second scales up to and past `i64::MAX` microseconds.
    let (secs, expected_secs_us, fits_secs) = match kani::any::<u8>() % 6 {
        0 => (0u64, 0u64, true),
        1 => (1, 1_000_000, true),
        2 => (
            DEFAULT_ARCHIVAL_DURATION.as_secs(),
            DEFAULT_ARCHIVAL_DURATION.as_secs() * 1_000_000,
            true,
        ),
        3 => (
            MAX_INTERVAL_SECS - 1,
            (MAX_INTERVAL_SECS - 1) * 1_000_000,
            true,
        ),
        4 => (MAX_INTERVAL_SECS, MAX_INTERVAL_SECS * 1_000_000, true),
        _ => (MAX_INTERVAL_SECS + 1, 0, false),
    };
    let micro_part: u32 = match kani::any::<u8>() % 6 {
        0 => 0,
        1 => 1,
        2 => MAX_INTERVAL_TAIL_MICROS - 1,
        3 => MAX_INTERVAL_TAIL_MICROS,
        4 => MAX_INTERVAL_TAIL_MICROS + 1,
        _ => 999_999,
    };
    let submicro: u32 = kani::any_where(|&r| r < 1_000);
    let duration = Duration::new(secs, micro_part * 1_000 + submicro);
    let fits_i64 =
        fits_secs && (secs < MAX_INTERVAL_SECS || micro_part <= MAX_INTERVAL_TAIL_MICROS);

    match duration_interval("delay", duration) {
        Ok(interval) => {
            assert!(submicro == 0, "sub-microsecond precision must be refused");
            assert!(fits_i64, "microseconds exceeding i64::MAX must be refused");
            assert!(interval.months == 0, "interval must not emit months");
            assert!(interval.days == 0, "interval must not emit days");
            assert!(interval.microseconds >= 0);
            assert!(interval.microseconds as u64 == expected_secs_us + u64::from(micro_part));
            kani::cover!(secs == 0 && micro_part == 0, "zero interval");
            kani::cover!(
                duration == DEFAULT_ARCHIVAL_DURATION,
                "seven-day archival interval"
            );
            kani::cover!(
                secs == MAX_INTERVAL_SECS && micro_part == MAX_INTERVAL_TAIL_MICROS,
                "exact i64::MAX microsecond boundary"
            );
        }
        Err(ProducerCheckError::DurationPrecision {
            submicro_nanoseconds,
            ..
        }) => {
            assert!(submicro != 0);
            assert!(submicro_nanoseconds == submicro);
            kani::cover!(true, "sub-microsecond precision refused");
        }
        Err(ProducerCheckError::DurationOverflow { .. }) => {
            assert!(submicro == 0);
            assert!(!fits_i64);
            kani::cover!(
                secs == MAX_INTERVAL_SECS && micro_part == MAX_INTERVAL_TAIL_MICROS + 1,
                "one microsecond over i64::MAX refused"
            );
        }
        Err(_) => unreachable!(),
    }
}

/// Producer scalar validation enforces pending status, exact seven-day archival
/// duration, and signed `i32` retry bounds, while `slot_offset_micros`
/// strictly orders distinct slots with equal delay and fails closed on overflow.
#[kani::proof]
fn job_metadata_and_slot_run_after_preserve_order_and_invariants() {
    let status = any_status();
    let archival = any_duration();
    match validate_pending_and_archival(status, archival) {
        Ok(()) => {
            assert!(
                status == QueueJobStatus::Pending,
                "only pending status is accepted"
            );
            assert!(
                archival == DEFAULT_ARCHIVAL_DURATION,
                "only seven-day archival duration is accepted"
            );
            kani::cover!(true, "valid pending and archival");
        }
        Err(ProducerCheckError::StatusNotPending) => {
            assert!(status != QueueJobStatus::Pending);
            kani::cover!(true, "non-pending refused first");
        }
        Err(ProducerCheckError::ArchivalNotSevenDays) => {
            assert!(status == QueueJobStatus::Pending);
            assert!(archival != DEFAULT_ARCHIVAL_DURATION);
            kani::cover!(true, "non-default archival refused");
        }
        Err(_) => unreachable!(),
    }

    let max_retries: u32 = kani::any();
    match project_max_retries(max_retries) {
        Ok(projected) => {
            assert!(max_retries <= i32::MAX as u32);
            assert!(projected >= 0);
            assert!(projected as u32 == max_retries);
        }
        Err(ProducerCheckError::Integer { value, .. }) => {
            assert!(max_retries > i32::MAX as u32);
            assert!(value == u64::from(max_retries));
        }
        Err(_) => unreachable!(),
    }

    let delay_micros: i64 = kani::any();
    let place1: usize = kani::any();
    match slot_offset_micros(place1, delay_micros) {
        Ok(offset1) => {
            assert!(delay_micros >= 0);
            assert!(i64::try_from(place1).is_ok());
            let p1 = place1 as i64;
            assert!(offset1 == delay_micros + p1);
            assert!(offset1 >= delay_micros);
            let gap: usize = kani::any_where(|&g| g >= 1 && g <= 1_000_000);
            if let Some(place2) = place1.checked_add(gap) {
                match slot_offset_micros(place2, delay_micros) {
                    Ok(offset2) => {
                        assert!(
                            offset1 < offset2,
                            "later slot must strictly follow earlier slot"
                        );
                        assert!(offset2 - offset1 == gap as i64);
                        kani::cover!(delay_micros == 0, "zero-delay slot ordering");
                        kani::cover!(delay_micros > 0, "delayed slot ordering");
                    }
                    Err(ProducerCheckError::SlotOverflow { .. }) => {
                        assert!(offset1.checked_add(gap as i64).is_none());
                    }
                    Err(_) => unreachable!(),
                }
            }
        }
        Err(ProducerCheckError::SlotOverflow { .. }) => {
            let valid = delay_micros >= 0
                && i64::try_from(place1)
                    .ok()
                    .and_then(|p| delay_micros.checked_add(p))
                    .is_some();
            assert!(!valid);
            kani::cover!(delay_micros >= 0, "slot offset overflow refused");
        }
        Err(_) => unreachable!(),
    }
}

/// `BatchInsert` accepts only `process_torrent` children (priority 4 or 10) and
/// a single final `process_torrent_batch` continuation (priority 0), all with
/// `max_retries == 2`, and bounds PostgreSQL's reported inserted row count by
/// the exact planned count without overflow.
#[kani::proof]
fn batch_insert_classification_and_added_count_are_exact() {
    let queue = match kani::any::<u8>() % 3 {
        0 => BatchQueue::ProcessTorrent,
        1 => BatchQueue::ProcessTorrentBatch,
        _ => BatchQueue::Other,
    };
    let priority: i32 = kani::any();
    let max_retries: u32 = kani::any();
    let is_last: bool = kani::any();

    match classify_batch_job(queue, priority, max_retries, is_last) {
        Ok(BatchJobRole::Child) => {
            assert!(queue == BatchQueue::ProcessTorrent);
            assert!(max_retries == 2);
            assert!(priority == 4 || priority == 10);
            kani::cover!(priority == 4, "batch child without APIs");
            kani::cover!(priority == 10, "batch child with APIs");
        }
        Ok(BatchJobRole::Continuation) => {
            assert!(queue == BatchQueue::ProcessTorrentBatch);
            assert!(max_retries == 2);
            assert!(is_last);
            assert!(priority == 0);
            kani::cover!(true, "final batch continuation");
        }
        Err(
            ProducerCheckError::BatchMaxRetries
            | ProducerCheckError::BatchChildPriority
            | ProducerCheckError::BatchContinuation
            | ProducerCheckError::BatchUnsupportedQueue,
        ) => {
            let valid_child = queue == BatchQueue::ProcessTorrent
                && max_retries == 2
                && (priority == 4 || priority == 10);
            let valid_cont = queue == BatchQueue::ProcessTorrentBatch
                && max_retries == 2
                && is_last
                && priority == 0;
            assert!(!valid_child && !valid_cont);
            kani::cover!(
                queue == BatchQueue::ProcessTorrentBatch
                    && !is_last
                    && priority == 0
                    && max_retries == 2,
                "non-final continuation refused"
            );
        }
        Err(_) => unreachable!(),
    }

    let added: i64 = kani::any();
    let children: usize = kani::any();
    let continues: bool = kani::any();
    let planned = children.checked_add(usize::from(continues));
    match checked_batch_added(added, children, continues) {
        Ok(count) => {
            assert!(added >= 0);
            assert!(count == added as u64);
            assert!(planned.is_some());
            assert!(
                usize::try_from(count).is_ok_and(|n| n <= planned.unwrap()),
                "reported added count must not exceed planned count"
            );
            kani::cover!(
                count > 0 && continues,
                "valid batch count with continuation"
            );
        }
        Err(ProducerCheckError::BatchAddedCount) => {
            let valid = added >= 0
                && planned.is_some_and(|p| usize::try_from(added as u64).is_ok_and(|n| n <= p));
            assert!(!valid);
        }
        Err(_) => unreachable!(),
    }
}

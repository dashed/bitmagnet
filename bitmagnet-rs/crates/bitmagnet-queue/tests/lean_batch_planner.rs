//! `BatchPlanner` does what its Lean definition does, call by call.
//!
//! The theorems in `bitmagnet-lean/Bitmagnet/Queue/BatchPlanner.lean` are about
//! that definition. Here the same definition runs as a program beside the real
//! planner, on generated messages and calls, valid ones and refused ones. After
//! each call, all that can be seen of the two must be equal.
//!
//! ```sh
//! (cd bitmagnet-lean && lake build)
//! BITMAGNET_LEAN_BATCH_PLANNER=$PWD/bitmagnet-lean/.lake/build/bin/batch-planner \
//!   cargo test -p bitmagnet-queue --test lean_batch_planner -- --ignored
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Write};
use std::ops::ControlFlow;
use std::process::{Child, ChildStdin, ChildStdout, Command, Stdio};
use std::sync::{Mutex, PoisonError};

use bitmagnet_queue::{
    BatchPlan, BatchPlanError, BatchPlanner, BatchSelection, ProcessTorrentBatchParams,
    ProcessTorrentParams, ProtocolId, QueueJob, PROCESS_TORRENT, PROCESS_TORRENT_BATCH,
};
use ephyra::prelude::*;
use ephyra::{Source, TestResult};
use serde_json::{json, Value};

// The Lean program.

struct Lean {
    _process: Child,
    input: ChildStdin,
    output: BufReader<ChildStdout>,
}

impl Lean {
    fn start() -> Self {
        let program = std::env::var("BITMAGNET_LEAN_BATCH_PLANNER")
            .expect("BITMAGNET_LEAN_BATCH_PLANNER names the program that `lake build` made");
        let mut process = Command::new(&program)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap_or_else(|error| panic!("start {program}: {error}"));
        Self {
            input: process.stdin.take().expect("piped"),
            output: BufReader::new(process.stdout.take().expect("piped")),
            _process: process,
        }
    }

    fn ask(&mut self, operation: &Value) -> Value {
        writeln!(self.input, "{operation}").expect("the Lean program reads");
        let mut answer = String::new();
        self.output
            .read_line(&mut answer)
            .expect("the Lean program answers");
        serde_json::from_str(&answer)
            .unwrap_or_else(|error| panic!("{operation}: the answer is {answer:?}: {error}"))
    }
}

/// One program for a whole campaign. A new planner forgets the one before it.
struct Definition(Mutex<Lean>);

impl Definition {
    fn start() -> Self {
        Self(Mutex::new(Lean::start()))
    }

    fn ask(&self, operation: &Value) -> Value {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .ask(operation)
    }
}

// What can be seen of the real planner, in the words of the Lean program.

fn flags(flags: Option<BTreeMap<String, Value>>) -> Value {
    json!(flags.filter(|flags| !flags.is_empty()))
}

fn job(job: &QueueJob) -> Value {
    let payload = match job.queue.as_str() {
        PROCESS_TORRENT => {
            let job: ProcessTorrentParams =
                serde_json::from_str(&job.payload).expect("a process_torrent payload");
            json!({
                "classifyMode": job.classify_mode,
                "classifierWorkflow": job.classifier_workflow,
                "classifierFlags": flags(job.classifier_flags),
                "infoHashes": job.info_hashes,
            })
        }
        PROCESS_TORRENT_BATCH => {
            let job: ProcessTorrentBatchParams =
                serde_json::from_str(&job.payload).expect("a process_torrent_batch payload");
            json!({
                "infoHashGreaterThan": job.info_hash_greater_than,
                "updatedBefore": job.updated_before,
                "classifyMode": job.classify_mode,
                "classifierWorkflow": job.classifier_workflow,
                "classifierFlags": flags(job.classifier_flags),
                "chunkSize": job.chunk_size,
                "batchSize": job.batch_size,
                "contentTypes": job.content_types,
                "orphans": job.orphans,
            })
        }
        other => panic!("a job for the queue {other}"),
    };
    json!({
        "queue": job.queue,
        "payload": payload,
        "status": job.status.as_str(),
        "maxRetries": job.max_retries,
        "priority": job.priority,
        "archivalSeconds": job.archival_duration.as_secs_f64() as u64,
        "delaySeconds": job.delay.as_secs_f64() as u64,
    })
}

fn plan(plan: &BatchPlan) -> Value {
    json!({
        "jobs": plan.jobs.iter().map(job).collect::<Vec<_>>(),
        "maxInfoHash": plan.max_info_hash,
        "chunkSize": plan.chunk_size,
        "done": plan.done,
    })
}

fn error(error: &BatchPlanError) -> Value {
    match error {
        BatchPlanError::Finalized => json!("finalized"),
        BatchPlanError::InvalidPage => json!("invalidPage"),
        BatchPlanError::Job(error) => panic!("no job could be made: {error}"),
    }
}

// Calls of the planner.

#[derive(Debug, Clone, PartialEq)]
enum Call {
    AddPage(Vec<ProtocolId>),
    Finalize,
}

impl Call {
    fn operation(&self) -> Value {
        match self {
            Self::AddPage(page) => json!({ "addPage": page }),
            Self::Finalize => json!({ "finalize": null }),
        }
    }

    fn on(&self, planner: &mut BatchPlanner) -> Result<Option<BatchPlan>, BatchPlanError> {
        match self {
            Self::AddPage(page) => planner.add_page(page).map(|()| None),
            Self::Finalize => planner.finalize().map(Some),
        }
    }
}

/// The result of the last call, and what can be seen of the planner after it.
/// Its jobs and its count show only in a plan, and making one ends the planner.
/// So a second planner gets the same calls, and makes a plan after them.
fn seen_after(message: &ProcessTorrentBatchParams, calls: &[Call]) -> Value {
    let mut planner = BatchPlanner::new(message.clone());
    let mut result = Ok(None);
    for call in calls {
        result = call.on(&mut planner);
    }
    let mut other = BatchPlanner::new(message.clone());
    for call in calls {
        let _ = call.on(&mut other);
    }
    json!({
        "error": result.as_ref().err().map(error),
        "made": result.as_ref().ok().and_then(Option::as_ref).map(plan),
        "shouldQuery": planner.should_query(),
        "maxInfoHash": planner.max_info_hash(),
        "selection": planner.selection(),
        "wouldMake": other.finalize().map_or_else(|why| error(&why), |made| plan(&made)),
    })
}

// Generators.

/// A hash above `previous`, by a little or by a lot. Any byte can be the one
/// that decides, so an order that reads the bytes in another way shows.
fn above(g: &mut Source, previous: ProtocolId) -> Option<ProtocolId> {
    let mut bytes = *previous.as_bytes();
    let room: Vec<usize> = (0..20).filter(|at| bytes[*at] < u8::MAX).collect();
    let last = *room.last()?;
    let at = if g.bool() { last } else { *g.pick(&room) };
    bytes[at] = g.int(bytes[at] + 1..=bytes[at].saturating_add(3));
    for byte in &mut bytes[at + 1..] {
        *byte = *g.pick(&[0, 0, 1, 0x7f, 0x80, 0xff]);
    }
    Some(ProtocolId::from_bytes(bytes))
}

fn ascending(g: &mut Source, mut previous: ProtocolId, length: usize) -> Vec<ProtocolId> {
    let mut page = Vec::new();
    while page.len() < length {
        let Some(next) = above(g, previous) else {
            break;
        };
        page.push(next);
        previous = next;
    }
    page
}

fn message(g: &mut Source) -> ProcessTorrentBatchParams {
    let start = match g.int(0..=5) {
        0..=2 => ProtocolId::zero(),
        3 => ProtocolId::from_bytes([0xff; 20]),
        _ => ascending(g, ProtocolId::zero(), 1)[0],
    };
    let mut named = BTreeMap::new();
    if g.bool_with(0.7) {
        let values = [json!(true), json!("false"), json!(0), json!(null)];
        let value = if g.bool() {
            json!(false)
        } else {
            g.pick(&values).clone()
        };
        named.insert("apis_enabled".to_string(), value);
    }
    if g.bool() {
        named.insert("local_search_enabled".to_string(), json!(g.bool()));
    }
    if g.bool_with(0.2) {
        named.insert("Apis_enabled".to_string(), json!(false));
        named.insert("tags".to_string(), json!({ "a": ["é\n", -1, null] }));
    }
    ProcessTorrentBatchParams {
        info_hash_greater_than: start,
        updated_before: serde_json::from_value(json!(g.pick(&[
            "0001-01-01T00:00:00Z",
            "2026-08-12T04:05:06.123456789Z",
            "2026-08-12T04:05:06+02:00",
        ])))
        .expect("a time"),
        classify_mode: *g.pick(&[0, 1, 1, -1, i32::MAX, i32::MIN]),
        classifier_workflow: (*g.pick(&["", "default", "ein \"Test\""])).to_string(),
        classifier_flags: g.bool_with(0.8).then_some(named),
        chunk_size: *g.pick(&[0, 1, 2, 3, 4, 5, 7, 10, u64::MAX - 1, u64::MAX]),
        batch_size: *g.pick(&[0, 1, 1, 2, 2, 3, 3, 4, i64::MAX as u64, 1 << 63, u64::MAX]),
        content_types: g
            .pick(&[
                vec![],
                vec![None],
                vec![Some("movie".to_string()), None, Some("xxx".to_string())],
            ])
            .clone(),
        orphans: g.bool(),
    }
}

#[derive(Debug, Clone)]
struct Calls {
    message: ProcessTorrentBatchParams,
    calls: Vec<Call>,
}

/// Mostly the calls that the batch handler makes, and in between all others.
fn calls(g: &mut Source) -> Calls {
    let message = message(g);
    let size = usize::try_from(message.batch_size)
        .ok()
        .filter(|size| (1..=4).contains(size))
        .unwrap_or(3);
    let mut cursor = message.info_hash_greater_than;
    let mut calls = Vec::new();
    for _ in 0..g.int(1..=8) {
        let mut page = match g.int(0..=19) {
            0..=8 => ascending(g, cursor, size),
            9..=10 => {
                let length = g.int(1..=size);
                ascending(g, cursor, length)
            }
            11 => Vec::new(),
            // These four are refused, the first only if there is a page size.
            12..=13 => ascending(g, cursor, size + 1),
            14 => [vec![cursor], ascending(g, cursor, size - 1)].concat(),
            15 => {
                let mut page = ascending(g, cursor, size);
                page.reverse();
                page
            }
            16 => {
                let mut page = ascending(g, cursor, size);
                let at = g.index(page.len().max(1));
                if let Some(hash) = page.get(at).copied() {
                    page.insert(at, hash);
                    page.truncate(size);
                }
                page
            }
            17 => ascending(g, ProtocolId::zero(), size),
            _ => {
                calls.push(Call::Finalize);
                continue;
            }
        };
        page.truncate(size + 1);
        // The next page is meant to go on after this one, if it is taken.
        if let Some(last) = page.last().filter(|_| page.len() <= size) {
            cursor = cursor.max(*last);
        }
        calls.push(Call::AddPage(page));
    }
    if g.bool() {
        calls.push(Call::Finalize);
    }
    Calls { message, calls }
}

/// Fewer calls, fewer hashes in a page, and a plainer message.
fn shrink_calls(from: &Calls, visit: &mut dyn FnMut(Calls) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..from.calls.len() {
        let mut fewer = from.clone();
        fewer.calls.remove(at);
        visit(fewer)?;
        if let Call::AddPage(page) = &from.calls[at] {
            for hash in 0..page.len() {
                let mut shorter = page.clone();
                shorter.remove(hash);
                let mut fewer = from.clone();
                fewer.calls[at] = Call::AddPage(shorter);
                visit(fewer)?;
            }
        }
    }
    shrink_message(&from.message, &mut |message| {
        visit(Calls {
            message,
            calls: from.calls.clone(),
        })
    })
}

fn shrink_message(
    from: &ProcessTorrentBatchParams,
    visit: &mut dyn FnMut(ProcessTorrentBatchParams) -> ControlFlow<()>,
) -> ControlFlow<()> {
    let plain = ProcessTorrentBatchParams::default();
    let fields: [fn(&mut ProcessTorrentBatchParams, &ProcessTorrentBatchParams); 6] = [
        |message, plain| message.updated_before = plain.updated_before.clone(),
        |message, plain| message.classify_mode = plain.classify_mode,
        |message, plain| message.classifier_workflow = plain.classifier_workflow.clone(),
        |message, plain| message.classifier_flags = plain.classifier_flags.clone(),
        |message, plain| message.content_types = plain.content_types.clone(),
        |message, plain| message.orphans = plain.orphans,
    ];
    let before = json!(from);
    for plainer in fields {
        let mut message = from.clone();
        plainer(&mut message, &plain);
        if json!(message) != before {
            visit(message)?;
        }
    }
    ControlFlow::Continue(())
}

/// Fixed inputs, so a run repeats exactly.
fn config(name: &str, tests: u64) -> Config {
    Config::default()
        .name(name)
        .seed(20_261_224)
        .tests(tests)
        .no_regressions()
}

/// Agreement on inputs that never reach a kind of step shows nothing about it:
/// each `kind` must have come up in at least one test in a hundred.
fn assert_agreed(report: &ephyra::Report, kinds: &[&str]) {
    println!("{report}");
    report.assert_passed();
    for kind in kinds {
        let seen = report.labels.get(*kind).copied().unwrap_or_default();
        assert!(
            seen * 100 >= report.tests,
            "{kind}: {seen} of {} tests",
            report.tests
        );
    }
}

const KINDS_OF_CALLS: [&str; 20] = [
    "a full page is taken",
    "a short page is taken",
    "an empty page is taken",
    "a page of any size is taken, as there is no page size",
    "a page is taken after the last one",
    "a page that is too large is refused",
    "a page that starts at the cursor is refused",
    "a page that starts below the cursor is refused",
    "a page that names a hash twice is refused",
    "a page that descends is refused",
    "the hash of zeros is refused at the start",
    "a page is refused after another was taken",
    "a page is taken after another was refused",
    "a page is refused after the plan",
    "a second plan is refused",
    "a plan goes on",
    "a plan goes on with a default size",
    "a plan is the last",
    "a plan has jobs of priority 4",
    "a chunk is over its size",
];

/// What kind of step a call was, judged by its input and by what Lean answered.
fn kinds_of(calls: &Calls, at: usize, before: &Value, after: &Value) -> Vec<&'static str> {
    let message = &calls.message;
    let taken = after["error"].is_null();
    let took_one = |calls: &[Call]| {
        let empty = json!([]);
        !calls.is_empty()
            && before["wouldMake"]["jobs"] != empty
            && before["wouldMake"]["done"] == json!(false)
    };
    let mut kinds = Vec::new();
    match &calls.calls[at] {
        Call::AddPage(page) => {
            let size = page.len() as u64;
            let cursor: ProtocolId =
                serde_json::from_value(before["maxInfoHash"].clone()).expect("a hash");
            if taken {
                kinds.push(match size {
                    0 => "an empty page is taken",
                    _ if message.batch_size == 0 => {
                        "a page of any size is taken, as there is no page size"
                    }
                    _ if size == message.batch_size => "a full page is taken",
                    _ => "a short page is taken",
                });
                if before["wouldMake"]["done"] == json!(true) {
                    kinds.push("a page is taken after the last one");
                }
                if !before["error"].is_null() {
                    kinds.push("a page is taken after another was refused");
                }
            } else if after["error"] == json!("finalized") {
                kinds.push("a page is refused after the plan");
            } else {
                if message.batch_size > 0 && size > message.batch_size {
                    kinds.push("a page that is too large is refused");
                } else if page[0] == cursor {
                    kinds.push("a page that starts at the cursor is refused");
                    if cursor == ProtocolId::zero() {
                        kinds.push("the hash of zeros is refused at the start");
                    }
                } else if page[0] < cursor {
                    kinds.push("a page that starts below the cursor is refused");
                } else if page.windows(2).any(|pair| pair[0] == pair[1]) {
                    kinds.push("a page that names a hash twice is refused");
                } else {
                    kinds.push("a page that descends is refused");
                }
                if took_one(&calls.calls[..at]) && cursor != message.info_hash_greater_than {
                    kinds.push("a page is refused after another was taken");
                }
            }
        }
        Call::Finalize if !taken => kinds.push("a second plan is refused"),
        Call::Finalize => {
            let made = &after["made"];
            if made["done"] == json!(true) {
                kinds.push("a plan is the last");
            } else {
                kinds.push("a plan goes on");
                if message.batch_size == 0 || message.chunk_size == 0 {
                    kinds.push("a plan goes on with a default size");
                }
            }
            let jobs = made["jobs"].as_array().expect("jobs");
            if jobs.iter().any(|job| job["priority"] == json!(4)) {
                kinds.push("a plan has jobs of priority 4");
            }
            if made["chunkSize"].as_u64() > Some(message.chunk_size) {
                kinds.push("a chunk is over its size");
            }
        }
    }
    kinds
}

#[test]
#[ignore = "needs BITMAGNET_LEAN_BATCH_PLANNER"]
fn each_call_does_what_the_lean_definition_does() {
    let lean = Definition::start();
    let report = check(
        &config("batch_planner", 10_000),
        calls.with_shrink(shrink_calls),
        |input: Calls| {
            let mut before = lean.ask(&json!({ "new": input.message }));
            let mut rust = seen_after(&input.message, &[]);
            // Ephyra counts each time that a label is given, and this counts tests.
            let mut kinds = BTreeSet::new();
            for (at, call) in input.calls.iter().enumerate() {
                if before != rust {
                    break;
                }
                let after = lean.ask(&call.operation());
                kinds.extend(kinds_of(&input, at, &before, &after));
                rust = seen_after(&input.message, &input.calls[..=at]);
                before = after;
            }
            kinds.into_iter().for_each(label);
            TestResult::check(
                before == rust,
                format!("{input:?}\n  lean: {before:#}\n  rust: {rust:#}"),
            )
        },
    );
    assert_agreed(&report, &KINDS_OF_CALLS);
}

// Whole batches.

#[derive(Debug, Clone)]
struct Batch {
    message: ProcessTorrentBatchParams,
    /// The torrents that match at each question. The last one stays.
    tables: Vec<Vec<ProtocolId>>,
}

fn batch(g: &mut Source) -> Batch {
    let mut message = message(g);
    message.batch_size = *g.pick(&[1, 2, 3, 4, u64::MAX]);
    message.chunk_size = *g.pick(&[1, 2, 3, 4, 5, 7, u64::MAX]);
    let length = g.int(0..=14);
    let mut all = ascending(g, ProtocolId::zero(), length);
    if g.bool_with(0.2) {
        all.insert(0, ProtocolId::zero());
    }
    if g.bool() {
        // Start in the middle, at a torrent or beside one.
        if let Some(at) = all.get(g.index(all.len().max(1))) {
            message.info_hash_greater_than = *at;
        }
    }
    let changes = *g.pick(&[1, 1, 2, 4]);
    let tables = (0..changes)
        .map(|_| {
            let all = all.iter().copied();
            all.filter(|_| changes == 1 || g.bool_with(0.8)).collect()
        })
        .collect();
    Batch { message, tables }
}

fn shrink_batch(from: &Batch, visit: &mut dyn FnMut(Batch) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..from.tables.len() {
        if from.tables.len() > 1 {
            let mut fewer = from.clone();
            fewer.tables.remove(at);
            visit(fewer)?;
        }
        for hash in 0..from.tables[at].len() {
            let mut fewer = from.clone();
            fewer.tables[at].remove(hash);
            visit(fewer)?;
        }
    }
    shrink_message(&from.message, &mut |message| {
        visit(Batch {
            message,
            tables: from.tables.clone(),
        })
    })
}

/// `info_hash > after ORDER BY info_hash LIMIT`, on an ascending table.
fn page(table: &[ProtocolId], selection: &BatchSelection) -> Vec<ProtocolId> {
    let above = table
        .iter()
        .filter(|hash| **hash > selection.after_exclusive);
    above
        .take(usize::try_from(selection.limit).expect("64 bits"))
        .copied()
        .collect()
}

/// Chunk by chunk as `handle_process_torrent_batch_payload` does it, with the
/// payload that the chunk before it left. The loop is a copy of the one there,
/// which asks PostgreSQL.
fn run(batch: &Batch, chunks: usize) -> Value {
    let mut plans = Vec::new();
    let mut asked = 0;
    let mut message = batch.message.clone();
    while plans.len() < chunks {
        let mut planner = BatchPlanner::new(message);
        while planner.should_query() {
            // An answer has a torrent, or it is the last of its chunk.
            if asked > 2 * chunks {
                return json!({ "error": "it asks without an end" });
            }
            let table = batch.tables.get(asked).or(batch.tables.last());
            asked += 1;
            let answer = page(table.expect("a table"), &planner.selection());
            if let Err(why) = planner.add_page(&answer) {
                return json!({ "error": error(&why) });
            }
        }
        let made = planner.finalize().expect("the first plan");
        plans.push(plan(&made));
        let next = made
            .jobs
            .iter()
            .find(|job| job.queue == PROCESS_TORRENT_BATCH);
        match next {
            Some(next) => message = serde_json::from_str(&next.payload).expect("a batch payload"),
            None => return json!({ "plans": plans }),
        }
    }
    json!({ "error": "unfinished" })
}

const KINDS_OF_BATCHES: [&str; 9] = [
    "one chunk",
    "three chunks or more",
    "a chunk over its size",
    "a last chunk without a torrent",
    "nothing matches",
    "it starts at a torrent",
    "it leaves out the hash of zeros",
    "a torrent comes or goes, and one stays",
    "ten torrents or more",
];

#[test]
#[ignore = "needs BITMAGNET_LEAN_BATCH_PLANNER"]
fn a_batch_ends_as_the_lean_definition_does() {
    let lean = Definition::start();
    let report = check(
        &config("batch_runs", 10_000),
        batch.with_shrink(shrink_batch),
        |batch: Batch| {
            // `batch_ends` in Lean: at most one more than the torrents fill.
            let chunks = batch.tables.iter().map(Vec::len).sum::<usize>() + 1;
            let expected = lean.ask(&json!({ "run": {
                "message": batch.message,
                "tables": batch.tables,
                "chunks": chunks,
            }}));
            let rust = run(&batch, chunks);

            let start = batch.message.info_hash_greater_than;
            let every = |hash: &ProtocolId| batch.tables.iter().all(|table| table.contains(hash));
            let any = |wanted: &dyn Fn(&ProtocolId) -> bool| {
                batch
                    .tables
                    .iter()
                    .flatten()
                    .any(|hash| *hash > start && wanted(hash))
            };
            if let Some(plans) = expected["plans"].as_array() {
                let size = |plan: &Value| plan["chunkSize"].as_u64().unwrap_or_default();
                let torrents: u64 = plans.iter().map(size).sum();
                classify(plans.len() == 1, "one chunk");
                classify(plans.len() >= 3, "three chunks or more");
                classify(
                    plans
                        .iter()
                        .any(|plan| size(plan) > batch.message.chunk_size),
                    "a chunk over its size",
                );
                classify(
                    plans.len() > 1 && plans.last().map(size) == Some(0),
                    "a last chunk without a torrent",
                );
                classify(torrents == 0, "nothing matches");
                classify(torrents >= 10, "ten torrents or more");
            }
            classify(batch.tables[0].contains(&start), "it starts at a torrent");
            classify(
                start == ProtocolId::zero() && batch.tables[0].contains(&start),
                "it leaves out the hash of zeros",
            );
            classify(
                any(&every) && any(&|hash| !every(hash)),
                "a torrent comes or goes, and one stays",
            );
            TestResult::check(
                expected == rust && expected["plans"].is_array(),
                format!("{batch:?}\n  lean: {expected:#}\n  rust: {rust:#}"),
            )
        },
    );
    assert_agreed(&report, &KINDS_OF_BATCHES);
}

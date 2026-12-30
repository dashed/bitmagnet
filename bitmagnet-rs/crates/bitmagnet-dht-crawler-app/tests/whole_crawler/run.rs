//! Lets both programs crawl the same worlds, and compares what they have saved.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bitmagnet_crawler_network::{At, Fate, Info, Speaks, World};

use super::commit_proxy::{CommitProxy, Fate as Ending};
use super::crawlers::{Crawler, Program};
use super::database::{Database, Everything, Saved};
use super::enclosed::Enclosed;
use super::network::{Asks, Event, Network, Seen};
use super::{in_the_namespace, questions, runtime};

/// The longest wait of a crawler for a full batch is 60 seconds. After that, nothing more comes.
pub(super) const QUIET: Duration = Duration::from_secs(70);
pub(super) const BETWEEN_LOOKS: Duration = Duration::from_secs(3);
/// How long a crawler may take to find everything. Usually it needs five minutes, since it waits for three
/// batches, one after the other.
pub(super) const PATIENCE: Duration = Duration::from_secs(900);
/// So long it may take to save what it was given last: 60 seconds for the batch, and then the commit, which
/// is slow or breaks in some cases. A crawler that is still within this time has lost nothing yet.
const SAVES_WITHIN: Duration = Duration::from_secs(120);
/// Also for a crawler that always finds something new.
const LIMIT: Duration = Duration::from_secs(1_200);
/// A node is asked again after a minute, and a hash waits 20 seconds for its batch. Whoever takes longer than
/// this until it asks for a torrent is late.
const LATE: Duration = Duration::from_secs(150);

/// What the database does to the crawler.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Trouble {
    None,
    /// Each commit takes seconds.
    Slow,
    /// The connection breaks before the first save is committed.
    RollsBack,
    /// It breaks after that, and the crawler can't tell whether it was.
    LosesReply,
}

#[derive(Clone)]
pub(crate) struct Case {
    pub(crate) world: World,
    pub(crate) trouble: Trouble,
    /// How much the crawlers do at once. See [`SCALING_FACTOR`].
    pub(crate) scaling_factor: u8,
}

/// What both take without a setting.
pub(crate) const SCALING_FACTOR: u8 = 10;

/// A line for each node and torrent. The IDs and the files follow from the seed.
impl fmt::Debug for Case {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "a world with {:?} trouble in the database", self.trouble)?;
        for (number, node) in self.world.nodes.iter().enumerate() {
            write!(f, "  node {number} answers {:?}", node.speaks)?;
            let habits = [
                (node.is_forgetful, "forgets the peers"),
                (node.is_plain, "has no counts"),
                (node.asks_too, "asks too"),
            ];
            for (_, habit) in habits.iter().filter(|(is_so, _)| *is_so) {
                write!(f, ", {habit}")?;
            }
            if let Some(at) = node.leaves_at {
                write!(f, ", leaves after {at:?}")?;
            }
            let names = (node.names.iter())
                .map(|hash| format!("{}{}", hash.torrent, if hash.is_second { "b" } else { "" }));
            writeln!(f, ", names {:?}", names.collect::<Vec<_>>())?;
        }
        for (number, torrent) in self.world.torrents.iter().enumerate() {
            writeln!(
                f,
                "  torrent {number} is {:?}, {:?}, of {} bytes, appears after {:?}, has {} and {} peers: {:?}",
                torrent.at,
                torrent.info.version,
                torrent.info.size(),
                torrent.appears_at,
                torrent.seeders,
                torrent.leechers,
                torrent.peers,
            )?;
        }
        Ok(())
    }
}

/// What one program made of one world.
pub(crate) struct Outcome {
    /// How many commits had the trouble of the case.
    pub(crate) troubled: usize,
    pub(crate) saved: Everything,
    pub(crate) at_exit: Everything,
    pub(crate) seen: Seen,
    /// Its log.
    pub(crate) said: String,
}

/// Both names of a hybrid share a key. Count every torrent row and each
/// reference to this torrent in a job, including jobs shared by several torrents.
fn rows_and_jobs(all: &Everything, number: usize) -> (usize, usize) {
    all.get(&name(number)).map_or((0, 0), |saved| {
        (
            saved.rows.get("torrents").map_or(0, Vec::len),
            saved.jobs.len(),
        )
    })
}

impl Outcome {
    /// Counts for just this torrent. The two names of a hybrid lead to one row.
    pub(crate) fn trace(&self, torrent: usize) -> String {
        let sent: usize = self
            .seen
            .sent
            .iter()
            .filter(|(hash, _)| hash.torrent == torrent)
            .map(|(_, times)| times)
            .sum();
        let asked = self.seen.asked_about(torrent, Asks::GetPeers);
        let connected = self
            .seen
            .count(|event| matches!(*event, Event::Connects(t, _) if t == torrent));
        let gave = self
            .seen
            .count(|event| matches!(*event, Event::Gave(t, _) if t == torrent));
        let before = rows_and_jobs(&self.saved, torrent);
        let after = rows_and_jobs(&self.at_exit, torrent);
        format!(
            "in-time names sent={sent} lookups={asked} connections={connected} transfers={gave} \
             (rows, job references) before stop {before:?} after exit {after:?}"
        )
    }
}

/// The first warnings and errors in what a crawler said.
pub(crate) fn complaints(said: &str) -> String {
    let is_one = |line: &&str| {
        let line = line.to_ascii_lowercase();
        line.contains("warn") || line.contains("error")
    };
    let lines = said.lines().filter(is_one).take(20);
    lines.map(|line| format!("\n    {line}")).collect()
}

/// What the network saw of a torrent, to explain what is wrong with it. Only the nodes that answer in
/// time matter for that.
pub(crate) fn story(seen: &Seen, world: &World, torrent: usize) -> String {
    let answers = |node: usize| world.nodes[node].speaks == Speaks::InTime;
    let is_about = |event: &Event| match *event {
        Event::Asked(_, node, about) => {
            answers(node) && about.is_some_and(|hash| hash.torrent == torrent)
        }
        Event::Answers(_) => false,
        Event::Connects(this, _) | Event::Gave(this, _) => this == torrent,
    };
    let events = seen.events.iter().filter(|(_, event)| is_about(event));
    let mut story: String = events
        .map(|(at, event)| format!("\n    after {:.1} s: {event:?}", at.as_secs_f64()))
        .collect();

    let names_it = |node: usize| {
        let names = &world.nodes[node].names;
        answers(node) && names.iter().any(|hash| hash.torrent == torrent)
    };
    let asked: Vec<_> = (seen.events.iter())
        .filter_map(|(at, event)| match *event {
            Event::Asked(asks, node, _) if names_it(node) => Some((*at, node, asks)),
            _ => None,
        })
        .collect();
    let appears = world.torrents[torrent].appears_at;
    let samples = asked.iter().filter(|(_, _, asks)| *asks == Asks::Sample);
    let (before, after): (Vec<_>, Vec<_>) =
        samples.map(|(at, ..)| *at).partition(|at| *at < appears);
    // A crawler asks each address once a second, and gives up what would have to wait for more than 20
    // seconds.
    let in_a_row = |(from, node, _): &(Duration, usize, Asks)| {
        let window = *from..*from + Duration::from_secs(20);
        let is_in =
            |(at, other, _): &&(Duration, usize, Asks)| other == node && window.contains(at);
        asked.iter().filter(is_in).count()
    };
    story += &format!(
        "\n    It appears after {appears:.1?}. The nodes that name it and answer in time were asked for \
         hashes {} times before that, last after {:.1?}, and {} times later, first after {:.1?}. One of \
         them had at most {:?} questions in 20 seconds.",
        before.len(),
        before.last(),
        after.len(),
        after.first(),
        asked.iter().map(in_a_row).max(),
    );
    story
}

/// The torrent for which a crawler took too long, if there is one, and what it asked in all that time. This is
/// no failure: nothing says how fast a crawler has to be here.
fn late(seen: &Seen, world: &World) -> Option<String> {
    let first_asked = |torrent: usize| {
        let is_it = |event: &Event| matches!(event, Event::Asked(Asks::GetPeers, _, Some(hash)) if hash.torrent == torrent);
        seen.events
            .iter()
            .find(|(_, event)| is_it(event))
            .map(|(at, _)| *at)
    };
    let (took, torrent) = (0..world.torrents.len())
        .filter(|torrent| wanted(world, *torrent) == Wanted::Saved)
        .filter_map(|torrent| {
            let appears = world.torrents[torrent].appears_at;
            Some((first_asked(torrent)?.saturating_sub(appears), torrent))
        })
        .max()?;
    if took < LATE {
        return None;
    }
    let mut told = format!(
        "it asked for torrent {torrent} only {} seconds after that had appeared. Questions to its \
         nodes together, in steps of 20 seconds:",
        took.as_secs()
    );
    for kind in [
        Asks::Ping,
        Asks::FindNode,
        Asks::Sample,
        Asks::GetPeers,
        Asks::Scrape,
    ] {
        let mut steps = Vec::new();
        for (at, event) in &seen.events {
            if matches!(event, Event::Asked(asks, ..) if *asks == kind) {
                let step = usize::try_from(at.as_secs() / 20).expect("a few steps");
                steps.resize(steps.len().max(step + 1), 0);
                steps[step] += 1;
            }
        }
        told += &format!("\n    {kind:?}: {steps:?}");
    }
    Some(told)
}

struct Run<'a> {
    troubled: Arc<AtomicUsize>,
    names: BTreeMap<String, String>,
    // On failure the program must be gone before its database.
    crawler: Crawler,
    database: Database<'a>,
    network: Network,
}

/// What a crawler makes of a torrent that it finds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Wanted {
    Saved,
    /// If it hears of it from the right node.
    Perhaps,
    Never,
}

/// The rules of both crawlers: a name of 8 bytes that is text, and 1024 bytes of content.
pub(crate) fn is_welcome(info: &Info) -> bool {
    let is_text = |name: &[u8]| std::str::from_utf8(name).is_ok() && !name.contains(&0);
    info.name.len() >= 8 && is_text(&info.name) && info.size() >= 1024
}

pub(crate) fn wanted(world: &World, torrent: usize) -> Wanted {
    let is = &world.torrents[torrent];
    if is.at != At::New || !is_welcome(&is.info) {
        return Wanted::Never;
    }
    match world.fate_of(torrent) {
        Fate::Found => Wanted::Saved,
        Fate::Either => Wanted::Perhaps,
        Fate::Lost => Wanted::Never,
    }
}

/// Runs both programs on each world, all at the same time, until they have nothing more to do. Each
/// run has a network and a database of its own. The outcomes are in the order of [`Program::BOTH`].
pub(crate) fn crawl(cases: &[Case]) -> Vec<[Outcome; 2]> {
    let enclosed = Enclosed::check();
    let runtime = runtime();
    let mut runs: Vec<(&World, Run<'_>)> = Vec::new();
    for Case {
        world,
        trouble,
        scaling_factor,
    } in cases
    {
        for program in Program::BOTH {
            let number = u16::try_from(runs.len()).expect("a few");
            let database = program.database(&runtime, &number.to_string());
            let network = Network::start(world.clone(), in_the_namespace(6_881 + number));
            let network = runtime.block_on(network).expect("the network");
            let troubled = Arc::new(AtomicUsize::new(0));
            let address = runtime.block_on(async {
                database.prepare(world).await;
                let proxy = CommitProxy::before(database.server()).await;
                let address = proxy.address;
                tokio::spawn(end_commits(proxy, *trouble, troubled.clone()));
                address
            });
            let first_node = network.first_node();
            let run = Run {
                troubled,
                names: names(world),
                crawler: program.start(
                    &enclosed,
                    (&database, address),
                    first_node,
                    3_334 + number,
                    *scaling_factor,
                    None,
                ),
                database,
                network,
            };
            runs.push((world, run));
        }
    }

    let began = Instant::now();
    let (mut saved, mut quiet_since) = (Vec::new(), Instant::now());
    let reason = loop {
        let next = Instant::now() + BETWEEN_LOOKS;
        for (_, run) in &mut runs {
            (run.crawler.running).runs_until("it is time to look", || Instant::now() >= next);
        }
        let now: Vec<_> = (runs.iter())
            .map(|(_, run)| runtime.block_on(run.database.everything(&run.names)))
            .collect();
        if now != saved {
            (saved, quiet_since) = (now, Instant::now());
        }
        let mut missing =
            (runs.iter().zip(&saved)).map(|((world, _), saved)| missing(world, saved));
        let is_done = missing.all(|missing| missing.is_empty()) && quiet_since.elapsed() > QUIET;
        let mut idle = runs.iter().filter_map(|(_, run)| run.network.idle_for());
        let is_saving = idle.any(|idle| idle < SAVES_WITHIN);
        let is_over = began.elapsed() > PATIENCE && !is_saving;
        // What is missing then, the comparison says.
        if is_done {
            break "complete and quiet";
        }
        if is_over {
            break "out of patience and idle";
        }
        if began.elapsed() > LIMIT {
            break "time limit";
        }
    };
    println!(
        "Stopped looking after {} seconds ({reason}).",
        began.elapsed().as_secs()
    );
    enclosed.nobody_tried_to_leave();

    let programs = Program::BOTH.iter().cycle();
    let mut outcomes =
        (runs.into_iter().zip(saved).zip(programs)).map(|(((world, run), saved), program)| {
            let seen = run.network.seen();
            if let Some(late) = late(&seen, world) {
                println!("{program:?} was late: {late}");
            }
            run.crawler.running.terminate();
            let said = run.crawler.running.ends_with(0);
            // The final read helps explain a miss. It cannot replace the earlier observation.
            let at_exit = runtime.block_on(run.database.everything(&run.names));
            drop(run.database);
            Outcome {
                troubled: run.troubled.load(Ordering::Relaxed),
                saved,
                at_exit,
                seen,
                said,
            }
        });
    let mut pairs = Vec::new();
    while let (Some(go), Some(rust)) = (outcomes.next(), outcomes.next()) {
        pairs.push([go, rust]);
    }
    pairs
}

/// Whether a transaction saves torrents. Ours asks for jobs also when it saves only counts, and then
/// for none. So that says nothing.
pub(crate) fn is_a_save(statements: &[String]) -> bool {
    // Go puts the names in quotes.
    let is_one = |sql: &String| sql.replace('"', "").contains("INSERT INTO torrents (");
    statements.iter().any(is_one)
}

#[test]
fn only_a_batch_with_torrents_is_a_save() {
    let is_one = |sql: &str| is_a_save(&[sql.to_owned()]);
    assert!(is_one(
        r#"INSERT INTO "torrents" ("info_hash","name") VALUES ($1,$2)"#
    ));
    assert!(is_one(
        "INSERT INTO torrents (info_hash, name) VALUES ($1, $2)"
    ));
    assert!(!is_one(
        "INSERT INTO torrents_torrent_sources (source) SELECT 1 FROM torrents"
    ));
    assert!(!is_one(
        "SELECT public.ensure_process_torrent_jobs($1::text[])"
    ));
}

/// Lets the commits of a crawler end as the case says.
async fn end_commits(mut proxy: CommitProxy, trouble: Trouble, troubled: Arc<AtomicUsize>) {
    loop {
        let held = proxy.held().await;
        let saves = is_a_save(&held.statements);
        let is_first = troubled.load(Ordering::Relaxed) == 0;
        let ending = match trouble {
            Trouble::None => Ending::Acknowledged,
            Trouble::Slow => {
                tokio::time::sleep(Duration::from_secs(3)).await;
                Ending::Acknowledged
            }
            Trouble::RollsBack if saves && is_first => Ending::RolledBack,
            Trouble::LosesReply if saves && is_first => Ending::ReplyLost,
            Trouble::RollsBack | Trouble::LosesReply => Ending::Acknowledged,
        };
        if trouble == Trouble::Slow || ending != Ending::Acknowledged {
            troubled.fetch_add(1, Ordering::Relaxed);
        }
        held.end(ending).await;
    }
}

/// What a crawler still has to do, for each torrent.
pub(crate) fn missing(world: &World, saved: &Everything) -> BTreeMap<usize, String> {
    let mut missing = BTreeMap::new();
    for number in 0..world.torrents.len() {
        let name = name(number);
        let is = saved.get(&name);
        let is_saved = wanted(world, number) == Wanted::Saved;
        if is_saved && !is.is_some_and(Saved::is_there) {
            missing.insert(number, name);
            continue;
        }
        let is_old = world.torrents[number].at == At::Old;
        if (is_saved || is_old) && world.fate_of_counts(number) == Fate::Found {
            let torrent = &world.torrents[number];
            let counts = is.and_then(Saved::counts);
            // They are an estimate, from a filter in which two may look like one.
            let is_near = |count: u64, is: u8| count.abs_diff(is.into()) <= 3;
            if !counts.is_some_and(|(seeders, leechers)| {
                is_near(seeders, torrent.seeders) && is_near(leechers, torrent.leechers)
            }) {
                missing.insert(
                    number,
                    format!("the counts of {name}, which has {counts:?}"),
                );
            }
        }
    }
    missing
}

/// Whether both programs did what this world wants of them, and the same. If not, everything that is
/// wrong, with what the network saw of it.
pub(crate) fn compare(Case { world, .. }: &Case, outcomes: &[Outcome; 2]) -> Result<(), String> {
    let mut wrong = Vec::new();
    for (program, outcome) in Program::BOTH.iter().zip(outcomes) {
        let before = wrong.len();
        for (number, what) in missing(world, &outcome.saved) {
            let story = story(&outcome.seen, world, number);
            let trace = outcome.trace(number);
            wrong.push(format!(
                "{program:?} has not saved {what}{story}\n    {trace}"
            ));
        }
        for what in &outcome.seen.strange {
            wrong.push(format!("{program:?} has sent {what}"));
        }
        if questions::IS_CHECKED {
            for what in questions::too_early(world, &outcome.seen) {
                wrong.push(format!("{program:?} {what}"));
            }
        }
        for number in 0..world.torrents.len() {
            if let Some(what) = after_stop(world, outcome, number) {
                let trace = outcome.trace(number);
                wrong.push(format!("{program:?} {what}\n    {trace}"));
            }
            if let Some(what) = misdeed(world, outcome, number) {
                let story = story(&outcome.seen, world, number);
                wrong.push(format!("{program:?} has {what}{story}"));
            }
        }
        for (when, snapshot) in [
            ("before stop", &outcome.saved),
            ("after exit", &outcome.at_exit),
        ] {
            for (torrent, saved) in snapshot {
                if !saved.job_keys_match() {
                    wrong.push(format!(
                        "{program:?} job key does not match {torrent} {when}"
                    ));
                }
            }
        }
        if wrong.len() > before {
            wrong.push(format!("{program:?} said{}", complaints(&outcome.said)));
        }
    }
    let names = names(world);
    let [go, rust] = outcomes;
    for number in 0..world.torrents.len() {
        let name = name(number);
        // If only one of them was lucky, there is nothing to compare.
        let (Some(go), Some(rust)) = (go.saved.get(&name), rust.saved.get(&name)) else {
            continue;
        };
        let by_luck = world.fate_of_counts(number) == Fate::Either;
        let (go, rust) = (
            comparable(go.by_name(&names), by_luck),
            comparable(rust.by_name(&names), by_luck),
        );
        if go != rust {
            wrong.push(format!("{name}\nGo:   {go:?}\nRust: {rust:?}"));
        }
    }
    if wrong.is_empty() {
        Ok(())
    } else {
        Err(wrong.join("\n"))
    }
}

/// A final scrape may change counts. There is no processor here to change a job.
/// Compare what each torrent keeps of its job, without its ID or its other torrents.
fn after_stop(world: &World, outcome: &Outcome, number: usize) -> Option<String> {
    if wanted(world, number) != Wanted::Saved {
        return None;
    }
    let torrent = name(number);
    if rows_and_jobs(&outcome.at_exit, number) != (1, 1) {
        return Some(format!(
            "needs one row and one job reference for {torrent} after exit"
        ));
    }
    // A missing earlier save is already an error, even if the last batch settled.
    let before = outcome.saved.get(&torrent)?;
    let after = outcome.at_exit.get(&torrent)?;
    (before.jobs != after.jobs).then(|| format!("has a different job for {torrent} after exit"))
}

/// What no crawler may do with a torrent, if this one did it.
fn misdeed(world: &World, Outcome { saved, seen, .. }: &Outcome, number: usize) -> Option<String> {
    let (torrent, name) = (&world.torrents[number], name(number));
    let asks = [Asks::GetPeers, Asks::Scrape].map(|asks| seen.asked_about(number, asks));
    if torrent.at == At::Blocked && asks[0] > 0 {
        return Some(format!("asked for {name}, which is blocked"));
    }
    let saved = saved.get(&name)?;
    // Only what the crawler saves gets a job.
    let is_before = matches!(torrent.at, At::Known | At::Old);
    if !saved.is_there() || saved.jobs.len() != usize::from(!is_before) {
        return Some(format!("{name} like this: {saved:?}"));
    }
    if wanted(world, number) == Wanted::Never && !is_before {
        return Some(format!("saved {name}"));
    }
    let is_needless = match torrent.at {
        At::Known => asks != [0, 0],
        At::Old => asks[0] > 0,
        At::New | At::Blocked => false,
    };
    is_needless.then(|| format!("asked for {name}, which it has"))
}

/// Without the counts, if it depends on luck whether a crawler gets them. Then the source is written
/// once more, and that is counted too.
fn comparable(mut saved: Saved, by_luck: bool) -> Saved {
    if by_luck {
        let rows = saved.rows.get_mut("torrents_torrent_sources");
        for row in rows.into_iter().flatten() {
            row["seeders"].take();
            row["leechers"].take();
            row["seen_count"].take();
        }
    }
    saved
}

/// What to call each hash of a world, in the way that the database writes it.
pub(crate) fn names(world: &World) -> BTreeMap<String, String> {
    let hashes = (world.torrents.iter().enumerate()).flat_map(|(number, torrent)| {
        let hashes = torrent.info.hashes().into_iter();
        hashes.map(move |hash| (hex(&hash), name(number)))
    });
    hashes.collect()
}

pub(crate) fn name(torrent: usize) -> String {
    format!("torrent {torrent}")
}

pub(crate) fn hex(hash: &[u8]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The two observations are independent. In particular a late save cannot cover an earlier miss.
#[test]
fn a_required_torrent_and_one_job_must_also_be_there_after_exit() {
    use serde_json::json;

    let (world, welcome) = super::small::world();
    let number = *welcome.first().unwrap();
    let names = names(&world);
    let mut keys = Vec::new();
    let mut rows = Everything::new();
    for &i in &welcome {
        let torrent = &world.torrents[i];
        let saved = rows.entry(name(i)).or_default();
        let key = hex(&torrent.info.hashes()[0]);
        saved
            .rows
            .insert("torrents", vec![json!({"info_hash": format!("\\x{key}")})]);
        keys.push(key);
        saved.rows.insert(
            "torrents_torrent_sources",
            vec![json!({
                "seeders": torrent.seeders, "leechers": torrent.leechers
            })],
        );
    }
    super::database::add_job(
        &mut rows,
        &names,
        json!({"priority": 0, "payload": {"InfoHashes": keys}}),
    );
    let job = rows[&name(number)].jobs[0].clone();
    let case = Case {
        world,
        trouble: Trouble::None,
        scaling_factor: SCALING_FACTOR,
    };
    let observed = |saved, at_exit| Outcome {
        troubled: 0,
        saved,
        at_exit,
        seen: Seen::default(),
        said: String::new(),
    };
    let check = |before, after| {
        compare(
            &case,
            &[
                observed(before, after),
                observed(rows.clone(), rows.clone()),
            ],
        )
    };
    check(rows.clone(), rows.clone()).unwrap();
    let hybrid = welcome
        .iter()
        .copied()
        .find(|i| case.world.torrents[*i].info.hashes().len() == 2)
        .unwrap();
    let other = hex(&case.world.torrents[hybrid].info.hashes()[1]);
    let mut changed = rows.clone();
    changed.get_mut(&name(hybrid)).unwrap().jobs.clear();
    super::database::add_job(
        &mut changed,
        &names,
        json!({"priority": 0, "payload": {"InfoHashes": [other]}}),
    );
    // The other key works too, when both the job and the row use it.
    let mut alternate = changed.clone();
    alternate
        .get_mut(&name(hybrid))
        .unwrap()
        .rows
        .get_mut("torrents")
        .unwrap()[0]["info_hash"] = json!(format!("\\x{other}"));
    check(alternate.clone(), alternate.clone()).unwrap();
    // Nor can a row and its job both switch keys at shutdown.
    let moved = check(rows.clone(), alternate).expect_err("the job must not be replaced");
    assert!(
        moved.contains(&format!(
            "Go has a different job for {} after exit",
            name(hybrid)
        )),
        "{moved}"
    );
    for (before, after) in [(true, false), (false, true), (true, true)] {
        let at = |wrong| if wrong { changed.clone() } else { rows.clone() };
        let reason = check(at(before), at(after)).expect_err("the job must name the saved key");
        for (when, wrong) in [("before stop", before), ("after exit", after)] {
            let mismatch = format!("Go job key does not match {} {when}", name(hybrid));
            assert_eq!(
                reason.lines().filter(|line| *line == mismatch).count(),
                usize::from(wrong),
                "{mismatch} in {reason}"
            );
        }
        let replaced = format!("Go has a different job for {} after exit", name(hybrid));
        assert_eq!(
            reason.contains(&replaced),
            before != after,
            "{replaced} in {reason}"
        );
    }

    let mut late = rows.clone();
    late.remove(&name(number));
    let reason =
        check(late, rows.clone()).expect_err("an earlier miss cannot be made good at exit");
    assert!(
        reason.starts_with(&format!("Go has not saved {}", name(number))),
        "{reason}"
    );

    for (torrents, jobs) in [(0, 0), (0, 1), (2, 1), (1, 0), (1, 2)] {
        let mut after = rows.clone();
        let item = after.get_mut(&name(number)).unwrap();
        item.rows.insert("torrents", vec![json!({}); torrents]);
        item.jobs = vec![json!({}); jobs];
        let Err(reason) = check(rows.clone(), after) else {
            panic!("accepted {torrents} rows and {jobs} jobs after exit");
        };
        assert!(
            reason.starts_with(&format!(
                "Go needs one row and one job reference for {} after exit",
                name(number)
            )),
            "{reason}"
        );
        assert!(
            reason.contains(&format!(
                "before stop (1, 1) after exit ({torrents}, {jobs})"
            )),
            "{reason}"
        );
    }

    let mut scraped = rows.clone();
    let item = scraped.get_mut(&name(number)).unwrap();
    let sources = item.rows.get_mut("torrents_torrent_sources").unwrap();
    sources[0]["seeders"] = json!(17);
    check(rows.clone(), scraped).unwrap();

    let mut priority = job.clone();
    priority["priority"] = json!(20);
    let mut rematch = job;
    rematch["payload"]["ClassifyMode"] = json!(1);
    for changed in [priority, rematch] {
        for (index, program) in Program::BOTH.into_iter().enumerate() {
            let mut pair = Program::BOTH.map(|_| observed(rows.clone(), rows.clone()));
            let saved = pair[index].at_exit.get_mut(&name(number)).unwrap();
            saved.jobs[0] = changed.clone();
            let reason = compare(&case, &pair).expect_err("the same job must remain");
            assert!(
                reason.starts_with(&format!(
                    "{program:?} has a different job for {} after exit",
                    name(number)
                )),
                "{reason}"
            );
        }
    }
}

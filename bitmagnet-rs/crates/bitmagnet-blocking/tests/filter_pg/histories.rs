//! Generated histories: several transactions delete torrents at once, some fail or
//! are killed, and torrents change or come back. After each round another connection
//! looks at the torrents and asks the filter.
//!
//! What must hold does not depend on who was first. A deletion that reports success
//! has deleted and blocked all of its torrents, except those that it returned as
//! changed. One that reports a failure has done nothing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use bitmagnet_blocking::{
    delete_and_block, input_versions, BlockError, Doomed, InputVersion, UnchangedTorrents,
};
use bitmagnet_bloom::{PartLayout, StableBloomGeometry};
use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_model::InfoHash;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use tokio::task::JoinHandle;

use super::{are_blocked, object, sql, whole, with_database};

const TORRENTS: usize = 6;
const AT_ONCE: usize = 4;
const TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Who {
    /// It names the versions that it has read, as a classified torrent's job does.
    Job,
    /// It names bare hashes, as the crawler and the API do.
    Anyone,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    Commits,
    /// Its limit for a lock is short, and the filter is locked for longer.
    GivesUp,
    /// The database refuses its deletion.
    Refused,
    /// Its connection ends while it waits for the filter, or for a torrent.
    DiesWaiting,
    /// Its connection ends in the `COMMIT`, with the filter written.
    DiesInCommit,
}

#[derive(Clone, Debug)]
struct Deletion {
    who: Who,
    fate: Fate,
    /// Some can be in it twice, and some may not exist.
    torrents: Vec<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Write {
    /// The same row again. It brings back a torrent that is gone.
    Save,
    Remove,
}

#[derive(Clone, Debug)]
struct Round {
    before: Vec<(usize, Write)>,
    /// After the jobs have read their torrents.
    meanwhile: Vec<(usize, Write)>,
    deletions: Vec<Deletion>,
    /// The filter can't be read during the round.
    damaged: bool,
}

fn round(g: &mut Source) -> Round {
    let write = gens::pick_from(vec![Write::Save, Write::Save, Write::Remove]);
    let writes = |g: &mut Source, most: usize| -> Vec<(usize, Write)> {
        let many = g.int(0..=most);
        (0..many)
            .map(|_| (g.int(0..=TORRENTS - 1), g.draw(&write)))
            .collect()
    };
    let before = writes(g, 2);
    let meanwhile = writes(g, 1);
    let who = gens::pick_from(vec![Who::Job, Who::Anyone]);
    let fate = gens::pick_from(vec![
        Fate::Commits,
        Fate::Commits,
        Fate::Commits,
        Fate::GivesUp,
        Fate::Refused,
        Fate::DiesWaiting,
        Fate::DiesInCommit,
    ]);
    let many = g.int(1..=AT_ONCE);
    let deletions = (0..many)
        .map(|_| {
            let named = g.int(1..=4usize);
            Deletion {
                who: g.draw(&who),
                fate: g.draw(&fate),
                torrents: (0..named).map(|_| g.int(0..=TORRENTS - 1)).collect(),
            }
        })
        .collect();
    Round {
        before,
        meanwhile,
        deletions,
        damaged: g.int(0..=9usize) == 9,
    }
}

fn history(g: &mut Source) -> Vec<Round> {
    let many = g.int(1..=4usize);
    (0..many).map(|_| round(g)).collect()
}

/// The torrents that a job was told to classify again. For anyone else that is none.
type Ended = Result<BTreeSet<InfoHash>, BlockError>;

/// The database and those who delete in it.
struct World {
    pool: PgPool,
    /// One connection each. Its `application_name` is what the triggers know it by.
    deleting: Vec<PgPool>,
}

impl World {
    async fn new(pool: PgPool) -> Self {
        // A statement's trigger also fires if there is no torrent to delete.
        sql(
            &pool,
            "CREATE TABLE fates (name text PRIMARY KEY, fate text NOT NULL); \
             CREATE FUNCTION my_fate() RETURNS text LANGUAGE sql AS \
             $$ SELECT fate FROM fates WHERE name = current_setting('application_name') $$; \
             CREATE FUNCTION at_the_deletion() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               IF my_fate() = 'Refused' THEN RAISE 'refused'; END IF; \
               IF my_fate() = 'GivesUp' THEN PERFORM set_config('lock_timeout', '20ms', true); \
               END IF; \
               RETURN NULL; END $$; \
             CREATE TRIGGER at_the_deletion BEFORE DELETE ON torrents \
               FOR EACH STATEMENT EXECUTE FUNCTION at_the_deletion(); \
             CREATE FUNCTION at_the_commit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
               IF my_fate() = 'DiesInCommit' THEN PERFORM pg_sleep(60); END IF; \
               RETURN NULL; END $$; \
             CREATE CONSTRAINT TRIGGER at_the_commit AFTER DELETE ON torrents \
               DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION at_the_commit()",
        )
        .await;
        delete_and_block(
            &pool,
            Doomed::AskedFor(&["ff".repeat(20).parse().expect("an info hash")]),
        )
        .await
        .expect("make the filter");
        let mut deleting = Vec::new();
        for at in 0..AT_ONCE {
            let options = (*pool.connect_options()).clone();
            let options = options.application_name(&name(at));
            let one = PgPoolOptions::new()
                .max_connections(1)
                .connect_with(options);
            deleting.push(one.await.expect("a connection of its own"));
        }
        Self { pool, deleting }
    }

    async fn write(&self, info_hash: &InfoHash, write: Write) {
        sqlx::query(match write {
            Write::Save => {
                "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, \
                 files_status) VALUES ($1, 'a torrent', 1, false, now(), now(), 'single') \
                 ON CONFLICT (info_hash) DO UPDATE SET name = excluded.name"
            }
            Write::Remove => "DELETE FROM torrents WHERE info_hash = $1",
        })
        .bind(info_hash.as_slice())
        .execute(&self.pool)
        .await
        .expect("write a torrent");
    }

    async fn there(&self, torrents: &[InfoHash]) -> BTreeSet<InfoHash> {
        let mut connection = self.pool.acquire().await.expect("a connection");
        let read = input_versions(&mut connection, torrents).await;
        read.expect("read the torrents").into_keys().collect()
    }

    /// Whether this deletion waits for a lock (`Lock`) or sleeps in its commit (`Timeout`).
    async fn waits(&self, at: usize) -> Option<String> {
        sqlx::query_scalar(
            "SELECT wait_event_type FROM pg_stat_activity WHERE application_name = $1 \
             AND datname = current_database() AND state = 'active' \
             AND (wait_event_type = 'Lock' OR wait_event = 'PgSleep')",
        )
        .bind(name(at))
        .fetch_optional(&self.pool)
        .await
        .expect("see what it waits for")
    }

    async fn kill(&self, at: usize) {
        sqlx::query(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
             WHERE application_name = $1 AND datname = current_database()",
        )
        .bind(name(at))
        .execute(&self.pool)
        .await
        .expect("end its connection");
    }
}

/// Hashes that have a cell in one page of the filter. If two deletions write that page
/// and one of them has not read what the other wrote, a hash is lost. Hashes picked at
/// random seldom share a page.
fn torrents_of_one_page(run: usize) -> Vec<InfoHash> {
    let geometry = StableBloomGeometry::new(100_000_000, 2, 5, 49).expect("Go's geometry");
    let layout = PartLayout::new(geometry, 2_048);
    // These are read for every hash, to see that the filter is whole.
    let always = layout.parts_to_test([]);
    let mut of_page: BTreeMap<usize, Vec<InfoHash>> = BTreeMap::new();
    for number in 0_u64.. {
        let hash: InfoHash = format!("{run:016x}{number:024x}")
            .parse()
            .expect("an info hash");
        for page in &layout.parts_to_test([hash.as_slice()]) - &always {
            let hashes = of_page.entry(page).or_default();
            hashes.push(hash);
            if hashes.len() == TORRENTS {
                return hashes.clone();
            }
        }
    }
    unreachable!("there are more hashes than pages")
}

fn name(at: usize) -> String {
    format!("deletion-{at}")
}

async fn delete(
    pool: PgPool,
    who: Who,
    torrents: Vec<InfoHash>,
    read: BTreeMap<InfoHash, InputVersion>,
) -> Ended {
    match who {
        Who::Anyone => delete_and_block(&pool, Doomed::AskedFor(&torrents))
            .await
            .map(|()| BTreeSet::new()),
        Who::Job => {
            let held = UnchangedTorrents::begin(&pool, &BTreeMap::new(), &read).await?;
            held.commit()
                .await
                .map(|written| written.changed.into_iter().collect())
        }
    }
}

/// Lets all deletions of the round run into each other, and says what is wrong
/// afterwards.
async fn take(
    world: &World,
    torrents: &[InfoHash],
    round: &Round,
    blocked: &mut BTreeSet<InfoHash>,
    seen: &mut BTreeSet<&'static str>,
) -> Vec<String> {
    for (torrent, write) in &round.before {
        let was_blocked = blocked.contains(&torrents[*torrent]);
        let was_there = world.there(&torrents[*torrent..=*torrent]).await.len() == 1;
        world.write(&torrents[*torrent], *write).await;
        if *write == Write::Save && was_blocked && !was_there {
            seen.insert("a blocked torrent came back");
        }
    }
    let mut reads = Vec::new();
    for deletion in &round.deletions {
        let named: Vec<InfoHash> = deletion.torrents.iter().map(|at| torrents[*at]).collect();
        let mut connection = world.pool.acquire().await.expect("a connection");
        let read = input_versions(&mut connection, &named).await;
        reads.push((named, read.expect("read the torrents of a job")));
    }
    let mut written = BTreeSet::new();
    for (torrent, write) in &round.meanwhile {
        world.write(&torrents[*torrent], *write).await;
        written.insert(torrents[*torrent]);
    }
    let there = world.there(torrents).await;

    // Nobody gets the filter until all have come as far as they can.
    let mut filter = world.pool.begin().await.expect("a transaction");
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('bloom_filters:blocked_torrents', 0))",
    )
    .execute(&mut *filter)
    .await
    .expect("lock the filter");
    let good = object(&world.pool).await;
    if round.damaged {
        sql(
            &world.pool,
            "UPDATE bloom_filters SET oid = lo_from_bytea(0, 'no filter')",
        )
        .await;
    }
    let mut running: Vec<Option<JoinHandle<Ended>>> = Vec::new();
    for (at, deletion) in round.deletions.iter().enumerate() {
        sqlx::query(
            "INSERT INTO fates VALUES ($1, $2) \
             ON CONFLICT (name) DO UPDATE SET fate = excluded.fate",
        )
        .bind(name(at))
        .bind(format!("{:?}", deletion.fate))
        .execute(&world.pool)
        .await
        .expect("say what becomes of it");
        let (named, read) = reads[at].clone();
        let (pool, who) = (world.deleting[at].clone(), deletion.who);
        let task = tokio::spawn(delete(pool, who, named, read));
        // One after the other, so that a history runs the same way again.
        let since = Instant::now();
        while !task.is_finished()
            && (deletion.fate == Fate::GivesUp || world.waits(at).await.is_none())
        {
            assert!(since.elapsed() < TIMEOUT, "{deletion:?} does not wait");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        running.push(Some(task));
    }
    let mut ended: Vec<Option<Ended>> = Vec::new();
    for (at, deletion) in round.deletions.iter().enumerate() {
        let waits = running[at].as_ref().is_some_and(|task| !task.is_finished());
        ended.push(if waits && deletion.fate == Fate::DiesWaiting {
            world.kill(at).await;
            seen.insert("killed while it waited");
            let task = running[at].take().expect("its task");
            Some(task.await.expect("no panic"))
        } else {
            None
        });
    }
    filter.commit().await.expect("free the filter");
    let since = Instant::now();
    while (running.iter().flatten()).any(|task| !task.is_finished()) {
        // Whoever dies in its commit has the filter, so all the others wait for it.
        for at in 0..running.len() {
            if world.waits(at).await.as_deref() == Some("Timeout") {
                world.kill(at).await;
                seen.insert("killed in its commit");
            }
        }
        assert!(since.elapsed() < TIMEOUT, "someone waits for ever");
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    for (ended, task) in ended.iter_mut().zip(running) {
        if let Some(task) = task {
            *ended = Some(task.await.expect("no panic"));
        }
    }
    let ended: Vec<Ended> = ended
        .into_iter()
        .map(|ended| ended.expect("all have ended"))
        .collect();
    if round.damaged {
        sqlx::query("SELECT lo_unlink(oid) FROM bloom_filters")
            .execute(&world.pool)
            .await
            .expect("remove the damage");
        sqlx::query("UPDATE bloom_filters SET oid = $1")
            .bind(good)
            .execute(&world.pool)
            .await
            .expect("repair the filter");
    }

    let mut wrong = Vec::new();
    let mut gone = BTreeSet::new();
    // The torrents of the deletions that succeeded.
    let mut deleted: Vec<BTreeSet<InfoHash>> = Vec::new();
    for (at, (deletion, ended)) in round.deletions.iter().zip(&ended).enumerate() {
        let (named, read) = &reads[at];
        let unique: BTreeSet<InfoHash> = named.iter().copied().collect();
        let by_others: BTreeSet<InfoHash> = (reads.iter().enumerate())
            .filter(|(other, _)| *other != at)
            .flat_map(|(_, (named, _))| named.iter().copied())
            .collect();
        let left = match ended {
            Ok(left) => left,
            Err(error) => {
                if deletion.fate == Fate::Commits && !round.damaged {
                    wrong.push(format!("{at} fails: {error:?}"));
                }
                seen.insert(match deletion.fate {
                    Fate::GivesUp if matches!(error, BlockError::Locked { .. }) => {
                        "gave up its wait"
                    }
                    Fate::Refused if matches!(error, BlockError::Delete(_)) => "refused",
                    _ if matches!(error, BlockError::Damaged(_)) => "a damaged filter",
                    _ => "another error",
                });
                continue;
            }
        };
        let targets: BTreeSet<InfoHash> = match deletion.who {
            Who::Anyone => unique,
            // It takes no action on a torrent that is not there.
            Who::Job => read
                .keys()
                .filter(|hash| there.contains(hash))
                .copied()
                .collect(),
        };
        if !left.is_empty() {
            seen.insert("a job left a torrent alone");
        }
        for hash in left {
            if !written.contains(hash) && !by_others.contains(hash) {
                wrong.push(format!("{at} left {hash} alone, which nobody wrote"));
            }
        }
        for hash in targets.intersection(&written) {
            if deletion.who == Who::Job && !left.contains(hash) {
                wrong.push(format!("{at} deleted {hash}, which had changed"));
            }
        }
        if round.damaged && targets.iter().any(|hash| !left.contains(hash)) {
            wrong.push(format!("{at} blocked something in a damaged filter"));
        }
        let went: BTreeSet<InfoHash> = targets.difference(left).copied().collect();
        let by_it = || went.intersection(&there);
        let times = |hash| named.iter().filter(|named| *named == hash).count();
        if deletion.who == Who::Anyone && by_it().any(|hash| times(hash) > 1) {
            seen.insert("a torrent that is twice in one list is deleted");
        }
        deleted.push(by_it().copied().collect());
        gone.extend(went);
    }
    let of_two = |hash: &InfoHash| deleted.iter().filter(|some| some.contains(hash)).count() > 1;
    if there.iter().any(of_two) {
        seen.insert("two deletions of one torrent succeed");
    }
    blocked.extend(gone.iter().copied());
    let expected: BTreeSet<InfoHash> = there.difference(&gone).copied().collect();
    let left = world.there(torrents).await;
    if left != expected {
        wrong.push(format!("the torrents are {left:?}, not {expected:?}"));
    }
    let now: BTreeSet<InfoHash> = are_blocked(&world.pool, torrents)
        .await
        .into_iter()
        .collect();
    if now != *blocked {
        wrong.push(format!("blocked are {now:?}, not {blocked:?}"));
    }
    wrong
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL"]
async fn every_deletion_is_whole_or_has_not_happened() {
    with_database("histories", |pool| async move {
        let world = World::new(pool.clone()).await;
        let runtime = tokio::runtime::Handle::current();
        let checked = tokio::task::spawn_blocking(move || {
            let config = Config::default()
                .name("blocked_histories")
                .seed(20_261_224)
                .tests(80)
                .timeout(Duration::from_secs(600))
                .no_regressions();
            let runs = AtomicUsize::new(0);
            let everything = Mutex::new((Vec::new(), BTreeSet::new()));
            let report = bitmagnet_campaign::run(&config, history, |rounds: Vec<Round>| {
                // It has torrents of its own, also when it is run again.
                let run = runs.fetch_add(1, Ordering::Relaxed);
                let torrents = torrents_of_one_page(run);
                let mut blocked = BTreeSet::new();
                let mut seen = BTreeSet::new();
                let done = runtime.block_on(async {
                    for torrent in &torrents {
                        world.write(torrent, Write::Save).await;
                    }
                    for (at, round) in rounds.iter().enumerate() {
                        let wrong = take(&world, &torrents, round, &mut blocked, &mut seen).await;
                        Refusal::of(wrong.iter().map(Refusal::from_message))
                            .map_err(|why| why.with(format!("in round {at} of {rounds:#?}")))?;
                    }
                    Ok::<_, Refusal>(())
                });
                let mut everything = everything.lock().expect("no panic");
                everything.0.extend(torrents);
                everything.1.extend(blocked);
                done.map(|()| Seen::from_iter(seen))
            });
            (report, everything.into_inner().expect("no panic"))
        });
        let (report, (torrents, blocked)) = checked.await.expect("the check");
        let labels = [
            "a blocked torrent came back",
            "killed while it waited",
            "killed in its commit",
            "gave up its wait",
            "refused",
            "a damaged filter",
            "a job left a torrent alone",
            "two deletions of one torrent succeed",
            "a torrent that is twice in one list is deleted",
        ];
        assert_seen(&report, labels.map(|label| (label, 5)));
        // Go decodes all of the filter. It finds the same.
        let filter = whole(&pool).await;
        for torrent in &torrents {
            assert_eq!(
                filter.test(torrent.as_slice()),
                blocked.contains(torrent),
                "{torrent}"
            );
        }
    })
    .await;
}

//! Generated batches for the real triage, with up to 25 hashes and many doubles.
//!
//! For each hash the generator picks what the database has of it, and with that what has to
//! become of it. This is a table written by hand, [`Kind::fate`], and no copy of the rules.
//! `triage.spock` has the same questions for two or three hashes, in every combination.

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Duration;

use bitmagnet_campaign::prelude::gens;
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use bitmagnet_dht::Id20;
use bitmagnet_dht_crawler::DhtInfoHashTriageStats;

use super::triage::{
    hash_of, Files, Maybe, Mistake, Outcome, Row, Trouble, World, FILES_SAVED, OLD_AFTER,
};

const HASHES: usize = 25;
const PLACES: usize = 60;

/// What becomes of a hash if nothing fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fate {
    AsksPeers,
    AsksForCounts,
    IsBlocked,
    IsKnown,
    IsKnownElsewhere,
}

/// What the database has of a hash.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    New,
    Blocked,
    /// Somebody has saved it although it is blocked.
    BlockedAndSaved,
    /// Under its other hash, and whether this one is of version 2.
    Elsewhere(bool),
    /// All files that we want, and counts that are so old.
    Complete(Files, i64),
    /// So many files that we don't save them.
    TooManyFiles(i64),
    /// They were too many once.
    FilesThatWeWouldSaveNow(i64),
    NoFiles(i64),
    NobodyHasCountedTheFiles(Files, i64),
    NeverCounted(Files),
    NoSeeders(i64),
    NoLeechers(i64),
}

impl Kind {
    const fn fate(self) -> Fate {
        match self {
            Self::Blocked | Self::BlockedAndSaved => Fate::IsBlocked,
            Self::Elsewhere(_) => Fate::IsKnownElsewhere,
            Self::New
            | Self::FilesThatWeWouldSaveNow(_)
            | Self::NoFiles(_)
            | Self::NobodyHasCountedTheFiles(..) => Fate::AsksPeers,
            Self::NeverCounted(_) | Self::NoSeeders(_) | Self::NoLeechers(_) => Fate::AsksForCounts,
            Self::Complete(_, age) | Self::TooManyFiles(age) => {
                if age <= OLD_AFTER {
                    Fate::IsKnown
                } else {
                    Fate::AsksForCounts
                }
            }
        }
    }

    fn row(self) -> Row {
        let some_files = i64::try_from(FILES_SAVED).expect("a small number");
        let complete = Row {
            files: Files::Single,
            number: Maybe::None,
            seeders: true,
            leechers: true,
            age: Maybe::Some(0),
        };
        let with = |files: Files, age: i64| Row {
            files,
            number: match files {
                Files::Nothing | Files::Single => Maybe::None,
                Files::Several => Maybe::Some(some_files + 4),
                Files::TooMany => Maybe::Some(some_files + 1),
            },
            age: Maybe::Some(age),
            ..complete
        };
        match self {
            Self::New | Self::Blocked | Self::BlockedAndSaved | Self::Elsewhere(_) => complete,
            Self::Complete(files, age) => with(files, age),
            Self::TooManyFiles(age) => with(Files::TooMany, age),
            Self::FilesThatWeWouldSaveNow(age) => Row {
                number: Maybe::Some(some_files),
                ..with(Files::TooMany, age)
            },
            Self::NoFiles(age) => with(Files::Nothing, age),
            Self::NobodyHasCountedTheFiles(files, age) => Row {
                number: Maybe::None,
                ..with(files, age)
            },
            Self::NeverCounted(files) => Row {
                seeders: false,
                leechers: false,
                age: Maybe::None,
                ..with(files, 0)
            },
            Self::NoSeeders(age) => Row {
                seeders: false,
                ..with(Files::Single, age)
            },
            Self::NoLeechers(age) => Row {
                leechers: false,
                ..with(Files::Single, age)
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Batch {
    hashes: Vec<Kind>,
    /// Which hash is at each place.
    places: Vec<usize>,
    trouble: Trouble,
    turned: bool,
}

fn batch(g: &mut Source) -> Batch {
    let number = g.draw(&gens::int(1..=HASHES));
    let hashes = (0..number).map(|_| kind(g)).collect();
    let trouble = g.draw(&gens::int(0..=11usize));
    Batch {
        hashes,
        places: g.draw(&gens::vec(gens::int(0..=number - 1)).len(1..=PLACES)),
        trouble: match trouble {
            0 => Trouble::FilterFails,
            1 => Trouble::FilterLies,
            2 => Trouble::LookupFails,
            3 => Trouble::OtherHashFails,
            _ => Trouble::NoTrouble,
        },
        turned: g.draw(&gens::bool()),
    }
}

fn kind(g: &mut Source) -> Kind {
    // Around the moment at which they are old, or much older.
    let age = match g.draw(&gens::int(0..=OLD_AFTER + 3)) {
        age if age <= OLD_AFTER + 2 => age,
        _ => 1_000_000_007,
    };
    let is_first = g.draw(&gens::bool());
    match g.draw(&gens::int(0..=11usize)) {
        0 => Kind::New,
        1 => Kind::Blocked,
        2 => Kind::BlockedAndSaved,
        3 => Kind::Elsewhere(is_first),
        4 | 5 => Kind::Complete(
            if is_first {
                Files::Single
            } else {
                Files::Several
            },
            age,
        ),
        6 => Kind::TooManyFiles(age),
        7 => Kind::FilesThatWeWouldSaveNow(age),
        8 => Kind::NoFiles(age),
        9 => Kind::NobodyHasCountedTheFiles(
            if is_first {
                Files::Several
            } else {
                Files::TooMany
            },
            age,
        ),
        10 => Kind::NeverCounted(if is_first {
            Files::Single
        } else {
            Files::TooMany
        }),
        _ if is_first => Kind::NoSeeders(age),
        _ => Kind::NoLeechers(age),
    }
}

/// Without one of its places, or without the trouble.
fn shrink(batch: &Batch, visit: &mut dyn FnMut(Batch) -> ControlFlow<()>) -> ControlFlow<()> {
    if batch.trouble != Trouble::NoTrouble {
        visit(Batch {
            trouble: Trouble::NoTrouble,
            ..batch.clone()
        })?;
    }
    if batch.places.len() > 1 {
        for place in 0..batch.places.len() {
            let mut shorter = batch.clone();
            shorter.places.remove(place);
            visit(shorter)?;
        }
    }
    ControlFlow::Continue(())
}

/// What has to become of the batch. Only the fields of the counters that say what became of a
/// place are filled.
fn expected(batch: &Batch) -> Outcome {
    let mut outcome = Outcome {
        peers: Vec::new(),
        counts: Vec::new(),
        left: DhtInfoHashTriageStats::default(),
    };
    let left = &mut outcome.left;
    for (place, hash) in batch.places.iter().enumerate() {
        left.dequeued += 1;
        if batch.places[..place].contains(hash) {
            left.input_duplicates_dropped += 1;
            continue;
        }
        let fate = batch.hashes[*hash].fate();
        match (batch.trouble, fate) {
            (Trouble::FilterFails, _) => left.filter_failure_dropped += 1,
            (Trouble::FilterLies, _) => left.filter_contract_dropped += 1,
            (_, Fate::IsBlocked) => left.blocked += 1,
            (Trouble::LookupFails, _) => left.lookup_failure_dropped += 1,
            // Then it looks like a new one. The save notices later that we have it.
            (Trouble::OtherHashFails, Fate::IsKnownElsewhere) | (_, Fate::AsksPeers) => {
                left.new += 1;
                outcome.peers.push(place);
            }
            (_, Fate::AsksForCounts) => {
                left.scraped += 1;
                outcome.counts.push(place);
            }
            (_, Fate::IsKnown) => left.known += 1,
            (_, Fate::IsKnownElsewhere) => left.known_other_name += 1,
        }
    }
    outcome
}

/// The same fields as [`expected`].
fn what_became_of_the_places(stats: DhtInfoHashTriageStats) -> DhtInfoHashTriageStats {
    DhtInfoHashTriageStats {
        batches: 0,
        filter_calls: 0,
        filter_failures: 0,
        filter_hashes_returned: 0,
        lookup_calls: 0,
        lookup_failures: 0,
        other_hash_lookup_failures: 0,
        unknown_filtered_hashes_dropped: 0,
        ..stats
    }
}

/// Has the real triage sort out the batch, and says what became of it.
async fn sort_out(world: &World, batch: &Batch, number: u64) -> anyhow::Result<Outcome> {
    let mut hashes: Vec<Id20> = Vec::new();
    for (index, kind) in batch.hashes.iter().enumerate() {
        let hash = hash_of(&format!("{index} of batch {number}"));
        hashes.push(hash);
        match kind {
            Kind::New => {}
            Kind::Elsewhere(is_v2) => world.save_elsewhere(hash, *is_v2).await?,
            Kind::Blocked => world.block(hash).await?,
            Kind::BlockedAndSaved => {
                world.block(hash).await?;
                world.save(hash, &kind.row()).await?;
            }
            _ => world.save(hash, &kind.row()).await?,
        }
    }
    let places: Vec<_> = batch.places.iter().map(|hash| hashes[*hash]).collect();
    world
        .sort_out(&places, batch.trouble, batch.turned, Mistake::None)
        .await
}

fn judge(batch: &Batch, mut became: Outcome) -> Result<Seen, Refusal> {
    let second_fails = became.left.other_hash_lookup_failures > 0;
    became.left = what_became_of_the_places(became.left);
    let expected = expected(batch);
    let reason = if became.peers != expected.peers {
        "other hashes go to their peers"
    } else if became.counts != expected.counts {
        "other hashes go for their counts"
    } else {
        "a hash left for another reason"
    };
    if became != expected {
        let shown = format!("{became:?}, and not {expected:?}");
        return Err(Refusal::new(reason, shown));
    }
    let mut seen = Seen::nothing();
    let left = &became.left;
    seen.mark(!became.peers.is_empty(), "peers are asked");
    seen.mark(!became.counts.is_empty(), "counts are asked for");
    seen.mark(left.input_duplicates_dropped > 0, "a hash comes twice");
    seen.mark(left.blocked > 0, "a hash is blocked");
    seen.mark(left.known > 0, "a hash is known");
    seen.mark(left.known_other_name > 0, "a hash is known elsewhere");
    seen.mark(left.filter_failure_dropped > 0, "the filter fails");
    seen.mark(left.filter_contract_dropped > 0, "the filter lies");
    seen.mark(left.lookup_failure_dropped > 0, "the lookup fails");
    seen.mark(second_fails, "the second lookup fails");
    Ok(seen)
}

#[test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
fn each_hash_of_a_batch_goes_where_it_has_to() {
    let batches = std::env::var("BITMAGNET_TRIAGE_BATCHES")
        .map_or(150, |number| number.parse().expect("a number of batches"));
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("a runtime");
    let world = Arc::new(runtime.block_on(World::start("triage_batches")));
    let number = std::sync::atomic::AtomicU64::new(0);
    let config = Config::default()
        .name("triage_batches")
        .seed(20_261_225)
        .tests(batches)
        .timeout(Duration::from_secs(300))
        .no_regressions();
    let batches = batch.with_shrink(shrink);
    let report = bitmagnet_campaign::run(&config, batches, |batch: Batch| {
        // Its hashes are new to the database, also while a failure is made smaller.
        let number = number.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let became = runtime.block_on(sort_out(&world, &batch, number));
        judge(
            &batch,
            became.map_err(|error| Refusal::from_message(format!("{error:#}")))?,
        )
    });
    let labels = [
        "peers are asked",
        "counts are asked for",
        "a hash comes twice",
        "a hash is blocked",
        "a hash is known",
        "a hash is known elsewhere",
        "the filter fails",
        "the filter lies",
        "the lookup fails",
        "the second lookup fails",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
    let world = Arc::into_inner(world).expect("nothing uses it any more");
    runtime.block_on(world.database.drop());
}

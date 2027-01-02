//! One job for each outcome, and workers that get an outcome wrong.
//!
//! The broken workers are written by hand in SQL. Each must be rejected for
//! what it did, and the same worker without its fault must pass.

use std::cell::Cell;
use std::collections::BTreeSet;

use bitmagnet_campaign::Refusal;
use bitmagnet_commit_trace::process_torrent::UNOBSERVED;
use bitmagnet_commit_trace::reader::{Campaign, Expected as Covers, Reason, Verdict};
use bitmagnet_queue::{
    insert_job_idempotent_with_executor, process_torrent_job, ProcessTorrentParams, QueueJobOptions,
};
use serde_json::Value;

use crate::scenario::{Details, Hint, Job, Kind, Row, Scenario, Title, Torrent};
use crate::settlement::{Around, Fate, Objection, Polled, Settled};
use crate::{has_torrent, judge, reprocess, settlement, store, unlisted, Judged, Sides};

fn torrent(name: &str) -> Torrent {
    Torrent {
        name: vec![name.to_owned()],
        size: 700_000_000,
        status: "single",
        files: Vec::new(),
        published: false,
        seeders: None,
        hint: None,
        rows: Vec::new(),
        tagged: false,
        banned: false,
    }
}

/// A torrent that is hinted to be a movie, which `content` names.
fn hinted(name: &str, content: Option<(&'static str, &str)>) -> Torrent {
    let content = content.map(|(source, id)| (source, id.to_owned()));
    Torrent {
        hint: Some(Hint {
            content_type: "movie",
            content,
            episodes: None,
            languages: None,
            video_resolution: None,
            video_source: None,
            video_codec: None,
            video_3d: None,
            video_modifier: None,
            release_group: None,
        }),
        ..torrent(name)
    }
}

/// One with a hint that the worker does not take.
fn refused(name: &str) -> Torrent {
    let mut torrent = hinted(name, None);
    let hint = torrent.hint.as_mut().expect("just made");
    hint.video_source = Some("bogus");
    torrent
}

fn scenario(torrents: Vec<Torrent>, sole: bool) -> Scenario {
    Scenario {
        // The database cannot find this one by its IMDb id, and TMDB can.
        titles: vec![Title {
            id: 650,
            kind: Kind::Movie,
            name: "Stalker",
            original_name: "Stalker",
            year: Some(1999),
            local: true,
            tmdb: true,
            details: Details::default(),
        }],
        torrents,
        job: Job {
            sole,
            priority: 10,
            flags: [Some(true), None, None],
            ..Job::default()
        },
        salt: 0x5e77_1e00,
    }
}

/// Two of the three disagree about the movie that they share.
fn clashing(sole: bool) -> Scenario {
    let torrents = vec![
        hinted("Stalker.1999.1080p.mkv", Some(("tmdb", "650"))),
        hinted("Stalker.1999.720p.mkv", Some(("imdb", "tt0000650"))),
        torrent("It.2021.mkv"),
    ];
    scenario(torrents, sole)
}

#[test]
#[ignore = "needs BITMAGNET_JOB_ORACLE and POSTGRES_DSN"]
fn each_outcome_is_a_run_of_the_model() {
    let sides = Sides::start();
    let calm = Around::default();
    let with_missing = |mut scenario: Scenario| {
        scenario.job.missing = Some(true);
        scenario
    };
    let one = || torrent("It.2021.mkv");
    let mut named_twice = scenario(vec![refused("Matrix.mkv"), one()], true);
    named_twice.job.repeats = true;
    let mut refused_beside_a_clash = clashing(true);
    refused_beside_a_clash.torrents[2] = refused("Matrix.mkv");
    let cases = [
        (
            "processed",
            scenario(vec![one()], true),
            calm,
            Fate::Processed,
        ),
        ("split", clashing(true), calm, Fate::Split),
        (
            "split beside a child that waits already",
            clashing(true),
            Around {
                child_waits: true,
                ..calm
            },
            Fate::Split,
        ),
        (
            "split at the second attempt",
            clashing(true),
            Around {
                commit_fails: true,
                ..calm
            },
            Fate::Split,
        ),
        (
            "split with a missing torrent",
            with_missing(clashing(true)),
            calm,
            Fate::Split,
        ),
        ("left to Go", clashing(false), calm, Fate::LeftToGo),
        (
            "left to Go for one torrent",
            scenario(vec![one(), refused("Matrix.mkv")], false),
            calm,
            Fate::LeftToGo,
        ),
        (
            "failed for good",
            scenario(vec![refused("Matrix.mkv")], true),
            calm,
            Fate::FailedForGood,
        ),
        // The refused one fails for good too, in a job of its own.
        (
            "split in two",
            scenario(vec![one(), refused("Matrix.mkv")], true),
            calm,
            Fate::Split,
        ),
        // The new job names it once, so it is the one that waits (EPHYRA_REPLAY 20261223:352).
        (
            "split in two with a torrent named twice",
            named_twice,
            Around {
                child_waits: true,
                ..calm
            },
            Fate::Split,
        ),
        ("split twice", refused_beside_a_clash, calm, Fate::Split),
        (
            "failed in part",
            with_missing(scenario(vec![one()], true)),
            calm,
            Fate::Processed,
        ),
        (
            "put off",
            with_missing(scenario(vec![], true)),
            calm,
            Fate::PutOff,
        ),
        (
            "put off beside Go",
            with_missing(scenario(vec![], false)),
            calm,
            Fate::PutOff,
        ),
    ];
    let mut campaign = Campaign::default();
    for (name, scenario, around, fate) in cases {
        // `campaigns.txt` lists each of these runs, for the `spock` binary.
        let run = format!(
            "{}-{name}",
            if scenario.job.sole {
                "generated"
            } else {
                "generated_beside_go"
            }
        );
        let run = run.replace(' ', "-").to_lowercase();
        let judged = judge(&sides, &run, &scenario, around, &|| sides.poll(&scenario));
        assert_eq!(judged.expected.fate, fate, "{name}");
        assert!(!judged.expected.excluded, "{name}");
        assert!(judged.wrong.is_empty(), "{name}: {:#?}", judged.wrong);
        campaign.add(name, &judged.rust.verdict.expect("not excluded"));
    }
    campaign.finish(&Covers {
        seen: &[
            "carve",
            "crash",
            "enqueue",
            "leave",
            "persist",
            "polled",
            "settle",
            "split_or_fail",
        ],
        // A commit that fails a job, or puts it off, is a line without a name.
        inferred: &["classify", "reject"],
        // Only a broken worker owes an insert or publishes one early. Nothing changes
        // meanwhile, and PostgreSQL takes every write.
        not_taken: &[
            "change",
            "fail_to_persist",
            "insert_owed",
            "publish",
            "publish_nothing",
            "refused_write",
        ],
        unobserved: UNOBSERVED,
    });
}

// Keep the three torrents present even when the page names just one. Only the
// ordinal hashes change, so the two modes and each case have separate filters.
fn page(mut child: reprocess::Child, salt: i64, sole: bool) -> Scenario {
    let mut movie = torrent("It.2021.mkv");
    movie.rows.push(Row::Unmatched(Some("movie")));
    let mut unknown = torrent("The.Matrix.1999.1080p.mkv");
    unknown.rows.push(Row::Unmatched(None));
    let orphan = torrent("Stalker.1999.1080p.mkv");
    let mut page = scenario(vec![movie, unknown, orphan], sole);
    page.salt = salt;
    let hashes = child.payload["InfoHashes"].as_array_mut().expect("a page");
    assert!(!hashes.is_empty());
    let mut members = BTreeSet::new();
    for hash in hashes {
        let ordinal = hash.as_str().expect("an ordinal hash");
        let at = (0..page.torrents.len())
            .find(|i| format!("{:040}", i + 1) == ordinal)
            .expect("an ordinal in the fixture");
        assert!(members.insert(at), "a repeated hash");
        *hash = Value::String(page.info_hash(at));
    }
    let apis = child.payload["ClassifierFlags"]["apis_enabled"].as_bool();
    page.job = Job {
        members: Some(members),
        rematch: child.payload["ClassifyMode"] == 1,
        flags: [None, apis, None],
        priority: child.priority,
        sole,
        ..Job::default()
    };
    let sent: Value = serde_json::from_str(&page.payload()).expect("the page payload");
    assert_eq!(sent, child.payload, "{}: page payload", child.name);
    page
}

#[test]
#[ignore = "needs BITMAGNET_JOB_ORACLE and POSTGRES_DSN"]
fn reprocess_page_jobs() {
    let sides = Sides::start();
    for sole in [false, true] {
        for (index, child) in (0..).zip(reprocess::children()) {
            let salt = 0x5e77_2000 + if sole { 3 } else { 0 } + index;
            let scenario = page(child, salt, sole);
            // Without a handler call the oracle gives the original, seeded rows.
            let before = sides.ask_go(&scenario, &[]).committed;
            let Judged {
                expected,
                rust,
                wrong,
                ..
            } = judge(
                &sides,
                &unlisted(&scenario),
                &scenario,
                Around::default(),
                &|| sides.poll(&scenario),
            );
            assert_eq!(expected.fate, Fate::Processed);
            assert!(expected.others.is_none() && !expected.excluded);
            assert_eq!(rust.fate, Fate::Processed);
            assert!(wrong.is_empty(), "case {index}, sole={sole}: {wrong:#?}");
            assert!(matches!(rust.verdict, Some(Verdict::Conforms(_))));
            assert!(rust.run.committed["queue_jobs"].is_empty());
            if scenario.job.flags[1] == Some(false) {
                assert!(rust.run.asked.is_empty());
            }

            // The model sees only the requested hashes. Independently compare
            // the others, even if the two implementations were to agree.
            let after = sides.runtime.block_on(store::read(&sides.rust_db, ""));
            let requested = scenario.requested();
            for hash in scenario.info_hashes() {
                assert!(has_torrent(&after, &hash));
                if requested.contains(&hash) {
                    assert!(settlement::filed(&after, &hash).is_some(), "unfiled member");
                } else {
                    for table in ["torrents", "torrent_contents", "torrents_torrent_sources"] {
                        let same = |row: &&String| row.contains(&hash);
                        assert!(
                            before[table]
                                .iter()
                                .filter(same)
                                .eq(after[table].iter().filter(same)),
                            "nonmember changed in {table}"
                        );
                    }
                }
            }
            println!("Replayed reprocess case {index} sole={sole}");
        }
    }
}

/// The worker deletes a torrent whatever else its job names, unless the whole job
/// is Go's.
#[test]
#[ignore = "needs BITMAGNET_JOB_ORACLE and POSTGRES_DSN"]
fn a_deletion_does_not_depend_on_its_neighbours() {
    let sides = Sides::start();
    let doomed = || Torrent {
        banned: true,
        ..torrent("It.2021.mkv")
    };
    let alone = |sole| scenario(vec![doomed()], sole);
    let beside = |other: Torrent, sole| scenario(vec![doomed(), other], sole);
    let beside_missing = |sole| {
        let mut scenario = alone(sole);
        scenario.job.missing = Some(false);
        scenario
    };
    let beside_two_that_clash = |sole| {
        let mut scenario = clashing(sole);
        scenario.torrents[2] = doomed();
        scenario
    };
    let good = || torrent("It.2021.mkv");
    let odd = || refused("Matrix.mkv");
    let cases = [
        ("alone", alone(true), Fate::Processed),
        ("alone, with Go", alone(false), Fate::Processed),
        ("beside a good one", beside(good(), true), Fate::Processed),
        (
            "beside a missing one",
            beside_missing(true),
            Fate::Processed,
        ),
        (
            "beside a missing one, with Go",
            beside_missing(false),
            Fate::Processed,
        ),
        ("beside a refused one", beside(odd(), true), Fate::Split),
        ("in a split", beside_two_that_clash(true), Fate::Split),
        ("beside one for Go", beside(odd(), false), Fate::LeftToGo),
        (
            "beside two for Go",
            beside_two_that_clash(false),
            Fate::LeftToGo,
        ),
    ];
    let own_hashes = |salt: i64, mut scenario: Scenario| {
        // What one case blocks must not be known to the next.
        scenario.salt += salt + 1;
        scenario
    };
    for ((name, scenario, fate), salt) in cases.into_iter().zip(0..) {
        let scenario = own_hashes(salt, scenario);
        let Judged {
            expected,
            rust: settled,
            wrong,
            ..
        } = judge(
            &sides,
            &unlisted(&scenario),
            &scenario,
            Around::default(),
            &|| sides.poll(&scenario),
        );
        assert_eq!(expected.fate, fate, "{name}");
        assert!(wrong.is_empty(), "{name}: {wrong:#?}");
        let deletes = fate != Fate::LeftToGo;
        assert!(
            matches!(settled.verdict, Some(Verdict::Conforms(_))),
            "{name}"
        );
        let left = sides.runtime.block_on(store::read(&sides.rust_db, ""));
        let at = scenario.torrents.iter().position(|t| t.banned);
        let doomed = scenario.info_hash(at.expect("one to delete"));
        assert_eq!(!has_torrent(&left, &doomed), deletes, "{name}");
    }

    // A worker that does what Go does: it reports success, and deletes nothing.
    let scenario = own_hashes(100, alone(true));
    let poll = || by_hand(&sides, &scenario, ByHand::SettlesOnly);
    let Judged {
        rust: settled,
        wrong,
        ..
    } = judge(
        &sides,
        &unlisted(&scenario),
        &scenario,
        Around::default(),
        &poll,
    );
    assert_eq!(
        refusal(&settled.objections),
        Some((POLL, &Reason::NotEnabled)),
        "{wrong:#?}"
    );
    let still_there = |wrong: &Refusal| {
        wrong.reason() == "Go and Rust differ in torrents" && wrong.to_string().contains("  rust: ")
    };
    assert!(wrong.iter().any(still_there), "{wrong:#?}");
}

/// The poll is a trace's third line: before it come the empty queue and the job.
const POLL: u32 = 3;

/// What a worker written by hand does with the job that it claims.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ByHand {
    Splits,
    DelaysChildren,
    MovesWaitingChild,
    RetriesImmediately,
    LosesAChild,
    LosesTheFlags,
    /// Replaces a multi-torrent job with a single child carrying all parent hashes.
    SelfReproducingSplit,
    /// It commits before it queues the children.
    SettlesFirst,
    GivesBack,
    Fails,
    SettlesOnly,
}

/// One poll of that worker. It reports what it was asked to do, not its fault.
fn by_hand(sides: &Sides, scenario: &Scenario, how: ByHand) -> Polled {
    sides.runtime.block_on(async {
        let mut tx = sides.rust_db.begin().await.expect("begin");
        let id: String = sqlx::query_scalar(
            "SELECT id FROM queue_jobs WHERE status = 'pending' \
             ORDER BY priority, run_after LIMIT 1 FOR UPDATE",
        )
        .fetch_one(&mut *tx)
        .await
        .expect("claim the job");
        if how == ByHand::GivesBack {
            tx.rollback().await.expect("roll back");
            return Ok(Some((Fate::LeftToGo, "by hand".to_owned())));
        }
        if how == ByHand::Fails {
            sqlx::query(
                "UPDATE queue_jobs SET status = 'failed', ran_at = now(), \
                 error = 'by hand' WHERE id = $1",
            )
            .bind(&id)
            .execute(&mut *tx)
            .await
            .expect("fail the job");
            tx.commit().await.expect("commit");
            return Ok(Some((Fate::FailedForGood, "by hand".to_owned())));
        }
        if how == ByHand::RetriesImmediately {
            sqlx::query(
                "UPDATE queue_jobs SET status = 'retry', ran_at = now(), run_after = now(), \
                 error = 'job failed to process: missing 1 info hashes' WHERE id = $1",
            )
            .bind(&id)
            .execute(&mut *tx)
            .await
            .expect("retry with no backoff");
            tx.commit().await.expect("commit");
            return Ok(Some((Fate::PutOff, String::new())));
        }
        if how == ByHand::MovesWaitingChild {
            // Still eligible. Neither the status nor the outcome will tell.
            let moved = sqlx::query(
                "UPDATE queue_jobs SET run_after = run_after - interval '1 hour' WHERE id <> $1",
            )
            .bind(&id)
            .execute(&mut *tx)
            .await
            .expect("change the waiting child");
            assert_eq!(moved.rows_affected(), 1);
        }
        const SETTLE: &str =
            "UPDATE queue_jobs SET status = 'processed', ran_at = now() WHERE id = $1";
        if [ByHand::SettlesFirst, ByHand::SettlesOnly].contains(&how) {
            let settle = sqlx::query(SETTLE).bind(&id).execute(&mut *tx);
            settle.await.expect("settle the job");
            tx.commit().await.expect("commit");
            if how == ByHand::SettlesOnly {
                return Ok(Some((Fate::Processed, String::new())));
            }
            tx = sides.rust_db.begin().await.expect("begin");
        }
        let mut request = scenario.clone();
        if how == ByHand::LosesTheFlags {
            request.job.flags = [None; 3];
        }
        let mut hashes = scenario.requested();
        if how == ByHand::LosesAChild {
            hashes.pop();
        }
        let groups: Vec<Vec<String>> = if how == ByHand::SelfReproducingSplit {
            vec![hashes]
        } else {
            hashes.into_iter().map(|hash| vec![hash]).collect()
        };
        for group in groups {
            let params: ProcessTorrentParams =
                serde_json::from_str(&request.republished(&group)).expect("a payload");
            let mut options = QueueJobOptions::default().with_priority(scenario.job.priority);
            if how == ByHand::DelaysChildren {
                options = options.with_delay(std::time::Duration::from_secs(86_400));
            }
            let child = process_torrent_job(&params, options).expect("a job");
            insert_job_idempotent_with_executor(&mut *tx, &child)
                .await
                .expect("queue a child");
        }
        if how != ByHand::SettlesFirst {
            let settle = sqlx::query(SETTLE).bind(&id).execute(&mut *tx);
            settle.await.expect("settle the job");
        }
        tx.commit().await.expect("commit");
        Ok(Some((Fate::Split, String::new())))
    })
}

/// The scenario's job at the hands of that worker. The real one runs whatever is
/// queued after it.
fn settled_by_hand(sides: &Sides, scenario: &Scenario, how: ByHand) -> Settled {
    let first = Cell::new(true);
    let poll = || {
        if first.replace(false) {
            by_hand(sides, scenario, how)
        } else {
            sides.poll(scenario)
        }
    };
    let around = Around {
        child_waits: how == ByHand::MovesWaitingChild,
        ..Around::default()
    };
    judge(sides, &unlisted(scenario), scenario, around, &poll).rust
}

/// The line and the reason of the model's refusal, if it is among `objections`.
fn refusal(objections: &[Objection]) -> Option<(u32, &Reason)> {
    objections.iter().find_map(|objection| match objection {
        Objection::Model { refusal, .. } => Some((refusal.line, &refusal.reason)),
        _ => None,
    })
}

/// The torrents that queued jobs name.
fn named(rows: &[String]) -> BTreeSet<String> {
    let rows = rows
        .iter()
        .map(|row| -> serde_json::Value { serde_json::from_str(row).expect("a row") });
    rows.map(|row| {
        row["payload"]["InfoHashes"][0]
            .as_str()
            .expect("a hash")
            .to_owned()
    })
    .collect()
}

#[test]
#[ignore = "needs BITMAGNET_JOB_ORACLE and POSTGRES_DSN"]
fn broken_workers_are_rejected_for_what_they_do() {
    let sides = Sides::start();
    let split = clashing(true);
    let last = split.requested().pop().expect("a torrent");

    // Without a fault, the worker written by hand is as good as the real one.
    let fine = settled_by_hand(&sides, &split, ByHand::Splits);
    assert_eq!(fine.objections, []);
    let beside_go = clashing(false);
    let fine = settled_by_hand(&sides, &beside_go, ByHand::GivesBack);
    assert_eq!(fine.objections, []);

    let mut missing = scenario(vec![], true);
    missing.job.missing = Some(true);
    for (job, fault, message) in [
        (
            &split,
            ByHand::DelaysChildren,
            "a new job is not due after the poll",
        ),
        (
            &split,
            ByHand::MovesWaitingChild,
            "the worker moved a waiting job",
        ),
        (
            &missing,
            ByHand::RetriesImmediately,
            "a first retry does not wait for its backoff",
        ),
    ] {
        let wrong = settled_by_hand(&sides, job, fault).objections;
        let [Objection::Schedule(reason, _)] = &wrong[..] else {
            panic!("{fault:?}: {wrong:#?}");
        };
        assert_eq!(*reason, message);
    }

    // A child is missing: the queue lacks it, and the split is no step of the model.
    let lost = settled_by_hand(&sides, &split, ByHand::LosesAChild).objections;
    let [Objection::Queue {
        missing,
        unexpected,
    }, Objection::Model { .. }] = &lost[..]
    else {
        panic!("{lost:#?}");
    };
    assert_eq!(
        (named(missing), unexpected.len()),
        (BTreeSet::from([last]), 0)
    );
    let fields = Reason::fields(["active", "rows"]);
    assert_eq!(refusal(&lost), Some((POLL, &fields)));

    // Wrong flags: the model has no flags, so only the rows of the queue tell.
    let flags = settled_by_hand(&sides, &split, ByHand::LosesTheFlags).objections;
    let [Objection::Queue {
        missing,
        unexpected,
    }] = &flags[..]
    else {
        panic!("{flags:#?}");
    };
    assert_eq!(named(missing), named(unexpected));
    assert_eq!(missing.len(), 3);
    let has_flags = |rows: &[String]| rows.iter().all(|row| row.contains("local_search_enabled"));
    assert!(has_flags(missing) && !has_flags(unexpected));

    // Self-reproducing split: queues the whole parent again instead of smaller children.
    let self_repro = settled_by_hand(&sides, &split, ByHand::SelfReproducingSplit).objections;
    assert!(
        self_repro
            .iter()
            .any(|o| matches!(o, Objection::Queue { .. })),
        "{self_repro:#?}"
    );
    assert!(refusal(&self_repro).is_some(), "{self_repro:#?}");

    // Settled early: the database ends as it should, so only the order tells.
    let early = settled_by_hand(&sides, &split, ByHand::SettlesFirst).objections;
    assert!(matches!(early[..], [Objection::Model { .. }]), "{early:#?}");
    assert_eq!(refusal(&early), Some((POLL, &Reason::NotEnabled)));

    // Failed, where the job is Go's to take.
    let failed = settled_by_hand(&sides, &beside_go, ByHand::Fails).objections;
    let [Objection::Reply {
        expected, found, ..
    }, Objection::Job(columns), Objection::Model { .. }] = &failed[..]
    else {
        panic!("{failed:#?}");
    };
    assert_eq!((*expected, *found), (Fate::LeftToGo, Fate::FailedForGood));
    let columns: BTreeSet<_> = columns.iter().filter_map(|c| c.split(':').next()).collect();
    assert_eq!(columns, BTreeSet::from(["error", "ran_at", "status"]));
    let fields = Reason::fields(["active", "failed", "rows"]);
    assert_eq!(refusal(&failed), Some((POLL, &fields)));

    // Refused, whatever it is: a job that can be split, and one that is as good as any.
    for (scenario, fate) in [
        (split, Fate::Split),
        (
            scenario(vec![torrent("It.2021.mkv")], true),
            Fate::Processed,
        ),
        (
            scenario(vec![torrent("It.2021.mkv")], false),
            Fate::Processed,
        ),
    ] {
        let idle = settled_by_hand(&sides, &scenario, ByHand::GivesBack).objections;
        let reply = idle.iter().find_map(|objection| match objection {
            Objection::Reply {
                expected, found, ..
            } => Some((*expected, *found)),
            _ => None,
        });
        assert_eq!(reply, Some((fate, Fate::LeftToGo)), "{idle:#?}");
        assert_eq!(refusal(&idle), Some((POLL, &Reason::NotEnabled)));
    }
}

//! What single files leave behind.

use std::future::pending;
use std::time::Duration;

use bitmagnet_importer::{import, Settings, Verdict};
use futures::stream;
use serde_json::{json, Value};
use sqlx::postgres::PgPoolOptions;

use super::commit_proxy::Fate;
use super::database::{Database, Saved, REFUSED};
use super::importer::{Importer, Stop};

fn settings() -> Settings {
    Settings::new("test".to_owned())
}

/// Imports a file, and returns its answer.
async fn load(database: &Database, settings: Settings, file: &str) -> (Verdict, Vec<String>) {
    let mut said = Vec::new();
    // Where a piece ends doesn't matter.
    let pieces = stream::iter(file.as_bytes().chunks(7).map(Ok));
    let say = |line| said.push(line);
    let verdict = import(pieces, pending(), pending(), settings, &database.pool, say).await;
    (verdict, said)
}

fn complete(saved: u64) -> Verdict {
    Verdict {
        saved,
        refused: 0,
        unknown: 0,
        goes_on_from: None,
    }
}

/// A line with this torrent and these fields.
fn line(torrent: u64, fields: &Value) -> String {
    let mut line = json!({
        "infoHash": format!("{torrent:040x}"),
        "name": format!("torrent {torrent}"),
        "size": torrent,
        "source": "test",
    });
    let fields = fields.as_object().expect("fields").clone();
    line.as_object_mut().expect("an object").extend(fields);
    format!("{line}\n")
}

/// One snapshot of everything an import can write. This fixture has no other writer or
/// savepoints. Compare the inserting transactions for equality only, never for order.
async fn everything(database: &Database) -> Vec<Value> {
    let tables = [
        "torrent_sources",
        "torrents",
        "torrent_hints",
        "torrents_torrent_sources",
        "queue_jobs",
    ];
    let union = tables
        .map(|table| {
            format!(
                "SELECT '{table}' COLLATE \"C\" AS in_table, xmin::text AS writer, \
                 to_jsonb(t) AS contents FROM {table} AS t"
            )
        })
        .join(" UNION ALL ");
    database
        .rows(&format!("{union} ORDER BY in_table, contents"))
        .await
}

/// Each successful group in this case adds one job. All its new row versions must
/// belong to that same transaction, including updates whose values might look the same.
fn one_commit(before: &[Value], after: &[Value], tables: &[&str]) {
    let changes: Vec<_> = after.iter().filter(|row| !before.contains(row)).collect();
    let written: Vec<_> = changes
        .iter()
        .map(|row| row["in_table"].as_str().expect("table"))
        .collect();
    assert_eq!(written, tables, "the expected row versions");
    let job = changes
        .iter()
        .find(|row| row["in_table"] == "queue_jobs")
        .expect("the new job");
    let writer = job["writer"].as_str().expect("the job's transaction");
    assert!(
        before.iter().all(|row| row["writer"] != writer),
        "the retry has a new transaction"
    );
    for row in changes {
        assert_eq!(
            row["writer"], writer,
            "commit the change and its job together in {}",
            row["in_table"]
        );
    }
}

/// Only the named torrents, in one job with the corresponding fingerprint.
fn job<const N: usize>(torrents: [u64; N]) -> Value {
    let hashes = torrents.map(|n| format!("{n:040x}"));
    let payload = json!({ "InfoHashes": hashes.as_slice() });
    json!({
        "queue": "process_torrent",
        "status": "pending",
        "priority": 20,
        "payload": payload,
        "fingerprint": bitmagnet_queue::fingerprint("process_torrent", &payload.to_string()),
    })
}

async fn jobs(database: &Database) -> Vec<Value> {
    database
        .rows(
            "SELECT queue, status, priority, payload, fingerprint FROM queue_jobs \
               ORDER BY payload -> 'InfoHashes'",
        )
        .await
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn each_field_gets_to_its_column() {
    let database = Database::copy("fields").await;
    let file = line(
        1,
        &json!({
            "private": true,
            "publishedAt": "2020-01-02T03:04:05.678+01:00",
            "contentType": "movie",
            "contentSource": "imdb",
            "contentId": "tt0123456",
            "title": "Some Film",
            "releaseYear": 1999,
            "episodes": { "1": { "2": {}, "10": {} }, "3": {} },
            "videoResolution": "V1080p",
            "videoSource": "BluRay",
            "videoCodec": "x264",
            "video3D": "V3D",
            "videoModifier": "REMUX",
            "releaseGroup": "GROUP",
        }),
    ) + &line(2, &json!({ "contentType": "music" }))
        + &line(3, &json!({}));
    let (verdict, said) = load(&database, settings(), &file).await;
    assert_eq!((verdict, said), (complete(3), vec![]));

    let rows = database.rows("SELECT key, name FROM torrent_sources").await;
    assert_eq!(rows, [json!({ "key": "test", "name": "test" })]);
    let rows = database
        .rows(
            "SELECT encode(info_hash, 'hex') AS info_hash, name, size, private, files_status, \
             files_count FROM torrents ORDER BY info_hash",
        )
        .await;
    let torrent = |torrent: u64, private: bool| {
        json!({
            "info_hash": format!("{torrent:040x}"),
            "name": format!("torrent {torrent}"),
            "size": torrent,
            "private": private,
            "files_status": "no_info",
            "files_count": null,
        })
    };
    assert_eq!(
        rows,
        [torrent(1, true), torrent(2, false), torrent(3, false)]
    );
    let rows = database
        .rows(
            "SELECT get_byte(info_hash, 19) AS torrent, content_type, content_source, content_id, \
             title, release_year, languages, episodes, video_resolution, video_source, video_codec, \
             video_3d, video_modifier, release_group FROM torrent_hints ORDER BY info_hash",
        )
        .await;
    let whole = json!({
        "torrent": 1,
        "content_type": "movie",
        "content_source": "imdb",
        "content_id": "tt0123456",
        "title": "Some Film",
        "release_year": 1999,
        "languages": [],
        "episodes": { "1": { "2": {}, "10": {} }, "3": {} },
        "video_resolution": "V1080p",
        "video_source": "BluRay",
        "video_codec": "x264",
        "video_3d": "V3D",
        "video_modifier": "REMUX",
        "release_group": "GROUP",
    });
    let mut bare = whole.clone();
    for value in bare.as_object_mut().expect("a row").values_mut() {
        *value = Value::Null;
    }
    (bare["torrent"], bare["content_type"], bare["languages"]) =
        (json!(2), json!("music"), json!([]));
    assert_eq!(rows, [whole, bare]);
    let rows = database
        .rows(
            "SELECT get_byte(info_hash, 19) AS torrent, source, import_id, seeders, leechers, \
             published_at AT TIME ZONE 'UTC' AS published, seen_count \
             FROM torrents_torrent_sources ORDER BY info_hash",
        )
        .await;
    let link = |torrent: u64, published: Value| {
        json!({
            "torrent": torrent,
            "source": "test",
            "import_id": "test",
            "seeders": null,
            "leechers": null,
            "published": published,
            "seen_count": 1,
        })
    };
    let published = json!("2020-01-02T02:04:05.678");
    let links = [
        link(1, published),
        link(2, Value::Null),
        link(3, Value::Null),
    ];
    assert_eq!(rows, links);
    assert_eq!(jobs(&database).await, [job([1, 2, 3])]);
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn without_a_job_only_the_unchanged_line_is_saved() {
    const REFUSE_JOBS: &str = "CREATE TRIGGER refuse_jobs BEFORE INSERT ON queue_jobs \
        FOR EACH ROW EXECUTE FUNCTION public.test_refuse()";
    let database = Database::copy("jobs").await;
    let hint = |title| line(1, &json!({ "contentType": "movie", "title": title }));
    let date = |year| {
        line(
            2,
            &json!({ "publishedAt": format!("{year}-01-02T03:04:05Z") }),
        )
    };
    let unchanged = line(3, &json!({}));
    let first = hint("before") + &date(2020) + &unchanged;
    assert_eq!(
        load(&database, settings(), &first).await,
        (complete(3), vec![])
    );
    let before = everything(&database).await;

    // A new torrent and source, a date alone, no change, and a hint alone.
    let file = line(4, &json!({ "source": "extra" })) + &date(2021) + &unchanged + &hint("after");
    database.run(REFUSE_JOBS).await;
    let public = Settings {
        show_database_errors: false,
        ..settings()
    };
    let (verdict, said) = load(&database, public, &file).await;
    assert_eq!(
        verdict,
        Verdict {
            refused: 3,
            ..complete(1)
        },
        "only the unchanged line can be saved"
    );
    assert_eq!(
        said,
        [1, 2, 4].map(|n| format!("line {n} refused: the database refused the line"))
    );
    assert_eq!(
        everything(&database).await,
        before,
        "the job and the changes roll back together"
    );

    // Try the same file after the queue can accept jobs again.
    database.run("DROP TRIGGER refuse_jobs ON queue_jobs").await;
    assert_eq!(
        load(&database, settings(), &file).await,
        (complete(4), vec![])
    );
    let rows = database.rows(
        "SELECT get_byte(t.info_hash, 19) AS n, l.source, h.title, \
         l.published_at AT TIME ZONE 'UTC' AS published FROM torrents t \
         JOIN torrents_torrent_sources l USING (info_hash) LEFT JOIN torrent_hints h USING (info_hash) \
         ORDER BY t.info_hash",
    ).await;
    assert_eq!(
        rows,
        [
            json!({"n": 1, "source": "test", "title": "after", "published": null}),
            json!({"n": 2, "source": "test", "title": null, "published": "2021-01-02T03:04:05"}),
            json!({"n": 3, "source": "test", "title": null, "published": null}),
            json!({"n": 4, "source": "extra", "title": null, "published": null}),
        ]
    );
    assert_eq!(jobs(&database).await, [job([1, 2, 3]), job([1, 2, 4])]);
    let after = everything(&database).await;
    let original = before
        .iter()
        .find(|r| r["in_table"] == "queue_jobs")
        .expect("the original job");
    assert!(after.contains(original), "the original job stays as it was");
    // One new source, torrent, link and job. The date and hint replace existing rows.
    assert_eq!(after.len(), before.len() + 4);

    one_commit(
        &[],
        &before,
        &[
            "queue_jobs",
            "torrent_hints",
            "torrent_sources",
            "torrents",
            "torrents",
            "torrents",
            "torrents_torrent_sources",
            "torrents_torrent_sources",
            "torrents_torrent_sources",
        ],
    );
    one_commit(
        &before,
        &after,
        &[
            "queue_jobs",
            "torrent_hints",
            "torrent_sources",
            "torrents",
            "torrents_torrent_sources",
            "torrents_torrent_sources",
        ],
    );

    // Now another try needs no job.
    database.run(REFUSE_JOBS).await;
    assert_eq!(
        load(&database, settings(), &file).await,
        (complete(4), vec![])
    );
    assert_eq!(everything(&database).await, after);
    database.drop().await;
}

/// A source date alone can change the input to classification. A worker holding
/// a retry might have read the earlier date already.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_changed_date_needs_a_job_that_waits() {
    let database = Database::copy("date").await;
    let date = |year| format!("{year}-01-02T03:04:05");
    let file = |year| line(1, &json!({ "publishedAt": date(year) + "Z" }));
    let save = async |year| {
        assert_eq!(
            load(&database, settings(), &file(year)).await,
            (complete(1), vec![]),
            "save the date in {year}"
        );
        let rows = database
            .rows(
                "SELECT encode(info_hash, 'hex') AS hash, source, published_at AT TIME ZONE 'UTC' AS date \
                 FROM torrents_torrent_sources",
            )
            .await;
        assert_eq!(
            rows,
            [json!({
                "hash": format!("{:040x}", 1),
                "source": "test",
                "date": date(year)
            })]
        );
    };
    save(2020).await;
    assert_eq!(jobs(&database).await, [job([1])]);

    // Refuse only a job actually added, not an insert that finds a waiting job.
    database
        .run(
            "CREATE TRIGGER refuse_jobs AFTER INSERT ON queue_jobs \
             FOR EACH ROW EXECUTE FUNCTION public.test_refuse()",
        )
        .await;
    let keep_waiting_job = async |year| {
        let before = everything(&database).await;
        save(year).await;
        let after = everything(&database).await;
        assert_eq!(after.len(), before.len());
        for row in before
            .iter()
            .filter(|row| row["in_table"] != "torrents_torrent_sources")
        {
            assert!(after.contains(row), "keep the waiting job and its tries");
        }
    };
    keep_waiting_job(2021).await;
    database
        .run(
            "UPDATE queue_jobs SET status = 'retry', retries = 2, max_retries = 2, \
             priority = 10, run_after = now() + interval '6 hours'",
        )
        .await;
    keep_waiting_job(2022).await;

    let hold = async || {
        let mut held = database.pool.begin().await.expect("begin");
        sqlx::query("SELECT FROM queue_jobs WHERE status = 'retry' FOR UPDATE")
            .fetch_one(&mut *held)
            .await
            .expect("hold the retry");
        held
    };
    let before = everything(&database).await;
    let held = hold().await;
    save(2022).await;
    assert_eq!(
        everything(&database).await,
        before,
        "the same date needs no job"
    );
    let public = Settings {
        show_database_errors: false,
        ..settings()
    };
    let (answer, said) = load(&database, public, &file(2023)).await;
    assert_eq!(
        answer,
        Verdict {
            refused: 1,
            ..complete(0)
        },
        "a held retry cannot cover a new date"
    );
    assert_eq!(said, ["line 1 refused: the database refused the line"]);
    assert_eq!(
        everything(&database).await,
        before,
        "roll back the date too"
    );
    held.rollback()
        .await
        .expect("release before dropping the trigger");

    database.run("DROP TRIGGER refuse_jobs ON queue_jobs").await;
    let held = hold().await;
    save(2023).await;
    let after = everything(&database).await;
    assert_eq!(after.len(), before.len() + 1);
    one_commit(&before, &after, &["queue_jobs", "torrents_torrent_sources"]);
    let old = before
        .iter()
        .find(|row| row["in_table"] == "queue_jobs")
        .expect("the retry");
    assert!(after.contains(old), "leave the original retry alone");
    let mut copy = job([1]);
    let second = format!("{}#2", copy["payload"]);
    copy["fingerprint"] = json!(bitmagnet_queue::fingerprint("process_torrent", &second));
    assert!(
        jobs(&database).await.contains(&copy),
        "a waiting copy for this torrent"
    );
    held.rollback().await.expect("let go of the retry");
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn the_same_file_again_changes_nothing_and_asks_for_nothing() {
    let database = Database::copy("again").await;
    let file = line(
        1,
        &json!({ "contentType": "movie", "episodes": { "1": { "2": {} } } }),
    ) + &line(
        2,
        &json!({ "publishedAt": "2020-01-02T03:04:05.123456789Z" }),
    );
    let (first, _) = load(&database, settings(), &file).await;
    database.run("DELETE FROM queue_jobs").await;
    let before = everything(&database).await;
    assert_eq!(before.len(), 1 + 2 + 1 + 2);
    let (second, _) = load(&database, Settings::new("later".to_owned()), &file).await;
    assert_eq!((first, second), (complete(2), complete(2)));
    assert_eq!(everything(&database).await, before);
    database.drop().await;
}

/// What Go's importer has written counts as the same too: it writes no languages as an empty list.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_torrent_that_is_there_keeps_its_row_and_its_numbers() {
    let database = Database::copy("there").await;
    database
        .run(
            "INSERT INTO torrent_sources (key, name, created_at, updated_at) \
               VALUES ('test', 'Its name', now(), now()); \
             INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at) \
               VALUES (decode(lpad('1', 40, '0'), 'hex'), 'before', 77, false, 'multi', now(), now()); \
             INSERT INTO torrent_hints (info_hash, content_type, languages, created_at, updated_at) \
               VALUES (decode(lpad('1', 40, '0'), 'hex'), 'movie', '[]', now(), now()); \
             INSERT INTO torrents_torrent_sources \
               (source, info_hash, import_id, seeders, leechers, created_at, updated_at) \
               VALUES ('test', decode(lpad('1', 40, '0'), 'hex'), 'old', 5, 6, now(), now())",
        )
        .await;
    let before = everything(&database).await;
    let file = line(1, &json!({ "private": true, "contentType": "movie" }));
    assert_eq!(load(&database, settings(), &file).await.0, complete(1));
    assert_eq!(everything(&database).await, before);

    let file = line(1, &json!({ "publishedAt": "2020-01-02T03:04:05Z" }));
    assert_eq!(load(&database, settings(), &file).await.0, complete(1));
    let rows = database
        .rows(
            "SELECT t.name, t.size, t.private, t.files_status, l.import_id, l.seeders, l.leechers, \
             l.published_at AT TIME ZONE 'UTC' AS published, \
             t.updated_at = t.created_at AS is_untouched, \
             (SELECT count(*) FROM queue_jobs) AS jobs \
             FROM torrents AS t JOIN torrents_torrent_sources AS l USING (info_hash)",
        )
        .await;
    let row = json!({
        "name": "before",
        "size": 77,
        "private": false,
        "files_status": "multi",
        "import_id": "test",
        "seeders": 5,
        "leechers": 6,
        "published": "2020-01-02T03:04:05",
        "is_untouched": true,
        "jobs": 1,
    });
    assert_eq!(rows, [row]);

    // Now only the hint is another one.
    database.run("DELETE FROM queue_jobs").await;
    let fields = json!({ "publishedAt": "2020-01-02T03:04:05Z", "contentType": "music" });
    let file = line(1, &fields);
    assert_eq!(load(&database, settings(), &file).await.0, complete(1));
    let rows = database
        .rows("SELECT content_type, (SELECT count(*) FROM queue_jobs) AS jobs FROM torrent_hints")
        .await;
    assert_eq!(rows, [json!({ "content_type": "music", "jobs": 1 })]);
    database.drop().await;
}

/// The last hint and the last entry of the source count. The torrent itself is as in its first line, as
/// one that is there keeps its row.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn of_several_lines_of_a_torrent_the_last_one_counts() {
    let database = Database::copy("several").await;
    let hint = |title: &str, year: u16| {
        json!({
            "name": format!("{title} name"),
            "contentType": "movie",
            "title": title,
            "publishedAt": format!("{year}-01-02T03:04:05Z"),
        })
    };
    let file = line(1, &hint("first", 2020))
        + &line(1, &hint("second", 2021))
        // It has no hint, so the one before it stays.
        + &line(1, &json!({ "publishedAt": "2022-01-02T03:04:05Z" }));
    let (verdict, said) = load(&database, settings(), &file).await;
    assert_eq!((verdict, said), (complete(3), vec![]));
    let rows = database
        .rows(
            "SELECT t.name, h.title, extract(year FROM l.published_at AT TIME ZONE 'UTC') AS year \
             FROM torrents AS t JOIN torrent_hints AS h USING (info_hash) \
             JOIN torrents_torrent_sources AS l USING (info_hash)",
        )
        .await;
    let row = json!({ "name": "first name", "title": "second", "year": 2022 });
    assert_eq!(rows, [row]);
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn only_a_local_import_shows_what_postgresql_said() {
    let database = Database::copy("refusal").await;
    let file = line(1, &json!({ "contentType": "movie", "title": REFUSED }));
    let public = Settings {
        show_database_errors: false,
        ..Settings::with_id(None)
    };
    assert!(public.id.parse::<u64>().is_ok());
    let local = Settings::with_id(Some("my file".to_owned()));
    assert_eq!(local.id, "my file");
    let refused = Verdict {
        refused: 1,
        ..complete(0)
    };
    let (verdict, said) = load(&database, local, &file).await;
    assert_eq!(verdict, refused);
    assert_eq!(said.len(), 1);
    assert!(said[0].contains("the test refuses this"));
    let (verdict, said) = load(&database, public, &file).await;
    assert_eq!(verdict, refused);
    assert_eq!(said, ["line 1 refused: the database refused the line"]);
    assert_eq!(database.saved().await, Saved::default());
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_large_file_loses_only_its_bad_lines() {
    let database = Database::copy("large").await;
    let mut file = String::new();
    let mut bad = Vec::new();
    for number in 1..=1_250 {
        file += &match number {
            300 => "{\n".to_owned(),
            500 => "\n".to_owned(),
            _ if number % 97 == 0 => {
                bad.push(number);
                line(number, &json!({ "contentType": "movie", "title": REFUSED }))
            }
            _ => line(number, &json!({ "contentType": "movie", "title": "x" })),
        };
    }
    let (verdict, said) = load(&database, settings(), &file).await;
    let refused = bad.len() as u64 + 1;
    let expected = Verdict {
        saved: 1_249 - refused,
        refused,
        ..complete(0)
    };
    assert_eq!(verdict, expected);
    let rows = database
        .rows("SELECT count(*) AS torrents FROM torrents")
        .await;
    assert_eq!(rows, [json!({ "torrents": expected.saved })]);
    bad.push(300);
    bad.sort_unstable();
    let (progress, named): (Vec<_>, Vec<_>) =
        (said.iter()).partition(|line| line.ends_with(" items imported"));
    assert_eq!(progress, ["1000 items imported"]);
    let lines: Vec<u64> = (named.iter())
        .map(|line| {
            let (line, why) = line.split_once(" refused: ").expect("a refused line");
            let number = line.strip_prefix("line ").expect("its number");
            assert_eq!(why.contains("the test refuses this"), number != "300");
            number.parse().expect("a number")
        })
        .collect();
    // A line that can't be read is named at once, and the others when their group is saved.
    let mut sorted = lines.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, bad);
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn going_on_from_a_line_passes_over_those_before() {
    let database = Database::copy("from").await;
    let file: String = (1..=5).map(|torrent| line(torrent, &json!({}))).collect();
    let from = Settings {
        from_line: 4,
        ..settings()
    };
    let (verdict, said) = load(&database, from, &file).await;
    assert_eq!((verdict, said), (complete(2), vec![]));
    let link = |torrent| ("test".to_owned(), torrent);
    let expected = Saved {
        links: [link(4), link(5)].into(),
        asked: [4, 5].into(),
        ..Saved::default()
    };
    assert_eq!(database.saved().await, expected);
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn the_wrong_file_ends_soon_and_not_every_line_is_named() {
    let database = Database::copy("wrong").await;
    let few = || Settings {
        names: 2,
        gives_up_after: 4,
        ..settings()
    };
    let wrong = "no\n".repeat(9);
    let (verdict, said) = load(&database, few(), &wrong).await;
    let expected = Verdict {
        refused: 4,
        goes_on_from: Some(5),
        ..complete(0)
    };
    assert_eq!(verdict, expected);
    assert!(said[1].starts_with("line 2 refused: "), "{said:?}");
    let ends = [
        "no more lines are named from here on, only counted",
        "the first 4 lines are all refused, so this ends here",
    ];
    assert_eq!(said[2..], ends);

    // One good line is enough, also if it is not saved yet.
    let (verdict, said) = load(&database, few(), &(line(1, &json!({})) + &wrong)).await;
    let expected = Verdict {
        refused: 9,
        ..complete(1)
    };
    assert_eq!((verdict, said.len()), (expected, 3));
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_pause_saves_what_has_come() {
    let database = Database::copy("pause").await;
    let short = Settings {
        pause: Duration::from_millis(20),
        ..settings()
    };
    let mut importer = Importer::start(&database, short).await;
    importer.send(Ok(line(1, &json!({})).into_bytes()));
    // It asks for the next line first, and saves this one when none comes.
    while importer.go_on(&database).await == Stop::Reads {}
    importer.commit(&database, Fate::Acknowledged).await;
    assert_eq!(database.saved().await.asked, [1].into());
    importer.end();
    assert_eq!(importer.run(&database).await, complete(1));
    assert_eq!(importer.said(), Vec::<String>::new());
    importer.kill(&database).await;
    database.drop().await;
}

/// Each of these torrents is new and saved in a group of its own.
async fn expect_separate_saves(database: &Database, torrents: &[i32]) {
    let expected = Saved {
        links: torrents
            .iter()
            .map(|&torrent| ("test".to_owned(), torrent))
            .collect(),
        asked: torrents.iter().copied().collect(),
        ..Saved::default()
    };
    assert_eq!(database.saved().await, expected);
    let counts = database
        .rows(
            "SELECT count(*) AS torrents, (SELECT count(*) FROM queue_jobs) AS jobs FROM torrents",
        )
        .await;
    assert_eq!(
        counts,
        [json!({"torrents": torrents.len(), "jobs": torrents.len()})]
    );
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_client_leaves_with_an_unfinished_line() {
    let database = Database::copy("unfinished").await;
    let patient = Settings {
        pause: Duration::from_secs(3_600),
        ..settings()
    };
    let mut importer = Importer::start(&database, patient).await;
    // Both records are valid, but only the first line has its newline.
    let file = line(1, &json!({})) + line(2, &json!({})).trim_end();
    importer.send(Ok(file.as_bytes().to_vec()));
    assert_eq!(importer.go_on(&database).await, Stop::Reads);
    expect_separate_saves(&database, &[]).await;

    importer.leave();
    assert_eq!(
        importer.go_on(&database).await,
        Stop::Commits,
        "save the complete line after the client leaves"
    );
    importer.commit(&database, Fate::Acknowledged).await;
    let expected = Verdict {
        goes_on_from: Some(2),
        ..complete(1)
    };
    assert_eq!(
        importer.go_on(&database).await,
        Stop::Ended(expected),
        "a cut upload must leave out the unfinished line"
    );
    assert!(importer.said().is_empty());
    importer.kill(&database).await;
    expect_separate_saves(&database, &[1]).await;

    // The very same bytes with a clean end do include the last line.
    let from = Settings {
        from_line: 2,
        ..settings()
    };
    assert_eq!(load(&database, from, &file).await, (complete(1), vec![]));
    expect_separate_saves(&database, &[1, 2]).await;
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_client_leaves_during_a_commit() {
    let database = Database::copy("leaves").await;
    let saved = Verdict {
        goes_on_from: Some(2),
        ..complete(1)
    };
    let unknown = Verdict {
        unknown: 1,
        goes_on_from: Some(1),
        ..complete(0)
    };
    for (fate, verdict, present) in [
        (Fate::Acknowledged, saved, true),
        (Fate::ReplyLost, unknown, true),
        (Fate::RolledBack, unknown, false),
    ] {
        database.empty().await;
        let one_by_one = Settings {
            group: 1,
            ..settings()
        };
        let mut importer = Importer::start(&database, one_by_one).await;
        // The second line is already in the same piece when the first reaches COMMIT.
        let piece = line(1, &json!({})) + &line(2, &json!({}));
        importer.send(Ok(piece.into_bytes()));
        assert_eq!(importer.go_on(&database).await, Stop::Commits);
        assert_eq!(database.written_by(&importer.name).await, [1].into());
        expect_separate_saves(&database, &[]).await;

        importer.leave();
        importer.commit(&database, fate).await;
        let next = importer.go_on(&database).await;
        assert_ne!(
            next,
            Stop::Commits,
            "another commit after the client left: {fate:?}"
        );
        assert_eq!(
            next,
            Stop::Ended(verdict),
            "the owner needs the commit outcome: {fate:?}"
        );
        if verdict == unknown {
            assert_eq!(importer.said(), ["unknown whether saved: line 1"]);
        } else {
            assert!(importer.said().is_empty());
        }
        importer.kill(&database).await;
        expect_separate_saves(&database, if present { &[1] } else { &[] }).await;
    }
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_commit_without_an_answer_is_unknown_and_not_tried_again() {
    let database = Database::copy("unheard").await;
    for (fate, is_saved) in [(Fate::ReplyLost, true), (Fate::RolledBack, false)] {
        database.empty().await;
        let one_by_one = Settings {
            group: 1,
            ..settings()
        };
        let mut importer = Importer::start(&database, one_by_one).await;
        for torrent in [1, 2] {
            importer.send(Ok(line(torrent, &json!({})).into_bytes()));
        }
        importer.end();
        assert_eq!(importer.go_on(&database).await, Stop::Commits, "{fate:?}");
        importer.commit(&database, fate).await;
        let verdict = importer.run(&database).await;
        let expected = Verdict {
            unknown: 1,
            goes_on_from: Some(1),
            ..complete(1)
        };
        assert_eq!(verdict, expected, "{fate:?}");
        assert_eq!(importer.said(), ["unknown whether saved: line 1"]);
        importer.kill(&database).await;
        let asked = if is_saved { vec![1, 2] } else { vec![2] };
        let expected = asked.into_iter().collect();
        assert_eq!(database.saved().await.asked, expected, "{fate:?}");
    }
    database.drop().await;
}

/// The database was out of reach, and just before the import gives up it has sent a `COMMIT`.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_commit_on_its_way_when_the_import_gives_up_is_unknown() {
    let database = Database::copy("patience").await;
    let impatient = Settings {
        patience: Duration::from_secs(5),
        ..settings()
    };
    let mut importer = Importer::start(&database, impatient).await;
    for torrent in [1, 2] {
        importer.send(Ok(line(torrent, &json!({})).into_bytes()));
    }
    importer.end();
    importer.lose_a_begin().await;
    assert_eq!(importer.go_on(&database).await, Stop::Commits);
    // Nobody answers that one.
    let verdict = Verdict {
        unknown: 2,
        goes_on_from: Some(1),
        ..complete(0)
    };
    assert_eq!(importer.go_on(&database).await, Stop::Ended(verdict));
    let said = [
        "unknown whether saved: lines 1 to 2",
        "the database could save nothing for 5s",
    ];
    assert_eq!(importer.said(), said);
    importer.kill(&database).await;
    assert_eq!(database.saved().await, Saved::default());
    database.drop().await;
}

/// The same when it is stopped, and the time of the stop is over before the answer comes.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_commit_on_its_way_when_a_stop_is_over_is_unknown() {
    let database = Database::copy("stop").await;
    let patient = Settings {
        pause: Duration::from_secs(3_600),
        ..settings()
    };
    let mut importer = Importer::start(&database, patient).await;
    for torrent in [1, 2] {
        importer.send(Ok(line(torrent, &json!({})).into_bytes()));
    }
    // What it has not read when the stop comes is not saved.
    assert_eq!(importer.go_on(&database).await, Stop::Reads);
    importer.stop();
    assert_eq!(importer.go_on(&database).await, Stop::Commits);
    importer.time_is_up();
    let verdict = Verdict {
        unknown: 2,
        goes_on_from: Some(1),
        ..complete(0)
    };
    assert_eq!(importer.go_on(&database).await, Stop::Ended(verdict));
    let said = [
        "unknown whether saved: lines 1 to 2",
        "there was no time left to save more",
    ];
    assert_eq!(importer.said(), said);
    importer.kill(&database).await;
    database.drop().await;
}

/// A piece can have more lines than a group. The stop comes while the first one is saved.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_stop_is_heard_after_each_group_of_a_piece() {
    let database = Database::copy("piece").await;
    let small = Settings {
        group: 2,
        ..settings()
    };
    let mut importer = Importer::start(&database, small).await;
    let file: String = (1..=7).map(|torrent| line(torrent, &json!({}))).collect();
    importer.send(Ok(file.into_bytes()));
    assert_eq!(importer.go_on(&database).await, Stop::Commits);
    importer.stop();
    importer.commit(&database, Fate::Acknowledged).await;
    let verdict = Verdict {
        goes_on_from: Some(3),
        ..complete(2)
    };
    assert_eq!(importer.go_on(&database).await, Stop::Ended(verdict));
    assert_eq!(importer.said(), Vec::<String>::new());
    importer.kill(&database).await;
    assert_eq!(database.saved().await.asked, [1, 2].into());
    database.drop().await;
}

/// Nothing is wrong with such a line, and the answer says so.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_line_whose_torrent_somebody_else_holds_can_be_sent_again() {
    let database = Database::copy("held").await;
    let file = |fields: &Value| line(1, fields) + &line(2, fields);
    let (verdict, _) = load(&database, settings(), &file(&json!({}))).await;
    assert_eq!(verdict, complete(2));
    let mut somebody = database.pool.begin().await.expect("begin");
    sqlx::query("SELECT FROM torrents WHERE get_byte(info_hash, 19) = 2 FOR UPDATE")
        .fetch_one(&mut *somebody)
        .await
        .expect("hold the second torrent");

    let file = file(&json!({ "contentType": "movie", "title": "new" }));
    let soon = Settings {
        limit: Duration::from_secs(1),
        ..settings()
    };
    let (verdict, said) = load(&database, soon, &file).await;
    let expected = Verdict {
        refused: 1,
        ..complete(1)
    };
    assert_eq!(verdict, expected);
    let why = "the time limit was reached, or the query was canceled";
    assert_eq!(
        said,
        [format!("line 2 not saved: {why}; it can be sent again")]
    );
    let new = || Some("new".to_owned());
    assert_eq!(database.saved().await.hints, [(1, new())].into());

    somebody.rollback().await.expect("let go of it");
    let (verdict, said) = load(&database, settings(), &file).await;
    assert_eq!((verdict, said), (complete(2), vec![]));
    let hints = [(1, new()), (2, new())];
    assert_eq!(database.saved().await.hints, hints.into());
    database.drop().await;
}

/// Nothing listens there.
#[tokio::test]
async fn a_database_out_of_reach_ends_the_import_after_a_while() {
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(100))
        .connect_lazy("postgres://nobody@127.0.0.1:1/nothing")
        .expect("a pool");
    let impatient = Settings {
        patience: Duration::from_secs(1),
        group: 2,
        ..settings()
    };
    let file: String = (1..=5).map(|torrent| line(torrent, &json!({}))).collect();
    let pieces = stream::iter([Ok(file)]);
    let mut said = Vec::new();
    let say = |line| said.push(line);
    let verdict = import(pieces, pending(), pending(), impatient, &pool, say).await;
    let expected = Verdict {
        goes_on_from: Some(1),
        ..complete(0)
    };
    assert_eq!(verdict, expected);
    assert_eq!(said, ["the database could save nothing for 1s"]);
}

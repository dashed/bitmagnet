//! One batch at a time, with one thing in its way.

use bitmagnet_dht_crawler::DhtPersistTorrentRequest;
use bitmagnet_queue::JobVerdict;

use super::commit_proxy::Fate;
use super::crawler::{hashes, request, torrent, Answer, Crawler, Stop, FILES};
use super::database::Database;
use super::worker;

/// Files, summaries, sources and pieces of one [`torrent`].
pub(super) const PARTS: [i64; 4] = [2, 1, 1, 1];

fn torrents(name: &str, count: usize) -> Vec<DhtPersistTorrentRequest> {
    (0..count)
        .map(|n| torrent(&format!("{name} {n}")))
        .collect()
}

/// How many of these torrents are saved, whole.
async fn saved(database: &Database, batch: &[DhtPersistTorrentRequest]) -> usize {
    let torrents = database.torrents().await;
    let saved: Vec<_> = (hashes(batch).iter())
        .filter_map(|hash| torrents.get(hash).cloned())
        .collect();
    for torrent in &saved {
        assert_eq!(torrent.parts, PARTS, "{torrent:?}");
    }
    saved.len()
}

/// Lets the `COMMIT` that is held succeed. The batch must be saved then.
async fn commit(database: &Database, crawler: &mut Crawler, batch: &[DhtPersistTorrentRequest]) {
    let stop = crawler.end(database, Fate::Acknowledged).await;
    assert_eq!(stop, Stop::Ended(Answer::Saved));
    assert_eq!(saved(database, batch).await, batch.len());
}

/// 250 torrents get three jobs. One of them waits already, and no worker may
/// take it before the torrents are saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_job_that_waits_is_enough() {
    let database = Database::copy("waiting").await;
    let batch = torrents("many", 250);
    assert!(worker::request(&database, &hashes(&batch[200..])).await);
    let job = database.jobs().await[0].id.clone();
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;

    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    assert!(worker::claim(&database, &job).await.is_none());
    commit(&database, &mut crawler, &batch).await;
    assert_eq!(database.jobs().await.len(), 3);

    crawler.kill(&database).await;
    database.drop().await;
}

/// It may have read the torrents before they changed, so there is one more.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_job_that_runs_gets_a_copy() {
    let database = Database::copy("running").await;
    let batch = torrents("few", 3);
    assert!(worker::request(&database, &hashes(&batch)).await);
    let job = database.jobs().await[0].id.clone();
    let running = worker::claim(&database, &job).await.expect("a claim");
    assert!(running.read.is_empty());
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;

    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    commit(&database, &mut crawler, &batch).await;
    running.end(JobVerdict::Complete).await;

    let jobs = database.jobs().await;
    let active: Vec<_> = jobs.iter().filter(|job| job.is_active()).collect();
    let [copy] = active[..] else {
        panic!("{jobs:?}");
    };
    let running = worker::claim(&database, &copy.id).await.expect("a claim");
    assert!(hashes(&batch).iter().all(|hash| running.read[hash] == 1));
    running.end(JobVerdict::Complete).await;

    crawler.kill(&database).await;
    database.drop().await;
}

/// The crawler can't tell whether the batch is saved, and saves it again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_commit_without_a_reply_costs_nothing() {
    let database = Database::copy("replies").await;
    let mut crawler = Crawler::start(&database, "one", 3).await;
    for (fate, before) in [(Fate::ReplyLost, 3), (Fate::RolledBack, 0)] {
        database.empty().await;
        let batch = torrents(&format!("{fate:?}"), 3);
        assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
        assert_eq!(crawler.end(&database, fate).await, Stop::Rests);
        assert_eq!(saved(&database, &batch).await, before, "{fate:?}");
        assert_eq!(crawler.again(&database).await, Stop::Commits);
        commit(&database, &mut crawler, &batch).await;
        assert_eq!(database.jobs().await.len(), 1);
    }
    crawler.kill(&database).await;
    database.drop().await;
}

/// It gives up after three attempts, and then says that it doesn't know. The next
/// batch is saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn three_commits_without_a_reply_are_unknown() {
    let database = Database::copy("silence").await;
    let mut crawler = Crawler::start(&database, "one", 3).await;
    let batch = torrents("lost", 3);
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    for _ in 0..2 {
        let stop = crawler.end(&database, Fate::RolledBack).await;
        assert_eq!(stop, Stop::Rests);
        assert_eq!(crawler.again(&database).await, Stop::Commits);
    }
    let stop = crawler.end(&database, Fate::RolledBack).await;
    assert_eq!(stop, Stop::Ended(Answer::Unknown));
    assert_eq!(saved(&database, &batch).await, 0);

    let next = torrents("next", 3);
    assert_eq!(crawler.save(&database, &next).await, Stop::Commits);
    commit(&database, &mut crawler, &next).await;

    crawler.kill(&database).await;
    database.drop().await;
}

/// Each takes a while for one row, so in the order of the batches each would have
/// one that the other wants.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn crawlers_with_the_same_torrents_do_not_deadlock() {
    let database = Database::copy("deadlock").await;
    sqlx::raw_sql(
        "CREATE FUNCTION public.test_slow() RETURNS trigger LANGUAGE plpgsql AS $$ \
         BEGIN PERFORM pg_sleep(0.3); RETURN NULL; END $$; \
         CREATE TRIGGER test_slow AFTER INSERT ON public.torrents \
           FOR EACH ROW EXECUTE FUNCTION public.test_slow()",
    )
    .execute(&database.pool)
    .await
    .expect("slow down the inserts");
    let batch = torrents("same", 2);
    let opposite: Vec<_> = batch.iter().rev().cloned().collect();
    let mut one = Crawler::start(&database, "one", 2).await;
    let mut two = Crawler::start(&database, "two", 2).await;

    let stops = tokio::join!(one.save(&database, &batch), two.save(&database, &opposite));
    let (first, second) = match stops {
        (Stop::Commits, Stop::Waits) => (&mut one, &mut two),
        (Stop::Waits, Stop::Commits) => (&mut two, &mut one),
        other => panic!("{other:?}"),
    };
    commit(&database, first, &batch).await;
    assert_eq!(second.go_on(&database).await, Stop::Commits);
    commit(&database, second, &batch).await;

    one.kill(&database).await;
    two.kill(&database).await;
    database.drop().await;
}

/// A torrent was saved with its list before there was a count, and maybe before there
/// was `files_data`. Now the crawler finds it with more files than it saves. Whoever
/// has a list keeps it, and gets the count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_list_that_is_saved_stays() {
    let database = Database::copy("lists").await;
    let batch: Vec<_> = (0..3)
        .map(|n| {
            let files = "d6:lengthi1024e4:pathl5:a.txtee".repeat(FILES as usize + 1);
            request(
                format!("d5:filesl{files}e4:name8:a list {n}12:piece lengthi16384e6:pieces0:e")
                    .as_bytes(),
            )
        })
        .collect();
    // The first has everything, the second only its rows, and the third has no list.
    let hashes = hashes(&batch);
    for (hash, (status, data)) in hashes.iter().zip([
        ("multi", Some(b"a list".as_slice())),
        ("multi", None),
        ("no_info", None),
    ]) {
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, files_status, files_data) \
             VALUES (decode($1, 'hex'), 'an older name', 4, false, now(), now(), $2::\"FilesStatus\", $3)",
        )
        .bind(hash)
        .bind(status)
        .bind(data)
        .execute(&database.pool)
        .await
        .expect("an older torrent");
    }
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    let stop = crawler.end(&database, Fate::Acknowledged).await;
    assert_eq!(stop, Stop::Ended(Answer::Saved));

    let mut found = Vec::new();
    for hash in &hashes {
        let row: (String, String, Option<i32>, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT name, files_status::text, files_count, files_data FROM torrents WHERE info_hash = decode($1, 'hex')",
        )
        .bind(hash)
        .fetch_one(&database.pool)
        .await
        .expect("the torrent");
        found.push(row);
    }
    let count = i32::try_from(FILES + 1).expect("few");
    let row = |n: usize, status: &str, data: Option<&[u8]>| {
        let data = data.map(<[u8]>::to_vec);
        (format!("a list {n}"), status.to_owned(), Some(count), data)
    };
    assert_eq!(
        found,
        [
            row(0, "multi", Some(b"a list")),
            row(1, "multi", None),
            row(2, "over_threshold", None),
        ]
    );
    crawler.kill(&database).await;
    database.drop().await;
}

//! What becomes of a torrent that somebody deletes and blocks while a crawler saves it.
//!
//! The save is the crawler's real writer, and the deletion the real [`delete_and_block`]. Each has
//! connections of its own through a [`CommitProxy`], which holds it before the statements that
//! `docs/dev/rust-rewrite/spec/blocked_while_saving.spock` has a step for. [`drive`] takes the steps that
//! `spock test` picks from there, and `drive-blocked-while-saving.sh` starts it. The other tests are the
//! cases that the model is about, one each.
//!
//! What is saved and blocked, and who has which lock, is read from PostgreSQL.

use std::collections::BTreeMap;
use std::future::Future;
use std::io::{BufRead as _, Write as _};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_blocking::{blocked_until_the_end, delete_and_block, BlockError, Doomed};
use bitmagnet_db::{OpenTransaction, PgPool, Reader, SaveError};
use bitmagnet_dht::DhtInfoHashTriageRequest;
use bitmagnet_dht_crawler::{
    DhtBatchWriter as _, DhtOtherNameMarker as _, DhtTorrentWrite, PgBlockedTorrents,
    PgDhtTorrentBatchWriter,
};
use bitmagnet_model::{FilesStatus, InfoHash};
use serde_json::{json, Value};
use sha1::{Digest as _, Sha1};
use sqlx::postgres::{PgPoolOptions, PgQueryResult};
use sqlx::Row as _;
use tokio::task::JoinHandle;

use super::cases::committed;
use super::commit_proxy::{Begin, CommitProxy, Fate, Held, Rules};
use super::crawler::{hashes, pool_through, server, torrent, Crawler, Stop};
use super::database::{hex, in_copy, Database};

const DRIVE: &str = "SPOCK_DRIVE_BLOCKED";
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const TIMEOUT: Duration = Duration::from_secs(60);

const CRAWLERS: [&str; 2] = ["c1", "c2"];
const DELETIONS: [&str; 2] = ["d1", "d2"];
/// The model's bound of that name.
const FAULTS: u64 = 2;

const BEGINS: &str = "BEGIN";
/// The statements of a save that it is held before, each by a part of it.
const WRITES: &str = "INSERT INTO torrents ";
const SHARES: &str = "pg_advisory_xact_lock_shared(";
const ASKS: &str = "pg_catalog.lo_get(";
/// And those of a deletion. By the first, it has deleted what was there.
const LOCKS: &str = "pg_advisory_xact_lock(";
const LOOKS: &str = "SELECT EXISTS (SELECT FROM public.torrents WHERE ";

/// `lock_not_available`.
const IS_LOCKED: &str = "55P03";

/// A program that is held before its next statement, or has ended.
struct Program<T> {
    name: String,
    proxy: CommitProxy,
    at: At<T>,
    /// How many transactions it has begun.
    begun: usize,
    task: JoinHandle<T>,
}

enum At<T> {
    Statement(Begin),
    Commit(Held),
    End(T),
    /// It runs.
    Between,
}

impl<T: Send + 'static> Program<T> {
    /// Starts it, up to its first statement that is held.
    async fn start<F: Future<Output = T> + Send + 'static>(
        database: &Database,
        name: &str,
        rules: Rules,
        run: impl FnOnce(PgPool) -> F,
    ) -> Result<Self> {
        let proxy = CommitProxy::before_statements(server(database).await, rules).await;
        let pool = pool_through(&proxy, database, name);
        let mut program = Self {
            name: name.to_owned(),
            proxy,
            at: At::Between,
            begun: 0,
            task: tokio::spawn(run(pool)),
        };
        program.runs().await?;
        Ok(program)
    }

    /// Lets it run until it is held again, or ends.
    async fn goes_on(&mut self) -> Result<()> {
        self.goes_on_with(Fate::Acknowledged).await
    }

    /// The same. If it is a `COMMIT` that is held, that ends like this.
    async fn goes_on_with(&mut self, fate: Fate) -> Result<()> {
        match std::mem::replace(&mut self.at, At::Between) {
            At::Statement(held) => held.go(),
            At::Commit(held) => held.end(fate).await,
            At::End(_) | At::Between => bail!("{} has nothing to go on with", self.name),
        }
        self.runs().await
    }

    /// Breaks its connection.
    async fn is_cut_off(&mut self, database: &Database) -> Result<()> {
        self.proxy.cut().await;
        database.no_transaction_of(&self.name).await;
        self.at = At::Between;
        self.runs().await
    }

    async fn runs(&mut self) -> Result<()> {
        let deadline = Instant::now() + TIMEOUT;
        loop {
            if let Some(held) = self.proxy.begin() {
                self.begun += usize::from(held.statement == BEGINS);
                self.at = At::Statement(held);
                return Ok(());
            }
            let commit = tokio::time::timeout(Duration::from_millis(2), self.proxy.held());
            if let Ok(held) = commit.await {
                self.at = At::Commit(held);
                return Ok(());
            }
            if self.task.is_finished() {
                self.at = At::End((&mut self.task).await?);
                return Ok(());
            }
            ensure!(Instant::now() < deadline, "{} doesn't go on", self.name);
        }
    }

    fn is_before(&self, statement: &str) -> bool {
        matches!(&self.at, At::Statement(held) if held.statement.contains(statement))
    }

    /// It has no transaction, if its last one has gone by now.
    fn is_outside(&self) -> bool {
        self.is_before(BEGINS) || self.end().is_some()
    }

    fn end(&self) -> Option<&T> {
        match &self.at {
            At::End(end) => Some(end),
            _ => None,
        }
    }

    /// Ends it as `SIGKILL` would.
    async fn kill(self, database: &Database) {
        self.task.abort();
        self.proxy.cut().await;
        database.no_transaction_of(&self.name).await;
    }
}

type Deletion = Program<Result<(), BlockError>>;

async fn deletion(
    database: &Database,
    name: &str,
    of: &[InfoHash],
    rules: Rules,
) -> Result<Deletion> {
    let of: Vec<_> = of.iter().map(|hash| model_hash(*hash)).collect();
    Program::start(database, name, rules, |pool| async move {
        delete_and_block(&pool, Doomed::AskedFor(&of)).await
    })
    .await
}

fn model_hash(hash: InfoHash) -> InfoHash {
    InfoHash::new(*hash.as_bytes())
}

async fn blocked(database: &Database, hashes: &[InfoHash]) -> Result<Vec<InfoHash>> {
    let asked: Vec<_> = hashes.iter().map(|hash| model_hash(*hash)).collect();
    let soon = tokio::time::Instant::now() + TIMEOUT;
    let blocked = bitmagnet_blocking::blocked(Reader::until(&database.pool, soon), &asked).await?;
    let is_blocked = |hash: &&InfoHash| blocked.contains(&model_hash(**hash));
    Ok(hashes.iter().filter(is_blocked).copied().collect())
}

/// A copy of the database in which a program may be held for as long as the other steps take. A deletion
/// keeps the limits that its session has.
async fn with_long_waits(purpose: &str) -> Result<Database> {
    let database = Database::copy(purpose).await;
    sqlx::raw_sql(
        "DO $$ DECLARE name text; BEGIN FOREACH name IN ARRAY \
           ARRAY['idle_in_transaction_session_timeout', 'lock_timeout', 'statement_timeout'] \
         LOOP EXECUTE format('ALTER DATABASE %I SET %I = ''10min''', current_database(), name); \
         END LOOP; END $$",
    )
    .execute(&database.pool)
    .await?;
    Ok(database)
}

// ---- One case each

/// A single new block is enough to roll back the very first attempt. Nothing was blocked when the
/// worker received the batch, so a filter read before its first write transaction would let it commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn the_first_attempt_sees_a_block_that_arrived_before_it_began() -> Result<()> {
    let database = with_long_waits("first_block").await?;
    let batch = [torrent("first blocked"), torrent("first saved")];
    let mut crawler = Crawler::start(&database, "first", batch.len()).await;
    crawler.take_before_first_write(&database, &batch).await;
    delete_and_block(
        &database.crawler_pool,
        Doomed::AskedFor(&[model_hash(batch[0].info_hash)]),
    )
    .await?;

    assert_eq!(
        crawler.again(&database).await,
        Stop::Rests,
        "the first attempt must roll back"
    );
    assert!(database.torrents().await.is_empty());
    assert!(database.jobs().await.is_empty());
    assert_eq!(crawler.again(&database).await, Stop::Commits);
    assert_eq!(
        crawler.end(&database, Fate::Acknowledged).await,
        Stop::Ended
    );
    let counted = crawler.counted();
    assert_eq!((counted.saved, counted.left_out), (1, 1));
    let rows = database.torrents().await;
    assert_eq!(rows.len(), 1);
    assert!(rows.contains_key(&hex(batch[1].info_hash)));
    let jobs = database.jobs().await;
    assert_eq!(jobs.len(), 1);
    let payload = jobs[0].row["payload"].to_string();
    assert!(payload.contains(&hex(batch[1].info_hash)));
    assert!(!payload.contains(&hex(batch[0].info_hash)));
    crawler.kill(&database).await;
    database.drop().await;
    Ok(())
}

/// Those of the batch that are not blocked are saved, and a job reads them. Whoever deletes a torrent names
/// one of its two hashes. If the crawler has asked for the other one, it blocks that too.
///
/// Another one was blocked long ago, and is there all the same: a program that doesn't ask has saved it. It
/// is left out too, and stays as it is. The crawler deletes nothing that somebody has saved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn what_is_blocked_while_its_batch_waits_is_left_out() -> Result<()> {
    let database = with_long_waits("blocked_first").await?;
    let batch: Vec<_> = (0..6).map(|n| torrent(&format!("waits {n}"))).collect();
    let stays = batch[5].info_hash;
    delete_and_block(
        &database.crawler_pool,
        Doomed::AskedFor(&[model_hash(stays)]),
    )
    .await?;
    save_row(&database.pool, stays).await?;
    let version = database.torrents().await[&hex(stays)].version;
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;
    crawler.take(&database, &batch).await;

    let v2 = batch[3].meta_info.info_hash_v2().context("a hybrid")?;
    let v2 = InfoHash::from_slice(&v2[..20]).context("20 bytes")?;
    let gone = [model_hash(batch[1].info_hash), model_hash(v2)];
    delete_and_block(&database.crawler_pool, Doomed::AskedFor(&gone)).await?;

    // The first try writes all of them, and is rolled back.
    assert_eq!(
        crawler.again(&database).await,
        Stop::Rests,
        "the other torrents still need a retry"
    );
    assert_eq!(database.torrents().await.len(), 1);
    assert_eq!(
        crawler.again(&database).await,
        Stop::Commits,
        "the retry has only the unblocked torrents"
    );
    assert_eq!(
        crawler.end(&database, Fate::Acknowledged).await,
        Stop::Ended
    );
    let counted = crawler.counted();
    assert_eq!((counted.saved, counted.left_out), (3, 3), "{counted:?}");

    let left = [&batch[0], &batch[2], &batch[4]].map(Clone::clone);
    let mut saved = database.torrents().await;
    let stayed = saved.remove(&hex(stays)).context("it is deleted")?;
    assert_eq!(stayed.version, version);
    let saved: Vec<_> = saved.into_keys().collect();
    let mut expected = hashes(&left);
    expected.sort();
    assert_eq!(saved, expected);
    let jobs = database.jobs().await;
    let [job] = &jobs[..] else {
        panic!("{jobs:?}");
    };
    let payload = job.row["payload"].to_string();
    let is_read = |hash: &String| payload.contains(hash);
    assert!(expected.iter().all(is_read), "{payload}");
    let asked_for = [batch[1].info_hash, batch[3].info_hash];
    let left_out = [batch[1].info_hash, batch[3].info_hash, stays].map(hex);
    assert!(!left_out.iter().any(is_read), "{payload}");

    let deadline = Instant::now() + TIMEOUT;
    while blocked(&database, &asked_for).await?.len() < asked_for.len() {
        assert!(Instant::now() < deadline, "the other hash isn't blocked");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(database.torrents().await.contains_key(&hex(stays)));

    crawler.kill(&database).await;
    database.drop().await;
    Ok(())
}

/// The filter and both rows must be read after the wait, in a new statement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_second_mark_waits_for_current_rows_and_filter() -> Result<()> {
    let database = with_long_waits("second_mark").await?;
    let options = database
        .crawler_options
        .clone()
        .application_name("secondary");
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options)
        .await?;
    let item = torrent("two names");
    let requested = item.info_hash;
    let v2 = item.meta_info.info_hash_v2().context("a hybrid")?;
    let other = InfoHash::from_slice(&v2[..20]).context("20 bytes")?;
    let pair = [requested, other];
    for saved in [Some(requested), Some(other), None] {
        database.empty().await;
        database.forget_the_filter(false).await;
        delete_and_block(
            &database.crawler_pool,
            Doomed::AskedFor(&[model_hash(other)]),
        )
        .await?;
        assert_eq!(blocked(&database, &pair).await?, [other]);
        let mut earlier = database.pool.begin().await?;
        if let Some(under) = saved {
            // An independent writer can save a row even with a filter hit. Hold
            // the same shared lock as a save until the new row is committed.
            save_row(&mut *earlier, under).await?;
            let open = OpenTransaction::from(&mut earlier);
            let marks = blocked_until_the_end(open, &pair.map(model_hash)).await?;
            assert_eq!(marks, [model_hash(other)].into());
        } else {
            // Stand in for a filter rewrite that forgets the earlier indication.
            sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('bloom_filters:blocked_torrents', 0))")
                .execute(&mut *earlier).await?;
            sqlx::query("DELETE FROM bloom_filters WHERE key = 'blocked_torrents'")
                .execute(&mut *earlier)
                .await?;
        }
        let marker = PgBlockedTorrents::new(pool.clone());
        let mut marking =
            tokio::spawn(async move { marker.mark_if_absent(requested, other).await });
        tokio::select! {
            () = database.waits_for_an_advisory_lock("secondary") => (),
            result = &mut marking => panic!("the second mark did not wait: {result:?}"),
        }
        earlier.commit().await?;
        let added = marking.await?.expect("a decision about the other name");
        assert!(!added, "a mark based on a stale answer");
        let rows = database.torrents().await;
        if let Some(under) = saved {
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[&hex(under)].version, 1);
            assert_eq!(blocked(&database, &pair).await?, [other]);
        } else {
            assert!(rows.is_empty());
            assert!(blocked(&database, &pair).await?.is_empty());
        }
    }
    pool.close().await;
    database.drop().await;
    Ok(())
}

/// The deletion doesn't see the torrent, and waits for the save because of the filter. Then it looks again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_deletion_finds_what_was_not_committed_when_it_came() -> Result<()> {
    let database = with_long_waits("blocked_later").await?;
    let batch: Vec<_> = (0..3).map(|n| torrent(&format!("commits {n}"))).collect();
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);

    let gone = batch[1].info_hash;
    let mut deletion = deletion(&database, "deletion", &[gone], Rules::default()).await?;
    let deletes = tokio::spawn(async move {
        while deletion.end().is_none() {
            deletion.goes_on().await?;
        }
        anyhow::Ok(deletion)
    });
    database.waits_for_an_advisory_lock("deletion").await;
    assert_eq!(
        crawler.end(&database, Fate::Acknowledged).await,
        Stop::Ended
    );
    assert_eq!(crawler.counted().saved, batch.len());

    let deletion = deletes.await??;
    assert!(matches!(deletion.end(), Some(Ok(()))));
    assert_eq!(deletion.begun, 2);
    let saved = database.torrents().await;
    assert_eq!(saved.len(), 2);
    assert!(!saved.contains_key(&hex(gone)));
    assert_eq!(blocked(&database, &[gone]).await?, [gone]);

    deletion.kill(&database).await;
    crawler.kill(&database).await;
    database.drop().await;
    Ok(())
}

/// The save has written the torrent, and waits for the deletion because of the filter. Then it asks.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_save_waits_for_a_deletion_that_has_the_filter() -> Result<()> {
    let database = with_long_waits("blocked_meanwhile").await?;
    let batch: Vec<_> = (0..3).map(|n| torrent(&format!("meets {n}"))).collect();
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;
    crawler.take(&database, &batch).await;

    let gone = batch[1].info_hash;
    let mut deletion = deletion(&database, "deletion", &[gone], Rules::default()).await?;
    deletion.goes_on().await?;
    assert!(matches!(deletion.at, At::Commit(_)));
    crawler.again_until_it_waits_for_the_filter(&database).await;
    deletion.goes_on().await?;
    assert!(matches!(deletion.end(), Some(Ok(()))));

    assert_eq!(crawler.go_on(&database).await, Stop::Rests);
    assert_eq!(crawler.again(&database).await, Stop::Commits);
    assert_eq!(
        crawler.end(&database, Fate::Acknowledged).await,
        Stop::Ended
    );
    let counted = crawler.counted();
    assert_eq!((counted.saved, counted.left_out), (2, 1), "{counted:?}");
    assert!(!database.torrents().await.contains_key(&hex(gone)));

    deletion.kill(&database).await;
    crawler.kill(&database).await;
    database.drop().await;
    Ok(())
}

/// The first try has saved it, and nobody has heard of that. The deletion takes it away again, and the second
/// try leaves it out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn what_is_blocked_after_a_commit_without_a_reply_is_gone() -> Result<()> {
    let database = with_long_waits("blocked_unheard").await?;
    let batch = [0, 1, 2].map(|n| {
        let mut item = torrent(&format!("unheard {n}"));
        item.source_node_addr.set_port(6_881 + n);
        item
    });
    let names = hashes(&batch);
    let remaining = [0, 2];
    let retry = remaining.map(|i| names[i].clone());
    let expected = remaining.map(|i| DhtInfoHashTriageRequest {
        info_hash: batch[i].info_hash,
        source_node_addr: batch[i].source_node_addr,
    });
    let mut crawler = Crawler::start(&database, "one", batch.len()).await;
    assert_eq!(crawler.save(&database, &batch).await, Stop::Commits);
    committed(&database, &names, [0; 3], &[], &[]).await;
    assert!(crawler.scraped().is_empty());

    assert_eq!(crawler.end(&database, Fate::ReplyLost).await, Stop::Rests);
    let original = committed(&database, &names, [1; 3], &[&names], &[]).await;
    assert!(crawler.scraped().is_empty());

    let gone = batch[1].info_hash;
    delete_and_block(
        &database.crawler_pool,
        Doomed::AskedFor(&[model_hash(gone)]),
    )
    .await?;
    assert_eq!(blocked(&database, &[gone]).await?, [gone]);
    // The try that finds the block rolls back. The next one has
    // written only the two survivors and is waiting to commit.
    for stop in [Stop::Rests, Stop::Commits] {
        assert_eq!(crawler.again(&database).await, stop);
        committed(&database, &names, [1, 0, 1], &[&names], &original).await;
        assert!(crawler.scraped().is_empty());
    }
    assert_eq!(
        crawler.end(&database, Fate::Acknowledged).await,
        Stop::Ended
    );
    let counted = crawler.counted();
    let counted = (counted.saved, counted.left_out, counted.unknown);
    assert_eq!(counted, (2, 1, 0));
    committed(&database, &names, [2, 0, 2], &[&names, &retry], &original).await;
    let scraped = crawler.scraped().to_vec();

    crawler.kill(&database).await;
    database.drop().await;
    assert_eq!(
        scraped, expected,
        "the two confirmed hashes and their suppliers"
    );
    Ok(())
}

/// A refusal is certain. When the connection breaks, the same answer must cover both outcomes.
#[tokio::test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_deletion_distinguishes_a_refusal_from_a_lost_reply() -> Result<()> {
    in_copy("deletion_replies", deletion_replies).await
}

async fn deletion_replies(database: &Database) -> Result<()> {
    let keys = ["first", "missing", "last"].map(hash_of);
    let [first, missing, last] = keys;
    let batch = [first, last].map(with_one_file);
    let writer = PgDhtTorrentBatchWriter::new(database.crawler_pool.clone());
    assert!(writer.write_batch(&batch).await?.is_empty());
    let mut rows = database.torrents().await;
    assert_eq!(rows.len(), 2);
    assert!(rows.contains_key(&hex(first)) && rows.contains_key(&hex(last)));
    let jobs = database.jobs().await;
    assert_eq!(jobs.len(), 1);
    assert!(jobs[0].is_active());
    assert_eq!(jobs[0].queue, "process_torrent");

    // The proxy can cut the connection. For an explicit refusal, ask PostgreSQL itself.
    database.refuse_commits().await;
    sqlx::raw_sql(
        "CREATE CONSTRAINT TRIGGER refuse_deletion AFTER DELETE ON public.torrents \
         DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.test_refuse()",
    )
    .execute(&database.pool)
    .await?;
    let request = [first, missing].map(model_hash);
    let answer = delete_and_block(&database.crawler_pool, Doomed::AskedFor(&request)).await;
    assert!(
        matches!(answer, Err(BlockError::Commit(source))
            if source.as_database_error().and_then(|error| error.code()).as_deref() == Some("23514")),
        "PostgreSQL refused the commit"
    );
    assert_eq!(database.torrents().await, rows);
    assert_eq!(database.jobs().await, jobs);
    assert!(blocked(database, &keys).await?.is_empty());
    sqlx::raw_sql("DROP TRIGGER refuse_deletion ON public.torrents")
        .execute(&database.pool)
        .await?;

    let two = &keys[..2];
    let all = keys.as_slice();
    for (fate, asked, marked) in [
        (Fate::RolledBack, two, &[][..]),
        (Fate::ReplyLost, two, two),
        (Fate::Acknowledged, all, all),
    ] {
        let mut call = deletion(database, "deleting", asked, Rules::default()).await?;
        assert!(call.is_before(BEGINS));
        call.goes_on().await?;
        assert!(matches!(call.at, At::Commit(_)));
        call.goes_on_with(fate).await?;
        if fate == Fate::Acknowledged {
            assert!(matches!(call.end(), Some(Ok(()))));
        } else {
            assert!(matches!(
                call.end(),
                Some(Err(BlockError::UnknownCommit(_)))
            ));
        }
        call.kill(database).await;
        for key in marked {
            rows.remove(&hex(*key));
        }
        assert_eq!(database.torrents().await, rows);
        assert_eq!(database.jobs().await, jobs);
        assert_eq!(blocked(database, &keys).await?, marked);
    }
    Ok(())
}

/// Each time, another of its torrents is saved after it has deleted those that were there. Whatever their
/// order is, a later deletion finds them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn a_deletion_that_gives_up_has_done_nothing() -> Result<()> {
    const HOLDS: Rules = Rules {
        holds: &[LOCKS],
        rewrites: &[],
    };
    let database = with_long_waits("blocked_never").await?;
    for order in 0..24 {
        let mut hashes = [0, 1, 2, 3].map(|n| hash_of(&format!("again and again {order} {n}")));
        hashes.sort_unstable();
        let mut given_up = deletion(&database, "deletion", &hashes, HOLDS).await?;
        for (round, hash) in in_order(order, &hashes).into_iter().enumerate() {
            assert_eq!(given_up.begun, round + 1);
            given_up.goes_on().await?;
            assert!(given_up.is_before(LOCKS));
            save_row(&database.pool, hash).await?;
            given_up.goes_on().await?;
        }
        assert!(matches!(given_up.end(), Some(Err(BlockError::SavedAgain))));
        assert_eq!(database.torrents().await.len(), hashes.len());
        assert!(blocked(&database, &hashes).await?.is_empty());

        // Now nobody saves them any more.
        let mut done = deletion(&database, "deletion", &hashes, Rules::default()).await?;
        while done.end().is_none() {
            done.goes_on().await?;
        }
        assert!(matches!(done.end(), Some(Ok(()))));
        assert_eq!(done.begun, 1);
        assert!(database.torrents().await.is_empty());
        assert_eq!(blocked(&database, &hashes).await?, hashes);

        given_up.kill(&database).await;
        done.kill(&database).await;
    }
    database.drop().await;
    Ok(())
}

/// One of the 24 orders of four hashes.
fn in_order(mut order: usize, hashes: &[InfoHash; 4]) -> Vec<InfoHash> {
    let mut left = hashes.to_vec();
    let mut ordered = Vec::new();
    while !left.is_empty() {
        let next = left.remove(order % left.len());
        order /= left.len() + 1;
        ordered.push(next);
    }
    ordered
}

// ---- The steps of the model

/// How the driven programs are broken on purpose, by what the server gets of their statements.
#[derive(Clone, Copy)]
struct Mistake {
    save: Rules,
    deletion: Rules,
    refuses_everything: bool,
}

impl Mistake {
    const NONE: Self = Self {
        save: Rules {
            holds: &[WRITES, SHARES, ASKS],
            rewrites: &[],
        },
        deletion: Rules {
            holds: &[LOCKS, LOOKS],
            rewrites: &[],
        },
        refuses_everything: false,
    };

    fn named(name: &str) -> Self {
        let mut mistake = Self::NONE;
        match name {
            "right" => {}
            "refuses-everything" => mistake.refuses_everything = true,
            "the-save-takes-no-lock" => {
                mistake.save.rewrites = &[("pg_advisory_xact_lock_shared(", "hashint8(")];
            }
            // Then it finds no filter, and takes nothing for blocked.
            "the-save-does-not-ask" => {
                mistake.save.rewrites =
                    &[("WHERE f.key = $1::text", "WHERE f.key = $1::text AND false")];
            }
            "the-deletion-does-not-look-again" => {
                mistake.deletion.rewrites = &[(
                    "SELECT EXISTS (SELECT FROM public.torrents WHERE",
                    "SELECT EXISTS (SELECT FROM public.torrents WHERE false AND",
                )];
            }
            _ => panic!("unknown mistake {name}"),
        }
        mistake
    }
}

/// A crawler's writer, which tries its batch until it is saved.
struct Save {
    /// It ends with what it has left out.
    program: Program<Vec<InfoHash>>,
    tries: Arc<AtomicUsize>,
    /// The other torrent of its batch.
    other: InfoHash,
    /// A try has saved its batch, and the reply was lost.
    unheard: bool,
}

impl Save {
    /// It has begun once more in the same try, so it has left out what is blocked.
    fn has_left_out(&self) -> bool {
        self.program.is_before(BEGINS) && self.program.begun > self.tries.load(Ordering::SeqCst)
    }

    fn waits(&self) -> bool {
        self.program.is_before(BEGINS) && !self.has_left_out()
    }

    fn is_open(&self) -> bool {
        !self.program.is_before(BEGINS) && self.program.end().is_none()
    }
}

struct Drive {
    mistake: Mistake,
    database: Database,
    /// Each run has torrents of its own, since nothing is ever taken out of the filter.
    run: u64,
    saves: BTreeMap<&'static str, Save>,
    /// With whether each has deleted a row in its present transaction.
    deletions: BTreeMap<&'static str, (Deletion, bool)>,
    faults: u64,
}

/// Works in a copy of the database, so that others can use the original.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "started by docs/dev/rust-rewrite/spec/drive-blocked-while-saving.sh"]
async fn drive() {
    let Ok(mistake) = std::env::var(DRIVE) else {
        println!("{DRIVE} is not set, run by spock test");
        return;
    };
    let replies = std::env::var_os(REPLIES).expect("the way back to spock");
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let mut drive = Drive::start(Mistake::named(&mistake))
        .await
        .expect("start the driver");
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.expect("a request")).expect("JSON");
        let taken = match request["op"].as_str() {
            Some("quit") => break,
            Some("reset") => drive.reset(&request).await.map(|()| true),
            Some("step") if drive.mistake.refuses_everything => Ok(false),
            Some("step") => drive.step(&request).await,
            _ => panic!("unknown request {request}"),
        };
        let reply = match taken {
            Ok(took) => (drive.state().await).map(
                |state| json!({ "outcome": if took { "took" } else { "refused" }, "state": state }),
            ),
            Err(error) => Err(error),
        };
        let reply = reply.unwrap_or_else(|error| json!({ "error": format!("{error:#}") }));
        writeln!(replies, "{reply}").expect("answer spock");
    }
    drive.ends().await;
    drive.database.drop().await;
}

impl Drive {
    async fn start(mistake: Mistake) -> Result<Self> {
        Ok(Self {
            mistake,
            database: with_long_waits("blocked").await?,
            run: 0,
            saves: BTreeMap::new(),
            deletions: BTreeMap::new(),
            faults: 0,
        })
    }

    async fn ends(&mut self) {
        for (_, save) in std::mem::take(&mut self.saves) {
            save.program.kill(&self.database).await;
        }
        for (_, (deletion, _)) in std::mem::take(&mut self.deletions) {
            deletion.kill(&self.database).await;
        }
    }

    /// The seed says whether the torrent is there already.
    async fn reset(&mut self, request: &Value) -> Result<()> {
        self.ends().await;
        self.database.empty().await;
        self.run += 1;
        self.faults = 0;
        if request["seed"].as_u64().context("a seed")? % 2 == 1 {
            save_row(&self.database.pool, self.torrent()).await?;
        }
        let rules = self.mistake.deletion;
        for name in DELETIONS {
            let deletion = deletion(&self.database, name, &[self.torrent()], rules).await?;
            self.deletions.insert(name, (deletion, false));
        }
        Ok(())
    }

    /// The one that the model is about.
    fn torrent(&self) -> InfoHash {
        hash_of(&format!("run {}", self.run))
    }

    async fn step(&mut self, request: &Value) -> Result<bool> {
        let args = &request["args"];
        let action = request["action"].as_str().unwrap_or_default();
        let action = action.rsplit("::").next().unwrap_or_default();
        if action == "rests" {
            let has_ended = |save: &Save| save.program.end().is_some();
            let saves = CRAWLERS.map(|name| self.saves.get(name).is_some_and(has_ended));
            let deletions = self.deletions.values().all(|(it, _)| it.end().is_some());
            return Ok(saves == [true; 2] && deletions);
        }
        let who = args[0].as_str().context("who")?;
        let took = self.step_of(who, action, args).await?;
        let is_outside = match self.deletions.get(who) {
            Some((deletion, _)) => deletion.is_outside(),
            None => (self.saves.get(who)).is_some_and(|save| save.program.is_outside()),
        };
        if is_outside {
            self.database.no_transaction_of(who).await;
        }
        Ok(took)
    }

    /// When this is over, the program stands before its next statement, or has ended.
    async fn step_of(&mut self, who: &str, action: &str, args: &Value) -> Result<bool> {
        if let Some(name) = DELETIONS.into_iter().find(|name| *name == who) {
            return self.step_of_deletion(action, name).await;
        }
        let name = (CRAWLERS.into_iter().find(|name| *name == who)).context("a crawler")?;
        if action == "takes" {
            let is_new = !self.saves.contains_key(name);
            if is_new {
                let save = self.takes(name).await?;
                self.saves.insert(name, save);
            }
            return Ok(is_new);
        }
        self.step_of_save(action, name, &args[1]).await
    }

    async fn takes(&self, name: &str) -> Result<Save> {
        let other = hash_of(&format!("run {} of {name}", self.run));
        let batch = [self.torrent(), other].map(with_one_file);
        let tries = Arc::new(AtomicUsize::new(0));
        let counted = tries.clone();
        let rules = self.mistake.save;
        let program = Program::start(&self.database, name, rules, |pool| async move {
            let writer = PgDhtTorrentBatchWriter::new(pool);
            loop {
                counted.fetch_add(1, Ordering::SeqCst);
                match writer.write_batch(&batch).await {
                    Ok(left_out) => return left_out,
                    // It would be the same for ever.
                    Err(SaveError::Rejected(error)) => panic!("the batch is refused: {error}"),
                    Err(_) => {}
                }
            }
        });
        Ok(Save {
            program: program.await?,
            tries,
            other,
            unheard: false,
        })
    }

    /// What it can't do now without waiting for somebody else it refuses.
    async fn step_of_save(&mut self, action: &str, name: &str, arg: &Value) -> Result<bool> {
        let row = self.row_is_free().await?;
        let filter = self
            .filter_is_free("pg_try_advisory_xact_lock_shared")
            .await?;
        let Some(save) = self.saves.get_mut(name) else {
            return Ok(false);
        };
        let may_fail = self.faults < FAULTS;
        let is_before = |statement| save.program.is_before(statement);
        let may = match action {
            "begins" => save.waits(),
            "writes" => is_before(WRITES) && row,
            "locks_filter" => is_before(SHARES) && filter,
            "asks" => is_before(ASKS),
            "commits" => matches!(save.program.at, At::Commit(_)),
            "fails" => save.is_open() && may_fail,
            "saves_the_others" => save.has_left_out() && filter,
            // Only broken variants of the model have the other steps.
            _ => false,
        };
        if !may {
            return Ok(false);
        }
        match action {
            "commits" if !arg.as_bool().context("whether it is heard")? => {
                if !may_fail {
                    return Ok(false);
                }
                self.faults += 1;
                save.unheard = true;
                save.program.goes_on_with(Fate::ReplyLost).await?;
            }
            "fails" => {
                self.faults += 1;
                save.program.is_cut_off(&self.database).await?;
            }
            "saves_the_others" => {
                while save.program.end().is_none() {
                    save.program.goes_on().await?;
                }
            }
            _ => save.program.goes_on().await?,
        }
        Ok(true)
    }

    async fn step_of_deletion(&mut self, action: &str, name: &str) -> Result<bool> {
        let row = self.may_delete().await?;
        let filter = self.filter_is_free("pg_try_advisory_xact_lock").await?;
        let (deletion, found) = self.deletions.get_mut(name).context("a deletion")?;
        let may = match action {
            "deletes" => deletion.is_before(BEGINS) && row,
            "takes_filter" => deletion.is_before(LOCKS) && filter,
            "looks_again" => deletion.is_before(LOOKS),
            "reports" => matches!(deletion.at, At::Commit(_)),
            _ => false,
        };
        if !may {
            return Ok(false);
        }
        deletion.goes_on().await?;
        if action == "deletes" {
            // A transaction that has written nothing has no number.
            *found = Holds::of(&self.database, name).await?.has_written;
        }
        Ok(true)
    }

    // ---- Whether somebody else would have to wait now. The locks are given back at once. No program runs
    // ---- meanwhile, and none is just ending a transaction: `step` waits for that.

    /// Only an insert finds a row that another transaction has inserted and not committed. PostgreSQL counts
    /// this time while it waits for a lock, and at no other time. Whoever has the lock is held, so the
    /// shortest time is enough. Autovacuum can lock a table for a moment, but not once it is locked here.
    async fn row_is_free(&self) -> Result<bool> {
        let mut transaction = self.database.pool.begin().await?;
        sqlx::raw_sql(
            "LOCK TABLE torrents, test_writes IN ROW EXCLUSIVE MODE; SET LOCAL lock_timeout = '1ms'",
        )
        .execute(&mut *transaction)
        .await?;
        let saved = save_row(&mut *transaction, self.torrent()).await;
        transaction.rollback().await?;
        is_free(saved)
    }

    async fn may_delete(&self) -> Result<bool> {
        let sql = "SELECT FROM torrents WHERE info_hash = $1 FOR UPDATE NOWAIT";
        let row = sqlx::query(sql).bind(self.torrent().as_bytes().to_vec());
        is_free(row.execute(&self.database.pool).await)
    }

    async fn filter_is_free(&self, takes: &'static str) -> Result<bool> {
        let sql = format!("SELECT {takes}(hashtextextended('bloom_filters:blocked_torrents', 0))");
        let sql = sqlx::query_scalar(sqlx::AssertSqlSafe(sql));
        Ok(sql.fetch_one(&self.database.pool).await?)
    }

    // ---- What there is

    async fn state(&self) -> Result<Value> {
        let torrents = self.database.torrents().await;
        let is_blocked = !blocked(&self.database, &[self.torrent()]).await?.is_empty();
        let mut saves = Vec::new();
        for name in CRAWLERS {
            let state = match self.saves.get(name) {
                Some(save) => {
                    let has_ended = save.program.end().is_some();
                    let is_there = torrents.contains_key(&hex(save.other));
                    ensure!(
                        is_there == (has_ended || save.unheard),
                        "the other torrent of {name} is there: {is_there}"
                    );
                    self.state_of(name, save).await?
                }
                None => json!("Idle"),
            };
            saves.push(json!([name, state]));
        }
        let (mut deletions, mut anew, mut acted) = (Vec::new(), Vec::new(), Vec::new());
        for (name, (deletion, found)) in &self.deletions {
            let holds = Holds::of(&self.database, name).await?;
            let found = json!({ "found": found });
            let state = match &deletion.at {
                At::End(Ok(())) => json!("Reported"),
                At::End(Err(BlockError::SavedAgain)) => json!("GaveUp"),
                At::End(Err(error)) => bail!("{name}: {error}"),
                _ if deletion.is_before(BEGINS) => json!("NotYet"),
                _ if !holds.has_filter => json!({ "Deleted": found }),
                _ if deletion.is_before(LOOKS) => json!({ "HasFilter": found }),
                At::Commit(_) => json!({ "Looked": found }),
                At::Statement(_) | At::Between => bail!("{name} stands somewhere else"),
            };
            deletions.push(json!([name, state]));
            anew.push(json!([name, deletion.begun - 1]));
            if matches!(deletion.end(), Some(Ok(()))) {
                acted.push(name);
            }
        }
        Ok(json!({
            "row": torrents.contains_key(&hex(self.torrent())),
            "blocked": is_blocked,
            "saves": saves,
            "deletions": deletions,
            "scrapes": [],
            "anew": anew,
            "faults": self.faults,
            "acted": acted,
        }))
    }

    /// `state` has seen that the other torrent of the batch is there if this has ended.
    async fn state_of(&self, name: &str, save: &Save) -> Result<Value> {
        let left_out = |has_ended| json!({ "LeftOut": { "has_saved_others": has_ended } });
        if let Some(without) = save.program.end() {
            if without.is_empty() {
                return Ok(json!("Saved"));
            }
            let is_right = without[..] == [self.torrent()];
            ensure!(is_right, "{name} leaves out {without:?}");
            return Ok(left_out(true));
        }
        if save.has_left_out() {
            return Ok(left_out(false));
        }
        if save.waits() {
            return Ok(json!("Waits"));
        }
        let holds = Holds::of(&self.database, name).await?;
        Ok(json!({ "Open": {
            "wrote": holds.has_written,
            "locked": holds.has_filter,
            "asked": matches!(save.program.at, At::Commit(_)),
        } }))
    }
}

/// What the open transaction of a program has, as PostgreSQL knows it.
struct Holds {
    has_written: bool,
    has_filter: bool,
}

impl Holds {
    async fn of(database: &Database, name: &str) -> Result<Self> {
        let row = sqlx::query(
            "SELECT coalesce(bool_or(backend_xid IS NOT NULL), false) AS has_written, \
                    coalesce(bool_or(EXISTS (SELECT FROM pg_locks AS lock \
                      WHERE lock.pid = activity.pid AND locktype = 'advisory' AND granted)), \
                      false) AS has_filter \
             FROM pg_stat_activity AS activity \
             WHERE application_name = $1 AND datname = current_database()",
        )
        .bind(name)
        .fetch_one(&database.pool)
        .await?;
        Ok(Self {
            has_written: row.try_get("has_written")?,
            has_filter: row.try_get("has_filter")?,
        })
    }
}

fn is_free(locked: Result<PgQueryResult, sqlx::Error>) -> Result<bool> {
    let is_locked = |error: &sqlx::Error| {
        let error = error.as_database_error();
        error.and_then(|error| error.code()).as_deref() == Some(IS_LOCKED)
    };
    match locked {
        Ok(_) => Ok(true),
        Err(error) if is_locked(&error) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn hash_of(name: &str) -> InfoHash {
    let hash: [u8; 20] = Sha1::digest(name).into();
    hash.into()
}

fn with_one_file(info_hash: InfoHash) -> DhtTorrentWrite {
    DhtTorrentWrite {
        info_hash,
        info_hash_v1: Some(info_hash),
        info_hash_v2: None,
        meta_version: 1,
        name: info_hash.to_string(),
        size: 1,
        private: false,
        files_status: FilesStatus::Single,
        files_count: None,
        files_data: None,
        file_extensions: None,
        files: Vec::new(),
        summary: None,
        pieces: None,
    }
}

/// Zero means the row stays. Otherwise the number says before which
/// transaction it is blocked. A new omission can follow an earlier one
/// only if the previous transaction had something to leave out.
#[tokio::test]
#[ignore = "requires BITMAGNET_DHT_CRAWLER_TEST_DATABASE_URL"]
async fn the_writer_names_exactly_the_torrents_left_out() -> Result<()> {
    in_copy("omissions", omission_rounds).await
}

async fn omission_rounds(database: &Database) -> Result<()> {
    let mut keys = ["first", "second", "third"].map(hash_of);
    keys.sort_unstable();
    keys.rotate_right(1);
    let mut checked = 0;
    for code in 0..64 {
        // Three positions, each staying or leaving in round 1, 2 or 3.
        let rounds = [code % 4, code / 4 % 4, code / 16];
        let last = rounds.into_iter().max().unwrap();
        if !(1..=last).all(|n| rounds.contains(&n)) {
            continue;
        }
        database.empty().await;
        database.forget_the_filter(false).await;
        let batch = keys.map(with_one_file);
        let mut save = Program::start(database, "writer", Rules::default(), |pool| async move {
            PgDhtTorrentBatchWriter::new(pool).write_batch(&batch).await
        })
        .await?;
        let mut omitted = Vec::new();
        for round in 1..=last {
            assert!(save.is_before(BEGINS));
            let mut names = Vec::new();
            for (key, when) in keys.into_iter().zip(rounds) {
                if when == round {
                    names.push(model_hash(key));
                    omitted.push(key);
                }
            }
            delete_and_block(&database.crawler_pool, Doomed::AskedFor(&names)).await?;
            save.goes_on().await?;
            assert!(database.torrents().await.is_empty());
            assert!(database.jobs().await.is_empty());
        }

        let kept: Vec<_> = keys
            .into_iter()
            .filter(|id| !omitted.contains(id))
            .map(hex)
            .collect();
        if !kept.is_empty() {
            assert!(save.is_before(BEGINS), "the other rows need a save");
            save.goes_on().await?;
            assert!(matches!(save.at, At::Commit(_)));
            save.goes_on().await?;
        }
        let Some(Ok(answer)) = save.end() else {
            panic!(
                "expected the omitted keys for {rounds:?}, got {:?}",
                save.end()
            );
        };
        let mut answer = answer.clone();
        save.kill(database).await;
        answer.sort_unstable();
        omitted.sort_unstable();
        assert_eq!(answer, omitted, "exact omitted keys for {rounds:?}");

        let rows = database.torrents().await;
        assert_eq!(rows.len(), kept.len());
        for key in &kept {
            assert_eq!(rows[key].version, 1);
            assert_eq!(rows[key].parts, [0, 0, 1, 0]);
        }
        let jobs = database.jobs().await;
        if kept.is_empty() {
            assert!(jobs.is_empty());
        } else {
            assert_eq!(jobs.len(), 1);
            assert!(jobs[0].is_active());
            assert_eq!(jobs[0].queue, "process_torrent");
            assert_eq!(jobs[0].row["payload"], json!({ "InfoHashes": kept }));
        }
        checked += 1;
    }
    assert_eq!(checked, 26);
    Ok(())
}

/// Somebody else saves it, and nothing beside its row.
pub(super) async fn save_row(
    to: impl sqlx::PgExecutor<'_>,
    info_hash: InfoHash,
) -> Result<PgQueryResult, sqlx::Error> {
    sqlx::query(
        "INSERT INTO torrents (info_hash, name, size, private, files_status, created_at, updated_at) \
         VALUES ($1, 'saved by somebody else', 1, false, 'single', now(), now()) \
         ON CONFLICT (info_hash) DO UPDATE SET updated_at = now()",
    )
    .bind(info_hash.as_bytes().to_vec())
    .execute(to)
    .await
}

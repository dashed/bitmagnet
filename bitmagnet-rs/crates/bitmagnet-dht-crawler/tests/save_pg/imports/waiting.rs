//! Both writers find the same waiting job. It must still be there after the
//! crawler loses its answer, the first claim is lost and the crawler saves again.

use super::{
    commit, seed_pair, server, through, wait_for, worker, CommitProxy, Crawler, Database, Fate,
    Job, JobVerdict, Pair, Stop,
};

async fn one(db: &Database, pair: &Pair, version: u64, title: &str, held: bool) -> Job {
    let seen = pair.observe(db, version, title).await;
    let [job]: [Job; 1] = seen.jobs.try_into().expect("only the original job");
    assert_eq!(job.row["priority"], 0);
    assert_eq!(job.row["retries"], 0);
    if held {
        assert_eq!(seen.locked, std::slice::from_ref(&job.id));
    } else {
        assert!(seen.locked.is_empty());
    }
    job
}

async fn due(db: &Database, id: &str) -> bool {
    sqlx::query_scalar("SELECT run_after <= clock_timestamp() FROM queue_jobs WHERE id = $1")
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .expect("when the job can run")
}

async fn note(db: &Database, id: &str) -> Option<(Option<String>, i32)> {
    sqlx::query_as(
        "SELECT claim::text, pauses FROM queue_job_starts \
         WHERE job_id = $1 AND queue = 'process_torrent'",
    )
    .bind(id)
    .fetch_optional(&db.pool)
    .await
    .expect("read the committed start")
}

async fn ran(db: &Database, id: &str) -> bool {
    if let Some(claim) = worker::claim(db, id).await {
        claim.abandon().await;
        return true;
    }
    false
}

async fn overlap(db: &Database, pair: &Pair, job: &Job) {
    let mut crawler = Crawler::start(db, "again", 2).await;
    let mut proxy = CommitProxy::before(server(db).await).await;
    let pool = through(db, &proxy, "import");
    assert_eq!(crawler.save(db, &pair.batch).await, Stop::Commits);
    let schedule = async {
        wait_for(db, "import", &crawler.name).await;
        if ran(db, &job.id).await {
            crawler.kill(db).await;
            panic!("the job ran before the crawler committed");
        }
        assert_eq!(&one(db, pair, 1, "old", true).await, job);
        assert_eq!(crawler.end(db, Fate::ReplyLost).await, Stop::Rests);
        assert_eq!(crawler.counted().ended(), 0);
        crawler.kill(db).await;

        let held = proxy.held().await;
        assert!(
            !ran(db, &job.id).await,
            "the job ran before the import committed"
        );
        assert_eq!(&one(db, pair, 2, "old", true).await, job);
        held.end(Fate::Acknowledged).await;
    };
    tokio::join!(pair.upload(&pool, "new"), schedule);
    pool.close().await;
    proxy.cut().await;
    assert_eq!(&one(db, pair, 2, "new", false).await, job);
}

pub(super) async fn exercise(db: &Database) {
    let pair = Pair::new();
    let seed = seed_pair(db, &pair).await;
    worker::make_all_due(db).await;
    let job = one(db, &pair, 1, "old", false).await;
    assert_eq!(job.id, seed.id);
    assert_eq!(job.fingerprint, seed.fingerprint);
    assert_eq!(job.status, "pending");
    assert!(due(db, &job.id).await);
    assert_eq!(note(db, &job.id).await, None);
    overlap(db, &pair, &job).await;

    let first = pair.claim(db, &job.id, 2, "new").await;
    let claimed = one(db, &pair, 2, "new", true).await;
    assert_eq!(claimed.id, job.id);
    assert_eq!(claimed.fingerprint, job.fingerprint);
    assert_eq!(claimed.status, "pending");
    let (Some(start), 0) = note(db, &job.id).await.expect("first claim") else {
        panic!("no first claim or already paused");
    };
    first.abandon().await;
    // Abort drops the claim. Wait for PostgreSQL to finish rolling it back.
    sqlx::query("SELECT id FROM queue_jobs WHERE id = $1 FOR UPDATE")
        .bind(&job.id)
        .fetch_one(&db.reconnected().await.pool)
        .await
        .expect("the claim released its job");
    assert_eq!(one(db, &pair, 2, "new", false).await, claimed);
    assert!(due(db, &job.id).await);
    assert_eq!(note(db, &job.id).await, Some((Some(start.clone()), 0)));

    let mut replay = Crawler::start(db, "replay", 2).await;
    assert_eq!(replay.save(db, &pair.batch).await, Stop::Commits);
    assert_eq!(one(db, &pair, 2, "new", true).await, claimed);
    commit(db, &mut replay).await;
    replay.kill(db).await;
    assert_eq!(one(db, &pair, 3, "new", false).await, claimed);
    assert_eq!(note(db, &job.id).await, Some((Some(start), 0)));

    assert!(
        !ran(db, &job.id).await,
        "a lost claim ran without its pause"
    );
    let paused = one(db, &pair, 3, "new", false).await;
    assert_eq!(paused.id, job.id);
    assert_eq!(paused.fingerprint, job.fingerprint);
    assert_eq!(paused.status, "pending");
    assert!(!due(db, &job.id).await);
    assert_eq!(note(db, &job.id).await, Some((None, 1)));

    // This poll makes the job due again. Its handler must see both new versions.
    let next = pair.claim(db, &job.id, 3, "new").await;
    assert!(matches!(note(db, &job.id).await, Some((Some(_), 1))));
    next.end(JobVerdict::Complete).await;
    let done = one(db, &pair, 3, "new", false).await;
    assert_eq!(done.id, job.id);
    assert_eq!(done.fingerprint, job.fingerprint);
    assert_eq!(done.status, "processed");
    assert_eq!(note(db, &job.id).await, None);
}

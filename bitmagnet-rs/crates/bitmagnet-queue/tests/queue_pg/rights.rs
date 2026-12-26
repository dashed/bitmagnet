//! The rights of the queue workers in the database: the batch worker's are taken away one at a
//! time, and both are refused what is not theirs.

use super::rights_of::{needless_rights, rights_elsewhere};
use super::*;

const BATCH_ROLES: &[&str] = &["rights_test_owner", "rights_test_worker"];

/// Everything that the batch worker calls, so that each function reaches its tables.
const BATCH_WORKER_CALLS: &[&str] = &[
    "SELECT * FROM public.process_torrent_batch_claim_job()",
    "SELECT public.process_torrent_batch_settle_processed('ends', 0)",
    "SELECT public.process_torrent_batch_settle_retry('waits', 0, 'error', 16)",
    "SELECT public.process_torrent_batch_settle_failed('fails', 2, 'error')",
    "SELECT * FROM public.process_torrent_batch_select_page(\
       decode(repeat('00', 20), 'hex'), now(), ARRAY['movie'], true, false, 10)",
    "SELECT public.process_torrent_batch_enqueue_plan(\
       ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[4], '{}', now(), now())",
    "SELECT * FROM public.process_torrent_batch_status_counts()",
    "SELECT * FROM public.queue_delete_overdue_jobs()",
    "SELECT public.process_torrent_batch_queue_job_start('ends', gen_random_uuid())",
    "SELECT public.process_torrent_batch_queue_job_lost_claim('ends')",
    "SELECT public.process_torrent_batch_queue_job_pause('ends', 600)",
    "SELECT public.process_torrent_batch_queue_job_start_undone('ends', gen_random_uuid())",
    "SELECT public.process_torrent_batch_queue_job_start_settled('ends')",
];

/// Calls everything as the worker. Leaves no trace.
async fn call_as_batch_worker(transaction: &mut sqlx::PgConnection) -> Result<(), sqlx::Error> {
    sqlx::raw_sql("SAVEPOINT calls; SET LOCAL ROLE rights_test_worker")
        .execute(&mut *transaction)
        .await?;
    let mut called = Ok(());
    for call in BATCH_WORKER_CALLS {
        if called.is_ok() {
            called = sqlx::query(*call)
                .execute(&mut *transaction)
                .await
                .map(|_| ());
        }
    }
    sqlx::raw_sql("ROLLBACK TO calls")
        .execute(transaction)
        .await?;
    called
}

/// The rights in `testdata/roles/process_torrent_batch.sql` are enough for all that
/// the batch worker calls, and each of them is needed. The drivers do not show this:
/// no job of theirs fails for good, and no batch asks for a type of content.
///
/// `USAGE` on the schema and on the type is left out. Everybody has it, unless a
/// deployment takes it away.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn the_batch_worker_needs_all_its_rights_and_no_more() {
    let pool = connect().await;
    reset(&pool).await;
    for job in ["ends", "waits", "fails"] {
        seed(
            &pool,
            job,
            PROCESS_TORRENT_BATCH,
            "pending",
            0,
            -1,
            0,
            2,
            "{}",
        )
        .await;
    }
    seed_overdue_jobs(&pool, 1).await;
    let roles = include_str!("../../../../../testdata/roles/process_torrent_batch.sql")
        .replace("{owner}", "rights_test_owner")
        .replace("{runtime}", "rights_test_worker");
    let mut transaction = pool.begin().await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(roles))
        .execute(&mut *transaction)
        .await
        .unwrap();

    call_as_batch_worker(&mut transaction)
        .await
        .expect("the rights are enough");
    let (rights, needless) =
        needless_rights(&mut transaction, BATCH_ROLES, call_as_batch_worker).await;
    assert!(rights >= BATCH_WORKER_CALLS.len(), "only {rights} rights");
    assert_eq!(needless, Vec::<String>::new());
    assert_eq!(
        rights_elsewhere(&mut transaction, BATCH_ROLES).await,
        [
            "rights_test_owner has rights on schema public",
            "rights_test_owner has rights on type queue_job_status",
            "rights_test_worker has rights on schema public",
        ]
    );

    // One that is too much would be noticed.
    sqlx::raw_sql("GRANT DELETE ON public.torrents TO rights_test_owner")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let (_, needless) = needless_rights(&mut transaction, BATCH_ROLES, call_as_batch_worker).await;
    assert_eq!(needless, ["DELETE ON torrents FROM rights_test_owner"]);
    transaction.rollback().await.unwrap();
}

/// Every function of the batch worker, and none of another role.
const BATCH: &str = "rights_test_worker";
/// The `process_torrent` worker.
const TORRENTS: &str = "rights_test_torrents";

/// What neither worker's role may do, although PostgreSQL would know how.
const REFUSED: &[(&str, &str)] = &[
    // The batch worker sees no table. All it does goes through its functions.
    (BATCH, "SELECT count(*) FROM public.queue_jobs"),
    (BATCH, "SELECT count(*) FROM public.torrents"),
    (BATCH, "INSERT INTO public.queue_jobs (queue) VALUES ('process_torrent_batch')"),
    (BATCH, "UPDATE public.queue_jobs SET status = 'processed'"),
    (BATCH, "UPDATE public.queue_jobs SET retries = 0"),
    (BATCH, "DELETE FROM public.queue_jobs"),
    (BATCH, "SELECT public.ensure_process_torrent_jobs(ARRAY['{}'], ARRAY[now()], ARRAY[0], ARRAY[2], now())"),
    (BATCH, "SET LOCAL ROLE rights_test_owner"),
    // The process_torrent worker deletes no job and changes none of what a job asks for.
    (TORRENTS, "DELETE FROM public.queue_jobs"),
    (TORRENTS, "TRUNCATE public.queue_jobs"),
    (TORRENTS, "UPDATE public.queue_jobs SET queue = 'process_torrent_batch'"),
    (TORRENTS, "UPDATE public.queue_jobs SET payload = '{}'"),
    (TORRENTS, "UPDATE public.queue_jobs SET priority = 20"),
    (TORRENTS, "UPDATE public.queue_jobs SET max_retries = 100"),
    // A new set of tries is for what a person asks for. The first call queues the job.
    (TORRENTS, "SELECT public.ensure_process_torrent_jobs(\
         ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[0], ARRAY[2], now()); \
       SELECT public.ensure_process_torrent_jobs(\
         ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[0], ARRAY[2], now(), due_now => true)"),
    // The queue of batches is not its own.
    (TORRENTS, "SELECT * FROM public.process_torrent_batch_claim_job()"),
    (TORRENTS, "SELECT public.process_torrent_batch_settle_processed('batch', 0)"),
    (TORRENTS, "SELECT public.process_torrent_batch_settle_retry('batch', 0, 'error', 16)"),
    (TORRENTS, "SELECT public.process_torrent_batch_settle_failed('batch', 2, 'error')"),
    (TORRENTS, "SELECT public.process_torrent_batch_enqueue_plan(\
       ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[4], '{}', now(), now())"),
    (TORRENTS, "SELECT * FROM public.queue_delete_overdue_jobs()"),
    // Of a torrent it locks what others write.
    (TORRENTS, "UPDATE public.torrents SET name = ''"),
    (TORRENTS, "INSERT INTO public.torrents (info_hash) VALUES ('')"),
    (TORRENTS, "UPDATE public.torrent_hints SET title = ''"),
    (TORRENTS, "DELETE FROM public.torrent_hints"),
    (TORRENTS, "DELETE FROM public.torrents_torrent_sources"),
    (TORRENTS, "DELETE FROM public.content"),
    (TORRENTS, "DELETE FROM public.deleted_torrents"),
    (TORRENTS, "DELETE FROM public.bloom_filters"),
    (TORRENTS, "INSERT INTO public.goose_db_version (version_id, is_applied) VALUES (1, true)"),
    (TORRENTS, "CREATE TABLE public.more (id int)"),
];

async fn call_as(
    transaction: &mut sqlx::PgConnection,
    role: &str,
    call: &str,
) -> Result<(), sqlx::Error> {
    let sql = format!("SAVEPOINT call; SET LOCAL SESSION AUTHORIZATION {role}; {call}");
    let called = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&mut *transaction)
        .await
        .map(|_| ());
    sqlx::raw_sql("ROLLBACK TO call")
        .execute(transaction)
        .await?;
    called
}

/// PostgreSQL itself keeps the roles of the two workers from what is not theirs. The functions of
/// the batch worker run with their owner's rights, so they check the queue themselves.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_worker_is_refused_what_is_not_its_own() {
    let pool = connect().await;
    reset(&pool).await;
    for (job, queue) in [
        ("batch", PROCESS_TORRENT_BATCH),
        ("torrents", PROCESS_TORRENT),
    ] {
        seed(&pool, job, queue, "pending", 0, -1, 0, 2, "{}").await;
    }
    let mut transaction = pool.begin().await.unwrap();
    for roles in [
        include_str!("../../../../../testdata/roles/process_torrent_batch.sql")
            .replace("{owner}", "rights_test_owner")
            .replace("{runtime}", BATCH),
        include_str!("../../../../../testdata/roles/process_torrent.sql")
            .replace("{runtime}", TORRENTS),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(roles))
            .execute(&mut *transaction)
            .await
            .unwrap();
    }

    for (role, call) in REFUSED {
        match call_as(&mut transaction, role, call).await {
            Ok(()) => panic!("{role} may: {call}"),
            Err(error) => {
                let code = error.as_database_error().and_then(|error| error.code());
                assert_eq!(code.as_deref(), Some("42501"), "{role}: {call}: {error}");
            }
        }
    }

    // Each role can use all five calls for its queue. A job of the other
    // queue looks like no job at all, even if the worker knows its ID.
    for (role, prefix, own, other) in [
        (BATCH, "process_torrent_batch_", "batch", "torrents"),
        (TORRENTS, "", "torrents", "batch"),
    ] {
        for (function, arguments) in [
            ("start", ", gen_random_uuid()"),
            ("start_undone", ", gen_random_uuid()"),
            ("start_settled", ""),
            ("lost_claim", ""),
            ("pause", ", 600"),
        ] {
            let call =
                |job| format!("SELECT public.{prefix}queue_job_{function}('{job}'{arguments})");
            call_as(&mut transaction, role, &call(own))
                .await
                .expect("the worker's own job");
            let error = call_as(&mut transaction, role, &call(other))
                .await
                .unwrap_err();
            assert_database_code(error, "P0002");
        }
        let granted: Vec<String> = sqlx::query_scalar(
            "SELECT p.proname::text FROM pg_proc p \
             WHERE p.pronamespace = 'public'::regnamespace \
               AND (p.proname LIKE 'queue_job_%' OR p.proname LIKE 'process_torrent_batch_queue_job_%') \
               AND has_function_privilege($1, p.oid, 'EXECUTE') ORDER BY 1",
        )
        .bind(role)
        .fetch_all(&mut *transaction)
        .await
        .unwrap();
        let wanted = [
            "lost_claim",
            "pause",
            "start",
            "start_settled",
            "start_undone",
        ]
        .map(|name| format!("{prefix}queue_job_{name}"));
        assert_eq!(granted, wanted, "{role}");
    }

    for settle in [
        "processed('torrents', 0)",
        "retry('torrents', 0, 'error', 16)",
        "failed('torrents', 2, 'error')",
    ] {
        let call = format!("SELECT public.process_torrent_batch_settle_{settle}");
        let error = call_as(&mut transaction, BATCH, &call).await.unwrap_err();
        assert_database_code(error, "P0002");
    }
    let claims =
        "DO $$ BEGIN ASSERT (SELECT array_agg(id) FROM public.process_torrent_batch_claim_job()) \
                  = ARRAY['batch']; END $$";
    call_as(&mut transaction, BATCH, claims)
        .await
        .expect("it claims its own job and no other");

    // Whoever may call a function that runs with its owner's rights must not choose what the names in
    // it stand for, and it must be meant for them.
    let open: Vec<String> = sqlx::query_scalar(
        "SELECT p.oid::regprocedure::text FROM pg_proc AS p \
         WHERE p.prosecdef AND p.pronamespace = 'public'::regnamespace \
           AND (NOT coalesce('search_path=pg_catalog, pg_temp' = ANY(p.proconfig), false) \
                OR has_function_privilege('public', p.oid, 'EXECUTE'))",
    )
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(open, Vec::<String>::new());
    transaction.rollback().await.unwrap();
}

/// Queues a job for a torrent as `role`, and the same job again while the first one waits. Leaves no
/// trace.
async fn queue_twice(
    connection: &mut sqlx::PgConnection,
    role: &str,
    due_now: bool,
) -> Result<(), sqlx::Error> {
    let params = ProcessTorrentParams {
        info_hashes: ProtocolId::zero().into(),
        ..ProcessTorrentParams::default()
    };
    let jobs = [process_torrent_job(&params, QueueJobOptions::default()).expect("a job")];
    let mut transaction = connection.begin().await?;
    let as_role = format!("SET LOCAL SESSION AUTHORIZATION {role}");
    sqlx::raw_sql(sqlx::AssertSqlSafe(as_role))
        .execute(&mut *transaction)
        .await?;
    let mut queued = Ok(());
    for _ in 0..2 {
        if queued.is_ok() {
            queued = if due_now {
                let statement = ensure_jobs_due_now(&jobs).expect("a statement");
                (statement.execute(&mut *transaction).await)
                    .map(|_| ())
                    .map_err(QueuePgError::Database)
            } else {
                ensure_jobs_after_commit(&mut transaction, &jobs).await
            };
        }
    }
    transaction.rollback().await?;
    queued.map_err(|error| match error {
        QueuePgError::Database(error) => error,
        other => panic!("{other}"),
    })
}

/// Whoever changes a torrent queues a job for it with three rights, and those are not enough to make
/// a job due that waits. The rights are the ones in CONTRACT.md. `UPDATE` of one column is for the lock
/// on a job that waits, and which column that is doesn't matter.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn a_producer_needs_its_rights_and_no_more() {
    let pool = connect().await;
    reset(&pool).await;
    let mut transaction = pool.begin().await.unwrap();
    sqlx::raw_sql(
        "CREATE ROLE rights_test_producer; \
         GRANT SELECT, INSERT, UPDATE (status) ON public.queue_jobs TO rights_test_producer; \
         CREATE ROLE rights_test_asker; \
         GRANT SELECT, INSERT, UPDATE (status, retries, run_after, priority) \
           ON public.queue_jobs TO rights_test_asker",
    )
    .execute(&mut *transaction)
    .await
    .unwrap();

    for (role, due_now, rights) in [
        ("rights_test_producer", false, 3),
        ("rights_test_asker", true, 6),
    ] {
        let work = async |connection: &mut sqlx::PgConnection| {
            queue_twice(connection, role, due_now).await
        };
        work(&mut transaction).await.expect("the rights are enough");
        let (all, needless) = needless_rights(&mut transaction, &[role], work).await;
        assert_eq!((all, needless), (rights, Vec::new()), "{role}");
    }
    let error = queue_twice(&mut transaction, "rights_test_producer", true)
        .await
        .expect_err("a program may not give a job its tries back");
    assert_database_code(error, "42501");
    transaction.rollback().await.unwrap();
}

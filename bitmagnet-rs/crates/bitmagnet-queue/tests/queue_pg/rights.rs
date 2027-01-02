//! The rights of the queue workers in the database: the batch worker's are taken away one at a
//! time, and both are refused what is not theirs.

use std::collections::BTreeSet;

use futures::FutureExt as _;

use super::rights_of::{assert_exact_grants, effective_grants, needless_rights, rights_elsewhere};
use super::*;

const BATCH_ROLES: &[&str] = &["rights_test_owner", "rights_test_worker"];

/// Expected effective grants for `testdata/roles/process_torrent_batch.sql` on a freshly
/// migrated database, matching the `GRANT`/`REVOKE` form of `testdata/roles/rights.sql`.
const EXPECTED_BATCH_GRANTS: &[(&str, &str)] = &[
    // Owner role: tables read/written by the SECURITY DEFINER capabilities.
    ("SELECT ON torrents", "rights_test_owner"),
    ("SELECT ON torrent_contents", "rights_test_owner"),
    ("SELECT ON queue_jobs", "rights_test_owner"),
    ("INSERT ON queue_jobs", "rights_test_owner"),
    ("UPDATE ON queue_jobs", "rights_test_owner"),
    ("DELETE ON queue_jobs", "rights_test_owner"),
    ("SELECT ON queue_job_starts", "rights_test_owner"),
    ("INSERT ON queue_job_starts", "rights_test_owner"),
    ("UPDATE ON queue_job_starts", "rights_test_owner"),
    ("DELETE ON queue_job_starts", "rights_test_owner"),
    // Runtime role: only EXECUTE on its 13 queue/batch/cleanup/metrics/note capabilities.
    (
        "EXECUTE ON FUNCTION process_torrent_batch_claim_job()",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_settle_processed(text,bigint)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_settle_retry(text,bigint,text,bigint)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_settle_failed(text,bigint,text)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_select_page(bytea,timestamp with time zone,text[],boolean,boolean,bigint)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_enqueue_plan(text[],timestamp with time zone[],integer[],text,timestamp with time zone,timestamp with time zone)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_status_counts()",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION queue_delete_overdue_jobs()",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_queue_job_start(text,uuid)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_queue_job_start_undone(text,uuid)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_queue_job_start_settled(text)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_queue_job_lost_claim(text)",
        "rights_test_worker",
    ),
    (
        "EXECUTE ON FUNCTION process_torrent_batch_queue_job_pause(text,bigint)",
        "rights_test_worker",
    ),
];

/// Every function whose ownership `testdata/roles/process_torrent_batch.sql` transfers to `{owner}`.
const EXPECTED_BATCH_OWNED_FUNCTIONS: &[&str] = &[
    "process_torrent_batch_claim_job()",
    "process_torrent_batch_enqueue_plan(text[],timestamp with time zone[],integer[],text,timestamp with time zone,timestamp with time zone)",
    "process_torrent_batch_queue_job_lost_claim(text)",
    "process_torrent_batch_queue_job_pause(text,bigint)",
    "process_torrent_batch_queue_job_start(text,uuid)",
    "process_torrent_batch_queue_job_start_settled(text)",
    "process_torrent_batch_queue_job_start_undone(text,uuid)",
    "process_torrent_batch_select_page(bytea,timestamp with time zone,text[],boolean,boolean,bigint)",
    "process_torrent_batch_settle_failed(text,bigint,text)",
    "process_torrent_batch_settle_processed(text,bigint)",
    "process_torrent_batch_settle_retry(text,bigint,text,bigint)",
    "process_torrent_batch_status_counts()",
    "queue_delete_overdue_jobs()",
    "queue_job_lost_claim(text)",
    "queue_job_lost_claim_for(text,text)",
    "queue_job_note_queue(text,text)",
    "queue_job_pause(text,bigint)",
    "queue_job_pause_for(text,bigint,text)",
    "queue_job_start(text,uuid)",
    "queue_job_start_for(text,uuid,text)",
    "queue_job_start_settled(text)",
    "queue_job_start_settled_for(text,text)",
    "queue_job_start_undone(text,uuid)",
    "queue_job_start_undone_for(text,uuid,text)",
];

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
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn the_batch_worker_needs_all_its_rights_and_no_more() {
    let pool = connect().await;
    reset(&pool).await;
    for (job, status, retries) in [
        ("ends", "pending", 0),
        ("waits", "pending", 0),
        ("fails", "retry", 1),
    ] {
        seed(
            &pool,
            job,
            PROCESS_TORRENT_BATCH,
            status,
            0,
            -1,
            retries,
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
    assert_exact_grants(&mut transaction, BATCH_ROLES, EXPECTED_BATCH_GRANTS).await;
    let owned: Vec<String> = sqlx::query_scalar(
        "SELECT p.oid::regprocedure::text FROM pg_proc AS p \
         WHERE p.pronamespace = 'public'::regnamespace \
           AND p.proowner = 'rights_test_owner'::regrole \
         ORDER BY 1",
    )
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(
        owned, EXPECTED_BATCH_OWNED_FUNCTIONS,
        "owner function transfer mismatch"
    );
    // PUBLIC holds no privilege on queue_jobs or queue_job_starts.
    let public_table_grants: Vec<String> = sqlx::query_scalar(
        "SELECT format('%s ON %s', acl.privilege_type, c.oid::regclass) \
         FROM pg_class AS c, aclexplode(c.relacl) AS acl \
         WHERE c.relnamespace = 'public'::regnamespace \
           AND c.relname IN ('queue_jobs', 'queue_job_starts') \
           AND acl.grantee = 0 \
         ORDER BY 1",
    )
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(public_table_grants, Vec::<String>::new());
    assert_eq!(
        rights_elsewhere(&mut transaction, BATCH_ROLES).await,
        [
            "rights_test_owner has rights on schema public",
            "rights_test_owner has rights on type queue_job_status",
            "rights_test_worker has rights on schema public",
        ]
    );

    // One that is too much on either owner or runtime is noticed.
    sqlx::raw_sql(
        "GRANT DELETE ON public.torrents TO rights_test_owner; \
         GRANT SELECT ON public.queue_jobs TO rights_test_worker",
    )
    .execute(&mut *transaction)
    .await
    .unwrap();
    let (_, mut needless) =
        needless_rights(&mut transaction, BATCH_ROLES, call_as_batch_worker).await;
    needless.sort();
    assert_eq!(
        needless,
        [
            "DELETE ON torrents FROM rights_test_owner",
            "SELECT ON queue_jobs FROM rights_test_worker",
        ]
    );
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
    (BATCH, "SELECT count(*) FROM public.queue_job_starts"),
    (BATCH, "DELETE FROM public.queue_job_starts"),
    (BATCH, "SELECT count(*) FROM public.torrents"),
    (BATCH, "DELETE FROM public.torrents"),
    (BATCH, "DELETE FROM public.torrent_contents"),
    (BATCH, "DELETE FROM public.bloom_filters"),
    (BATCH, "DELETE FROM public.deleted_torrents"),
    (BATCH, "INSERT INTO public.queue_jobs (queue) VALUES ('process_torrent_batch')"),
    (BATCH, "UPDATE public.queue_jobs SET status = 'processed'"),
    (BATCH, "UPDATE public.queue_jobs SET retries = 0"),
    (BATCH, "DELETE FROM public.queue_jobs"),
    (BATCH, "TRUNCATE public.queue_jobs"),
    (BATCH, "SELECT public.ensure_process_torrent_jobs(ARRAY['{}'], ARRAY[now()], ARRAY[0], ARRAY[2], now())"),
    (BATCH, "SELECT public.queue_job_start('torrents', gen_random_uuid())"),
    (BATCH, "SELECT public.queue_job_note_queue('batch', 'process_torrent_batch')"),
    (BATCH, "SELECT * FROM public.ingest_shadow_claim_job()"),
    (BATCH, "CREATE TABLE public.more (id int)"),
    (BATCH, "SET LOCAL ROLE rights_test_owner"),
    // The process_torrent worker deletes no job and changes none of what a job asks for.
    (TORRENTS, "DELETE FROM public.queue_jobs"),
    (TORRENTS, "TRUNCATE public.queue_jobs"),
    (TORRENTS, "UPDATE public.queue_jobs SET queue = 'process_torrent_batch'"),
    (TORRENTS, "UPDATE public.queue_jobs SET payload = '{}'"),
    (TORRENTS, "UPDATE public.queue_jobs SET fingerprint = 'x'"),
    (TORRENTS, "UPDATE public.queue_jobs SET priority = 20"),
    (TORRENTS, "UPDATE public.queue_jobs SET max_retries = 100"),
    (TORRENTS, "SELECT count(*) FROM public.queue_job_starts"),
    (TORRENTS, "DELETE FROM public.queue_job_starts"),
    // A new set of tries is for what a person asks for. The first call queues the job.
    (TORRENTS, "SELECT public.ensure_process_torrent_jobs(\
         ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[0], ARRAY[2], now()); \
       SELECT public.ensure_process_torrent_jobs(\
         ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[0], ARRAY[2], now(), due_now => true)"),
    // The queue of batches and other capabilities are not its own.
    (TORRENTS, "SELECT * FROM public.process_torrent_batch_claim_job()"),
    (TORRENTS, "SELECT public.process_torrent_batch_settle_processed('batch', 0)"),
    (TORRENTS, "SELECT public.process_torrent_batch_settle_retry('batch', 0, 'error', 16)"),
    (TORRENTS, "SELECT public.process_torrent_batch_settle_failed('batch', 2, 'error')"),
    (TORRENTS, "SELECT * FROM public.process_torrent_batch_select_page(\
       decode(repeat('00', 20), 'hex'), now(), ARRAY['movie'], true, false, 10)"),
    (TORRENTS, "SELECT public.process_torrent_batch_enqueue_plan(\
       ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[4], '{}', now(), now())"),
    (TORRENTS, "SELECT * FROM public.process_torrent_batch_status_counts()"),
    (TORRENTS, "SELECT * FROM public.queue_delete_overdue_jobs()"),
    (TORRENTS, "SELECT public.process_torrent_batch_queue_job_start('batch', gen_random_uuid())"),
    (TORRENTS, "SELECT public.queue_job_note_queue('torrents', 'process_torrent')"),
    (TORRENTS, "SELECT * FROM public.ingest_shadow_claim_job()"),
    // Of a torrent it locks what others write.
    (TORRENTS, "UPDATE public.torrents SET name = ''"),
    (TORRENTS, "INSERT INTO public.torrents (info_hash) VALUES ('')"),
    (TORRENTS, "UPDATE public.torrent_hints SET title = ''"),
    (TORRENTS, "DELETE FROM public.torrent_hints"),
    (TORRENTS, "DELETE FROM public.torrents_torrent_sources"),
    (TORRENTS, "DELETE FROM public.content"),
    (TORRENTS, "DELETE FROM public.deleted_torrents"),
    (TORRENTS, "DELETE FROM public.bloom_filters"),
    (TORRENTS, "INSERT INTO public.torrent_tags (info_hash, name, created_at, updated_at) \
       VALUES (decode(repeat('00', 20), 'hex'), 'tag', now(), now())"),
    (TORRENTS, "INSERT INTO public.reprocess_batch_requests (request_id, updated_before, created_at) \
       VALUES ('req', now(), now())"),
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

    // Batch status metrics only expose process_torrent_batch, never other queues.
    let status_counts =
        "DO $$ BEGIN \
           ASSERT (SELECT array_agg(DISTINCT queue) FROM public.process_torrent_batch_status_counts()) \
             = ARRAY['process_torrent_batch']; \
           ASSERT (SELECT sum(count) FROM public.process_torrent_batch_status_counts()) = 1; \
         END $$";
    call_as(&mut transaction, BATCH, status_counts)
        .await
        .expect("status counts only report process_torrent_batch");

    // Capabilities that run with their owner's rights reject unintended queues, priorities,
    // payloads, content types and bounds with 22023.
    for invalid_capability_call in [
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY['{\"InfoHashes\":[\"01\"]}'], ARRAY[now()], ARRAY[0], NULL, NULL, now())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY['[]'], ARRAY[now()], ARRAY[4], NULL, NULL, now())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY['{\"InfoHashes\":[\"01\"]}'], ARRAY[now()], ARRAY[4], '123', now(), now())",
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[]::text[], ARRAY[]::timestamptz[], ARRAY[]::integer[], '{}', now(), now())",
        "SELECT * FROM public.process_torrent_batch_select_page(\
           decode('00', 'hex'), now(), ARRAY[]::text[], false, false, 10)",
        "SELECT * FROM public.process_torrent_batch_select_page(\
           decode(repeat('00', 20), 'hex'), now(), ARRAY['unknown'], false, false, 10)",
        "SELECT * FROM public.process_torrent_batch_select_page(\
           decode(repeat('00', 20), 'hex'), now(), ARRAY[]::text[], false, false, 0)",
    ] {
        let error = call_as(&mut transaction, BATCH, invalid_capability_call)
            .await
            .unwrap_err();
        assert_database_code(error, "22023");
    }

    // process_torrent_batch_enqueue_plan never resets retries on an existing waiting
    // process_torrent job and only creates process_torrent children + process_torrent_batch
    // continuations with retries = 0 and max_retries = 2.
    let retry_payload = r#"{"InfoHashes":["01"]}"#;
    let retry_fp = fingerprint(PROCESS_TORRENT, retry_payload);
    sqlx::query(
        "INSERT INTO public.queue_jobs \
         (id, fingerprint, queue, status, payload, retries, max_retries, run_after, \
          archival_duration, created_at, priority) \
         VALUES ('waiting-retry', $1, 'process_torrent', 'retry'::queue_job_status, $2::jsonb, \
                 1, 2, clock_timestamp() + interval '1 hour', make_interval(secs => 604800), \
                 clock_timestamp(), 10)",
    )
    .bind(&retry_fp)
    .bind(retry_payload)
    .execute(&mut *transaction)
    .await
    .unwrap();
    sqlx::raw_sql("SAVEPOINT enqueue_plan_check; SET LOCAL ROLE rights_test_worker")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let added: i64 = sqlx::query_scalar(
        "SELECT public.process_torrent_batch_enqueue_plan(\
           ARRAY[$1::text], ARRAY[now()], ARRAY[4], \
           '{\"UpdatedBefore\":\"2026-01-01T00:00:00Z\"}', now(), now())",
    )
    .bind(retry_payload)
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(
        added, 1,
        "existing waiting child is reused; only continuation is added"
    );
    sqlx::raw_sql("RESET ROLE")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let (status, retries, priority): (String, i32, i32) = sqlx::query_as(
        "SELECT status::text, retries, priority FROM public.queue_jobs WHERE id = 'waiting-retry'",
    )
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(
        (status.as_str(), retries, priority),
        ("retry", 1, 10),
        "batch enqueue plan must never escalate due_now or reset retries"
    );
    let cont: (String, String, i32, i32, i32) = sqlx::query_as(
        "SELECT queue, status::text, retries, max_retries, priority \
         FROM public.queue_jobs \
         WHERE id NOT IN ('batch', 'torrents', 'waiting-retry')",
    )
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(
        (cont.0.as_str(), cont.1.as_str(), cont.2, cont.3, cont.4),
        (PROCESS_TORRENT_BATCH, "pending", 0, 2, 0)
    );
    sqlx::raw_sql("ROLLBACK TO enqueue_plan_check")
        .execute(&mut *transaction)
        .await
        .unwrap();

    // queue_delete_overdue_jobs deletes only overdue finished jobs and never touches active
    // or non-overdue finished rows.
    sqlx::raw_sql(
        "SAVEPOINT cleanup_scope_check; \
         INSERT INTO public.queue_jobs \
         (id, fingerprint, queue, status, payload, retries, max_retries, run_after, \
          ran_at, archival_duration, created_at, priority) \
         VALUES \
           ('overdue-done', 'fp-overdue-done', 'process_torrent', 'processed', '{}', 0, 2, \
            now() - interval '8 days', now() - interval '8 days', interval '7 days', \
            now() - interval '8 days', 0), \
           ('fresh-done', 'fp-fresh-done', 'process_torrent', 'processed', '{}', 0, 2, \
            now() - interval '1 day', now() - interval '1 day', interval '7 days', \
            now() - interval '1 day', 0); \
         SET LOCAL ROLE rights_test_worker",
    )
    .execute(&mut *transaction)
    .await
    .unwrap();
    let deleted: i64 = sqlx::query_scalar("SELECT deleted FROM public.queue_delete_overdue_jobs()")
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(deleted, 1);
    sqlx::raw_sql("RESET ROLE")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let surviving: Vec<String> = sqlx::query_scalar("SELECT id FROM public.queue_jobs ORDER BY id")
        .fetch_all(&mut *transaction)
        .await
        .unwrap();
    assert_eq!(
        surviving,
        ["batch", "fresh-done", "torrents", "waiting-retry"]
    );
    sqlx::raw_sql("ROLLBACK TO cleanup_scope_check")
        .execute(&mut *transaction)
        .await
        .unwrap();

    // Whoever may call a function that runs with its owner's rights must not choose what the names in
    // it stand for, and it must be meant for them. Internal queue-parameterized helpers must not be
    // executable by PUBLIC or either worker runtime role.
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
    let exposed_helpers: Vec<String> = sqlx::query_scalar(
        "SELECT p.oid::regprocedure::text FROM pg_proc AS p \
         WHERE p.pronamespace = 'public'::regnamespace \
           AND (p.proname = 'queue_job_note_queue' OR p.proname LIKE 'queue_job_%_for') \
           AND (has_function_privilege('public', p.oid, 'EXECUTE') \
                OR has_function_privilege($1, p.oid, 'EXECUTE') \
                OR has_function_privilege($2, p.oid, 'EXECUTE')) \
         ORDER BY 1",
    )
    .bind(BATCH)
    .bind(TORRENTS)
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(exposed_helpers, Vec::<String>::new());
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

fn queue_related_grant(grant: &str) -> bool {
    grant.ends_with(" ON queue_jobs")
        || grant.ends_with(" ON queue_job_starts")
        || grant.ends_with(" ON reprocess_batch_requests")
        || grant.starts_with("EXECUTE ON FUNCTION ")
}

async fn run_ensure_as(
    connection: &mut sqlx::PgConnection,
    role: &str,
    jobs: &[bitmagnet_queue::QueueJob],
    due_now: bool,
) -> Result<(), sqlx::Error> {
    let mut tx = connection.begin().await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!("SET LOCAL ROLE {role}")))
        .execute(&mut *tx)
        .await?;
    let res = if due_now {
        let statement = ensure_jobs_due_now(jobs).expect("a due-now statement");
        statement
            .execute(&mut *tx)
            .await
            .map(|_| ())
            .map_err(QueuePgError::Database)
    } else {
        ensure_jobs_after_commit(&mut tx, jobs).await
    };
    match res {
        Ok(()) => {
            sqlx::raw_sql("RESET ROLE").execute(&mut *tx).await?;
            tx.commit().await?;
            Ok(())
        }
        Err(QueuePgError::Database(error)) => {
            tx.rollback().await?;
            Err(error)
        }
        Err(other) => panic!("unexpected producer error for {role}: {other}"),
    }
}

/// Real producer roles (`dht_crawler.sql`, `dht_crawler_blob_only.sql`, `api_import.sql`),
/// the authorized due-now role (`api_changes.sql`), and the read-only API role
/// (`bitmagnet-api/rights.sql`) are verified on a freshly migrated database:
///
/// - Required queue operations succeed and produce the expected post-statement row state.
/// - Unauthorized direct enqueue, retry reset (`due_now`), prohibited deletions, settlement
///   tampering, cross-queue capabilities, and DDL fail with SQLSTATE `42501` leaving rows
///   unchanged.
/// - Effective PostgreSQL queue grants match the expected privilege inventory exactly.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn real_producer_and_due_now_roles_enforce_queue_boundaries() {
    const BATCH_OWNER: &str = "rights_prod_batch_owner";
    const BATCH_RUNTIME: &str = "rights_prod_batch_runtime";
    const CRAWLER: &str = "rights_prod_crawler";
    const CRAWLER_BLOB_ONLY: &str = "rights_prod_crawler_blob";
    const IMPORTER: &str = "rights_prod_importer";
    const API_CHANGES: &str = "rights_prod_api_changes";
    const API_READER: &str = "rights_prod_api_reader";

    let pool = connect().await;
    reset(&pool).await;
    let mut transaction = pool.begin().await.unwrap();

    for role_sql in [
        include_str!("../../../../../testdata/roles/process_torrent_batch.sql")
            .replace("{owner}", BATCH_OWNER)
            .replace("{runtime}", BATCH_RUNTIME),
        include_str!("../../../../../testdata/roles/dht_crawler.sql").replace("{runtime}", CRAWLER),
        include_str!("../../../../../testdata/roles/dht_crawler_blob_only.sql")
            .replace("{runtime}", CRAWLER_BLOB_ONLY),
        include_str!("../../../../../testdata/roles/api_import.sql").replace("{runtime}", IMPORTER),
        include_str!("../../../../../testdata/roles/api_changes.sql")
            .replace("{runtime}", API_CHANGES),
        format!(
            "CREATE ROLE {API_READER} LOGIN PASSWORD 'test' \
             NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT; \
             GRANT USAGE ON SCHEMA public TO {API_READER}; {}",
            include_str!("../../../bitmagnet-api/rights.sql")
                .replace("bitmagnet_api;", &format!("{API_READER};"))
        ),
    ] {
        sqlx::raw_sql(sqlx::AssertSqlSafe(role_sql))
            .execute(&mut *transaction)
            .await
            .unwrap();
    }

    let existing_params = ProcessTorrentParams {
        info_hashes: ProtocolId::zero().into(),
        ..ProcessTorrentParams::default()
    };
    let existing_job =
        process_torrent_job(&existing_params, QueueJobOptions::default()).expect("existing job");
    let fresh_params = ProcessTorrentParams {
        info_hashes: ProtocolId::from_bytes([0x11; 20]).into(),
        ..ProcessTorrentParams::default()
    };
    let fresh_job =
        process_torrent_job(&fresh_params, QueueJobOptions::default()).expect("fresh job");

    sqlx::query(
        "INSERT INTO public.queue_jobs \
         (id, fingerprint, queue, status, payload, retries, max_retries, run_after, \
          archival_duration, created_at, priority) \
         VALUES \
           ('retry-job', $1, 'process_torrent', 'retry'::queue_job_status, $2::jsonb, 1, 2, \
            clock_timestamp() + interval '1 hour', make_interval(secs => 604800), \
            clock_timestamp(), 10), \
           ('batch-job', 'fp-batch-job', 'process_torrent_batch', 'pending'::queue_job_status, \
            '{}'::jsonb, 0, 2, clock_timestamp(), make_interval(secs => 604800), \
            clock_timestamp(), 0)",
    )
    .bind(&existing_job.fingerprint)
    .bind(&existing_job.payload)
    .execute(&mut *transaction)
    .await
    .unwrap();

    // 1. Ordinary producers: ordinary enqueue succeeds and preserves waiting retry jobs;
    //    due-now retry reset, settlement updates, deletions, worker capabilities and DDL fail 42501.
    let ordinary_refused = [
        "UPDATE public.queue_jobs SET retries = 0",
        "UPDATE public.queue_jobs SET status = 'processed'",
        "UPDATE public.queue_jobs SET priority = 0",
        "UPDATE public.queue_jobs SET queue = 'process_torrent_batch'",
        "DELETE FROM public.queue_jobs",
        "TRUNCATE public.queue_jobs",
        "DELETE FROM public.torrent_contents",
        "DELETE FROM public.torrent_hints",
        "DELETE FROM public.torrents_torrent_sources",
        "DELETE FROM public.deleted_torrents",
        "DELETE FROM public.bloom_filters",
        "SELECT * FROM public.process_torrent_batch_claim_job()",
        "SELECT public.process_torrent_batch_settle_processed('batch-job', 0)",
        "SELECT * FROM public.process_torrent_batch_status_counts()",
        "SELECT * FROM public.queue_delete_overdue_jobs()",
        "SELECT public.queue_job_start('retry-job', gen_random_uuid())",
        "SELECT public.process_torrent_batch_queue_job_start('batch-job', gen_random_uuid())",
        "SELECT public.queue_job_note_queue('retry-job', 'process_torrent')",
        "SELECT * FROM public.ingest_shadow_claim_job()",
        "SELECT count(*) FROM public.queue_job_starts",
        "CREATE TABLE public.more (id int)",
    ];

    for role in [CRAWLER, CRAWLER_BLOB_ONLY, IMPORTER] {
        sqlx::raw_sql("SAVEPOINT ordinary_case")
            .execute(&mut *transaction)
            .await
            .unwrap();
        run_ensure_as(
            &mut transaction,
            role,
            std::slice::from_ref(&existing_job),
            false,
        )
        .await
        .unwrap_or_else(|error| panic!("ordinary producer {role} must lock waiting job: {error}"));
        run_ensure_as(
            &mut transaction,
            role,
            std::slice::from_ref(&fresh_job),
            false,
        )
        .await
        .unwrap_or_else(|error| panic!("ordinary producer {role} must enqueue fresh job: {error}"));

        // Verify the fresh job landed in process_torrent with retries = 0 and the waiting
        // retry job was NOT reset.
        let (status, retries, priority): (String, i32, i32) = sqlx::query_as(
            "SELECT status::text, retries, priority FROM public.queue_jobs WHERE id = 'retry-job'",
        )
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!((status.as_str(), retries, priority), ("retry", 1, 10));
        let fresh_row: (String, String, i32) = sqlx::query_as(
            "SELECT queue, status::text, retries FROM public.queue_jobs WHERE fingerprint = $1",
        )
        .bind(&fresh_job.fingerprint)
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(
            (fresh_row.0.as_str(), fresh_row.1.as_str(), fresh_row.2),
            (PROCESS_TORRENT, "pending", 0)
        );

        // Unauthorized due-now retry reset MUST fail with 42501 and leave retry-job unchanged.
        let due_err = run_ensure_as(
            &mut transaction,
            role,
            std::slice::from_ref(&existing_job),
            true,
        )
        .await
        .expect_err(&format!(
            "ordinary producer {role} must not escalate due_now"
        ));
        assert_database_code(due_err, "42501");
        let (status, retries, priority): (String, i32, i32) = sqlx::query_as(
            "SELECT status::text, retries, priority FROM public.queue_jobs WHERE id = 'retry-job'",
        )
        .fetch_one(&mut *transaction)
        .await
        .unwrap();
        assert_eq!(
            (status.as_str(), retries, priority),
            ("retry", 1, 10),
            "refused due_now must leave retry-job unchanged for {role}"
        );

        for call in ordinary_refused {
            let error = call_as(&mut transaction, role, call)
                .await
                .expect_err(&format!("{role} may: {call}"));
            assert_database_code(error, "42501");
        }
        if role == IMPORTER {
            let error = call_as(&mut transaction, role, "DELETE FROM public.torrents")
                .await
                .expect_err("importer must not delete torrents");
            assert_database_code(error, "42501");
        }
        sqlx::raw_sql("ROLLBACK TO ordinary_case")
            .execute(&mut *transaction)
            .await
            .unwrap();
    }

    // 2. Read-only API role: unauthorized direct enqueue (both raw INSERT and
    //    ensure_process_torrent_jobs), updates, deletions, capabilities and DDL fail 42501.
    for call in [
        "INSERT INTO public.queue_jobs (queue) VALUES ('process_torrent')",
        "UPDATE public.queue_jobs SET retries = 0",
        "DELETE FROM public.queue_jobs",
        "SELECT * FROM public.process_torrent_batch_claim_job()",
        "SELECT * FROM public.queue_delete_overdue_jobs()",
        "SELECT public.queue_job_start('retry-job', gen_random_uuid())",
        "CREATE TABLE public.more (id int)",
    ] {
        let error = call_as(&mut transaction, API_READER, call)
            .await
            .expect_err(&format!("{API_READER} may: {call}"));
        assert_database_code(error, "42501");
    }
    for due_now in [false, true] {
        let error = run_ensure_as(
            &mut transaction,
            API_READER,
            std::slice::from_ref(&fresh_job),
            due_now,
        )
        .await
        .expect_err("read-only API role must not enqueue jobs");
        assert_database_code(error, "42501");
    }

    // 3. Authorized due-now caller (`api_changes.sql`): ordinary enqueue preserves retries,
    //    due-now enqueue resets the waiting retry job to pending/0, purge deletes queue jobs,
    //    and receipts can be inserted; settlement tampering, receipt mutation/deletion,
    //    prohibited deletions, worker capabilities and DDL fail 42501.
    sqlx::raw_sql("SAVEPOINT due_now_case")
        .execute(&mut *transaction)
        .await
        .unwrap();
    run_ensure_as(
        &mut transaction,
        API_CHANGES,
        std::slice::from_ref(&existing_job),
        false,
    )
    .await
    .expect("api_changes ordinary enqueue must succeed");
    let (status, retries): (String, i32) = sqlx::query_as(
        "SELECT status::text, retries FROM public.queue_jobs WHERE id = 'retry-job'",
    )
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!((status.as_str(), retries), ("retry", 1));

    run_ensure_as(
        &mut transaction,
        API_CHANGES,
        std::slice::from_ref(&existing_job),
        true,
    )
    .await
    .unwrap_or_else(|error| {
        panic!("authorized due-now caller {API_CHANGES} must succeed: {error}")
    });
    let (status, retries, priority): (String, i32, i32) = sqlx::query_as(
        "SELECT status::text, retries, priority FROM public.queue_jobs WHERE id = 'retry-job'",
    )
    .fetch_one(&mut *transaction)
    .await
    .unwrap();
    assert_eq!(
        (status.as_str(), retries, priority),
        ("pending", 0, 0),
        "authorized due_now must reset waiting retry job"
    );

    call_as(
        &mut transaction,
        API_CHANGES,
        "INSERT INTO public.reprocess_batch_requests (request_id, updated_before, created_at) \
         VALUES ('req-1', now(), now()); \
         DELETE FROM public.queue_jobs WHERE id = 'batch-job'",
    )
    .await
    .expect("api_changes receipt insert and queue purge must succeed");

    for call in [
        "UPDATE public.queue_jobs SET ran_at = now()",
        "UPDATE public.queue_jobs SET error = 'forged'",
        "UPDATE public.queue_jobs SET queue = 'process_torrent_batch'",
        "UPDATE public.queue_jobs SET payload = '{}'",
        "UPDATE public.reprocess_batch_requests SET updated_before = now()",
        "DELETE FROM public.reprocess_batch_requests",
        "DELETE FROM public.torrent_contents",
        "DELETE FROM public.torrent_hints",
        "DELETE FROM public.torrents_torrent_sources",
        "DELETE FROM public.deleted_torrents",
        "DELETE FROM public.bloom_filters",
        "SELECT * FROM public.process_torrent_batch_claim_job()",
        "SELECT public.process_torrent_batch_settle_processed('batch-job', 0)",
        "SELECT * FROM public.process_torrent_batch_status_counts()",
        "SELECT * FROM public.queue_delete_overdue_jobs()",
        "SELECT public.queue_job_start('retry-job', gen_random_uuid())",
        "SELECT public.process_torrent_batch_queue_job_start('batch-job', gen_random_uuid())",
        "SELECT public.queue_job_note_queue('retry-job', 'process_torrent')",
        "SELECT * FROM public.ingest_shadow_claim_job()",
        "SELECT count(*) FROM public.queue_job_starts",
        "CREATE TABLE public.more (id int)",
    ] {
        let error = call_as(&mut transaction, API_CHANGES, call)
            .await
            .expect_err(&format!("{API_CHANGES} may: {call}"));
        assert_database_code(error, "42501");
    }
    sqlx::raw_sql("ROLLBACK TO due_now_case")
        .execute(&mut *transaction)
        .await
        .unwrap();

    // 4. Compare expected queue-related privileges with effective PostgreSQL grants for each
    //    real producer, due-now caller, and read-only role.
    let expected_crawler_queue: BTreeSet<String> = [
        "INSERT ON queue_jobs",
        "SELECT ON queue_jobs",
        "UPDATE (run_after) ON queue_jobs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let expected_importer_queue: BTreeSet<String> = [
        "SELECT (fingerprint) ON queue_jobs",
        "SELECT (status) ON queue_jobs",
        "SELECT (run_after) ON queue_jobs",
        "INSERT (fingerprint) ON queue_jobs",
        "INSERT (queue) ON queue_jobs",
        "INSERT (status) ON queue_jobs",
        "INSERT (payload) ON queue_jobs",
        "INSERT (retries) ON queue_jobs",
        "INSERT (max_retries) ON queue_jobs",
        "INSERT (run_after) ON queue_jobs",
        "INSERT (ran_at) ON queue_jobs",
        "INSERT (error) ON queue_jobs",
        "INSERT (deadline) ON queue_jobs",
        "INSERT (archival_duration) ON queue_jobs",
        "INSERT (created_at) ON queue_jobs",
        "INSERT (priority) ON queue_jobs",
        "UPDATE (run_after) ON queue_jobs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let expected_api_changes_queue: BTreeSet<String> = [
        "DELETE ON queue_jobs",
        "EXECUTE ON FUNCTION ensure_process_torrent_jobs(text[],timestamp with time zone[],integer[],integer[],timestamp with time zone,boolean,text)",
        "INSERT ON queue_jobs",
        "INSERT ON reprocess_batch_requests",
        "SELECT ON queue_jobs",
        "SELECT ON reprocess_batch_requests",
        "UPDATE (priority) ON queue_jobs",
        "UPDATE (retries) ON queue_jobs",
        "UPDATE (run_after) ON queue_jobs",
        "UPDATE (status) ON queue_jobs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    let expected_api_reader_queue: BTreeSet<String> = ["SELECT ON queue_jobs"]
        .into_iter()
        .map(str::to_owned)
        .collect();

    for (role, expected) in [
        (CRAWLER, &expected_crawler_queue),
        (CRAWLER_BLOB_ONLY, &expected_crawler_queue),
        (IMPORTER, &expected_importer_queue),
        (API_CHANGES, &expected_api_changes_queue),
        (API_READER, &expected_api_reader_queue),
    ] {
        let actual: BTreeSet<String> = effective_grants(&mut transaction, &[role])
            .await
            .into_iter()
            .map(|(grant, _)| grant)
            .filter(|grant| queue_related_grant(grant))
            .collect();
        let missing: Vec<&String> = expected.difference(&actual).collect();
        let extra: Vec<&String> = actual.difference(expected).collect();
        assert!(
            missing.is_empty() && extra.is_empty(),
            "queue grants mismatch for {role}: missing={missing:?}, extra={extra:?}"
        );
        assert_eq!(
            rights_elsewhere(&mut transaction, &[role]).await,
            [format!("{role} has rights on schema public")]
        );
    }

    transaction.rollback().await.unwrap();
}

async fn drop_role_if_exists(pool: &PgPool, role: &str) {
    let sql = format!(
        "DO $$ BEGIN \
         IF EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}') THEN \
           EXECUTE 'REASSIGN OWNED BY \"{role}\" TO CURRENT_USER'; \
           EXECUTE 'DROP OWNED BY \"{role}\"'; \
           EXECUTE 'DROP ROLE \"{role}\"'; \
         END IF; END $$"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(pool)
        .await
        .unwrap_or_else(|error| panic!("drop role {role}: {error}"));
}

async fn observed_job_state(pool: &PgPool, id: &str) -> (String, i32, Option<String>, bool) {
    let row = sqlx::query(
        "SELECT status::text AS status, retries, error, ran_at IS NOT NULL AS has_ran_at \
         FROM public.queue_jobs WHERE id = $1",
    )
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap_or_else(|error| panic!("read committed job {id}: {error}"));
    (
        row.try_get("status").unwrap(),
        row.try_get("retries").unwrap(),
        row.try_get("error").unwrap(),
        row.try_get("has_ran_at").unwrap(),
    )
}

/// The `process_torrent_batch` settlement capabilities enforce legal retry-count transitions
/// against the locked `queue_jobs` row (migration 47). Connected as the real restricted batch
/// worker role (`testdata/roles/process_torrent_batch.sql`), every legal unchanged and
/// single-increment transition commits and updates `status`/`retries`, while every illegal
/// transition (reset to 0, decrement, jump by >1, negative/NULL count, or status/bound mismatch)
/// is rejected with SQLSTATE `22023` leaving the committed row untouched.
#[tokio::test]
#[ignore = "requires the disposable migrated PostgreSQL database"]
async fn the_batch_settlement_boundary_enforces_legal_retry_transitions() {
    const OWNER: &str = "rights_retry_owner";
    const WORKER: &str = "rights_retry_worker";

    let pool = connect().await;
    reset(&pool).await;
    drop_role_if_exists(&pool, WORKER).await;
    drop_role_if_exists(&pool, OWNER).await;

    let roles = include_str!("../../../../../testdata/roles/process_torrent_batch.sql")
        .replace("{owner}", OWNER)
        .replace("{runtime}", WORKER);
    sqlx::raw_sql(sqlx::AssertSqlSafe(roles))
        .execute(&pool)
        .await
        .expect("install process_torrent_batch roles");

    let worker_options = PgConnectOptions::from_str(&database_url())
        .expect("parse PostgreSQL URL")
        .username(WORKER)
        .password("test");
    let worker_pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(worker_options)
        .await
        .expect("connect restricted batch worker role");

    let run = async {
        // Confirm the worker connection itself has no direct table privilege.
        let direct_reset = sqlx::query("UPDATE public.queue_jobs SET retries = 0")
            .execute(&worker_pool)
            .await
            .expect_err("batch worker must not update queue_jobs directly");
        assert_insufficient_privilege(direct_reset);

        struct PositiveRetryCase {
            id: &'static str,
            init_status: &'static str,
            init_retries: i32,
            max_retries: i32,
            sql: &'static str,
            req_retries: i64,
            want_status: &'static str,
            want_retries: i32,
        }

        // Positive controls: every legal unchanged and single-increment transition commits
        // through the supported settlement capabilities and is observed on an independent
        // connection.
        let positive_cases = &[
            PositiveRetryCase {
                id: "pos-pending-processed",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: 0,
                want_status: "processed",
                want_retries: 0,
            },
            PositiveRetryCase {
                id: "pos-retry0-processed",
                init_status: "retry",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: 1,
                want_status: "processed",
                want_retries: 1,
            },
            PositiveRetryCase {
                id: "pos-retry1-processed",
                init_status: "retry",
                init_retries: 1,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: 2,
                want_status: "processed",
                want_retries: 2,
            },
            PositiveRetryCase {
                id: "pos-pending-retry",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'transient', 16)",
                req_retries: 0,
                want_status: "retry",
                want_retries: 0,
            },
            PositiveRetryCase {
                id: "pos-retry0-retry",
                init_status: "retry",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'transient', 16)",
                req_retries: 1,
                want_status: "retry",
                want_retries: 1,
            },
            PositiveRetryCase {
                id: "pos-pending-failed",
                init_status: "pending",
                init_retries: 0,
                max_retries: 0,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'no retries')",
                req_retries: 0,
                want_status: "failed",
                want_retries: 0,
            },
            PositiveRetryCase {
                id: "pos-retry-failed-inc",
                init_status: "retry",
                init_retries: 1,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'exhausted')",
                req_retries: 2,
                want_status: "failed",
                want_retries: 2,
            },
            PositiveRetryCase {
                id: "pos-retry-failed-expired-unchanged",
                init_status: "retry",
                init_retries: 1,
                max_retries: 2,
                sql:
                    "SELECT public.process_torrent_batch_settle_failed($1, $2, 'deadline exceeded')",
                req_retries: 1,
                want_status: "failed",
                want_retries: 1,
            },
            PositiveRetryCase {
                id: "pos-pending-miscounted-neg",
                init_status: "pending",
                init_retries: -1,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'miscounted')",
                req_retries: -1,
                want_status: "failed",
                want_retries: -1,
            },
            PositiveRetryCase {
                id: "pos-retry-miscounted-max",
                init_status: "retry",
                init_retries: i32::MAX,
                max_retries: i32::MAX,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'miscounted')",
                req_retries: i64::from(i32::MAX),
                want_status: "failed",
                want_retries: i32::MAX,
            },
        ];

        for case in positive_cases {
            seed(
                &pool,
                case.id,
                PROCESS_TORRENT_BATCH,
                case.init_status,
                0,
                -1,
                case.init_retries,
                case.max_retries,
                "{}",
            )
            .await;

            let mut tx = worker_pool.begin().await.expect("begin worker tx");
            sqlx::query(case.sql)
                .bind(case.id)
                .bind(case.req_retries)
                .execute(&mut *tx)
                .await
                .unwrap_or_else(|error| {
                    panic!(
                        "legal settlement failed for {} ({}, {}): {error}",
                        case.id, case.sql, case.req_retries
                    )
                });
            tx.commit().await.expect("commit legal settlement");

            let (status, retries, _error, has_ran_at) = observed_job_state(&pool, case.id).await;
            assert_eq!(
                (status.as_str(), retries, has_ran_at),
                (case.want_status, case.want_retries, true),
                "committed state mismatch for {}",
                case.id
            );
        }

        struct NegativeRetryCase {
            id: &'static str,
            init_status: &'static str,
            init_retries: i32,
            max_retries: i32,
            sql: &'static str,
            req_retries: Option<i64>,
        }

        // Negative controls: illegal retry transitions MUST be rejected with SQLSTATE 22023 and
        // leave the committed job row completely unchanged on independent read-back.
        let negative_cases = &[
            // Reset to 0 when old > 0
            NegativeRetryCase {
                id: "neg-reset-processed",
                init_status: "retry",
                init_retries: 1,
                max_retries: 3,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: Some(0),
            },
            NegativeRetryCase {
                id: "neg-reset-retry",
                init_status: "retry",
                init_retries: 1,
                max_retries: 3,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'reset', 16)",
                req_retries: Some(0),
            },
            NegativeRetryCase {
                id: "neg-reset-failed",
                init_status: "retry",
                init_retries: 1,
                max_retries: 3,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'reset')",
                req_retries: Some(0),
            },
            // Decrement (old - 1)
            NegativeRetryCase {
                id: "neg-dec-processed",
                init_status: "retry",
                init_retries: 2,
                max_retries: 5,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: Some(1),
            },
            NegativeRetryCase {
                id: "neg-dec-retry",
                init_status: "retry",
                init_retries: 2,
                max_retries: 5,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'dec', 16)",
                req_retries: Some(1),
            },
            NegativeRetryCase {
                id: "neg-dec-failed",
                init_status: "retry",
                init_retries: 2,
                max_retries: 5,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'dec')",
                req_retries: Some(1),
            },
            // Jump by > 1 (old + 2)
            NegativeRetryCase {
                id: "neg-jump-processed",
                init_status: "pending",
                init_retries: 0,
                max_retries: 5,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: Some(2),
            },
            NegativeRetryCase {
                id: "neg-jump-retry",
                init_status: "retry",
                init_retries: 1,
                max_retries: 5,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'jump', 16)",
                req_retries: Some(3),
            },
            NegativeRetryCase {
                id: "neg-jump-failed",
                init_status: "retry",
                init_retries: 1,
                max_retries: 5,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'jump')",
                req_retries: Some(3),
            },
            // Negative requested count
            NegativeRetryCase {
                id: "neg-minus-processed",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: Some(-1),
            },
            NegativeRetryCase {
                id: "neg-minus-retry",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'neg', 16)",
                req_retries: Some(-1),
            },
            NegativeRetryCase {
                id: "neg-minus-failed",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'neg')",
                req_retries: Some(-1),
            },
            // NULL requested count
            NegativeRetryCase {
                id: "neg-null-processed",
                init_status: "retry",
                init_retries: 1,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: None,
            },
            NegativeRetryCase {
                id: "neg-null-retry",
                init_status: "retry",
                init_retries: 1,
                max_retries: 3,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'null', 16)",
                req_retries: None,
            },
            NegativeRetryCase {
                id: "neg-null-failed",
                init_status: "retry",
                init_retries: 1,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'null')",
                req_retries: None,
            },
            // Pending jobs cannot increment retries on first run
            NegativeRetryCase {
                id: "neg-pending-inc-processed",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: Some(1),
            },
            NegativeRetryCase {
                id: "neg-pending-inc-retry",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'inc', 16)",
                req_retries: Some(1),
            },
            NegativeRetryCase {
                id: "neg-pending-inc-failed",
                init_status: "pending",
                init_retries: 0,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'inc')",
                req_retries: Some(1),
            },
            // Retry jobs must increment on processed/retry (prevents infinite retry loops)
            NegativeRetryCase {
                id: "neg-retry-stall-processed",
                init_status: "retry",
                init_retries: 1,
                max_retries: 3,
                sql: "SELECT public.process_torrent_batch_settle_processed($1, $2)",
                req_retries: Some(1),
            },
            NegativeRetryCase {
                id: "neg-retry-stall-retry",
                init_status: "retry",
                init_retries: 1,
                max_retries: 3,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'stall', 16)",
                req_retries: Some(1),
            },
            // Retry cannot exceed or reach max_retries
            NegativeRetryCase {
                id: "neg-retry-at-max",
                init_status: "retry",
                init_retries: 1,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'at max', 16)",
                req_retries: Some(2),
            },
            NegativeRetryCase {
                id: "neg-pending-zero-max-retry",
                init_status: "pending",
                init_retries: 0,
                max_retries: 0,
                sql: "SELECT public.process_torrent_batch_settle_retry($1, $2, 'no max', 16)",
                req_retries: Some(0),
            },
            // Corrupt negative or saturated counts cannot increment
            NegativeRetryCase {
                id: "neg-corrupt-inc-failed",
                init_status: "retry",
                init_retries: -1,
                max_retries: 2,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'bad inc')",
                req_retries: Some(0),
            },
            NegativeRetryCase {
                id: "neg-overflow-failed",
                init_status: "retry",
                init_retries: i32::MAX,
                max_retries: i32::MAX,
                sql: "SELECT public.process_torrent_batch_settle_failed($1, $2, 'overflow')",
                req_retries: Some(i64::from(i32::MAX) + 1),
            },
        ];

        for case in negative_cases {
            seed(
                &pool,
                case.id,
                PROCESS_TORRENT_BATCH,
                case.init_status,
                0,
                -1,
                case.init_retries,
                case.max_retries,
                "{}",
            )
            .await;

            let error = sqlx::query(case.sql)
                .bind(case.id)
                .bind(case.req_retries)
                .execute(&worker_pool)
                .await
                .expect_err(&format!(
                    "illegal retry transition must be rejected for {} ({}, {:?})",
                    case.id, case.sql, case.req_retries
                ));
            assert_database_code(error, "22023");

            let (status, retries, err_text, has_ran_at) = observed_job_state(&pool, case.id).await;
            assert_eq!(
                (status.as_str(), retries, err_text, has_ran_at),
                (case.init_status, case.init_retries, None, false),
                "rejected transition must leave committed job row unchanged for {}",
                case.id
            );
        }

        // End-to-end Rust QueueStore check through the real restricted batch role:
        // full retry exhaustion (pending 0 -> retry 0 -> retry 1 -> failed 2) and
        // retry-then-success (pending 0 -> retry 0 -> processed 1).
        reset(&pool).await;
        let worker_store = QueueStore::new(worker_pool.clone());
        seed(
            &pool,
            "e2e-exhaust",
            PROCESS_TORRENT_BATCH,
            "pending",
            0,
            -1,
            0,
            2,
            "{}",
        )
        .await;
        for (want_status, want_retries) in [("retry", 0), ("retry", 1), ("failed", 2)] {
            make_ready(&pool, "e2e-exhaust").await;
            let outcome = consume_one(&worker_store, PROCESS_TORRENT_BATCH, |_| async {
                Err::<(), _>("boom")
            })
            .await
            .expect("settle through restricted batch role");
            assert!(
                matches!(
                    outcome,
                    ConsumeOutcome::RetryScheduled { .. } | ConsumeOutcome::Failed { .. }
                ),
                "{outcome:?}"
            );
            let (status, retries, _err, has_ran_at) =
                observed_job_state(&pool, "e2e-exhaust").await;
            assert_eq!(
                (status.as_str(), retries, has_ran_at),
                (want_status, want_retries, true)
            );
        }

        seed(
            &pool,
            "e2e-recover",
            PROCESS_TORRENT_BATCH,
            "pending",
            0,
            -1,
            0,
            2,
            "{}",
        )
        .await;
        assert!(matches!(
            consume_one(&worker_store, PROCESS_TORRENT_BATCH, |_| async {
                Err::<(), _>("first fail")
            })
            .await
            .expect("first fail commits retry"),
            ConsumeOutcome::RetryScheduled { .. }
        ));
        make_ready(&pool, "e2e-recover").await;
        assert!(matches!(
            consume_one(&worker_store, PROCESS_TORRENT_BATCH, |_| async {
                Ok::<_, String>(())
            })
            .await
            .expect("second try commits processed"),
            ConsumeOutcome::Processed { .. }
        ));
        let (status, retries, _err, has_ran_at) = observed_job_state(&pool, "e2e-recover").await;
        assert_eq!(
            (status.as_str(), retries, has_ran_at),
            ("processed", 1, true)
        );
    };

    let result = std::panic::AssertUnwindSafe(run).catch_unwind().await;
    worker_pool.close().await;
    drop_role_if_exists(&pool, WORKER).await;
    drop_role_if_exists(&pool, OWNER).await;
    if let Err(payload) = result {
        std::panic::resume_unwind(payload);
    }
}

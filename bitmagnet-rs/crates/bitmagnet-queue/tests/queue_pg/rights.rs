//! The rights of the batch worker in the database, taken away one at a time.

use super::*;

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
    "SELECT public.queue_job_start('ends', gen_random_uuid())",
    "SELECT public.queue_job_lost_claim('ends')",
    "SELECT public.queue_job_pause('ends', 600)",
    "SELECT public.queue_job_start_undone('ends', gen_random_uuid())",
    "SELECT public.queue_job_start_settled('ends')",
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

/// The rights on tables and functions that the worker and the functions' owner
/// have, and nobody misses.
async fn needless_rights(transaction: &mut sqlx::PgConnection) -> (usize, Vec<String>) {
    let rights: Vec<String> = sqlx::query_scalar(
        "SELECT format('%s ON %s FROM %I', acl.privilege_type, c.oid::regclass, r.rolname) \
         FROM pg_class AS c, aclexplode(c.relacl) AS acl, pg_roles AS r \
         WHERE r.oid = acl.grantee AND r.rolname LIKE 'rights\\_test\\_%' \
         UNION ALL \
         SELECT format('%s (%I) ON %s FROM %I', \
                       acl.privilege_type, a.attname, a.attrelid::regclass, r.rolname) \
         FROM pg_attribute AS a, aclexplode(a.attacl) AS acl, pg_roles AS r \
         WHERE r.oid = acl.grantee AND r.rolname LIKE 'rights\\_test\\_%' \
         UNION ALL \
         SELECT format('EXECUTE ON FUNCTION %s FROM %I', p.oid::regprocedure, r.rolname) \
         FROM pg_proc AS p, aclexplode(p.proacl) AS acl, pg_roles AS r \
         WHERE r.oid = acl.grantee AND r.rolname LIKE 'rights\\_test\\_%' \
           AND acl.grantee <> p.proowner",
    )
    .fetch_all(&mut *transaction)
    .await
    .unwrap();
    let mut needless = Vec::new();
    for right in &rights {
        let revoke = format!("SAVEPOINT revoked; REVOKE {right}");
        sqlx::raw_sql(sqlx::AssertSqlSafe(revoke))
            .execute(&mut *transaction)
            .await
            .unwrap();
        match call_as_batch_worker(&mut *transaction).await {
            Ok(()) => needless.push(right.clone()),
            Err(error) => {
                let code = error.as_database_error().and_then(|error| error.code());
                assert_eq!(code.as_deref(), Some("42501"), "without {right}: {error}");
            }
        }
        sqlx::raw_sql("ROLLBACK TO revoked")
            .execute(&mut *transaction)
            .await
            .unwrap();
    }
    (rights.len(), needless)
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
    let (rights, needless) = needless_rights(&mut transaction).await;
    assert!(rights >= BATCH_WORKER_CALLS.len(), "only {rights} rights");
    assert_eq!(needless, Vec::<String>::new());

    // One that is too much would be noticed.
    sqlx::raw_sql("GRANT DELETE ON public.torrents TO rights_test_owner")
        .execute(&mut *transaction)
        .await
        .unwrap();
    let (_, needless) = needless_rights(&mut transaction).await;
    assert_eq!(needless, ["DELETE ON torrents FROM rights_test_owner"]);
    transaction.rollback().await.unwrap();
}

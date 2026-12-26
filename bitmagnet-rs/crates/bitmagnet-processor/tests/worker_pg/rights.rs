//! The rights of the worker's role in the database, against the statements that the real worker sends.

use std::net::SocketAddr;

use sqlx::Connection as _;

use super::commit_proxy::{CommitProxy, Fate};
use super::lost_replies::{seed_job, Driven};
use super::rights_of::{needless_rights, rights_elsewhere};
use super::roles::Roles;
use super::start::{start, PATIENCE};
use super::*;

/// What the worker calls, where PostgreSQL needs the caller's rights for more than the statement
/// itself. Include the calls for a pause and a stop, which the jobs below need not reach.
const CALLS: &[&str] = &[
    "DELETE FROM torrents",
    "SELECT public.queue_job_start('worker-rights', gen_random_uuid())",
    "SELECT public.queue_job_lost_claim('worker-rights')",
    "SELECT public.queue_job_pause('worker-rights', 600)",
    "SELECT public.queue_job_start_undone('worker-rights', gen_random_uuid())",
    "SELECT public.queue_job_start_settled('worker-rights')",
    "SELECT public.ensure_process_torrent_jobs(\
       ARRAY['{\"InfoHashes\": [\"01\"]}'], ARRAY[now()], ARRAY[0], ARRAY[2], now())",
];

/// All that the program asks PostgreSQL up to its first claim.
async fn statements_at_the_start(worker: &str) -> BTreeSet<String> {
    let mut url: Url = worker.parse().expect("the worker's URL");
    let server = (
        url.host_str().expect("a host").to_owned(),
        url.port().unwrap_or(5432),
    );
    let server: SocketAddr = tokio::net::lookup_host(server)
        .await
        .expect("look up PostgreSQL")
        .next()
        .expect("PostgreSQL's address");
    let mut proxy = CommitProxy::before(server).await;
    url.set_ip_host(proxy.address.ip()).expect("a host");
    url.set_port(Some(proxy.address.port())).expect("a port");
    url.set_query(Some("sslmode=disable"));
    let mut running = start(url.as_str());
    let claims = |sql: &String| sql.contains("queue_jobs") && sql.contains("SKIP LOCKED");
    let claimed = async {
        while !proxy.statements().iter().any(claims) {
            tokio::select! {
                held = proxy.held() => held.end(Fate::Acknowledged).await,
                () = tokio::time::sleep(Duration::from_millis(20)) => {}
            }
        }
    };
    tokio::time::timeout(PATIENCE, claimed)
        .await
        .expect("the worker claims a job");
    running.kill().await.expect("stop the worker");
    proxy.cut().await;
    proxy.statements()
}

/// All that a worker asks PostgreSQL for a job that saves, deletes, fails and is split, and for one
/// whose film is in the database already. `row` is what the table of filters holds before.
async fn statements_of_the_jobs(worker: &str, row: &str) -> BTreeSet<String> {
    let pool = connect().await;
    seed_job(&pool).await;
    enqueue(
        &QueueStore::new(pool.clone()),
        &flags_on_params(&[HASH_LOCAL]),
    )
    .await;
    sqlx::raw_sql(sqlx::AssertSqlSafe(row))
        .execute(&pool)
        .await
        .expect("seed the table of filters");
    let options = PgConnectOptions::from_str(worker).expect("the worker's URL");
    let mut driven = Driven::start(options, found_answers()).await;
    driven.run_all(&pool).await;
    let statements = driven.proxy.statements();
    driven.kill().await;
    pool.close().await;
    statements
}

/// PostgreSQL checks the rights of a statement before it runs it, and so does `EXPLAIN`.
async fn asks(
    connection: &mut sqlx::PgConnection,
    role: &str,
    statements: &BTreeSet<String>,
) -> Result<(), sqlx::Error> {
    let begin = format!("SAVEPOINT asked; SET LOCAL SESSION AUTHORIZATION {role}");
    sqlx::raw_sql(sqlx::AssertSqlSafe(begin))
        .execute(&mut *connection)
        .await?;
    let explained = statements
        .iter()
        .map(|sql| format!("EXPLAIN (GENERIC_PLAN) {sql}"));
    let mut asked = Ok(());
    for sql in explained.chain(CALLS.iter().map(|sql| (*sql).to_owned())) {
        if asked.is_ok() {
            asked = sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
                .execute(&mut *connection)
                .await
                .map(|_| ());
        }
    }
    sqlx::raw_sql("ROLLBACK TO asked")
        .execute(connection)
        .await?;
    asked
}

/// The rights in `testdata/roles/process_torrent.sql` are enough for the real worker, and it needs
/// each of them. The worker runs with them for jobs that take it through all that it reads and
/// writes. Its statements are then asked again without each of the rights.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires BITMAGNET_PROCESSOR_TEST_DATABASE_URL pointing at disposable migrated PostgreSQL"]
async fn the_worker_needs_all_its_rights_and_no_more() {
    let url = std::env::var(TEST_DATABASE_URL).expect("a migrated database");
    reset(&connect().await).await;
    let mut admin = sqlx::PgConnection::connect(&url).await.expect("connect");
    let (roles, worker) = Roles::make(&url, "process_torrent.sql")
        .await
        .expect("make the worker's role");
    let role = format!("{TEST_DATABASE_NAME}_runtime");

    let mut statements = statements_at_the_start(&worker).await;
    // The worker makes the filter, with its row or for a row that has none.
    let empty_row = "INSERT INTO bloom_filters (key, created_at, updated_at) \
                     VALUES ('blocked_torrents', now(), now())";
    for row in ["", empty_row] {
        statements.extend(statements_of_the_jobs(&worker, row).await);
    }
    // Without a table there is nothing to have a right on.
    statements.retain(|sql| {
        let verb = sql.split_whitespace().next().unwrap_or_default();
        ["SELECT", "INSERT", "UPDATE", "DELETE", "WITH"].contains(&verb)
    });

    let mut transaction = admin.begin().await.expect("begin");
    sqlx::query(
        "INSERT INTO public.queue_jobs \
         (id, fingerprint, queue, status, payload, retries, max_retries, run_after, \
          archival_duration, created_at, priority) \
         VALUES ('worker-rights', 'worker-rights', 'process_torrent', 'pending', '{}', 0, 2, \
                 now(), interval '1 day', now(), 0)",
    )
    .execute(&mut *transaction)
    .await
    .expect("a job for the note calls");
    asks(&mut transaction, &role, &statements)
        .await
        .expect("the rights are enough");
    let roles_of = [role.as_str()];
    let without =
        async |connection: &mut sqlx::PgConnection| asks(connection, &role, &statements).await;
    let (rights, needless) = needless_rights(&mut transaction, &roles_of, &without).await;
    assert_eq!(needless, Vec::<String>::new(), "of {rights}");
    // A filter belongs to whoever made it, here the worker, twice.
    let elsewhere = rights_elsewhere(&mut transaction, &roles_of).await;
    let [schema, first, second] = &elsewhere[..] else {
        panic!("{elsewhere:?}");
    };
    assert_eq!(*schema, format!("{role} has rights on schema public"));
    for filter in [first, second] {
        assert!(
            filter.starts_with(&format!("{role} owns large object ")),
            "{filter}"
        );
    }

    // One that is too much is noticed.
    let more = format!(
        "GRANT DELETE ON queue_jobs TO {role}; GRANT UPDATE (priority) ON queue_jobs TO {role}"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(more))
        .execute(&mut *transaction)
        .await
        .expect("give it more");
    let (_, mut needless) = needless_rights(&mut transaction, &roles_of, without).await;
    needless.sort();
    assert_eq!(
        needless,
        [
            format!("DELETE ON queue_jobs FROM {role}"),
            format!("UPDATE (priority) ON queue_jobs FROM {role}"),
        ]
    );
    transaction.rollback().await.expect("roll back");
    roles.drop(&mut admin).await.expect("drop the role");
}

//! The rights of the worker's role in the database, against the statements that the real worker sends.

use std::net::SocketAddr;

use sqlx::Connection as _;

use super::commit_proxy::{CommitProxy, Fate};
use super::lost_replies::{seed_job, Driven};
use super::rights_of::{assert_exact_grants, needless_rights, rights_elsewhere};
use super::roles::Roles;
use super::start::{start, PATIENCE};
use super::*;

/// Expected effective grants for `testdata/roles/process_torrent.sql` on a freshly migrated
/// database, in the canonical `GRANT`/`REVOKE` form returned by `testdata/roles/rights.sql`.
const EXPECTED_PROCESS_TORRENT_GRANTS: &[&str] = &[
    "SELECT ON goose_db_version",
    "SELECT ON queue_jobs",
    "INSERT ON queue_jobs",
    "UPDATE (status) ON queue_jobs",
    "UPDATE (retries) ON queue_jobs",
    "UPDATE (ran_at) ON queue_jobs",
    "UPDATE (error) ON queue_jobs",
    "UPDATE (run_after) ON queue_jobs",
    "EXECUTE ON FUNCTION queue_job_start(text,uuid)",
    "EXECUTE ON FUNCTION queue_job_start_undone(text,uuid)",
    "EXECUTE ON FUNCTION queue_job_start_settled(text)",
    "EXECUTE ON FUNCTION queue_job_lost_claim(text)",
    "EXECUTE ON FUNCTION queue_job_pause(text,bigint)",
    "SELECT ON torrents",
    "DELETE ON torrents",
    "UPDATE (updated_at) ON torrents",
    "SELECT ON torrent_hints",
    "UPDATE (updated_at) ON torrent_hints",
    "SELECT ON torrents_torrent_sources",
    "UPDATE (updated_at) ON torrents_torrent_sources",
    "SELECT (info_hash) ON deleted_torrents",
    "INSERT (info_hash) ON deleted_torrents",
    "INSERT (deleted_at) ON deleted_torrents",
    "UPDATE (deleted_at) ON deleted_torrents",
    "SELECT ON torrent_contents",
    "INSERT ON torrent_contents",
    "DELETE ON torrent_contents",
    "UPDATE (content_type) ON torrent_contents",
    "UPDATE (content_source) ON torrent_contents",
    "UPDATE (content_id) ON torrent_contents",
    "UPDATE (languages) ON torrent_contents",
    "UPDATE (episodes) ON torrent_contents",
    "UPDATE (video_resolution) ON torrent_contents",
    "UPDATE (video_source) ON torrent_contents",
    "UPDATE (video_codec) ON torrent_contents",
    "UPDATE (video_3d) ON torrent_contents",
    "UPDATE (video_modifier) ON torrent_contents",
    "UPDATE (release_group) ON torrent_contents",
    "UPDATE (updated_at) ON torrent_contents",
    "UPDATE (tsv) ON torrent_contents",
    "UPDATE (seeders) ON torrent_contents",
    "UPDATE (leechers) ON torrent_contents",
    "UPDATE (size) ON torrent_contents",
    "UPDATE (files_count) ON torrent_contents",
    "SELECT ON content",
    "INSERT ON content",
    "UPDATE (title) ON content",
    "UPDATE (release_date) ON content",
    "UPDATE (release_year) ON content",
    "UPDATE (adult) ON content",
    "UPDATE (original_language) ON content",
    "UPDATE (original_title) ON content",
    "UPDATE (overview) ON content",
    "UPDATE (runtime) ON content",
    "UPDATE (popularity) ON content",
    "UPDATE (vote_average) ON content",
    "UPDATE (vote_count) ON content",
    "UPDATE (updated_at) ON content",
    "UPDATE (tsv) ON content",
    "SELECT ON content_attributes",
    "INSERT ON content_attributes",
    "SELECT ON content_collections",
    "INSERT ON content_collections",
    "SELECT ON content_collections_content",
    "INSERT ON content_collections_content",
    "SELECT (key) ON bloom_filters",
    "SELECT (oid) ON bloom_filters",
    "INSERT ON bloom_filters",
    "UPDATE (oid) ON bloom_filters",
    "UPDATE (updated_at) ON bloom_filters",
];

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
/// Also returns whether the stale `audiobook` row in `torrent_contents` was deleted and whether
/// `bloom_filters.oid` became populated on PostgreSQL under the worker's role.
async fn statements_of_the_jobs(worker: &str, row: &str) -> (BTreeSet<String>, bool, bool) {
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
    let stale_left: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM public.torrent_contents \
         WHERE info_hash = decode($1, 'hex') AND content_type = 'audiobook'",
    )
    .bind(HASH_FOUND)
    .fetch_one(&pool)
    .await
    .expect("read stale torrent_contents");
    let bloom_populated: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT FROM public.bloom_filters \
         WHERE key = 'blocked_torrents' AND oid IS NOT NULL)",
    )
    .fetch_one(&pool)
    .await
    .expect("read bloom_filters oid");
    pool.close().await;
    (statements, stale_left == 0, bloom_populated)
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
    let mut write_witnesses = Vec::new();
    for row in ["", empty_row] {
        let (job_statements, stale_deleted, bloom_populated) =
            statements_of_the_jobs(&worker, row).await;
        statements.extend(job_statements);
        write_witnesses.push((row.is_empty(), stale_deleted, bloom_populated));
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

    // Confirm real write-path coverage for DELETE on torrent_contents and both INSERT and UPDATE
    // on bloom_filters under the restricted process_torrent worker role.
    assert!(
        statements
            .iter()
            .any(|sql| sql.contains("DELETE FROM torrent_contents")),
        "worker run must exercise DELETE FROM torrent_contents"
    );
    assert!(
        statements
            .iter()
            .any(|sql| sql.contains("INSERT INTO public.bloom_filters")),
        "worker run without filter row must exercise INSERT INTO public.bloom_filters"
    );
    assert!(
        statements
            .iter()
            .any(|sql| sql.contains("UPDATE public.bloom_filters")),
        "worker run with NULL-oid filter row must exercise UPDATE public.bloom_filters"
    );
    for (was_empty, stale_deleted, bloom_populated) in write_witnesses {
        assert!(
            stale_deleted,
            "real worker must delete stale torrent_contents row (empty_filter={was_empty})"
        );
        assert!(
            bloom_populated,
            "real worker must populate bloom_filters.oid (empty_filter={was_empty})"
        );
    }

    // Compare expected privileges from testdata/roles/process_torrent.sql against effective
    // PostgreSQL grants on the freshly migrated database.
    let expected: Vec<(&str, &str)> = EXPECTED_PROCESS_TORRENT_GRANTS
        .iter()
        .map(|&grant| (grant, role.as_str()))
        .collect();
    assert_exact_grants(&mut transaction, &roles_of, &expected).await;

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

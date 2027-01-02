//! Fault-injection tests proving every wait for PostgreSQL in `bitmagnet-db`
//! ends within its caller-supplied in-process deadline when PostgreSQL falls
//! completely silent — without requiring a live PostgreSQL server.
//!
//! Two kinds of silent peers are used on loopback TCP sockets:
//! 1. A blackhole listener that accepts connections and never sends a byte.
//! 2. A minimal PostgreSQL v3 wire-protocol responder that completes startup
//!    (and optionally `BEGIN` / statements) before falling completely silent
//!    mid-query, mid-`COMMIT`, or on an idle-connection `ping`.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant as Real};

use bitmagnet_common::metrics::gather_text;
use bitmagnet_db::place::Torrents;
use bitmagnet_db::{
    save_nothing, BoundedError, BoundedPool, BoundedTransaction, Commit, DbConfig, DbError, Reader,
    Write,
};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions, PgSslMode};
use sqlx::Row as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Instant;

/// Tight caller limit so tests fail fast on any regression and complete in <1s.
const LIMIT: Duration = Duration::from_millis(150);
/// Upper bound on wall-clock completion (far below sqlx's 30s default timeout).
const MAX_WAIT: Duration = Duration::from_secs(2);

/// Spawns a TCP listener that accepts every connection and holds it open in total silence.
async fn start_silent_tcp() -> (u16, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind silent TCP listener");
    let port = listener.local_addr().expect("listener addr").port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&accepted);
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((stream, _)) = listener.accept().await {
            counter.fetch_add(1, Ordering::SeqCst);
            // Keep the socket open so the client never sees EOF or RST.
            held.push(stream);
        }
    });
    (port, accepted, task)
}

fn silent_config(port: u16) -> DbConfig {
    DbConfig {
        host: "127.0.0.1".to_owned(),
        port,
        user: "postgres".to_owned(),
        dbname: "bitmagnet".to_owned(),
        sslmode: "disable".to_owned(),
        max_connections: 2,
        ..DbConfig::default()
    }
}

fn silent_options(port: u16) -> PgConnectOptions {
    PgConnectOptions::new()
        .host("127.0.0.1")
        .port(port)
        .username("postgres")
        .database("bitmagnet")
        .ssl_mode(PgSslMode::Disable)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SilenceAt {
    /// Complete startup and `BEGIN`, then fall silent on the first non-`BEGIN` query.
    Query,
    /// Complete startup, `BEGIN`, and statements, then fall silent on `COMMIT`.
    Commit,
    /// First connection answers one transaction, then falls silent on the next
    /// message (sqlx's return/acquire ping); subsequent connections answer normally.
    FirstConnAfterFirstCommit,
    /// Never fall silent; answer every startup, transaction, and `SELECT 1`.
    Never,
}

/// Minimal PostgreSQL v3 wire server that speaks just enough of the protocol for
/// `sqlx` startup, `BEGIN`/`SET LOCAL`/`COMMIT`/`ROLLBACK`, `ping()`, and `SELECT 1`,
/// and can fall completely silent at a chosen protocol boundary.
async fn start_mock_pg(
    mode: SilenceAt,
) -> (
    u16,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock pg listener");
    let port = listener.local_addr().expect("listener addr").port();
    let connections = Arc::new(AtomicUsize::new(0));
    let commits_seen = Arc::new(AtomicUsize::new(0));
    let messages_seen = Arc::new(AtomicUsize::new(0));
    let conn_counter = Arc::clone(&connections);
    let commit_counter = Arc::clone(&commits_seen);
    let msg_counter = Arc::clone(&messages_seen);

    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let conn_id = conn_counter.fetch_add(1, Ordering::SeqCst);
            let commits = Arc::clone(&commit_counter);
            let messages = Arc::clone(&msg_counter);
            tokio::spawn(async move {
                let _ = serve_mock_pg_connection(stream, conn_id, mode, commits, messages).await;
            });
        }
    });
    (port, connections, commits_seen, messages_seen, task)
}

async fn write_pg_msg(stream: &mut TcpStream, tag: u8, body: &[u8]) -> std::io::Result<()> {
    let len = i32::try_from(body.len() + 4).expect("msg length fits i32");
    stream.write_u8(tag).await?;
    stream.write_i32(len).await?;
    stream.write_all(body).await
}

async fn send_ready(stream: &mut TcpStream, status: u8) -> std::io::Result<()> {
    write_pg_msg(stream, b'Z', &[status]).await
}

async fn send_command_complete(stream: &mut TcpStream, tag: &str) -> std::io::Result<()> {
    let mut body = tag.as_bytes().to_vec();
    body.push(0);
    write_pg_msg(stream, b'C', &body).await
}

async fn send_select_one_row_desc(stream: &mut TcpStream) -> std::io::Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(&1_i16.to_be_bytes()); // 1 column
    body.extend_from_slice(b"?column?\0");
    body.extend_from_slice(&0_i32.to_be_bytes()); // table OID
    body.extend_from_slice(&0_i16.to_be_bytes()); // column attr
    body.extend_from_slice(&23_i32.to_be_bytes()); // INT4 OID
    body.extend_from_slice(&4_i16.to_be_bytes()); // type size
    body.extend_from_slice(&(-1_i32).to_be_bytes()); // type modifier
    body.extend_from_slice(&0_i16.to_be_bytes()); // text format
    write_pg_msg(stream, b'T', &body).await
}

async fn send_select_one_data_row(stream: &mut TcpStream) -> std::io::Result<()> {
    let mut body = Vec::new();
    body.extend_from_slice(&1_i16.to_be_bytes()); // 1 field
    body.extend_from_slice(&1_i32.to_be_bytes()); // len("1") = 1
    body.push(b'1');
    write_pg_msg(stream, b'D', &body).await
}

async fn read_startup(stream: &mut TcpStream) -> std::io::Result<()> {
    loop {
        let len = stream.read_i32().await?;
        if len < 8 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "short startup packet",
            ));
        }
        let code = stream.read_i32().await?;
        let rest_len = usize::try_from(len - 8).expect("non-negative startup body");
        let mut rest = vec![0_u8; rest_len];
        if rest_len > 0 {
            stream.read_exact(&mut rest).await?;
        }
        if code == 80_877_103 {
            // SSLRequest: decline SSL and continue to StartupMessage.
            stream.write_u8(b'N').await?;
            stream.flush().await?;
            continue;
        }
        return Ok(());
    }
}

async fn serve_mock_pg_connection(
    mut stream: TcpStream,
    conn_id: usize,
    mode: SilenceAt,
    commits_seen: Arc<AtomicUsize>,
    messages_seen: Arc<AtomicUsize>,
) -> std::io::Result<()> {
    let _ = stream.set_nodelay(true);
    read_startup(&mut stream).await?;

    // AuthenticationOk
    write_pg_msg(&mut stream, b'R', &0_i32.to_be_bytes()).await?;
    // ParameterStatus: server_version = 16.0, client_encoding = UTF8
    write_pg_msg(&mut stream, b'S', b"server_version\x0016.0\0").await?;
    write_pg_msg(&mut stream, b'S', b"client_encoding\0UTF8\0").await?;
    // BackendKeyData
    let mut key = Vec::with_capacity(8);
    key.extend_from_slice(&1_i32.to_be_bytes());
    key.extend_from_slice(&1_i32.to_be_bytes());
    write_pg_msg(&mut stream, b'K', &key).await?;
    send_ready(&mut stream, b'I').await?;
    stream.flush().await?;

    let mut in_tx = false;
    let mut committed_once = false;
    let mut last_parsed_sql = String::new();

    loop {
        let mut tag = [0_u8; 1];
        if stream.read_exact(&mut tag).await.is_err() {
            return Ok(());
        }
        let len = stream.read_i32().await?;
        let body_len = usize::try_from(len - 4).expect("non-negative msg body");
        let mut body = vec![0_u8; body_len];
        if body_len > 0 {
            stream.read_exact(&mut body).await?;
        }
        messages_seen.fetch_add(1, Ordering::SeqCst);

        if mode == SilenceAt::FirstConnAfterFirstCommit && conn_id == 0 && committed_once {
            // Keep the TCP socket open and never send another byte.
            std::future::pending::<()>().await;
        }

        match tag[0] {
            b'Q' => {
                let sql = String::from_utf8_lossy(&body)
                    .trim_end_matches('\0')
                    .trim()
                    .to_owned();
                if sql.is_empty() {
                    // sqlx Connection::ping() sends an empty simple query.
                    write_pg_msg(&mut stream, b'I', &[]).await?;
                    send_ready(&mut stream, if in_tx { b'T' } else { b'I' }).await?;
                } else if sql.starts_with("BEGIN") {
                    in_tx = true;
                    // One CommandComplete per semicolon-separated statement.
                    for stmt in sql.split(';') {
                        let first = stmt.split_whitespace().next().unwrap_or("OK");
                        send_command_complete(&mut stream, first).await?;
                    }
                    send_ready(&mut stream, b'T').await?;
                } else if sql.eq_ignore_ascii_case("COMMIT") {
                    commits_seen.fetch_add(1, Ordering::SeqCst);
                    if mode == SilenceAt::Commit {
                        std::future::pending::<()>().await;
                    }
                    in_tx = false;
                    committed_once = true;
                    send_command_complete(&mut stream, "COMMIT").await?;
                    send_ready(&mut stream, b'I').await?;
                } else if sql.eq_ignore_ascii_case("ROLLBACK") {
                    in_tx = false;
                    send_command_complete(&mut stream, "ROLLBACK").await?;
                    send_ready(&mut stream, b'I').await?;
                } else {
                    if mode == SilenceAt::Query {
                        std::future::pending::<()>().await;
                    }
                    send_command_complete(&mut stream, "OK").await?;
                    send_ready(&mut stream, if in_tx { b'T' } else { b'I' }).await?;
                }
                stream.flush().await?;
            }
            b'P' => {
                // Parse: stmt_name\0 query\0 num_params(i16)...
                let parts: Vec<&[u8]> = body.split(|&b| b == 0).collect();
                if parts.len() >= 2 {
                    last_parsed_sql = String::from_utf8_lossy(parts[1]).into_owned();
                }
                if mode == SilenceAt::Query && !last_parsed_sql.starts_with("BEGIN") {
                    std::future::pending::<()>().await;
                }
                write_pg_msg(&mut stream, b'1', &[]).await?;
            }
            b'B' => {
                if mode == SilenceAt::Query && !last_parsed_sql.starts_with("BEGIN") {
                    std::future::pending::<()>().await;
                }
                write_pg_msg(&mut stream, b'2', &[]).await?;
            }
            b'D' => {
                let kind = body.first().copied().unwrap_or(b'S');
                if kind == b'S' {
                    // ParameterDescription: 0 parameters
                    write_pg_msg(&mut stream, b't', &0_i16.to_be_bytes()).await?;
                }
                if last_parsed_sql.trim_start().starts_with("SELECT") {
                    send_select_one_row_desc(&mut stream).await?;
                } else {
                    write_pg_msg(&mut stream, b'n', &[]).await?;
                }
            }
            b'E' => {
                if mode == SilenceAt::Query {
                    std::future::pending::<()>().await;
                }
                if last_parsed_sql.trim_start().starts_with("SELECT") {
                    send_select_one_data_row(&mut stream).await?;
                    send_command_complete(&mut stream, "SELECT 1").await?;
                } else {
                    send_command_complete(&mut stream, "INSERT 0 1").await?;
                }
            }
            b'C' => {
                write_pg_msg(&mut stream, b'3', &[]).await?;
            }
            b'S' => {
                send_ready(&mut stream, if in_tx { b'T' } else { b'I' }).await?;
                stream.flush().await?;
            }
            b'H' => {
                stream.flush().await?;
            }
            b'X' => {
                return Ok(());
            }
            _ => {
                return Ok(());
            }
        }
    }
}

fn silent_connections_total() -> u64 {
    const NAME: &str = "bitmagnet_postgres_silent_connections_total ";
    gather_text()
        .lines()
        .find_map(|line| line.strip_prefix(NAME))
        .map_or(0, |count| count.parse().expect("counter value"))
}

#[tokio::test]
async fn bounded_pool_connect_until_ends_within_limit_on_silent_tcp() {
    let (port, accepted, server) = start_silent_tcp().await;
    let cfg = silent_config(port);

    let start = Real::now();
    let result = BoundedPool::connect_until(&cfg, Instant::now() + LIMIT).await;
    let elapsed = start.elapsed();

    server.abort();
    assert!(
        matches!(result, Err(DbError::Bounded(BoundedError::NoConnection))),
        "expected NoConnection on silent TCP socket, got: {result:?}"
    );
    assert!(
        elapsed >= LIMIT && elapsed < MAX_WAIT,
        "connect_until must end near LIMIT ({LIMIT:?}) and well under {MAX_WAIT:?}, took {elapsed:?}"
    );
    assert!(
        accepted.load(Ordering::SeqCst) >= 1,
        "test must actually hit the silent TCP socket"
    );
}

#[tokio::test]
async fn expired_deadline_fails_fast_without_opening_connection() {
    let (port, accepted, server) = start_silent_tcp().await;
    let cfg = silent_config(port);
    let already_expired = Instant::now();

    let connect_result = BoundedPool::connect_until(&cfg, already_expired).await;
    assert!(
        matches!(
            connect_result,
            Err(DbError::Bounded(BoundedError::NoConnection))
        ),
        "expired connect_until must return NoConnection immediately: {connect_result:?}"
    );

    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_lazy_with(silent_options(port));
    let reader_result = Reader::until(&pool, already_expired)
        .fetch_one(sqlx::query("SELECT 1"))
        .await;
    assert!(
        matches!(reader_result, Err(BoundedError::NoConnection)),
        "expired Reader must return NoConnection immediately: {reader_result:?}"
    );

    let write_result = Write::begin(&pool, already_expired).await;
    assert!(
        matches!(write_result, Err(BoundedError::NoConnection)),
        "expired Write::begin must return NoConnection immediately: {write_result:?}"
    );

    let bounded_pool = BoundedPool::connect_lazy_with(silent_options(port), 1);
    let close_result = bounded_pool.close(already_expired).await;
    assert!(
        matches!(close_result, Err(DbError::Bounded(BoundedError::TimedOut))),
        "expired close must return TimedOut immediately: {close_result:?}"
    );

    server.abort();
    assert_eq!(
        accepted.load(Ordering::SeqCst),
        0,
        "expired deadlines must not open a TCP connection"
    );

    // Also prove an expired deadline never steals or pings an already-idle connection.
    let (mock_port, _, _, messages_seen, mock_server) = start_mock_pg(SilenceAt::Never).await;
    let live_pool =
        BoundedPool::connect_options_until(silent_options(mock_port), 1, Instant::now() + MAX_WAIT)
            .await
            .expect("connect to mock pg");
    let before_messages = messages_seen.load(Ordering::SeqCst);
    let expired_read = live_pool
        .reader(Instant::now() - Duration::from_secs(1))
        .fetch_one(sqlx::query("SELECT 1"))
        .await;
    // Allow any mistakenly spawned idle-ping task to hit the socket.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(
        matches!(expired_read, Err(BoundedError::NoConnection)),
        "expired read on live pool must return NoConnection immediately: {expired_read:?}"
    );
    assert_eq!(
        messages_seen.load(Ordering::SeqCst),
        before_messages,
        "expired deadline must not touch idle pool connections"
    );
    live_pool
        .close(Instant::now() + MAX_WAIT)
        .await
        .expect("close live pool");
    mock_server.abort();
}

#[tokio::test]
async fn reader_write_ping_and_save_nothing_end_within_limit_on_silent_tcp() {
    let (port, accepted, server) = start_silent_tcp().await;
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect_lazy_with(silent_options(port));
    let bounded = BoundedPool::connect_lazy_with(silent_options(port), 2);

    let start = Real::now();
    let read = Reader::until(&pool, Instant::now() + LIMIT)
        .fetch_one(sqlx::query("SELECT 1"))
        .await;
    let read_elapsed = start.elapsed();
    assert!(
        matches!(read, Err(BoundedError::NoConnection)),
        "Reader on silent TCP: {read:?}"
    );
    assert!(
        read_elapsed >= LIMIT && read_elapsed < MAX_WAIT,
        "Reader wait took {read_elapsed:?}"
    );

    let start = Real::now();
    let tx = BoundedTransaction::begin(&pool, Instant::now() + LIMIT).await;
    let tx_elapsed = start.elapsed();
    assert!(
        matches!(tx, Err(BoundedError::NoConnection)),
        "BoundedTransaction on silent TCP: {tx:?}"
    );
    assert!(
        tx_elapsed >= LIMIT && tx_elapsed < MAX_WAIT,
        "BoundedTransaction wait took {tx_elapsed:?}"
    );

    let start = Real::now();
    let write = bounded.write(Instant::now() + LIMIT).await;
    let write_elapsed = start.elapsed();
    assert!(
        matches!(write, Err(BoundedError::NoConnection)),
        "BoundedPool::write on silent TCP: {write:?}"
    );
    assert!(
        write_elapsed >= LIMIT && write_elapsed < MAX_WAIT,
        "BoundedPool::write wait took {write_elapsed:?}"
    );

    let start = Real::now();
    let ping = bounded.ping(Instant::now() + LIMIT).await;
    let ping_elapsed = start.elapsed();
    assert!(
        matches!(ping, Err(DbError::Bounded(BoundedError::NoConnection))),
        "BoundedPool::ping on silent TCP: {ping:?}"
    );
    assert!(
        ping_elapsed >= LIMIT && ping_elapsed < MAX_WAIT,
        "BoundedPool::ping wait took {ping_elapsed:?}"
    );

    let start = Real::now();
    let nothing = save_nothing(&pool, Instant::now() + LIMIT).await;
    let nothing_elapsed = start.elapsed();
    assert!(
        matches!(nothing, Err(BoundedError::NoConnection)),
        "save_nothing on silent TCP: {nothing:?}"
    );
    assert!(
        nothing_elapsed >= LIMIT && nothing_elapsed < MAX_WAIT,
        "save_nothing wait took {nothing_elapsed:?}"
    );

    server.abort();
    assert!(
        accepted.load(Ordering::SeqCst) >= 1,
        "operations must have reached the silent TCP listener"
    );
}

#[tokio::test]
async fn reader_times_out_within_limit_when_server_falls_silent_mid_query() {
    let (port, connections, _, _, server) = start_mock_pg(SilenceAt::Query).await;
    let pool =
        BoundedPool::connect_options_until(silent_options(port), 1, Instant::now() + MAX_WAIT)
            .await
            .expect("connect to mock pg");
    assert_eq!(pool.size(), 1);
    assert!(!pool.is_closed());

    let start = Real::now();
    let answer = pool
        .reader(Instant::now() + LIMIT)
        .fetch_one(sqlx::query("SELECT 1"))
        .await;
    let elapsed = start.elapsed();

    assert!(
        matches!(answer, Err(BoundedError::TimedOut)),
        "mid-query silence must return TimedOut, got: {answer:?}"
    );
    assert!(
        elapsed >= LIMIT && elapsed < MAX_WAIT,
        "mid-query timeout must end near LIMIT ({LIMIT:?}), took {elapsed:?}"
    );
    // The silent connection must be closed and detached rather than returned to the pool.
    assert_eq!(
        pool.num_idle(),
        0,
        "silent connection must not be returned idle to the pool"
    );
    assert_eq!(connections.load(Ordering::SeqCst), 1);

    pool.close(Instant::now() + MAX_WAIT)
        .await
        .expect("close pool after detaching silent connection");
    assert!(pool.is_closed());
    server.abort();
}

#[tokio::test]
async fn write_commit_returns_unknown_within_limit_when_server_falls_silent_on_commit() {
    let (port, _, commits_seen, _, server) = start_mock_pg(SilenceAt::Commit).await;
    let pool =
        BoundedPool::connect_options_until(silent_options(port), 1, Instant::now() + MAX_WAIT)
            .await
            .expect("connect to mock pg");

    let start = Real::now();
    let commit = pool
        .write(Instant::now() + LIMIT)
        .await
        .expect("begin bounded write")
        .without_a_job(Torrents, async |mut tx, ()| {
            tx.execute(sqlx::query("INSERT INTO torrents VALUES (2)"))
                .await
        })
        .await
        .expect("statement inside bounded write")
        .commit()
        .await;
    let elapsed = start.elapsed();

    assert!(
        matches!(commit, Commit::Unknown(BoundedError::TimedOut)),
        "silence on COMMIT must be Commit::Unknown(TimedOut), never Done or RolledBack: {commit:?}"
    );
    assert!(
        elapsed >= LIMIT && elapsed < MAX_WAIT,
        "silent COMMIT must end near LIMIT ({LIMIT:?}), took {elapsed:?}"
    );
    assert_eq!(
        commits_seen.load(Ordering::SeqCst),
        1,
        "COMMIT must have reached the mock server"
    );
    assert_eq!(
        pool.num_idle(),
        0,
        "connection with silent COMMIT must be closed, not returned to the pool"
    );

    pool.close(Instant::now() + MAX_WAIT)
        .await
        .expect("close pool");
    server.abort();
}

#[tokio::test]
async fn silent_idle_connection_is_evicted_counted_and_replaced_by_fresh_connection() {
    let (port, connections, _, _, server) =
        start_mock_pg(SilenceAt::FirstConnAfterFirstCommit).await;
    let pool =
        BoundedPool::connect_options_until(silent_options(port), 1, Instant::now() + MAX_WAIT)
            .await
            .expect("connect to mock pg");

    let before_silent = silent_connections_total();

    // First ping succeeds on connection 0; on return_to_pool, connection 0 falls silent.
    pool.ping(Instant::now() + MAX_WAIT)
        .await
        .expect("first ping succeeds");
    assert_eq!(connections.load(Ordering::SeqCst), 1);

    // Wait for Connection's bounded return_to_pool (ANSWERS_WITHIN = 2s) to evict silent conn 0,
    // then open fresh connection 1 and succeed automatically.
    let recovery_limit = Duration::from_secs(6);
    let start = Real::now();
    pool.ping(Instant::now() + recovery_limit)
        .await
        .expect("pool must evict silent connection and recover on a fresh one");
    let elapsed = start.elapsed();

    assert!(
        elapsed < recovery_limit,
        "recovery past silent idle connection took too long: {elapsed:?}"
    );
    assert!(
        connections.load(Ordering::SeqCst) >= 2,
        "a fresh connection must have been opened after evicting the silent one"
    );
    assert!(
        silent_connections_total() > before_silent,
        "evicted silent connection must be counted by bitmagnet_postgres_silent_connections_total"
    );

    pool.close(Instant::now() + MAX_WAIT)
        .await
        .expect("close pool");
    server.abort();
}

#[tokio::test]
async fn bounded_pool_close_ends_within_limit_when_connection_is_held() {
    let (port, _, _, _, server) = start_mock_pg(SilenceAt::Never).await;
    let pool =
        BoundedPool::connect_options_until(silent_options(port), 1, Instant::now() + MAX_WAIT)
            .await
            .expect("connect to mock pg");

    // Hold the pool's only connection open inside an active write transaction.
    let held = pool
        .write(Instant::now() + MAX_WAIT)
        .await
        .expect("begin write");

    let start = Real::now();
    let timed_out = pool.close(Instant::now() + LIMIT).await;
    let elapsed = start.elapsed();

    assert!(
        matches!(timed_out, Err(DbError::Bounded(BoundedError::TimedOut))),
        "BoundedPool::close must time out when a connection stays held, got: {timed_out:?}"
    );
    assert!(
        elapsed >= LIMIT && elapsed < MAX_WAIT,
        "BoundedPool::close must end near LIMIT ({LIMIT:?}), took {elapsed:?}"
    );

    drop(held);
    pool.close(Instant::now() + MAX_WAIT)
        .await
        .expect("close finishes once held transaction is dropped");
    assert!(pool.is_closed());
    server.abort();
}

/// End-to-end `BoundedPool` lifecycle against a live PostgreSQL instance
/// (`connect_until`, `ping`, `reader`, `write`, `close`).
#[tokio::test]
#[ignore = "requires a live PostgreSQL (set BITMAGNET_POSTGRES_DSN)"]
async fn live_postgres_bounded_pool_lifecycle() {
    let dsn = std::env::var("BITMAGNET_POSTGRES_DSN").expect("set BITMAGNET_POSTGRES_DSN");
    let cfg = DbConfig {
        dsn,
        max_connections: 2,
        ..DbConfig::default()
    };
    let soon = Duration::from_secs(15);

    let pool = BoundedPool::connect_until(&cfg, Instant::now() + soon)
        .await
        .expect("connect_until against live PostgreSQL");
    assert!(!pool.is_closed());

    pool.ping(Instant::now() + soon)
        .await
        .expect("BoundedPool::ping against live PostgreSQL");

    let row = pool
        .reader(Instant::now() + soon)
        .fetch_one(sqlx::query("SELECT 1::int4"))
        .await
        .expect("BoundedPool::reader against live PostgreSQL");
    assert_eq!(row.try_get::<i32, _>(0).expect("decode int4"), 1);

    let committed = pool
        .write(Instant::now() + soon)
        .await
        .expect("BoundedPool::write begin against live PostgreSQL")
        .without_a_job(Torrents, async |mut tx, ()| {
            let value: i32 = sqlx::query_scalar("SELECT 1::int4")
                .fetch_one(&mut *tx)
                .await?;
            Ok::<_, BoundedError>(value)
        })
        .await
        .expect("BoundedPool::write step against live PostgreSQL")
        .commit()
        .await;
    assert!(
        matches!(committed, Commit::Done(1)),
        "expected Commit::Done(1), got: {committed:?}"
    );

    pool.close(Instant::now() + soon)
        .await
        .expect("BoundedPool::close against live PostgreSQL");
    assert!(pool.is_closed());
}

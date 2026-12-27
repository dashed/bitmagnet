//! `bitmagnet-import save`, as somebody starts it.

use std::io::Write as _;
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::json;
use sqlx::ConnectOptions as _;

use super::database::Database;

fn save(database: &Database, args: &[&str]) -> Child {
    save_to(database.options.to_url_lossy().as_str(), args)
}

fn save_to(dsn: &str, args: &[&str]) -> Child {
    Command::new(env!("CARGO_BIN_EXE_bitmagnet-import"))
        .args(["save", "-"])
        .args(args)
        .env("BITMAGNET_POSTGRES_DSN", dsn)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("the command starts")
}

fn line(torrent: u64) -> String {
    let fields = json!({ "infoHash": format!("{torrent:040x}"), "name": "n", "source": "test" });
    format!("{fields}\n")
}

fn send(child: &mut Child, input: &str) {
    let stdin = child.stdin.as_mut().expect("its standard input");
    stdin.write_all(input.as_bytes()).expect("it reads");
}

fn signal(child: &Child) {
    let killed = Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("send a signal");
    assert!(killed.success());
}

/// What it has said, and its exit code.
fn end(child: Child) -> (String, Option<i32>) {
    let Output { stdout, status, .. } = child.wait_with_output().expect("the command ends");
    (String::from_utf8(stdout).expect("a text"), status.code())
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn the_command_says_what_it_leaves_out() {
    let database = Database::copy("command").await;
    let mut child = save(&database, &["--from-line", "2", "--id", "mine"]);
    send(&mut child, &(line(1) + &line(2) + "{\n" + &line(3)));
    let said = "\
line 3 refused: not a JSON object: EOF while parsing an object at character 1
import incomplete: 2 saved, 1 refused, 0 unknown
";
    assert_eq!(end(child), (said.to_owned(), Some(3)));
    let rows = database
        .rows(
            "SELECT get_byte(info_hash, 19) AS torrent, import_id FROM torrents_torrent_sources \
             ORDER BY info_hash",
        )
        .await;
    let link = |torrent: u64| json!({ "torrent": torrent, "import_id": "mine" });
    assert_eq!(rows, [link(2), link(3)]);

    let mut child = save(&database, &[]);
    send(&mut child, &line(1));
    assert_eq!(end(child), ("import complete\n".to_owned(), Some(0)));
    assert_eq!(database.saved().await.asked, [1, 2, 3].into());
    database.drop().await;
}

/// Its input stays open, as that of a terminal does.
#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn a_signal_ends_the_command_and_it_says_where_to_go_on() {
    let database = Database::copy("signal").await;
    let mut child = save(&database, &[]);
    send(&mut child, &line(1));
    let deadline = Instant::now() + Duration::from_secs(60);
    while database.saved().await.links.is_empty() {
        assert!(Instant::now() < deadline, "the line is not saved");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let stdin = child.stdin.take();
    signal(&child);
    let said = "import incomplete: 1 saved, 0 refused, 0 unknown; go on from line 2\n";
    assert_eq!(end(child), (said.to_owned(), Some(3)));
    drop(stdin);
    database.drop().await;
}

#[tokio::test]
#[ignore = "requires BITMAGNET_IMPORTER_TEST_DATABASE_URL"]
async fn the_command_goes_on_if_nobody_reads_what_it_says() {
    let database = Database::copy("unread").await;
    let mut child = save(&database, &[]);
    drop(child.stdout.take());
    send(&mut child, &("{\n".to_owned() + &line(1)));
    assert_eq!(end(child), (String::new(), Some(3)));
    assert_eq!(database.saved().await.asked, [1].into());
    database.drop().await;
}

/// This one takes the connection, and says nothing.
#[test]
#[expect(clippy::disallowed_types, reason = "the listener is the server")]
fn a_signal_ends_the_command_while_the_database_is_silent() {
    let silent = std::net::TcpListener::bind("127.0.0.1:0").expect("an address");
    let address = silent.local_addr().expect("its address");
    let child = save_to(&format!("postgres://nobody@{address}/nothing"), &[]);
    let _connection = silent.accept().expect("the command connects");
    let began = Instant::now();
    signal(&child);
    assert_eq!(end(child), (String::new(), Some(1)));
    // Work that doesn't look at the stop would be dropped only after 17 seconds.
    assert!(began.elapsed() < Duration::from_secs(10));
}

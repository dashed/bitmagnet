//! Regression: a backfilled pathsearch index MUST survive being reopened by a
//! new writer process (the serving pod after the backfill Job exits), and must
//! survive a subsequent restart. The prod D4 smoke found the 100k backfill docs
//! were wiped when the serving Deployment scaled 0->1.

use bitmagnet_search::pathsearch::document::PathDocument;
use bitmagnet_search::pathsearch::index::{open_or_create, reader, writer};
use bitmagnet_search::pathsearch::indexer::upsert;
use bitmagnet_search::pathsearch::schema::Fields;
use bitmagnet_search::pathsearch::PathSearchServer;
use bitmagnet_search::proto::path_search_service_server::PathSearchService;
use bitmagnet_search::proto::HealthCheckRequest;
use std::path::{Path, PathBuf};
use tonic::Request;

const HEAP: usize = 256 * 1024 * 1024;

fn unique_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "bitmagnet-pathsearch-durability-{}-{}",
        std::process::id(),
        tag
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn doc(i: u32) -> PathDocument {
    let mut info_hash = vec![0u8; 20];
    info_hash[0..4].copy_from_slice(&i.to_le_bytes());
    PathDocument {
        info_hash,
        name: format!("Episode.{i}.1080p"),
        paths: vec![format!("Season{}/Episode.{i}.1080p.mkv", i % 10)],
        size: 1_000 + u64::from(i),
        files_count: 1,
        seeders: 0,
        published_at: 1_600_000_000,
    }
}

/// Simulate the backfill PROCESS: a self-contained `Index` + `IndexWriter` that
/// indexes `n` docs with a periodic commit cadence (like the real backfill's
/// `--commit-interval`), commits, and then exits — both the writer and the
/// index are dropped at the end of this function.
fn run_backfill_process(dir: &Path, n: u32, commit_every: u32) {
    let index = open_or_create(dir).expect("backfill open");
    let fields = Fields::from_schema(&index.schema()).expect("fields");
    let mut w = writer(&index, HEAP, 1).expect("backfill writer");
    for i in 0..n {
        upsert(&w, &fields, &doc(i)).expect("index doc");
        if (i + 1) % commit_every == 0 {
            w.commit().expect("interval commit");
        }
    }
    w.commit().expect("final commit");
    // Backfill process exits here: writer + index dropped.
}

async fn server_doc_count(server: &PathSearchServer) -> u64 {
    server
        .health_check(Request::new(HealthCheckRequest {}))
        .await
        .expect("health")
        .into_inner()
        .doc_count
}

#[tokio::test]
async fn backfilled_index_survives_reopen_and_restart() {
    let dir = unique_dir("reopen");
    let n = 3_000;
    run_backfill_process(&dir, n, 200);

    // Bisection probe: a reader-only reopen (no writer) must see the committed
    // docs. This proves the backfill data is durably on disk.
    {
        let index = open_or_create(&dir).expect("reader reopen");
        let r = reader(&index).expect("reader");
        r.reload().expect("reload");
        assert_eq!(
            u64::from(u32::try_from(r.searcher().num_docs()).unwrap()),
            u64::from(n),
            "reader-only reopen must see all committed backfill docs"
        );
    }

    // The serving pod reopens the same dir and creates its writer. This MUST NOT
    // drop the committed segments.
    let server = PathSearchServer::open(&dir, HEAP, 1, None).expect("server open");
    assert_eq!(
        server_doc_count(&server).await,
        u64::from(n),
        "serving-pod reopen (new writer process) must preserve the backfill docs"
    );
    drop(server);

    // A second restart (serving pod restarts again) must also preserve them.
    let server = PathSearchServer::open(&dir, HEAP, 1, None).expect("server reopen");
    assert_eq!(
        server_doc_count(&server).await,
        u64::from(n),
        "a serving-pod restart must preserve the index"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

/// Set in a process that a test here starts from its own binary: the index to work on.
const CHILD: &str = "BITMAGNET_PATHSEARCH_DURABILITY_CHILD";

/// Runs `test` once more, as a process of its own that finds `dir` in [`CHILD`].
fn child(test: &str, dir: &Path) -> std::process::Command {
    let mut command = std::process::Command::new(std::env::current_exe().expect("own binary"));
    command.args(["--exact", test]).env(CHILD, dir);
    command
}

/// The backfill is a process that exits, and with it any merge that still runs. The other tests
/// here drop their writer instead, which waits for more.
#[tokio::test]
async fn an_index_built_by_another_process_survives() {
    const DOCS: u32 = 3_000;
    if let Some(dir) = std::env::var_os(CHILD) {
        run_backfill_process(Path::new(&dir), DOCS, 200);
        std::process::exit(0);
    }

    let dir = unique_dir("other-process");
    let status = child("an_index_built_by_another_process_survives", &dir)
        .status()
        .expect("start the backfill process");
    assert!(status.success(), "the backfill process: {status}");

    let server = PathSearchServer::open(&dir, HEAP, 1, None).expect("server open");
    assert_eq!(server_doc_count(&server).await, u64::from(DOCS));
    let _ = std::fs::remove_dir_all(&dir);
}

/// A server that is killed while it commits, like a pod that gets SIGKILL, keeps every document
/// that it had committed. No destructor runs in it.
#[tokio::test]
async fn a_killed_server_keeps_what_it_committed() {
    if let Some(dir) = std::env::var_os(CHILD) {
        commit_until_killed(Path::new(&dir)).await;
    }

    let dir = unique_dir("killed");
    let committed = dir.with_extension("committed");
    // Each round goes on with the index that the kill before it left.
    let mut before = 0;
    for more in [5, 40, 150] {
        let mut server = child("a_killed_server_keeps_what_it_committed", &dir)
            .spawn()
            .expect("start the server process");
        let give_up = std::time::Instant::now() + std::time::Duration::from_secs(120);
        // One byte for each commit, so that a kill cannot leave a wrong number behind.
        let reached = || std::fs::metadata(&committed).map_or(0, |file| file.len());
        while reached() < before + more {
            assert!(
                std::time::Instant::now() < give_up,
                "stuck at {}",
                reached()
            );
            assert!(
                server.try_wait().expect("look at the process").is_none(),
                "the server process ended by itself"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        server.kill().expect("kill the server process");
        server.wait().expect("wait for the killed process");

        let at_least = reached();
        let index = open_or_create(&dir).expect("reopen the index");
        let found = reader(&index).expect("reader").searcher().num_docs();
        // The commit that the kill interrupted may be there or not.
        assert!(
            (at_least..=at_least + 1).contains(&found),
            "{at_least} commits before the kill, {found} documents after it"
        );
        before = found;
        std::fs::write(&committed, vec![b'.'; usize::try_from(found).expect("few")])
            .expect("start the next round from what is there");
    }
    let _ = std::fs::remove_dir_all(&dir);
    let _ = std::fs::remove_file(&committed);
}

/// Commits one document after the other, as the follow loop does, and adds a byte to a file beside
/// the index after each.
async fn commit_until_killed(dir: &Path) -> ! {
    use std::io::Write as _;

    let mut committed = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.with_extension("committed"))
        .expect("open the file of commits");
    let server = PathSearchServer::open(dir, HEAP, 1, None).expect("server open");
    let mut next = u32::try_from(server_doc_count(&server).await).expect("few");
    loop {
        server.upsert_document(&doc(next)).await.expect("upsert");
        committed.write_all(b".").expect("note the commit");
        next += 1;
    }
}

/// The prod serving pod runs `follow=true`: after opening the backfilled index
/// it commits via its own writer (the follow loop's upsert/delete + commit).
/// That post-reopen commit MUST NOT drop the backfill segments.
#[tokio::test]
async fn serving_writer_commit_preserves_backfill() {
    let dir = unique_dir("follow-commit");
    let n = 3_000;
    run_backfill_process(&dir, n, 200);

    // Mimic prod exactly: the follow loop writes a watermark file *inside* the
    // index directory before its first commit.
    std::fs::write(dir.join("watermark"), "1600000000\n").expect("write watermark");

    let server = PathSearchServer::open(&dir, HEAP, 1, None).expect("server open");
    assert_eq!(
        server_doc_count(&server).await,
        u64::from(n),
        "freshly-opened server must see all backfill docs"
    );

    // The follow loop's first action: upsert a freshly-crawled torrent, which
    // commits through the serving writer (and triggers Tantivy GC).
    server
        .upsert_document(&doc(1_000_000))
        .await
        .expect("follow upsert");
    assert_eq!(
        server_doc_count(&server).await,
        u64::from(n) + 1,
        "a follow-loop commit must not wipe the backfill segments"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

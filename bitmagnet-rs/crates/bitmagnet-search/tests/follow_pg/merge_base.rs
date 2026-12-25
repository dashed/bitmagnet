//! The real `bitmagnet-parquet` prunes the deletions that its new base has, whoever else still
//! needs them.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use bitmagnet_db::DeletionsAfter;
use bitmagnet_search::pathsearch::watermark::current_epoch;
use bitmagnet_search::SearchServer;
use serde_json::Value;

use super::cases::{is_equal, small_pages};
use super::fixture::*;
use super::lane::*;

/// So far behind its clock the program reads.
const PARQUET_LAG: i64 = 30;

/// Cargo builds what has changed, so this is never a stale program.
fn program() -> PathBuf {
    let built = Command::new(env!("CARGO"))
        .args(["build", "-p", "bitmagnet-parquet"])
        .arg("--message-format=json-render-diagnostics")
        .output()
        .expect("run cargo");
    assert!(built.status.success(), "{built:?}");
    let lines = String::from_utf8(built.stdout).expect("what cargo says");
    lines
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find_map(|line| line["executable"].as_str().map(PathBuf::from))
        .expect("a program")
}

fn run(program: &Path, tree: &Path, arguments: &[&str]) {
    let status = Command::new(program)
        .arg("--root")
        .arg(tree)
        .args(arguments)
        .env("BITMAGNET_POSTGRES_DSN", database_url())
        .stdout(std::process::Stdio::null())
        .status()
        .expect("run the program");
    assert!(status.success(), "{arguments:?}");
}

/// Two followers and one deletion, which only one of them has read when `merge-base` prunes.
#[tokio::test]
#[ignore = "requires BITMAGNET_SEARCH_TEST_DATABASE_URL, a disposable migrated database"]
async fn merge_base_stops_only_a_follower_that_has_missed_a_deletion() {
    let program = program();
    for (margin, prunes) in [("86400", false), ("0", true)] {
        let pool = empty_database().await;
        let tree = tempfile::tempdir().expect("a directory for the tree");
        let begin = current_epoch() - 1000;
        for number in 1..=3 {
            put_torrent(&pool, number, &format!("old{number}"), begin).await;
            set_content_type(&pool, number, None, begin).await;
        }
        run(&program, tree.path(), &["compact"]);

        let mut near = Lane::<SearchServer>::new(&pool, begin - 1, small_pages());
        let mut late = Lane::<SearchServer>::new(&pool, begin - 1, small_pages());
        near.tick(begin + LAG, Trouble::None).await;
        late.tick(begin + LAG, Trouble::None).await;

        // After the cut of the base, so it goes into a segment.
        let deleted_at = current_epoch() - PARQUET_LAG + 1;
        delete(&pool, &[1], deleted_at).await;
        near.tick(deleted_at + LAG, Trouble::None).await;
        assert_eq!(near.watermark(), deleted_at);
        while current_epoch() - PARQUET_LAG < deleted_at {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let until = deleted_at.to_string();
        let seal = ["seal", "--deleted-source", "audit", "--min-torrents", "0"];
        run(
            &program,
            tree.path(),
            &[&seal[..], &["--window-end", &until]].concat(),
        );
        let url = database_url();
        run(
            &program,
            tree.path(),
            &["merge-base", "--dsn", &url, "--prune-margin-secs", margin],
        );

        let now = deleted_at + 10;
        near.tick(now, Trouble::None).await;
        assert_eq!(near.deletions(), Some(&DeletionsAfter::AllThere));
        assert_eq!(near.watermark(), now - LAG);
        assert!(is_equal(&near, &pool).await);

        late.tick(now, Trouble::None).await;
        if prunes {
            let said = late.deletions();
            assert!(
                matches!(said, Some(DeletionsAfter::Pruned { .. })),
                "{said:?}"
            );
            assert_eq!(late.watermark(), begin);
        } else {
            assert_eq!(late.watermark(), now - LAG, "a day is kept");
            assert!(is_equal(&late, &pool).await);
        }
    }
}

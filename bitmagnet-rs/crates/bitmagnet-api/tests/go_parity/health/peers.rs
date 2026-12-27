//! Ask a real API next to Go, then another API with JSON peers or both kinds of peer.

use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{ensure, Context as _, Result};
use axum::response::{IntoResponse as _, Redirect};
use axum::{routing::get, Json, Router};
use reqwest::Client;
use serde_json::{json, Value};
use tokio::sync::{watch, Barrier};

use crate::servers::Server;
use crate::Sides;

const LOCAL: &str = "/api/health/local";

#[derive(Clone, Copy)]
enum Reply {
    Healthy,
    Empty,
    Large,
    Redirect,
    NoTime,
    Nested,
    Duplicate,
    Late,
    Down,
    Together,
}

/// Neither of the last pair can answer until both have a request.
fn fixture(state: watch::Receiver<Reply>, count: Arc<AtomicUsize>) -> Router {
    let both = Arc::new(Barrier::new(2));
    Router::new().route(LOCAL, get(move || {
        count.fetch_add(1, Ordering::SeqCst);
        let mut state = state.clone();
        let reply = *state.borrow_and_update();
        let both = both.clone();
        async move {
            let check = match reply {
                Reply::Empty => return Json(json!({"checks":[], "workers":[]})).into_response(),
                Reply::Large => return "x".repeat(65537).into_response(),
                Reply::Redirect => return Redirect::temporary(LOCAL).into_response(),
                Reply::NoTime => json!({"key":"postgres", "status":"up", "checkedAt":null}),
                Reply::Nested => json!({"key":"status_peer", "status":"down", "checkedAt":null}),
                Reply::Duplicate => json!({"key":"postgres", "status":"unknown", "checkedAt":null}),
                Reply::Late | Reply::Down => {
                    if matches!(reply, Reply::Late) {
                        let _ = state.changed().await;
                    }
                    json!({"key":"postgres", "status":"down", "checkedAt":"2026-01-02T03:04:05Z"})
                }
                Reply::Healthy | Reply::Together => {
                    if matches!(reply, Reply::Together) {
                        both.wait().await;
                    }
                    json!({"key":"worker_store","status":"inactive","checkedAt":null})
                }
            };
            let checks = if matches!(reply,Reply::Duplicate){vec![check.clone(),check]}else{vec![check]};
            Json(json!({
                "checks":checks,
                "workers":[{"key":"http_server","started":false},{"key":"peer_worker","started":true}]
            })).into_response()
        }
    }))
}

pub(super) async fn compare(sides: &Sides, go: &Value) -> Result<()> {
    let (go_server, rust) = sides.servers().addresses();
    let local = sides.servers().get(LOCAL).await?;
    let time = &local["checks"][0]["checkedAt"];
    ensure!(time.is_string());
    assert_eq!(
        local,
        json!({
            "checks":[{"key":"postgres","status":"up","checkedAt":time}],
            "workers":[{"key":"http_server","started":true}]
        }),
        "the local answer includes another peer"
    );

    let calls = Arc::new(AtomicUsize::new(0));
    let (set, reply) = watch::channel(Reply::Healthy);
    let app = fixture(reply, calls.clone());
    let mut peers = vec![format!("http://{rust}{LOCAL}")];
    let mut tasks = Vec::new();
    for _ in 0..2 {
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        peers.push(format!("http://{}{LOCAL}", socket.local_addr()?));
        let app = app.clone();
        tasks.push(tokio::spawn(async move { axum::serve(socket, app).await }));
    }
    let client = Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(8))
        .build()?;
    for mixed in [false, true] {
        let mut command = Command::new(env!("CARGO_BIN_EXE_bitmagnet-api"));
        command
            .env_clear()
            .env("BITMAGNET_POSTGRES_DSN", &sides.for_rust)
            .env(
                "BITMAGNET_API_EXPECTED_GOOSE_VERSION",
                bitmagnet_db::NEWEST_MIGRATION.to_string(),
            )
            .env(
                "HEALTH_PEER_JSON_URLS",
                peers[..if mixed { 3 } else { 2 }].join(","),
            );
        if mixed {
            command.env(
                "HEALTH_PEER_GRAPHQL_URLS",
                format!("http://{go_server}/graphql"),
            );
        }
        let other = Server::start(&mut command, "LISTEN_ADDR")?;
        let root = format!("http://{}", other.address());
        let before = calls.load(Ordering::SeqCst);
        let mut ready = false;
        for _ in 0..300 {
            if let Ok(reply) = client.get(format!("{root}{LOCAL}")).send().await {
                let body: Value = reply.error_for_status()?.json().await?;
                if body["checks"][0]["status"] == "up" {
                    ready = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        ensure!(ready, "no local check succeeded");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            before,
            "the local answer asked another peer"
        );
        let read = async |reply| {
            set.send_replace(reply);
            client
                .get(format!("{root}/api/health"))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await
        };
        let report = read(if mixed {
            Reply::Together
        } else {
            Reply::Healthy
        })
        .await?;
        assert_eq!(report["status"], "up", "peers did not answer together");
        assert_eq!(report["readOnly"], true);
        let mut workers = if mixed {
            go["workers"].as_array().context("Go workers")?.clone()
        } else {
            vec![json!({"key":"http_server","started":true})]
        };
        workers.push(json!({"key":"peer_worker","started":true}));
        workers.sort_by_key(|item| item["key"].as_str().unwrap().to_owned());
        assert_eq!(
            report["workers"],
            json!(workers),
            "workers from the selected peers"
        );
        let mut expected = if mixed { other_checks(go)? } else { Vec::new() };
        expected.push(("worker_store", "inactive"));
        expected.sort_unstable();
        assert_eq!(
            other_checks(&report)?,
            expected,
            "checks from the selected peers"
        );
        let failures = [
            (Reply::Empty, "empty local snapshot"),
            (Reply::Large, "answer too large"),
            (Reply::Redirect, "unexpected status"),
            (Reply::NoTime, "invalid local check"),
            (Reply::Nested, "invalid local check"),
            (Reply::Duplicate, "invalid snapshot keys"),
            (Reply::Late, "no answer in"),
        ];
        if !mixed {
            for (reply, why) in failures {
                let failed = read(reply).await?;
                assert_eq!(
                    failed["status"], "down",
                    "a missing snapshot must count as down"
                );
                let checks = failed["checks"].as_array().context("checks")?;
                let failure = checks
                    .iter()
                    .find(|c| c["key"] == "status_peer")
                    .context("peer refusal")?;
                assert_eq!(failure["status"], "down");
                let reason = failure["error"].as_str().context("reason")?;
                assert!(
                    reason.starts_with(&format!("JSON peer 2: {why}"))
                        && !reason.contains("127.0.0.1"),
                    "wrong JSON peer refusal"
                );
                assert_eq!(failed["workers"], local["workers"]);
            }
            let restored = read(Reply::Healthy).await?;
            assert_eq!(restored["workers"], report["workers"]);
            assert_eq!(restored["status"], "up");
            assert_eq!(other_checks(&restored)?, expected);
            let down = read(Reply::Down).await?;
            assert_eq!(down["status"], "down");
            assert_eq!(
                down["checks"],
                json!([{"key":"postgres","status":"down","checkedAt":"2026-01-02T03:04:05Z","error":null}])
            );
        }
        assert_eq!(
            calls.load(Ordering::SeqCst) - before,
            if mixed { 2 } else { failures.len() + 3 }
        );
    }
    for task in tasks {
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
    }
    Ok(())
}

fn other_checks(report: &Value) -> Result<Vec<(&str, &str)>> {
    report["checks"]
        .as_array()
        .context("checks")?
        .iter()
        .filter(|item| item["key"] != "postgres")
        .map(|item| {
            Ok((
                item["key"].as_str().context("key")?,
                item["status"].as_str().context("status")?,
            ))
        })
        .collect()
}

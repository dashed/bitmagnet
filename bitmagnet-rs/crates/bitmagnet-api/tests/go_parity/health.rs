//! The JSON API asks the real Go server how it is, and has to pass on what Go says.

use std::time::Duration;

use anyhow::{bail, ensure, Context as _, Result};
use bitmagnet_service::present::rfc3339;
use serde_json::{json, Value};

use crate::Sides;

mod peers;

const HEALTH: &str = "{
  health { status checks { key status timestamp error } }
  workers { listAll { workers { key started } } }
}";

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn it_passes_on_what_go_says() {
    let sides = Sides::start("health").expect("start both servers");
    sides
        .runtime
        .block_on(liveness(&sides))
        .expect("both answer GET /livez");
    let (go, rust) = sides
        .runtime
        .block_on(both(&sides))
        .expect("both servers answer");
    println!("Go:   {go}\nRust: {rust}");

    // Both have asked PostgreSQL, and the later answer counts.
    assert_eq!(rust["status"], "up");
    let checks = rust["checks"].as_array().expect("checks");
    let postgresql = checks.iter().find(|check| check["key"] == "postgres");
    let postgresql = postgresql.expect("a check of PostgreSQL");
    assert_eq!(postgresql["status"], "up");
    assert!(postgresql["checkedAt"].is_string(), "{postgresql}");

    let others = |checks: &Value| -> Vec<Value> {
        let checks = checks.as_array().expect("checks").iter();
        let others = checks.filter(|check| check["key"] != "postgres");
        others.cloned().collect()
    };
    let expected = others(&go["checks"]);
    assert_eq!(others(&rust["checks"]), expected);
    let is_off = |check: &Value| check["status"] == "inactive";
    assert!(expected.iter().any(is_off), "nothing is switched off");

    assert_eq!(rust["workers"], go["workers"]);
    let started = |started: bool| {
        let workers = go["workers"].as_array().expect("workers").iter();
        workers.filter(move |worker| worker["started"] == started)
    };
    assert!(started(true).count() > 0 && started(false).count() > 0);
    sides
        .runtime
        .block_on(peers::compare(&sides, &go))
        .expect("health peers");
}

/// Ask both listeners directly, without following a redirect or using a proxy.
async fn liveness(sides: &Sides) -> Result<()> {
    use reqwest::header;

    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()?;
    let (go, rust) = sides.servers().addresses();
    for (address, content, cache) in [
        (go, "application/json; charset=utf-8", "no-cache"),
        (rust, "application/json", "no-store"),
    ] {
        let answer = http.get(format!("http://{address}/livez")).send().await?;
        assert_eq!(answer.status(), reqwest::StatusCode::OK);
        let headers = answer.headers();
        assert_eq!(headers[header::CONTENT_TYPE], content);
        assert_eq!(headers[header::CACHE_CONTROL], cache);
        if address == go {
            assert_eq!(headers[header::PRAGMA], "no-cache");
            assert_eq!(headers[header::EXPIRES], "Thu, 01 Jan 1970 00:00:00 GMT");
        }
        assert_eq!(answer.json::<Value>().await?, json!({ "status": "up" }));
    }
    Ok(())
}

/// What both say while Go says the same before and after, once Go has asked PostgreSQL.
pub(crate) async fn both(sides: &Sides) -> Result<(Value, Value)> {
    for _ in 0..300 {
        let before = go(sides).await?;
        let rust = sides.servers().get("/api/health").await?;
        let after = go(sides).await?;
        if before == after && before["status"] == "up" && rust["status"] == "up" {
            return Ok((before, rust));
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let rust = sides.servers().get("/api/health").await?;
    bail!("Go: {}\nRust: {rust}", go(sides).await?)
}

/// What Go says, in the form of the JSON API's answer.
async fn go(sides: &Sides) -> Result<Value> {
    let answer = sides.servers().ask_go(HEALTH, json!({})).await?;
    let answer = answer.map_err(|errors| anyhow::anyhow!("Go: {errors}"))?;
    let mut checks = Vec::new();
    for check in answer["health"]["checks"].as_array().context("checks")? {
        let moment = check["timestamp"].as_str().context("a time")?;
        let checked_at = if moment.starts_with("0001-01-01") {
            Value::Null
        } else {
            json!(rfc3339(moment.parse()?))
        };
        checks.push(json!({
            "key": check["key"],
            "status": check["status"],
            "checkedAt": checked_at,
            "error": check["error"],
        }));
    }
    ensure!(!checks.is_empty(), "Go has no checks: {answer}");
    Ok(json!({
        "status": answer["health"]["status"],
        "checks": checks,
        "workers": answer["workers"]["listAll"]["workers"],
    }))
}

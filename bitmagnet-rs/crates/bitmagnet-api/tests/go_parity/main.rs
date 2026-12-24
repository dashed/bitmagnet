//! The JSON API finds what Go's GraphQL server finds.
//!
//! Ephyra generates small databases and searches. Both real servers work on the same database, and
//! what the web app shows has to be equal: the number of torrents, the torrents, the facets and
//! whether there is another page. The path index is not set up in either.
//!
//! Neither promises an order for torrents that are level, for example two with the same name. So
//! only what decides the order has to be equal on a page. But the pages of the JSON API together
//! have to have each torrent once, which Go does not promise either.
//!
//! Needs Go's server and a migrated database, which is only copied:
//!
//! ```sh
//! go build -o /tmp/bitmagnet .
//! BITMAGNET_GO_SERVER=/tmp/bitmagnet BITMAGNET_SEARCH_TEST_DATABASE_URL=postgres://... \
//!   cargo test -p bitmagnet-api --test go_parity -- --ignored
//! ```

mod database;
mod request;
mod servers;

use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context as _, Result};
use ephyra::prelude::*;
use ephyra::TestResult;
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool, Row as _};
use tokio::runtime::Runtime;

use database::Database;
use request::{Search, FACETS};
use servers::Servers;

const TEMPLATE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";
/// More than any generated database has.
const ALL: u32 = 100;

struct Sides {
    runtime: Runtime,
    pool: PgPool,
    servers: Option<Servers>,
    /// To drop the copy.
    template: PgConnectOptions,
    /// How many searches both have answered, with every part of the answers looked at.
    compared: AtomicU64,
    copy: String,
}

impl Sides {
    fn start() -> Result<Self> {
        let runtime = Runtime::new()?;
        let url = std::env::var(TEMPLATE_URL).with_context(|| format!("{TEMPLATE_URL} not set"))?;
        let template: PgConnectOptions = url.parse()?;
        let from = template.get_database().context("no database is named")?;
        let copy = format!("bitmagnet_go_parity_{}", std::process::id());
        let create = format!(r#"CREATE DATABASE "{copy}" TEMPLATE "{from}""#);
        runtime.block_on(run_on_server(&template, &create))?;
        let mut sides = Self {
            pool: runtime
                .block_on(PgPoolOptions::new().connect_with(template.clone().database(&copy)))?,
            runtime,
            servers: None,
            copy,
            template,
            compared: AtomicU64::new(0),
        };
        // The address as it was given. sqlx would add settings of its own, which Go doesn't know.
        let mut address = reqwest::Url::parse(&url)?;
        address.set_path(&format!("/{}", sides.copy));
        let servers = sides.runtime.block_on(Servers::start(address.as_str()))?;
        sides.servers = Some(servers);
        Ok(sides)
    }

    fn servers(&self) -> &Servers {
        self.servers.as_ref().expect("the servers run")
    }
}

impl Drop for Sides {
    fn drop(&mut self) {
        self.servers = None;
        let drop = format!(r#"DROP DATABASE IF EXISTS "{}" WITH (FORCE)"#, self.copy);
        if let Err(error) = self.runtime.block_on(run_on_server(&self.template, &drop)) {
            eprintln!("{} is still there: {error}", self.copy);
        }
    }
}

async fn run_on_server(template: &PgConnectOptions, statement: &str) -> Result<()> {
    let mut server = template.clone().database("postgres").connect().await?;
    sqlx::raw_sql(sqlx::AssertSqlSafe(statement.to_owned()))
        .execute(&mut server)
        .await
        .with_context(|| statement.to_owned())?;
    Ok(())
}

/// Go's answer in the form of the JSON API's, but for who gave it.
fn as_json(answer: &Value) -> Value {
    let facets = FACETS.iter().filter_map(|facet| {
        let values = answer["aggregations"][facet].as_array()?;
        Some(((*facet).to_owned(), Value::Array(values.clone())))
    });
    json!({
        "items": answer["items"],
        "total": {
            "count": answer["totalCount"],
            "isEstimate": answer["totalCountIsEstimate"],
        },
        "hasNextPage": answer["hasNextPage"],
        "facets": Value::Object(facets.collect()),
    })
}

/// Puts the values that have the same label into a fixed order, since neither side promises one.
fn settle_facets(answer: &mut Value) {
    for values in answer["facets"]
        .as_object_mut()
        .expect("facets")
        .values_mut()
    {
        let values = values.as_array_mut().expect("the values of a facet");
        for level in values.chunk_by_mut(|one, other| one["label"] == other["label"]) {
            level.sort_by_key(|value| value["value"].to_string());
        }
    }
}

fn items(answer: &Value) -> &[Value] {
    answer["items"].as_array().expect("items")
}

fn id(item: &Value) -> &str {
    item["id"].as_str().expect("an id")
}

/// Looks for differences between the two. An empty text is good.
async fn compare(sides: &Sides, search: &Search) -> Result<String> {
    let servers = sides.servers();
    let input = search.graphql(search.page, search.limit);
    let (status, mut rust) = servers
        .rust(&search.json(search.page, search.limit))
        .await?;
    let mut go = match servers.go(&input).await? {
        Ok(go) => as_json(&go),
        Err(errors) => {
            return Ok(format!(
                "only Go refuses it: {errors}\n  rust: {status} {rust}"
            ));
        }
    };
    if !status.is_success() {
        return Ok(format!("only Rust refuses it: {rust}\n  go: {go}"));
    }
    settle_facets(&mut go);
    settle_facets(&mut rust);
    let mut wrong = String::new();
    for part in ["total", "hasNextPage", "facets"] {
        if go[part] != rust[part] {
            let (go, rust) = (&go[part], &rust[part]);
            wrong.push_str(&format!("{part}\n  go:   {go}\n  rust: {rust}\n"));
        }
    }
    if rust["backend"] != "postgresql" || rust.get("fallback").is_some() {
        wrong.push_str(&format!("who answered: {rust}\n"));
    }

    // What is level is the same for the same key.
    let (level, words) = search.level();
    let sql = format!(
        "SELECT c.id, ({level})::text FROM torrent_contents c JOIN torrents t USING (info_hash)"
    );
    let keys = sqlx::query(sqlx::AssertSqlSafe(sql));
    let keys = if level.contains("$1") {
        keys.bind(words)
    } else {
        keys
    };
    let keys: BTreeMap<String, String> = keys
        .fetch_all(&sides.pool)
        .await?
        .iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let order = |answer: &Value| -> Vec<String> {
        items(answer)
            .iter()
            .map(|item| keys[id(item)].clone())
            .collect()
    };
    if order(&go) != order(&rust) {
        let ids = |answer: &Value| -> Vec<String> {
            items(answer)
                .iter()
                .map(|item| id(item).to_owned())
                .collect()
        };
        let (go, rust) = (ids(&go), ids(&rust));
        wrong.push_str(&format!("the order\n  go:   {go:?}\n  rust: {rust:?}\n"));
    }

    // Each torrent is there once, whatever the size of the pages.
    let all = match servers.go(&search.graphql(1, ALL)).await? {
        Ok(all) => as_json(&all),
        Err(errors) => return Ok(format!("Go refuses the first page: {errors}")),
    };
    let expected: BTreeMap<_, _> = items(&all).iter().map(|item| (id(item), item)).collect();
    let mut seen = Vec::new();
    for page in 1.. {
        let (_, answer) = servers.rust(&search.json(page, search.limit)).await?;
        for item in items(&answer) {
            let go = expected.get(id(item));
            if go != Some(&item) {
                wrong.push_str(&format!("an item\n  go:   {go:?}\n  rust: {item}\n"));
            }
            seen.push(id(item).to_owned());
        }
        if answer["hasNextPage"] != true {
            break;
        }
    }
    let mut once = seen.clone();
    once.sort();
    if !once.iter().eq(expected.keys()) {
        let expected = expected.keys();
        wrong.push_str(&format!(
            "the pages\n  go:   {expected:?}\n  rust: {seen:?}\n"
        ));
    }

    describe(search, &rust, &keys);
    sides.compared.fetch_add(1, Ordering::Relaxed);
    Ok(wrong)
}

/// Notes what the answers reach.
fn describe(search: &Search, answer: &Value, keys: &BTreeMap<String, String>) {
    let found = answer["total"]["count"].as_u64().expect("a number") as usize;
    classify(found == 0, "nothing");
    classify(
        found > 0 && items(answer).is_empty(),
        "a page after the end",
    );
    classify(answer["hasNextPage"] == true, "another page");
    classify(true, format!("by {}", search.order_name()));
    classify(
        search.query.is_some() && found > 0,
        "a query that finds something",
    );
    let filtered = found > 0 && found < keys.len();
    for facet in FACETS {
        classify(
            filtered && search.has_filter(facet),
            format!("{facet} filters"),
        );
        let counted = answer["facets"][facet].as_array();
        let counted = counted.is_some_and(|values| !values.is_empty());
        classify(counted, format!("{facet} counts"));
    }
    classify(filtered && search.has_size(), "size filters");
    classify(filtered && search.has_time(), "publishedAt filters");
    let mut levels: Vec<_> = items(answer).iter().map(|item| &keys[id(item)]).collect();
    levels.dedup();
    classify(
        levels.len() < items(answer).len(),
        "torrents that are level",
    );
}

#[derive(Debug, Clone, PartialEq)]
struct Scenario {
    database: Database,
    searches: Vec<Search>,
}

/// How many databases there are, and how many searches in each.
const DATABASES: u64 = 400;
const SEARCHES: u64 = 4;

fn scenario(g: &mut Source) -> Scenario {
    Scenario {
        database: database::database(g),
        searches: (0..SEARCHES).map(|_| request::search(g)).collect(),
    }
}

fn shrink(it: &Scenario, visit: &mut dyn FnMut(Scenario) -> ControlFlow<()>) -> ControlFlow<()> {
    if it.searches.len() > 1 {
        for search in &it.searches {
            visit(Scenario {
                searches: vec![search.clone()],
                ..it.clone()
            })?;
        }
        return ControlFlow::Continue(());
    }
    for database in it.database.smaller() {
        visit(Scenario {
            database,
            ..it.clone()
        })?;
    }
    for search in it.searches.iter().flat_map(Search::smaller) {
        visit(Scenario {
            searches: vec![search],
            ..it.clone()
        })?;
    }
    ControlFlow::Continue(())
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_find_the_same_torrents() {
    let sides = Sides::start().expect("start both servers");
    let config = Config::default()
        .name("search_parity")
        .seed(20_261_224)
        .tests(DATABASES)
        .no_regressions();
    let report = check(&config, scenario.with_shrink(shrink), |it: Scenario| {
        let wrong = sides.runtime.block_on(async {
            it.database.write(&sides.pool).await?;
            let mut wrong = String::new();
            for search in &it.searches {
                let different = compare(&sides, search).await?;
                if !different.is_empty() {
                    let body = search.json(search.page, search.limit);
                    wrong.push_str(&format!("{body}\n{different}"));
                }
            }
            anyhow::Ok(wrong)
        });
        let wrong = wrong.expect("both servers answer");
        TestResult::check(wrong.is_empty(), wrong)
    });
    println!("{report}");
    report.assert_passed();
    let compared = sides.compared.load(Ordering::Relaxed);
    println!("{compared} searches compared");
    assert_eq!(compared, DATABASES * SEARCHES, "not all were compared");
    let filters = FACETS.iter().map(|facet| format!("{facet} filters"));
    let counts = FACETS.iter().map(|facet| format!("{facet} counts"));
    let others = [
        "nothing",
        "a page after the end",
        "another page",
        "a query that finds something",
        "size filters",
        "publishedAt filters",
        "torrents that are level",
    ];
    let labels = others.into_iter().map(str::to_owned);
    for label in labels.chain(filters).chain(counts) {
        let seen = report.labels.get(&*label).copied().unwrap_or_default();
        println!("{seen:5} {label}");
        assert!(seen * 100 >= report.tests, "{label}: {seen} tests");
    }
}

//! The JSON API finds what Go's GraphQL server finds.
//!
//! Ephyra generates small databases and searches. Both real servers work on the same database, and
//! what the web app shows has to be equal: the number of torrents, the torrents, the facets and
//! whether there is another page. The path index is not set up in either.
//!
//! Torrents that are level, for example two with the same name, are in the order of their `id` in
//! both. So a page has to have the same torrents in the same order, and all pages of the JSON API
//! together have to be what Go has on one large page.
//!
//! A difference doesn't end the test. It goes on with the other parts of the answers, and gives for
//! each part that differs the shortest search that shows it.
//!
//! `reads` does the same for what is known about one torrent, its files and the tags, `jobs` for the
//! jobs of the queues, `metrics` for how many jobs and torrents there were, and `files` for the
//! searches that ask the index of paths and that of files.
//!
//! The web app's tests get their answers from here as well, see [`recorded`].
//!
//! Needs Go's server and a migrated database, which is only copied:
//!
//! ```sh
//! go build -o /tmp/bitmagnet .
//! BITMAGNET_GO_SERVER=/tmp/bitmagnet BITMAGNET_SEARCH_TEST_DATABASE_URL=postgres://... \
//!   cargo test -p bitmagnet-api --test go_parity -- --ignored
//! ```

#[path = "../../../bitmagnet-common/tests/support/address.rs"]
mod address;
mod database;
mod files;
mod health;
mod indexes;
mod jobs;
mod library;
mod lists;
mod metrics;
mod reads;
mod recorded;
mod request;
mod servers;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use anyhow::{ensure, Context as _, Result};
use ephyra::prelude::*;
use ephyra::{Report, TestResult};
use serde_json::{json, Value};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{ConnectOptions as _, PgPool, Row as _};
use tokio::runtime::Runtime;

use database::{Database, Files, Torrent, ONE_OF_TWO};
use request::{Search, FACETS};
use servers::Servers;

const TEMPLATE_URL: &str = "BITMAGNET_SEARCH_TEST_DATABASE_URL";
/// What the role of the JSON API may do. It gets nothing else here either.
const RIGHTS: &str = include_str!("../../rights.sql");
/// More than any generated database has.
const ALL: u32 = 100;

struct Sides {
    runtime: Runtime,
    pool: PgPool,
    servers: Option<Servers>,
    /// The database for the JSON API, with the rights that it has.
    for_rust: String,
    /// To drop the copy, and the role that has its name.
    template: PgConnectOptions,
    /// How many searches both have answered, with every part of the answers looked at.
    compared: AtomicU64,
    copy: String,
    /// The start of this run, in SQL. "3 days ago" counts from it in every database.
    now: String,
}

impl Sides {
    fn start(test: &str) -> Result<Self> {
        Self::start_with(test, |_| Ok(Vec::new()))
    }

    /// Gives both servers these settings.
    fn start_with(
        test: &str,
        settings: impl FnOnce(&Runtime) -> Result<Vec<(&'static str, String)>>,
    ) -> Result<Self> {
        let runtime = Runtime::new()?;
        let settings = settings(&runtime)?;
        let url = std::env::var(TEMPLATE_URL).with_context(|| format!("{TEMPLATE_URL} not set"))?;
        let template: PgConnectOptions = url.parse()?;
        let from = template.get_database().context("no database is named")?;
        let copy = format!("bitmagnet_go_parity_{test}_{}", std::process::id());
        let create = format!(r#"CREATE DATABASE "{copy}" TEMPLATE "{from}""#);
        runtime.block_on(run_on_server(&template, &create))?;
        let pool = runtime
            .block_on(PgPoolOptions::new().connect_with(template.clone().database(&copy)))?;
        let now = sqlx::query_scalar("SELECT format('%L::timestamptz', now())");
        let now: String = runtime.block_on(now.fetch_one(&pool))?;
        // "Last month" depends on the day, and both servers read the computer's clock. So a failure
        // of such a search comes back only on a computer with this date.
        println!("{test} runs at {now}");
        let mut sides = Self {
            pool,
            now,
            runtime,
            servers: None,
            for_rust: String::new(),
            copy,
            template,
            compared: AtomicU64::new(0),
        };
        // The address as it was given. sqlx would add settings of its own, which Go doesn't know.
        let mut address = reqwest::Url::parse(&url)?;
        address.set_path(&format!("/{}", sides.copy));
        let for_go = address.to_string();
        let role = &sides.copy;
        let rights = RIGHTS.replace("bitmagnet_api;", &format!("{role};"));
        let rights = format!("CREATE ROLE {role}; {rights}");
        let rights = sqlx::raw_sql(sqlx::AssertSqlSafe(rights));
        sides.runtime.block_on(rights.execute(&sides.pool))?;
        // As who connects, but with the rights of the role.
        address.query_pairs_mut().append_pair("options[role]", role);
        let as_role: PgConnectOptions = address.as_str().parse()?;
        let who = sides.runtime.block_on(who_is(&as_role))?;
        ensure!(who == *role, "the JSON API would run as {who}");

        sides.for_rust = address.to_string();
        let servers = Servers::start(&for_go, &sides.for_rust, &settings);
        let servers = sides.runtime.block_on(servers)?;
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
        let role = format!("DROP ROLE IF EXISTS {}", self.copy);
        for drop in [drop, role] {
            if let Err(error) = self.runtime.block_on(run_on_server(&self.template, &drop)) {
                eprintln!("{} is still there: {error}", self.copy);
            }
        }
    }
}

async fn who_is(options: &PgConnectOptions) -> Result<String> {
    let mut connection = options.connect().await?;
    let who = sqlx::query_scalar("SELECT current_user::text");
    Ok(who.fetch_one(&mut connection).await?)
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

/// What isn't equal: the name of each part of the answer, and what Go and Rust say there.
type Differences = BTreeMap<String, String>;

/// Compares objects field by field, so that each difference has the name of its field.
fn differences(part: &str, go: &Value, rust: &Value, found: &mut Differences) {
    if let (Value::Object(go), Value::Object(rust)) = (go, rust) {
        let fields: BTreeSet<_> = go.keys().chain(rust.keys()).collect();
        for field in fields {
            let value = |of: &serde_json::Map<String, Value>| of.get(field).cloned();
            let missing = || json!("(no such field)");
            let (go, rust) = (value(go), value(rust));
            let (go, rust) = (go.unwrap_or_else(missing), rust.unwrap_or_else(missing));
            differences(&format!("{part}.{field}"), &go, &rust, found);
        }
    } else if go != rust {
        found
            .entry(part.to_owned())
            .or_insert_with(|| format!("  go:   {go}\n  rust: {rust}\n"));
    }
}

/// Prints how many of the cases were of each kind, and fails if there were too few of one.
fn reached(report: &Report, at_least: &[(&str, u64)]) {
    let mut too_few = Vec::new();
    for (label, minimum) in at_least {
        let seen = report.labels.get(*label).copied().unwrap_or_default();
        println!("{seen:5} {label}, of at least {minimum}");
        if seen < *minimum {
            too_few.push(label);
        }
    }
    assert!(too_few.is_empty(), "too few with {too_few:?}");
}

async fn compare(sides: &Sides, search: &Search) -> Result<Differences> {
    let servers = sides.servers();
    let input = search.graphql(search.page, search.limit);
    let (status, mut rust) = servers
        .rust(&search.json(search.page, search.limit))
        .await?;
    let mut go = match servers.go(&input).await? {
        Ok(go) => as_json(&go),
        Err(errors) => {
            let both = format!("  go:   {errors}\n  rust: {status} {rust}\n");
            return Ok([("refused by Go".to_owned(), both)].into());
        }
    };
    if !status.is_success() {
        let both = format!("  go:   {go}\n  rust: {rust}\n");
        return Ok([("refused by Rust".to_owned(), both)].into());
    }
    settle_facets(&mut go);
    settle_facets(&mut rust);
    let mut found = Differences::new();
    for part in ["total", "hasNextPage", "facets"] {
        differences(part, &go[part], &rust[part], &mut found);
    }
    if rust["backend"] != "postgresql" || rust.get("fallback").is_some() {
        found.insert("backend".to_owned(), format!("  rust: {rust}\n"));
    }

    let ids = |answer: &Value| -> Value {
        let items = items(answer).iter();
        items.map(|item| json!(id(item))).collect()
    };
    differences("page", &ids(&go), &ids(&rust), &mut found);

    // The pages together have each torrent once, whatever their size.
    let all = match servers.go(&search.graphql(1, ALL)).await? {
        Ok(all) => as_json(&all),
        Err(errors) => {
            let both = format!("  go:   {errors}\n");
            return Ok([("first page refused by Go".to_owned(), both)].into());
        }
    };
    // Only GraphQL has pages of no torrents. They say how many there are, and whether there are any.
    let none = match servers.go(&search.graphql(1, 0)).await? {
        Ok(none) => as_json(&none),
        Err(errors) => json!({ "errors": errors }),
    };
    let expected = json!({ "items": [], "hasNextPage": !items(&all).is_empty() });
    for part in ["items", "hasNextPage"] {
        let name = format!("no torrents, {part}");
        differences(&name, &none[part], &expected[part], &mut found);
    }
    differences(
        "no torrents, total",
        &none["total"],
        &rust["total"],
        &mut found,
    );

    let expected: BTreeMap<_, _> = items(&all).iter().map(|item| (id(item), item)).collect();
    let mut seen = Vec::new();
    for page in 1.. {
        let (_, answer) = servers.rust(&search.json(page, search.limit)).await?;
        for item in items(&answer) {
            // One that Go doesn't have shows in the list of all pages.
            if let Some(go) = expected.get(id(item)) {
                differences("item", go, item, &mut found);
            }
            seen.push(json!(id(item)));
        }
        if answer["hasNextPage"] != true {
            break;
        }
    }
    differences("all pages", &ids(&all), &Value::Array(seen), &mut found);

    // What decides the order before the `id` does.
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
    describe(search, &rust, &keys);
    sides.compared.fetch_add(1, Ordering::Relaxed);
    Ok(found)
}

/// Notes what the answers reach.
fn describe(search: &Search, answer: &Value, keys: &BTreeMap<String, String>) {
    let found = answer["total"]["count"].as_u64().expect("a number") as usize;
    classify(found == 0, "nothing");
    classify(!items(answer).is_empty(), ON_THE_PAGE);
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
        classify(
            filtered && search.has_only(facet),
            format!("{facet} filters alone"),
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
const DATABASES: u64 = 500;
const SEARCHES: u64 = 4;

const ON_THE_PAGE: &str = "torrents on the page";

/// How many of the searches have to reach what. Two servers that find nothing agree on little. So most
/// searches have to show torrents, and each filter has to leave some out, also where it is the only
/// one.
///
/// Behind each is the smallest number in 1,000 runs of a simulation of the generators, with other
/// seeds and on other days, as "last month" is not always the same.
#[rustfmt::skip]
const AT_LEAST: &[(&str, u64)] = &[
    (ON_THE_PAGE, 1000),                   // 1118
    ("size filters", 100),                 //  116
    ("publishedAt filters", 100),          //  115
    ("a query that finds something", 100), //  226
    ("torrents that are level", 50),       //   63
    ("another page", 50),                  //  267
    ("a page after the end", 50),          //  267
    ("nothing", 50),                       //  380
    ("contentType filters", 100),          //  125
    ("torrentSource filters", 100),        //  103
    ("torrentTag filters", 100),           //  103
    ("torrentFileType filters", 100),      //  154
    ("language filters", 100),             //   99
    ("genre filters", 100),                //  117
    ("videoResolution filters", 100),      //  133
    ("videoSource filters", 100),          //  132
    ("contentType filters alone", 40),     //   45
    ("torrentSource filters alone", 40),   //   49
    ("torrentTag filters alone", 40),      //   46
    ("torrentFileType filters alone", 40), //  108
    ("language filters alone", 40),        //   46
    ("genre filters alone", 40),           //   79
    ("videoResolution filters alone", 40), //   54
    ("videoSource filters alone", 40),     //   47
    ("contentType counts", 100),           //  783
    ("torrentSource counts", 100),         //  657
    ("torrentTag counts", 100),            //  656
    ("torrentFileType counts", 100),       //  593
    ("language counts", 100),              //  649
    ("genre counts", 100),                 //  475
    ("videoResolution counts", 100),       //  788
    ("videoSource counts", 100),           //  783
];

fn scenario(g: &mut Source) -> Scenario {
    let database = database::database(g);
    let searches = (0..SEARCHES).map(|_| request::search(g, &database));
    Scenario {
        searches: searches.collect(),
        database,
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

/// Where the two answers to the searches differ, but for the parts that are `known` to.
fn differ(sides: &Sides, it: &Scenario, known: &Differences) -> Result<Differences> {
    sides.runtime.block_on(async {
        it.database.write(&sides.pool, &sides.now).await?;
        let mut found = Differences::new();
        for search in &it.searches {
            let body = search.json(search.page, search.limit);
            for (part, both) in compare(sides, search).await? {
                if !known.contains_key(&part) {
                    found.insert(part, format!("{body}\n{both}"));
                }
            }
        }
        Ok(found)
    })
}

/// Looks for a difference in a part of the answers that is not `known` to differ.
fn search_for_differences(sides: &Sides, known: &Differences) -> (Report, Differences) {
    let config = Config::default()
        .name("search_parity")
        .seed(20_261_224)
        .tests(DATABASES)
        .no_regressions();
    sides.compared.store(0, Ordering::Relaxed);
    // Each smaller failure takes the place of the one before.
    let shortest = Mutex::new(Differences::new());
    let report = check(&config, scenario.with_shrink(shrink), |it: Scenario| {
        let found = differ(sides, &it, known).expect("both servers answer");
        if found.is_empty() {
            return TestResult::Pass;
        }
        let text = found.iter().map(|(part, both)| format!("{part}: {both}"));
        let text = text.collect::<String>();
        *shortest.lock().unwrap() = found;
        TestResult::fail(text)
    });
    (report, shortest.into_inner().unwrap())
}

/// What the generated searches have found, each as short as it can be.
fn found_before() -> Vec<(&'static str, Scenario)> {
    let filter = |facet: &str, values: &[&'static str]| {
        let mut search = Search::default();
        let at = FACETS.iter().position(|name| *name == facet);
        search.filters[at.expect(facet)] = values.iter().copied().map(Some).collect();
        search
    };
    // Go asks for each tag and each genre, and for one of the values of every other facet. The
    // facet shows the difference as well.
    let one_of_two = ONE_OF_TWO.iter().map(|(facet, values)| {
        let mut search = filter(facet, values);
        search.facets = vec![facet];
        let database = Database {
            films: vec![[0].into()],
            torrents: vec![Torrent::with_one_value_each()],
        };
        let searches = vec![filter(facet, &values[..1]), search];
        (*facet, Scenario { database, searches })
    });
    let films = || {
        let film = || Torrent::plain("a", Files::Unknown).with_type("movie");
        vec![film(), film()]
    };
    let without_a_word = |query: &str| Search {
        query: Some(query.to_owned()),
        limit: 1,
        facets: vec!["contentType"],
        ..Search::default()
    };
    [
        (
            "a content has its own seeders, not those of a source",
            vec![Torrent::plain("a", Files::Unknown).with_sources(&[1])],
            Search::default(),
        ),
        (
            "a torrent that is a file has the extension of its name",
            vec![Torrent::plain("a.epub", Files::Single)],
            Search::default(),
        ),
        (
            "one of the file types is enough",
            vec![Torrent::plain("a.mkv", Files::Single)],
            filter("torrentFileType", &["video", "subtitles"]),
        ),
        (
            "the file types that a filter leaves out are not counted",
            Vec::new(),
            Search {
                facets: vec!["torrentFileType"],
                ..filter("torrentFileType", &["audio", "document"])
            },
        ),
        ("a star is no word", films(), without_a_word("*")),
        ("a quote is no word", films(), without_a_word("\"")),
        (
            "a time frame can be longer than Go's durations",
            vec![Torrent::plain("a", Files::Unknown)],
            Search {
                published_at: Some("300y"),
                ..Search::default()
            },
        ),
        (
            "a source can be called null",
            vec![Torrent::plain("a", Files::Unknown).with_sources(&[2, 3])],
            Search {
                facets: vec!["torrentSource"],
                ..Search::default()
            },
        ),
    ]
    .into_iter()
    .map(|(name, torrents, search)| {
        let database = Database {
            films: Vec::new(),
            torrents,
        };
        let searches = vec![search];
        (name, Scenario { database, searches })
    })
    .chain(one_of_two)
    .collect()
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn what_was_found_before_is_equal() {
    let sides = Sides::start("named").expect("start both servers");
    let mut wrong = Vec::new();
    for (name, it) in found_before() {
        let found = differ(&sides, &it, &Differences::new()).expect("both servers answer");
        if !found.is_empty() {
            println!("{name}: {found:#?}");
            wrong.push(name);
        }
    }
    assert!(wrong.is_empty(), "Go and Rust differ: {wrong:?}");
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn the_web_app_has_recorded_answers_of_today() {
    let sides = Sides::start("recorded").expect("start both servers");
    let check = recorded::check(sides.servers(), &sides.pool);
    sides
        .runtime
        .block_on(check)
        .expect("both answer as recorded");
}

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_find_the_same_torrents() {
    let sides = Sides::start("generated").expect("start both servers");
    let mut known = Differences::new();
    let report = loop {
        let (report, found) = search_for_differences(&sides, &known);
        println!("{report}");
        if report.passed() || found.is_empty() {
            break report;
        }
        known.extend(found);
    };
    let parts: Vec<_> = known.keys().collect();
    assert!(known.is_empty(), "Go and Rust differ in {parts:?}");
    report.assert_passed();
    let compared = sides.compared.load(Ordering::Relaxed);
    println!("{compared} searches compared");
    assert_eq!(compared, DATABASES * SEARCHES, "not all were compared");
    let mut too_few = Vec::new();
    for (label, at_least) in AT_LEAST {
        let seen = report.labels.get(*label).copied().unwrap_or_default();
        println!("{seen:5} {label}, of at least {at_least}");
        if seen < *at_least {
            too_few.push(label);
        }
    }
    assert!(too_few.is_empty(), "too few searches with {too_few:?}");
}

//! The JSON API counts jobs and torrents as Go's GraphQL server does.
//!
//! What Go writes as a duration, such as `PT1M11.5S`, is a number of seconds in the JSON API.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_campaign::prelude::*;
// `Seen` is a torrent that a source has, here.
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen as Reached};
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use serde_json::{json, Map, Value};
use sqlx::PgPool;

use crate::jobs::{job, Job, AS_ALL_JOBS, QUEUES, STATUSES};
use crate::{differences, Differences, Sides};

const JOBS: &str = "query($input: QueueMetricsQueryInput!) {
  queue { metrics(input: $input) {
    buckets { queue status createdAtBucket ranAtBucket count latency }
  } }
}";

const TORRENTS: &str = "query($input: TorrentMetricsQueryInput!) {
  torrent {
    metrics(input: $input) { buckets { source updated bucket count } }
    listSources { sources { key name } }
  }
}";

/// Each source with its name. The order of the names is not that of the keys.
const SOURCES: &[(&str, &str)] = &[("dht", "Trackers"), ("a_b", ""), ("rarbg", "DHT é")];
/// Where buckets begin and end, and some that are exactly an hour, or a little more, apart. The first is
/// more than eight days before the others.
#[rustfmt::skip]
const MOMENTS: &[&str] = &[
    "2024-01-20T12:30:30Z",
    "2024-01-31T22:59:59.999999Z", "2024-01-31T23:00:00Z", "2024-01-31T23:59:00Z",
    "2024-01-31T23:59:59.999999Z", "2024-02-01T00:00:00Z", "2024-02-01T00:00:00.000001Z",
    "2024-02-01T00:59:59.123456Z", "2024-02-01T01:00:00Z", "2024-02-03T12:30:30.5Z",
];

/// One torrent as one source had it.
#[derive(Debug, Clone, PartialEq)]
struct Seen {
    source: &'static str,
    first: usize,
    last: usize,
}

/// A job, and when it was made, could run and ran, as places in `MOMENTS`.
#[derive(Debug, Clone, PartialEq)]
struct Timed {
    job: Job,
    created: usize,
    run_after: usize,
    ran: Option<usize>,
}

#[derive(Debug, Clone, PartialEq)]
struct Asked {
    bucket: &'static str,
    from: Option<usize>,
    until: Option<usize>,
    queues: BTreeSet<&'static str>,
    statuses: BTreeSet<&'static str>,
    sources: BTreeSet<&'static str>,
}

#[derive(Debug, Clone, PartialEq)]
struct Scenario {
    /// The last of the `MOMENTS` was yesterday. So there is a short time that has no end.
    recent: bool,
    jobs: Vec<Timed>,
    seen: Vec<Seen>,
    asked: Vec<Asked>,
}

fn scenario(g: &mut Source) -> Scenario {
    let mut jobs: Vec<Timed> = Vec::new();
    for _ in 0..*g.pick(&[0, 1, 4, 12]) {
        let timed = Timed {
            job: job(g),
            created: moment(g),
            run_after: moment(g),
            ran: g.bool_with(0.7).then(|| moment(g)),
        };
        if jobs.iter().all(|other| other.job.id != timed.job.id) {
            jobs.push(timed);
        }
    }
    let how_many = *g.pick(&[0, 1, 4, 12]);
    let seen = (0..how_many).map(|_| Seen {
        source: g.pick(SOURCES).0,
        first: moment(g),
        last: moment(g),
    });
    let seen = seen.collect();
    Scenario {
        recent: g.bool(),
        jobs,
        seen,
        asked: (0..4).map(|_| asked(g)).collect(),
    }
}

impl Scenario {
    /// All `MOMENTS`. If they are `recent`, they have moved by whole days.
    fn moments(&self) -> Vec<DateTime<Utc>> {
        let as_written = MOMENTS
            .iter()
            .map(|moment| moment.parse().expect("a moment"));
        let as_written: Vec<DateTime<Utc>> = as_written.collect();
        let days = (Utc::now() - as_written[MOMENTS.len() - 1]).num_days() - 1;
        let later = TimeDelta::days(if self.recent { days } else { 0 });
        as_written
            .into_iter()
            .map(|moment| moment + later)
            .collect()
    }
}

fn text(moment: DateTime<Utc>) -> String {
    moment.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

fn moment(g: &mut Source) -> usize {
    g.int(0..=MOMENTS.len() - 1)
}

fn asked(g: &mut Source) -> Asked {
    let (one, other) = (moment(g), moment(g));
    let mut some = |values: &[&'static str]| {
        let how_many = if g.bool_with(0.6) { 0 } else { 2 };
        (0..how_many).map(|_| *g.pick(values)).collect()
    };
    let (queues, statuses) = (some(QUEUES), some(STATUSES));
    let sources = some(&SOURCES.iter().map(|(key, _)| *key).collect::<Vec<_>>());
    Asked {
        bucket: g.pick(&["minute", "hour", "day"]),
        from: g.bool_with(0.8).then_some(one.min(other)),
        until: g.bool().then_some(one.max(other)),
        queues,
        statuses,
        sources,
    }
}

fn shrink(it: &Scenario, visit: &mut dyn FnMut(Scenario) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..it.jobs.len() {
        let mut smaller = it.clone();
        smaller.jobs.remove(at);
        visit(smaller)?;
    }
    for at in 0..it.seen.len() {
        let mut smaller = it.clone();
        smaller.seen.remove(at);
        visit(smaller)?;
    }
    for at in 0..it.asked.len() {
        let mut smaller = it.clone();
        smaller.asked.remove(at);
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

async fn write(it: &Scenario, moments: &[DateTime<Utc>], pool: &PgPool) -> Result<()> {
    let clean = "DELETE FROM queue_jobs; DELETE FROM torrents; DELETE FROM torrent_sources";
    sqlx::raw_sql(clean).execute(pool).await?;
    for timed in &it.jobs {
        timed.job.write(pool, AS_ALL_JOBS).await?;
        sqlx::query(
            "UPDATE queue_jobs SET created_at = $2::timestamptz, run_after = $3::timestamptz, \
             ran_at = $4::timestamptz WHERE id = $1",
        )
        .bind(&timed.job.id)
        .bind(text(moments[timed.created]))
        .bind(text(moments[timed.run_after]))
        .bind(timed.ran.map(|ran| text(moments[ran])))
        .execute(pool)
        .await?;
    }
    for (key, name) in SOURCES {
        sqlx::query("INSERT INTO torrent_sources VALUES ($1, $2, now(), now())")
            .bind(key)
            .bind(name)
            .execute(pool)
            .await?;
    }
    for (at, seen) in it.seen.iter().enumerate() {
        let info_hash = vec![u8::try_from(at)?; 20];
        sqlx::query(
            "INSERT INTO torrents (info_hash, name, size, private, created_at, updated_at, \
             files_status) VALUES ($1, 'a', 1, false, now(), now(), 'no_info')",
        )
        .bind(&info_hash)
        .execute(pool)
        .await?;
        sqlx::query(
            "INSERT INTO torrents_torrent_sources (source, info_hash, created_at, updated_at) \
             VALUES ($1, $2, $3::timestamptz, $4::timestamptz)",
        )
        .bind(seen.source)
        .bind(&info_hash)
        .bind(text(moments[seen.first]))
        .bind(text(moments[seen.last]))
        .execute(pool)
        .await?;
    }
    Ok(())
}

/// The two requests for the same thing. A filter without a value is left out.
fn both(
    asked: &Asked,
    moments: &[DateTime<Utc>],
    filters: &[(&str, &str, &BTreeSet<&str>)],
) -> (Value, Value) {
    let (mut go, mut rust) = (Map::new(), Map::new());
    go.insert("bucketDuration".to_owned(), json!(asked.bucket));
    rust.insert("bucket".to_owned(), json!(asked.bucket));
    for (for_go, for_rust, at) in [
        ("startTime", "from", asked.from),
        ("endTime", "until", asked.until),
    ] {
        if let Some(at) = at {
            go.insert(for_go.to_owned(), json!(text(moments[at])));
            rust.insert(for_rust.to_owned(), json!(text(moments[at])));
        }
    }
    for (for_go, for_rust, values) in filters {
        if !values.is_empty() {
            go.insert((*for_go).to_owned(), json!(values));
            rust.insert((*for_rust).to_owned(), json!(values));
        }
    }
    (json!({ "input": go }), rust.into())
}

async fn answers(
    sides: &Sides,
    query: &str,
    path: &str,
    (go, rust): (Value, Value),
) -> Result<(Value, Value)> {
    let answer = sides.servers().ask_go(query, go.clone()).await?;
    let answer = answer.map_err(|errors| anyhow::anyhow!("Go refused {go}: {errors}"))?;
    let (status, rust) = sides.servers().ask_rust(path, &rust).await?;
    ensure!(status.is_success(), "{go}: {status} {rust}");
    Ok((answer, rust))
}

/// The microseconds of a duration as Go writes it. A month has 730 hours there.
fn microseconds(duration: &str) -> Result<f64> {
    let wrong = || format!("{duration} is no duration");
    let (mut sum, mut digits, mut in_a_day) = (0.0, String::new(), false);
    for letter in duration.strip_prefix('P').with_context(wrong)?.chars() {
        let seconds = match (letter, in_a_day) {
            ('T', _) => {
                in_a_day = true;
                continue;
            }
            ('Y', _) => 365.0 * 86_400.0,
            ('M', false) => 730.0 * 3_600.0,
            ('W', _) => 7.0 * 86_400.0,
            ('D', _) => 86_400.0,
            ('H', _) => 3_600.0,
            ('M', true) => 60.0,
            ('S', _) => 1.0,
            _ => {
                digits.push(letter);
                continue;
            }
        };
        sum += digits.parse::<f64>().with_context(wrong)? * seconds;
        digits.clear();
    }
    ensure!(digits.is_empty(), wrong());
    Ok((sum * 1e6).round())
}

async fn compare_jobs(
    sides: &Sides,
    asked: &Asked,
    moments: &[DateTime<Utc>],
    found: &mut Differences,
    reached: &mut Reached,
) -> Result<()> {
    let filters = [
        ("queues", "queue", &asked.queues),
        ("statuses", "status", &asked.statuses),
    ];
    let requests = both(asked, moments, &filters);
    let (go, mut rust) = answers(sides, JOBS, "/api/queue/metrics", requests).await?;
    let go = go["queue"]["metrics"]["buckets"].as_array();
    let go = go.context("Go's buckets")?.iter().map(|bucket| {
        let waited = bucket["latency"].as_str().map(microseconds).transpose()?;
        Ok(json!({
            "queue": bucket["queue"],
            "status": bucket["status"],
            "createdAt": bucket["createdAtBucket"],
            "ranAt": bucket["ranAtBucket"],
            "count": bucket["count"],
            "waited": waited,
        }))
    });
    let go = go.collect::<Result<Value>>()?;
    let buckets = rust["buckets"].as_array_mut().context("buckets")?;
    for bucket in &mut *buckets {
        let bucket = bucket.as_object_mut().context("a bucket")?;
        let waited = bucket.remove("waitedSeconds").context("no waitedSeconds")?;
        let waited = waited.as_f64().map(|seconds| (seconds * 1e6).round());
        bucket.insert("waited".to_owned(), json!(waited));
    }
    reached.count(buckets.is_empty(), "no job");
    reached.count(buckets.len() > 3, "jobs in several buckets");
    let has = |name: &str, what: fn(&Value) -> bool| buckets.iter().any(|one| what(&one[name]));
    reached.count(has("waited", |it| !it.is_null()), "jobs that waited");
    reached.count(has("ranAt", Value::is_null), "jobs that have not run");
    reached.count(
        has("count", |it| it.as_u64() > Some(1)),
        "two jobs in a bucket",
    );
    reached.count(
        !buckets.is_empty() && asked.from.is_some() && !asked.queues.is_empty(),
        "jobs by time and queue",
    );
    differences("job buckets", &go, &rust["buckets"], found);
    Ok(())
}

/// Whether torrents can be counted for this time. Minute and hour buckets read each row and are
/// limited to eight days; day buckets read the maintained daily rollups and accept any time span.
fn a_few_days(asked: &Asked, moments: &[DateTime<Utc>]) -> bool {
    let until = asked.until.map_or_else(Utc::now, |until| moments[until]);
    let from = asked.from.map(|from| moments[from]);
    from.is_some_and(|from| until - from <= TimeDelta::days(8))
}

async fn compare_torrents(
    sides: &Sides,
    asked: &Asked,
    moments: &[DateTime<Utc>],
    found: &mut Differences,
    reached: &mut Reached,
) -> Result<()> {
    const PATH: &str = "/api/torrents/metrics";
    let requests = both(asked, moments, &[("sources", "source", &asked.sources)]);
    let long_time = !a_few_days(asked, moments);
    if long_time && asked.bucket != "day" {
        let (status, rust) = sides.servers().ask_rust(PATH, &requests.1).await?;
        let refused = json!([400, "invalid_request"]);
        let answer = json!([status.as_u16(), rust["error"]["code"]]);
        differences("torrents of a long time", &refused, &answer, found);
        reached.count(true, "torrents of a long time");
        return Ok(());
    }
    reached.count(
        long_time && asked.bucket == "day",
        "daily torrents of a long time",
    );
    reached.count(asked.until.is_none(), "torrents until now");
    let (go, rust) = answers(sides, TORRENTS, PATH, requests).await?;
    let buckets = go["torrent"]["metrics"]["buckets"].as_array();
    let buckets = buckets.context("Go's buckets")?.iter().map(|bucket| {
        json!({
            "source": bucket["source"],
            "updated": bucket["updated"],
            "at": bucket["bucket"],
            "count": bucket["count"],
        })
    });
    differences(
        "torrent buckets",
        &buckets.collect(),
        &rust["buckets"],
        found,
    );
    let sources = &go["torrent"]["listSources"]["sources"];
    differences("sources", sources, &rust["sources"], found);

    let buckets = rust["buckets"].as_array().context("buckets")?;
    let has = |updated: bool| buckets.iter().any(|one| one["updated"] == updated);
    reached.count(buckets.is_empty(), "no torrent");
    reached.count(has(false), "new torrents");
    reached.count(has(true), "torrents that were there before");
    Ok(())
}

async fn compare(sides: &Sides, it: &Scenario) -> Result<(Differences, Reached)> {
    let moments = it.moments();
    write(it, &moments, &sides.pool).await?;
    let (mut found, mut reached) = (Differences::new(), Reached::nothing());
    let hour_apart = it.seen.iter().any(|seen| {
        let (first, last) = (MOMENTS[seen.first], MOMENTS[seen.last]);
        (first, last) == ("2024-01-31T23:00:00Z", "2024-02-01T00:00:00Z")
            || (first, last) == ("2024-02-01T00:00:00Z", "2024-02-01T01:00:00Z")
    });
    reached.count(hour_apart, "a torrent that came back after exactly an hour");
    for asked in &it.asked {
        compare_jobs(sides, asked, &moments, &mut found, &mut reached).await?;
        compare_torrents(sides, asked, &moments, &mut found, &mut reached).await?;
        reached.count(true, format!("buckets of one {}", asked.bucket));
    }
    Ok((found, reached))
}

const DATABASES: u64 = 300;

/// How many of the requests have to reach what.
#[rustfmt::skip]
const AT_LEAST: &[(&str, u64)] = &[
    ("no job", 100),
    ("jobs in several buckets", 100),
    ("jobs that waited", 100),
    ("jobs that have not run", 100),
    ("two jobs in a bucket", 30),
    ("jobs by time and queue", 30),
    ("torrents of a long time", 200),
    ("daily torrents of a long time", 100),
    ("torrents until now", 50),
    ("no torrent", 100),
    ("new torrents", 100),
    ("torrents that were there before", 100),
    ("a torrent that came back after exactly an hour", 10),
    ("buckets of one minute", 100),
    ("buckets of one hour", 100),
    ("buckets of one day", 100),
];

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_count_the_same() {
    let sides = Sides::start("metrics").expect("start both servers");
    let config = Config::default()
        .name("metrics_parity")
        .seed(20_261_225)
        .tests(DATABASES)
        .no_regressions();
    let report = run(&config, scenario.with_shrink(shrink), |it: Scenario| {
        let found = sides.runtime.block_on(compare(&sides, &it));
        let (found, reached) = found.expect("both servers answer");
        let found = found.into_iter();
        Refusal::of(found.map(|(part, both)| Refusal::new(format!("{part}:"), both)))?;
        Ok(reached)
    });
    assert_seen(&report, AT_LEAST.iter().copied());
}

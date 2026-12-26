//! The JSON API lists the jobs that Go's GraphQL server lists.
//!
//! Three of the answers are meant to be different:
//!
//! - Go counts the jobs of two queues, and is silent about all others. The JSON API counts those of
//!   every queue. Go is asked for each of the others by its name.
//! - Go leaves the order of jobs that are level to PostgreSQL. In the JSON API they are in the order in
//!   which they were made, and then in that of their `id`.
//! - Go can't read a job that is kept for days instead of hours, and then lists none at all.

use std::ops::ControlFlow;

use anyhow::{ensure, Context as _, Result};
use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
use serde_json::{json, Map, Value};
use sqlx::PgPool;

use crate::database::some_of;
use crate::{differences, Differences, Sides, ALL};

const JOBS: &str = "query($input: QueueJobsQueryInput!) {
  queue { jobs(input: $input) {
    totalCount hasNextPage
    items {
      id queue status payload priority retries maxRetries runAfter ranAt error createdAt
    }
    aggregations { queue { value count } status { value count } }
  } }
}";

/// How long Go, Rust and the triggers let a job be kept.
pub(crate) const AS_ALL_JOBS: &str = "168 hours";

/// Those that Go counts.
const KNOWN: [&str; 2] = ["process_torrent", "process_torrent_batch"];
pub(crate) const QUEUES: &[&str] = &["process_torrent", "process_torrent_batch", "other", "é a"];
pub(crate) const STATUSES: &[&str] = &["pending", "retry", "failed", "processed"];
#[rustfmt::skip]
const PAYLOADS: &[&str] = &[
    "{}", "[]", "null", r#"{"b":1,"a":[1.50,"é\u0001\"\\"],"b":2}"#, r#"{"InfoHashes":["0101"]}"#,
];
const ERRORS: &[&str] = &["", "timeout", "é \"quoted\"\n\tand more"];
/// In microseconds since 1970. Some are equal, and some differ in what a second is divided into.
#[rustfmt::skip]
const MOMENTS: &[i64] = &[
    1_704_067_200_000_000, 1_704_067_200_000_000, 1_704_067_200_500_000, 1_704_067_200_123_456,
    1_706_745_599_999_999, -250_000, 4_102_444_800_000_000,
];

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Job {
    pub(crate) id: String,
    pub(crate) queue: &'static str,
    pub(crate) status: &'static str,
    payload: &'static str,
    priority: i32,
    retries: i32,
    max_retries: i32,
    pub(crate) run_after: i64,
    pub(crate) ran_at: Option<i64>,
    error: Option<&'static str>,
    pub(crate) created_at: i64,
}

#[derive(Debug, Clone, PartialEq)]
struct Asked {
    page: u32,
    limit: u32,
    order: Option<(&'static str, bool)>,
    queues: Vec<&'static str>,
    statuses: Vec<&'static str>,
}

#[derive(Debug, Clone, PartialEq)]
struct Scenario {
    jobs: Vec<Job>,
    asked: Vec<Asked>,
}

fn scenario(g: &mut Source) -> Scenario {
    let mut jobs: Vec<Job> = Vec::new();
    for _ in 0..*g.pick(&[0, 1, 6, 12, 12]) {
        let job = job(g);
        if jobs.iter().all(|other| other.id != job.id) {
            jobs.push(job);
        }
    }
    let asked = (0..4).map(|_| asked(g, jobs.len())).collect();
    Scenario { jobs, asked }
}

pub(crate) fn job(g: &mut Source) -> Job {
    Job {
        id: format!("{:03}", g.int(0..=999_u32)),
        queue: g.pick(QUEUES),
        status: g.pick(STATUSES),
        payload: g.pick(PAYLOADS),
        priority: *g.pick(&[0, 0, 1, -1, i32::MIN, i32::MAX]),
        retries: *g.pick(&[0, 1, i32::MAX]),
        max_retries: *g.pick(&[0, 3, i32::MAX]),
        run_after: *g.pick(MOMENTS),
        ran_at: g.bool().then(|| *g.pick(MOMENTS)),
        error: g.bool().then(|| *g.pick(ERRORS)),
        created_at: *g.pick(MOMENTS),
    }
}

fn asked(g: &mut Source, jobs: usize) -> Asked {
    let limit = *g.pick(&[1, 2, 3, 100]);
    let (mut queues, mut statuses) = (Vec::new(), Vec::new());
    let page = if g.bool() {
        // All jobs, near their last page. By chance few requests get there.
        let last = u32::try_from(jobs).expect("a few").div_ceil(limit).max(1);
        *g.pick(&[1, last, last, last + 1])
    } else {
        (queues, statuses) = (some_of(g, QUEUES), some_of(g, STATUSES));
        *g.pick(&[1, 1, 1, 2, 3, 10_000])
    };
    Asked {
        page,
        limit,
        order: g.bool_with(0.8).then(|| {
            let by = *g.pick(&["createdAt", "ranAt", "priority"]);
            (by, g.bool())
        }),
        queues,
        statuses,
    }
}

fn shrink(it: &Scenario, visit: &mut dyn FnMut(Scenario) -> ControlFlow<()>) -> ControlFlow<()> {
    for at in 0..it.jobs.len() {
        let mut smaller = it.clone();
        smaller.jobs.remove(at);
        visit(smaller)?;
    }
    for at in 0..it.asked.len() {
        let mut smaller = it.clone();
        smaller.asked.remove(at);
        visit(smaller)?;
    }
    ControlFlow::Continue(())
}

impl Job {
    /// What comes first if it is ordered by `by`. PostgreSQL puts what is missing last.
    fn rank(&self, by: &str) -> (bool, i64, i64, &str) {
        let (missing, first) = match by {
            "createdAt" => (false, self.created_at),
            "ranAt" => (self.ran_at.is_none(), self.ran_at.unwrap_or_default()),
            _ => (false, self.priority.into()),
        };
        (missing, first, self.created_at, &self.id)
    }

    /// `kept` is an interval of PostgreSQL. For it, seven days are not the same as 168 hours.
    pub(crate) async fn write(&self, pool: &PgPool, kept: &str) -> sqlx::Result<()> {
        sqlx::query(
            "INSERT INTO queue_jobs (id, fingerprint, queue, status, payload, priority, retries, \
             max_retries, run_after, ran_at, error, created_at, archival_duration) \
             SELECT $1, $1, $2, $3::queue_job_status, $4::jsonb, $5, $6, $7, \
             'epoch'::timestamptz + $8 * interval '1 microsecond', \
             'epoch'::timestamptz + $9 * interval '1 microsecond', $10, \
             'epoch'::timestamptz + $11 * interval '1 microsecond', $12::text::interval",
        )
        .bind(&self.id)
        .bind(self.queue)
        .bind(self.status)
        .bind(self.payload)
        .bind(self.priority)
        .bind(self.retries)
        .bind(self.max_retries)
        .bind(self.run_after)
        .bind(self.ran_at)
        .bind(self.error)
        .bind(self.created_at)
        .bind(kept)
        .execute(pool)
        .await?;
        Ok(())
    }
}

impl Asked {
    fn json(&self) -> Value {
        let mut filters = Map::new();
        for (name, values) in [("queue", &self.queues), ("status", &self.statuses)] {
            if !values.is_empty() {
                filters.insert(name.to_owned(), json!(values));
            }
        }
        let mut body = json!({ "page": self.page, "limit": self.limit, "filters": filters });
        if let Some((by, descending)) = self.order {
            body["order"] = json!({ "by": by, "descending": descending });
        }
        body
    }

    /// The newest first, if nothing is said.
    fn order(&self) -> (&'static str, bool) {
        self.order.unwrap_or(("createdAt", true))
    }

    fn graphql(&self, page: u32, limit: u32) -> Value {
        let (by, descending) = self.order();
        let field = match by {
            "createdAt" => "created_at",
            "ranAt" => "ran_at",
            by => by,
        };
        json!({
            "page": page, "limit": limit, "totalCount": true, "hasNextPage": true,
            "orderBy": [{ "field": field, "descending": descending }],
            "facets": {
                "queue": { "aggregate": true, "filter": self.queues },
                "status": { "aggregate": true, "filter": self.statuses },
            },
        })
    }
}

async fn go(sides: &Sides, input: Value) -> Result<Value> {
    let asked = json!({ "input": input });
    let answer = sides.servers().ask_go(JOBS, asked).await?;
    let mut data = answer.map_err(|errors| anyhow::anyhow!("Go refused {input}: {errors}"))?;
    Ok(data["queue"]["jobs"].take())
}

/// The values of a facet with their counts, by value.
fn counts(facet: &Value) -> Result<Value> {
    if facet.is_null() {
        // Go says that if it has none.
        return Ok(json!({}));
    }
    let values = facet.as_array().context("a facet")?.iter().map(|one| {
        let value = one["value"].as_str().context("a value")?;
        Ok((value.to_owned(), one["count"].clone()))
    });
    Ok(Value::Object(values.collect::<Result<_>>()?))
}

async fn compare(sides: &Sides, it: &Scenario) -> Result<(Differences, Seen)> {
    sqlx::raw_sql("DELETE FROM queue_jobs")
        .execute(&sides.pool)
        .await?;
    for job in &it.jobs {
        job.write(&sides.pool, AS_ALL_JOBS).await?;
    }
    let (mut found, mut seen) = (Differences::new(), Seen::nothing());
    for asked in &it.asked {
        compare_one(sides, &it.jobs, asked, &mut found, &mut seen).await?;
    }
    Ok((found, seen))
}

async fn compare_one(
    sides: &Sides,
    jobs: &[Job],
    asked: &Asked,
    found: &mut Differences,
    seen: &mut Seen,
) -> Result<()> {
    let (status, rust) = sides
        .servers()
        .ask_rust("/api/queue/jobs", &asked.json())
        .await?;
    ensure!(status.is_success(), "{asked:?}: {status} {rust}");
    let all = go(sides, asked.graphql(1, ALL)).await?;
    let page = go(sides, asked.graphql(asked.page, asked.limit)).await?;

    // Go's order is right for jobs that are not level, and the rest is put into order here.
    let (by, descending) = asked.order();
    let job_of = |item: &Value| {
        let job = jobs.iter().find(|job| item["id"] == job.id);
        job.with_context(|| format!("nobody wrote {item}"))
    };
    let items = all["items"].as_array().context("items")?.iter();
    let items = items.map(|item| Ok((job_of(item)?, item)));
    let items: Vec<_> = items.collect::<Result<_>>()?;
    let mut in_order = items.clone();
    in_order.sort_by_key(|(job, _)| job.rank(by));
    if descending {
        in_order.reverse();
    }
    let ranks = |items: &[(&Job, &Value)]| {
        let ranks = items.iter().map(|(job, _)| job.rank(by));
        ranks
            .map(|(missing, first, ..)| json!([missing, first]))
            .collect::<Value>()
    };
    differences("Go's order", &ranks(&in_order), &ranks(&items), found);

    let limit = usize::try_from(asked.limit)?;
    let before = usize::try_from(asked.page - 1)? * limit;
    let expected = in_order.iter().skip(before).take(limit);
    let expected: Value = expected.map(|(_, item)| (*item).clone()).collect();
    differences("jobs", &expected, &rust["items"], found);
    differences("total", &page["totalCount"], &rust["total"], found);
    differences(
        "another page",
        &page["hasNextPage"],
        &rust["hasNextPage"],
        found,
    );

    let facets = &all["aggregations"];
    let statuses = counts(&facets["status"])?;
    differences(
        "statuses",
        &statuses,
        &counts(&rust["counts"]["status"])?,
        found,
    );
    let mut queues = counts(&facets["queue"])?;
    for name in QUEUES.iter().filter(|name| !KNOWN.contains(name)) {
        let mut only = asked.clone();
        only.queues = vec![name];
        let count = go(sides, only.graphql(1, 1)).await?["totalCount"].take();
        if count != 0 || asked.queues.contains(name) {
            queues[*name] = count;
        }
    }
    differences("queues", &queues, &counts(&rust["counts"]["queue"])?, found);

    let answered = rust["items"].as_array().context("items")?;
    let total = rust["total"].as_u64().context("a number")?;
    let level = in_order.windows(2).any(|two| {
        let ((one, _), (other, _)) = (two[0], two[1]);
        let (one, other) = (one.rank(by), other.rank(by));
        (one.0, one.1) == (other.0, other.1)
    });
    let same_moment = in_order.windows(2).any(|two| {
        let (one, other) = (two[0].0.rank(by), two[1].0.rank(by));
        (one.0, one.1, one.2) == (other.0, other.1, other.2)
    });
    seen.count(total == 0, "no job matches");
    seen.count(!answered.is_empty(), "jobs on the page");
    seen.count(level, "jobs that are level");
    seen.count(same_moment, "jobs that only their id tells apart");
    seen.count(rust["hasNextPage"] == true, "another page of jobs");
    seen.count(
        asked.page > 1 && !answered.is_empty() && rust["hasNextPage"] == false,
        "the last page of several",
    );
    seen.count(
        total > 0 && answered.is_empty(),
        "a page after the last job",
    );
    seen.count(
        answered.iter().any(|job| job["ranAt"].is_null()),
        "a job that has not run",
    );
    seen.count(
        queues
            .as_object()
            .is_some_and(|all| all.values().any(|count| *count == 0)),
        "a queue that is asked for and has no job",
    );
    seen.count(true, format!("jobs by {by}"));
    Ok(())
}

const DATABASES: u64 = 300;

/// How many of the requests have to reach what.
#[rustfmt::skip]
const AT_LEAST: &[(&str, u64)] = &[
    ("no job matches", 100),
    ("jobs on the page", 300),
    ("jobs that are level", 200),
    ("jobs that only their id tells apart", 100),
    ("another page of jobs", 100),
    ("the last page of several", 30),
    ("a page after the last job", 100),
    ("a job that has not run", 100),
    ("a queue that is asked for and has no job", 50),
    ("jobs by createdAt", 100),
    ("jobs by ranAt", 100),
    ("jobs by priority", 100),
];

#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn both_list_the_same_jobs() {
    let sides = Sides::start("jobs").expect("start both servers");
    let config = Config::default()
        .name("queue_jobs_parity")
        .seed(20_261_225)
        .tests(DATABASES)
        .no_regressions();
    let report = run(&config, scenario.with_shrink(shrink), |it: Scenario| {
        let found = sides.runtime.block_on(compare(&sides, &it));
        let (found, seen) = found.expect("both servers answer");
        let found = found.into_iter();
        Refusal::of(found.map(|(part, both)| Refusal::new(format!("{part}:"), both)))?;
        Ok(seen)
    });
    assert_seen(&report, AT_LEAST.iter().copied());
}

/// Nobody writes such a job. If somebody ever does, the list is needed most.
#[test]
#[ignore = "needs BITMAGNET_GO_SERVER and BITMAGNET_SEARCH_TEST_DATABASE_URL"]
fn a_job_that_is_kept_for_days_hides_no_other() {
    let sides = Sides::start("kept").expect("start both servers");
    let job = |id: &str, created_at| Job {
        id: id.to_owned(),
        queue: KNOWN[0],
        status: "pending",
        payload: "{}",
        priority: 0,
        retries: 0,
        max_retries: 0,
        run_after: MOMENTS[0],
        ran_at: None,
        error: None,
        created_at,
    };
    let asked = Asked {
        page: 1,
        limit: 10,
        order: None,
        queues: Vec::new(),
        statuses: Vec::new(),
    };
    let answers = async {
        job("hours", 1).write(&sides.pool, AS_ALL_JOBS).await?;
        job("days", 0).write(&sides.pool, "7 days").await?;
        let servers = sides.servers();
        let rust = servers.ask_rust("/api/queue/jobs", &asked.json()).await?;
        let go = go(&sides, asked.graphql(1, 10)).await;
        anyhow::Ok((rust, go))
    };
    let ((status, rust), go) = sides.runtime.block_on(answers).expect("two answers");
    assert_eq!(status, 200, "{rust}");
    let ids = [&rust["items"][0]["id"], &rust["items"][1]["id"]];
    assert_eq!(ids, ["hours", "days"]);
    assert_eq!(rust["total"], 2);
    let error = go.expect_err("Go can read it now, so the contract is out of date");
    assert!(error.to_string().contains("archival_duration"), "{error}");
}

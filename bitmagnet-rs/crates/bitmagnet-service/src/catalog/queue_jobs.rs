//! The jobs of the queues.

use std::collections::BTreeMap;

use bitmagnet_db::Reader;
use bitmagnet_queue::QueueJobStatus;
use chrono::{DateTime, Utc};
use sqlx::FromRow;

use crate::torrents::{Error, Result};

/// Which jobs to read, and in which order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JobsQuery {
    /// One of these. Nothing means any.
    pub queues: Option<Vec<String>>,
    pub statuses: Option<Vec<QueueJobStatus>>,
    /// Jobs that are level in all of it are in the order in which they were made, turned round if
    /// the last of these is.
    pub order: Vec<JobOrder>,
    pub offset: u32,
    pub limit: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobOrder {
    pub by: JobOrderBy,
    pub descending: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobOrderBy {
    CreatedAt,
    /// A job that has not run yet counts as the latest.
    RanAt,
    Priority,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueJob {
    pub id: String,
    pub queue: String,
    pub status: QueueJobStatus,
    /// JSON.
    pub payload: String,
    pub priority: i32,
    pub retries: u32,
    pub max_retries: u32,
    pub run_after: DateTime<Utc>,
    pub ran_at: Option<DateTime<Utc>>,
    /// Why it failed the last time. A URL in it has no query.
    pub error: Option<String>,
    pub created_at: DateTime<Utc>,
}

/// Some of the jobs that match, and how many there are, all from one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobPage {
    pub jobs: Vec<QueueJob>,
    pub has_next: bool,
    /// How many match.
    pub total: u64,
    /// How many would match with any queue, by name. Those that were asked for are always there.
    pub by_queue: Vec<(String, u64)>,
    /// The same with any status, in the order of [`STATUSES`].
    pub by_status: Vec<(QueueJobStatus, u64)>,
}

/// In the order in which a job can have them.
const STATUSES: [QueueJobStatus; 4] = [
    QueueJobStatus::Pending,
    QueueJobStatus::Retry,
    QueueJobStatus::Failed,
    QueueJobStatus::Processed,
];

/// All numbers come from this, so that PostgreSQL goes through the table once and not three times.
const COUNTS: &str = "\
SELECT queue, status::text AS status, count(*) AS count FROM queue_jobs GROUP BY queue, status";

#[derive(FromRow)]
struct CountRow {
    queue: String,
    status: String,
    #[sqlx(try_from = "i64")]
    count: u64,
}

#[derive(FromRow)]
struct JobRow {
    id: String,
    queue: String,
    status: String,
    payload: String,
    priority: i32,
    retries: i32,
    max_retries: i32,
    run_after: DateTime<Utc>,
    ran_at: Option<DateTime<Utc>>,
    error: Option<String>,
    created_at: DateTime<Utc>,
}

impl JobsQuery {
    fn has_queue(&self, queue: &str) -> bool {
        let named = |names: &Vec<String>| names.iter().any(|name| name == queue);
        self.queues.as_ref().is_none_or(named)
    }

    fn has_status(&self, status: QueueJobStatus) -> bool {
        let named = |names: &Vec<QueueJobStatus>| names.contains(&status);
        self.statuses.as_ref().is_none_or(named)
    }

    fn order_by(&self) -> String {
        let direction = |descending| if descending { "DESC" } else { "ASC" };
        let keys = self.order.iter().map(|order| {
            let column = match order.by {
                JobOrderBy::CreatedAt => "created_at",
                JobOrderBy::RanAt => "ran_at",
                JobOrderBy::Priority => "priority",
            };
            format!("{column} {}, ", direction(order.descending))
        });
        let last = direction(self.order.last().is_some_and(|order| order.descending));
        format!("{}created_at {last}, id {last}", keys.collect::<String>())
    }

    /// Finds the jobs of the page first. Their payloads are read after that, so that PostgreSQL does
    /// not write those of all others as text to sort them.
    fn page(&self) -> String {
        let order = self.order_by();
        format!(
            "SELECT id, queue, status::text AS status, payload::text AS payload, priority, retries, \
             max_retries, run_after, ran_at, error, created_at \
             FROM queue_jobs WHERE id IN ( \
               SELECT id FROM queue_jobs \
               WHERE ($1::text[] IS NULL OR queue = ANY($1)) \
                 AND ($2::text[] IS NULL OR status::text = ANY($2)) \
               ORDER BY {order} OFFSET $3 LIMIT $4) \
             ORDER BY {order}"
        )
    }
}

pub(super) async fn read(reader: Reader<'_>, query: &JobsQuery) -> Result<JobPage> {
    let snapshot = reader.snapshot().await?;
    let (rows, snapshot) = snapshot.fetch_all(sqlx::query(COUNTS)).await?;
    let counts = rows.iter().map(CountRow::from_row);
    let counts = counted(counts.collect::<sqlx::Result<_>>()?)?;

    let statuses = query.statuses.as_ref();
    let statuses = statuses.map(|all| all.iter().map(|it| it.as_str()).collect::<Vec<_>>());
    let sql = query.page();
    let page = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(&query.queues)
        .bind(statuses)
        .bind(i64::from(query.offset))
        // One more shows whether there is another page.
        .bind(i64::from(query.limit) + 1);
    let (rows, snapshot) = snapshot.fetch_all(page).await?;
    snapshot.end().await?;

    let jobs = rows.iter().map(|row| job(JobRow::from_row(row)?));
    let mut jobs = jobs.collect::<Result<Vec<_>>>()?;
    let limit = usize::try_from(query.limit).unwrap_or(usize::MAX);
    let has_next = jobs.len() > limit;
    jobs.truncate(limit);
    Ok(page_of(query, &counts, jobs, has_next))
}

type Counts = BTreeMap<String, Vec<(QueueJobStatus, u64)>>;

fn counted(rows: Vec<CountRow>) -> Result<Counts> {
    let mut counts = Counts::new();
    for row in rows {
        let status = status(&row.status)?;
        counts
            .entry(row.queue)
            .or_default()
            .push((status, row.count));
    }
    Ok(counts)
}

fn page_of(query: &JobsQuery, counts: &Counts, jobs: Vec<QueueJob>, has_next: bool) -> JobPage {
    let mut total = 0;
    let named = query.queues.iter().flatten();
    let mut by_queue: BTreeMap<&str, u64> = named.map(|name| (name.as_str(), 0)).collect();
    let mut by_status = STATUSES.map(|status| (status, 0));
    for (queue, counts) in counts {
        for (status, count) in counts {
            if query.has_status(*status) {
                *by_queue.entry(queue).or_default() += count;
            }
            if query.has_queue(queue) {
                let of_status = by_status.iter_mut().filter(|(one, _)| one == status);
                of_status.for_each(|(_, sum)| *sum += count);
            }
            if query.has_status(*status) && query.has_queue(queue) {
                total += count;
            }
        }
    }
    let asked = |status| query.statuses.is_some() && query.has_status(status);
    let by_status = by_status.into_iter();
    JobPage {
        jobs,
        has_next,
        total,
        by_queue: by_queue
            .into_iter()
            .map(|(name, count)| (name.to_owned(), count))
            .collect(),
        by_status: by_status
            .filter(|(status, count)| *count > 0 || asked(*status))
            .collect(),
    }
}

pub(super) fn status(name: &str) -> Result<QueueJobStatus> {
    let known = STATUSES.into_iter().find(|status| status.as_str() == name);
    known.ok_or_else(|| {
        tracing::error!(status = name, "a job has a status that nobody knows");
        Error::Damaged
    })
}

fn job(row: JobRow) -> Result<QueueJob> {
    let number = |value: i32| {
        u32::try_from(value).map_err(|_| {
            tracing::error!(job = row.id, "a job has a number of tries below 0");
            Error::Damaged
        })
    };
    let (retries, max_retries) = (number(row.retries)?, number(row.max_retries)?);
    Ok(QueueJob {
        status: status(&row.status)?,
        retries,
        max_retries,
        id: row.id,
        queue: row.queue,
        payload: row.payload,
        priority: row.priority,
        run_after: row.run_after,
        ran_at: row.ran_at,
        error: row.error.as_deref().map(without_queries),
        created_at: row.created_at,
    })
}

/// The text with `?…` in place of the query of each URL.
///
/// A URL ends at a space. One that starts after a `"` ends at the next `"`, as it can have spaces if
/// it is no valid one. A bracket does not end it, because a query can have one.
fn without_queries(text: &str) -> String {
    let mut shown = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(scheme_ends) = rest.find("://") {
        let is_scheme = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.');
        let is_quoted = rest[..scheme_ends]
            .trim_end_matches(is_scheme)
            .ends_with('"');
        let (before, url) = rest.split_at(scheme_ends);
        let ends = |c: char| c == '"' || (!is_quoted && c.is_whitespace());
        let (url, after) = url.split_at(url.find(ends).unwrap_or(url.len()));
        shown.push_str(before);
        if let Some((address, query)) = url.split_once('?') {
            shown.push_str(address);
            shown.push_str("?…");
            // What the sentence goes on with.
            let of_the_query =
                query.trim_end_matches([')', ']', '}', '\\', '\'', ':', ',', ';', '.']);
            shown.push_str(&query[of_the_query.len()..]);
        } else {
            shown.push_str(url);
        }
        rest = after;
    }
    shown.push_str(rest);
    shown
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_error_shows_a_url_without_its_query() {
        for (error, shown) in [
            ("no URL? None at all", "no URL? None at all"),
            ("at http://a.b/c: refused", "at http://a.b/c: refused"),
            (
                r#"Get "https://a.b/c?x=1&y=SECRET": timeout?"#,
                r#"Get "https://a.b/c?…": timeout?"#,
            ),
            (
                "request for url (https://a.b/c?x=(1)&y=SECRET): timeout",
                "request for url (https://a.b/c?…): timeout",
            ),
            (
                r#"parse "https://a.b/c?x=1 2&y=SECRET": not valid"#,
                r#"parse "https://a.b/c?…": not valid"#,
            ),
            (
                r#"{"error":"Get \"HTTPS://a.b?y=SECRET\": timeout"}"#,
                r#"{"error":"Get \"HTTPS://a.b?…\": timeout"}"#,
            ),
            (
                "http://a?SECRET http://b/?u=http://c?SECRET, and\nhttp://d?SECRET",
                "http://a?… http://b/?…, and\nhttp://d?…",
            ),
            ("\"http://a.b/c?y=SECR", "\"http://a.b/c?…"),
            ("é://ü?SECRET.", "é://ü?…."),
            ("://", "://"),
        ] {
            assert_eq!(without_queries(error), shown, "{error}");
        }
        let row = JobRow {
            id: "1".to_owned(),
            queue: "a".to_owned(),
            status: "failed".to_owned(),
            payload: "{}".to_owned(),
            priority: 0,
            retries: 1,
            max_retries: 1,
            run_after: DateTime::UNIX_EPOCH,
            ran_at: None,
            error: Some("http://a/b?SECRET".to_owned()),
            created_at: DateTime::UNIX_EPOCH,
        };
        let shown = job(row).expect("a job").error;
        assert_eq!(shown.as_deref(), Some("http://a/b?…"));
    }

    fn counts() -> Counts {
        let rows = [
            ("a", "pending", 1),
            ("a", "processed", 10),
            ("b", "failed", 100),
            ("b", "processed", 1000),
        ];
        let rows = rows.map(|(queue, status, count)| CountRow {
            queue: queue.to_owned(),
            status: status.to_owned(),
            count,
        });
        counted(rows.into()).expect("known statuses")
    }

    fn page(queues: Option<&[&str]>, statuses: Option<&[QueueJobStatus]>) -> JobPage {
        let named = |names: &[&str]| names.iter().map(|name| (*name).to_owned()).collect();
        let query = JobsQuery {
            queues: queues.map(named),
            statuses: statuses.map(<[_]>::to_vec),
            ..JobsQuery::default()
        };
        page_of(&query, &counts(), Vec::new(), false)
    }

    fn by_queue(page: &JobPage) -> Vec<(&str, u64)> {
        let counts = page.by_queue.iter();
        counts
            .map(|(name, count)| (name.as_str(), *count))
            .collect()
    }

    #[test]
    fn a_filter_does_not_narrow_its_own_counts() {
        use QueueJobStatus::{Failed, Pending, Processed};

        let all = page(None, None);
        assert_eq!(all.total, 1111);
        assert_eq!(by_queue(&all), [("a", 11), ("b", 1100)]);
        assert_eq!(
            all.by_status,
            [(Pending, 1), (Failed, 100), (Processed, 1010)]
        );

        let some = page(Some(&["a"]), Some(&[Processed]));
        assert_eq!(some.total, 10);
        assert_eq!(by_queue(&some), [("a", 10), ("b", 1000)]);
        assert_eq!(some.by_status, [(Pending, 1), (Processed, 10)]);
    }

    #[test]
    fn what_was_asked_for_is_there_without_a_job() {
        use QueueJobStatus::{Failed, Pending, Processed, Retry};

        let none = page(Some(&["c"]), Some(&[Retry]));
        assert_eq!(none.total, 0);
        assert_eq!(by_queue(&none), [("c", 0)]);
        assert_eq!(none.by_status, [(Retry, 0)]);

        // An empty filter lets nothing through, and still says what there is.
        let nothing = page(Some(&[]), None);
        assert_eq!(nothing.total, 0);
        assert_eq!(by_queue(&nothing), [("a", 11), ("b", 1100)]);
        assert_eq!(page(None, Some(&[])).total, 0);
        assert_eq!(
            page(None, Some(&[])).by_status,
            [(Pending, 1), (Failed, 100), (Processed, 1010)]
        );
    }

    #[test]
    fn a_job_in_an_unknown_state_is_no_pending_one() {
        assert!(matches!(status("paused"), Err(Error::Damaged)));
    }
}

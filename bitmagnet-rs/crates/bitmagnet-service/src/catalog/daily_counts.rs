//! Daily torrent count rollups read from `torrent_source_daily_counts`.
//!
//! Whole UTC days are answered by summing the 16 per-PID shards of
//! `torrent_source_daily_counts`. When a request's `from` or `until` falls
//! inside a UTC day, at most two partial edge windows are read from
//! `torrents_torrent_sources` in the same `REPEATABLE READ` snapshot so the
//! answer matches a full row-by-row scan down to the microsecond.

use bitmagnet_db::{Reader, Snapshot};
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use sqlx::postgres::PgRow;
use sqlx::Row;

use crate::error::Result;

const DAILY_READY: &str = "SELECT ready FROM torrent_source_daily_counts_state WHERE one_row";

/// Whole UTC days only: never reads `torrents_torrent_sources`.
const DAILY_WHOLE: &str = "\
SELECT source,
       updated,
       (day::timestamp AT TIME ZONE 'UTC') AS at,
       sum(count)::bigint AS count
FROM torrent_source_daily_counts
WHERE ($1::date IS NULL OR day >= $1)
  AND ($2::date IS NULL OR day < $2)
  AND ($3::text[] IS NULL OR source = ANY($3))
GROUP BY source, day, updated
HAVING sum(count) > 0
ORDER BY source, at, updated
LIMIT $4";

/// Whole interior UTC days from the rollup table plus at most two disjoint
/// partial edge windows from `torrents_torrent_sources`, in one SQL statement.
const DAILY_WITH_EDGES: &str = "\
SELECT source, updated, at, count
FROM (
  SELECT source,
         updated,
         (day::timestamp AT TIME ZONE 'UTC') AS at,
         sum(count)::bigint AS count
  FROM torrent_source_daily_counts
  WHERE $1
    AND ($2::date IS NULL OR day >= $2)
    AND ($3::date IS NULL OR day < $3)
    AND ($8::text[] IS NULL OR source = ANY($8))
  GROUP BY source, day, updated
  HAVING sum(count) > 0

  UNION ALL

  SELECT source,
         updated_at > created_at + interval '1 hour' AS updated,
         date_trunc('day', updated_at, 'UTC') AS at,
         count(*)::bigint AS count
  FROM torrents_torrent_sources
  WHERE $4::timestamptz IS NOT NULL
    AND updated_at >= $4
    AND ($5::timestamptz IS NULL OR updated_at < $5)
    AND ($8::text[] IS NULL OR source = ANY($8))
  GROUP BY source, at, updated

  UNION ALL

  SELECT source,
         updated_at > created_at + interval '1 hour' AS updated,
         date_trunc('day', updated_at, 'UTC') AS at,
         count(*)::bigint AS count
  FROM torrents_torrent_sources
  WHERE $6::timestamptz IS NOT NULL
    AND updated_at >= $6
    AND updated_at <= $7
    AND ($8::text[] IS NULL OR source = ANY($8))
  GROUP BY source, at, updated
) AS combined
ORDER BY source, at, updated
LIMIT $9";

/// Half-open UTC date range `[from, before)` answered from the daily rollup table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FullDays {
    pub(super) from: Option<NaiveDate>,
    pub(super) before: Option<NaiveDate>,
}

/// Exact disjoint decomposition of a daily time span into whole UTC days and at
/// most two partial edge windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct DailyPlan {
    pub(super) full_days: Option<FullDays>,
    /// Partial start day `[from, before)` when `from` falls after 00:00:00Z.
    pub(super) start_edge: Option<(DateTime<Utc>, Option<DateTime<Utc>>)>,
    /// Partial end day `[from, until]` (or single-day `[from, until]`).
    pub(super) end_edge: Option<(DateTime<Utc>, DateTime<Utc>)>,
}

impl DailyPlan {
    pub(super) const fn is_empty(&self) -> bool {
        self.full_days.is_none() && self.start_edge.is_none() && self.end_edge.is_none()
    }

    pub(super) const fn has_edges(&self) -> bool {
        self.start_edge.is_some() || self.end_edge.is_some()
    }
}

/// Decomposes any `[from, until]` span into pairwise-disjoint whole UTC days
/// and at most two partial edge windows.
pub(super) fn plan_daily(from: Option<DateTime<Utc>>, until: Option<DateTime<Utc>>) -> DailyPlan {
    match (from, until) {
        (None, None) => DailyPlan {
            full_days: Some(FullDays {
                from: None,
                before: None,
            }),
            start_edge: None,
            end_edge: None,
        },
        (Some(from), None) => {
            let start_day = from.date_naive();
            if is_midnight_utc(from) {
                DailyPlan {
                    full_days: Some(FullDays {
                        from: Some(start_day),
                        before: None,
                    }),
                    start_edge: None,
                    end_edge: None,
                }
            } else {
                let next_day = start_day.succ_opt();
                DailyPlan {
                    full_days: next_day.map(|day| FullDays {
                        from: Some(day),
                        before: None,
                    }),
                    start_edge: Some((from, next_day.map(midnight_utc))),
                    end_edge: None,
                }
            }
        }
        (None, Some(until)) => {
            let end_day = until.date_naive();
            DailyPlan {
                full_days: Some(FullDays {
                    from: None,
                    before: Some(end_day),
                }),
                start_edge: None,
                end_edge: Some((midnight_utc(end_day), until)),
            }
        }
        (Some(from), Some(until)) => {
            if from > until {
                return DailyPlan {
                    full_days: None,
                    start_edge: None,
                    end_edge: None,
                };
            }
            let start_day = from.date_naive();
            let end_day = until.date_naive();
            if start_day == end_day {
                return DailyPlan {
                    full_days: None,
                    start_edge: None,
                    end_edge: Some((from, until)),
                };
            }
            let (full_from, start_edge) = if is_midnight_utc(from) {
                (start_day, None)
            } else {
                let next_day = start_day.succ_opt().expect("start_day < end_day");
                (next_day, Some((from, Some(midnight_utc(next_day)))))
            };
            let full_days = (full_from < end_day).then_some(FullDays {
                from: Some(full_from),
                before: Some(end_day),
            });
            DailyPlan {
                full_days,
                start_edge,
                end_edge: Some((midnight_utc(end_day), until)),
            }
        }
    }
}

fn is_midnight_utc(moment: DateTime<Utc>) -> bool {
    moment.time() == NaiveTime::MIN
}

fn midnight_utc(day: NaiveDate) -> DateTime<Utc> {
    day.and_time(NaiveTime::MIN).and_utc()
}

/// Raw rows from `torrent_source_daily_counts`, or `NotReady` if the one-time
/// online backfill has not finished yet.
pub(super) enum DailyRows {
    Rows(Vec<PgRow>),
    NotReady,
}

/// Reads a daily query from a single `REPEATABLE READ` snapshot.
///
/// When `plan.has_edges()` is false, never reads `torrents_torrent_sources`.
/// Returns [`DailyRows::NotReady`] if `torrent_source_daily_counts_state.ready`
/// is still false.
pub(super) async fn read_rows(
    reader: Reader<'_>,
    plan: DailyPlan,
    sources: Option<&[String]>,
    limit: i64,
) -> Result<DailyRows> {
    if plan.is_empty() {
        return Ok(DailyRows::Rows(Vec::new()));
    }
    let snapshot = reader.snapshot().await?;
    let (ready, snapshot) = is_ready(snapshot).await?;
    if !ready {
        snapshot.end().await?;
        return Ok(DailyRows::NotReady);
    }

    let (rows, snapshot) = if !plan.has_edges() {
        let full = plan.full_days.expect("non-empty plan without edges");
        let query = sqlx::query(DAILY_WHOLE)
            .bind(full.from)
            .bind(full.before)
            .bind(sources)
            .bind(limit);
        snapshot.fetch_all(query).await?
    } else {
        let (include_full, full_from, full_before) = match plan.full_days {
            Some(full) => (true, full.from, full.before),
            None => (false, None, None),
        };
        let (start_from, start_before) = match plan.start_edge {
            Some((from, before)) => (Some(from), before),
            None => (None, None),
        };
        let (end_from, end_until) = match plan.end_edge {
            Some((from, until)) => (Some(from), Some(until)),
            None => (None, None),
        };
        let query = sqlx::query(DAILY_WITH_EDGES)
            .bind(include_full)
            .bind(full_from)
            .bind(full_before)
            .bind(start_from)
            .bind(start_before)
            .bind(end_from)
            .bind(end_until)
            .bind(sources)
            .bind(limit);
        snapshot.fetch_all(query).await?
    };
    snapshot.end().await?;
    Ok(DailyRows::Rows(rows))
}

async fn is_ready(snapshot: Snapshot) -> Result<(bool, Snapshot)> {
    let (rows, snapshot) = snapshot.fetch_all(sqlx::query(DAILY_READY)).await?;
    let row = rows.first().ok_or(sqlx::Error::RowNotFound)?;
    let ready: bool = row.try_get("ready")?;
    Ok((ready, snapshot))
}

#[cfg(test)]
mod tests {
    use bitmagnet_campaign::prelude::*;
    use bitmagnet_campaign::{assert_seen, run, Refusal, Seen};
    use chrono::TimeDelta;

    use super::*;

    fn ts(text: &str) -> DateTime<Utc> {
        text.parse().expect("valid RFC3339 timestamp")
    }

    fn hits(plan: DailyPlan, moment: DateTime<Utc>) -> usize {
        let day = moment.date_naive();
        let mut matched = 0;
        if let Some(full) = plan.full_days {
            let after_from = full.from.is_none_or(|from| day >= from);
            let before_end = full.before.is_none_or(|before| day < before);
            if after_from && before_end {
                matched += 1;
            }
        }
        if let Some((from, before)) = plan.start_edge {
            if moment >= from && before.is_none_or(|before| moment < before) {
                matched += 1;
            }
        }
        if let Some((from, until)) = plan.end_edge {
            if moment >= from && moment <= until {
                matched += 1;
            }
        }
        matched
    }

    fn in_span(
        from: Option<DateTime<Utc>>,
        until: Option<DateTime<Utc>>,
        moment: DateTime<Utc>,
    ) -> bool {
        from.is_none_or(|from| moment >= from) && until.is_none_or(|until| moment <= until)
    }

    #[test]
    fn all_and_midnight_open_spans_never_touch_raw_edges() {
        let all = plan_daily(None, None);
        assert!(!all.has_edges());
        assert_eq!(
            all.full_days,
            Some(FullDays {
                from: None,
                before: None
            })
        );

        let midnight = plan_daily(Some(ts("2024-02-01T00:00:00Z")), None);
        assert!(!midnight.has_edges());
        assert_eq!(
            midnight.full_days,
            Some(FullDays {
                from: Some(NaiveDate::from_ymd_opt(2024, 2, 1).unwrap()),
                before: None,
            })
        );
    }

    #[test]
    fn ephyra_daily_plan_is_exact_disjoint_partition() {
        let base = ts("2024-01-30T00:00:00Z");
        let offsets = [
            0i64,
            1,
            3_600_000_000,
            43_200_000_000,
            86_399_999_999,
            86_400_000_000,
            86_400_000_001,
            2 * 86_400_000_000,
            3 * 86_400_000_000 + 500_000,
            15 * 86_400_000_000,
            400 * 86_400_000_000 + 123_456,
        ];
        let moments: Vec<DateTime<Utc>> = offsets
            .iter()
            .map(|micros| base + TimeDelta::microseconds(*micros))
            .collect();

        let config = Config::default()
            .name("daily_plan_partition")
            .seed(20_270_102)
            .tests(1_000)
            .no_regressions();

        let report = run(
            &config,
            |g: &mut Source| {
                let from = g.bool_with(0.75).then(|| *g.pick(&moments));
                let until = g.bool_with(0.75).then(|| *g.pick(&moments));
                (from, until)
            },
            |(from, until): (Option<DateTime<Utc>>, Option<DateTime<Utc>>)| {
                let plan = plan_daily(from, until);
                let mut seen = Seen::nothing();
                seen.mark(from.is_none() && until.is_none(), "all");
                seen.mark(!plan.has_edges() && !plan.is_empty(), "pure rollup");
                seen.mark(
                    plan.start_edge.is_some() && plan.end_edge.is_some(),
                    "both edges",
                );
                seen.mark(plan.full_days.is_some() && plan.has_edges(), "hybrid");
                seen.mark(plan.is_empty(), "empty inverted span");
                for &moment in &moments {
                    let expected = usize::from(in_span(from, until, moment));
                    let actual = hits(plan, moment);
                    if actual != expected {
                        return Err(Refusal::new(
                            "daily plan mismatch",
                            format!(
                                "from={from:?} until={until:?} plan={plan:?} moment={moment} actual={actual} expected={expected}"
                            ),
                        ));
                    }
                }
                Ok(seen)
            },
        );
        assert_seen(
            &report,
            [
                ("all", 20),
                ("pure rollup", 50),
                ("both edges", 50),
                ("hybrid", 50),
                ("empty inverted span", 50),
            ],
        );
    }
}

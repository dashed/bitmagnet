//! Jobs that somebody wants gone, a part at a time.

use sqlx::postgres::PgArguments;
use sqlx::query::Query;
use sqlx::Postgres;

use crate::QueueJobStatus;

/// Which jobs are meant.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobScope {
    /// Those of these queues, or of all.
    pub queues: Option<Vec<String>>,
    /// Those with one of these, or with any.
    pub statuses: Option<Vec<QueueJobStatus>>,
}

impl JobScope {
    /// The statement that deletes up to `most` of them. It returns their number, and whether there
    /// are more.
    ///
    /// A job that somebody has locked stays, and nobody waits for it: it counts neither as deleted nor
    /// as one more. So a worker keeps the job that it runs, and can say at its end what became of it.
    #[must_use]
    pub fn delete_some(&self, most: u32) -> Query<'_, Postgres, PgArguments> {
        self.bind(
            "WITH part AS MATERIALIZED ( \
               SELECT id FROM queue_jobs \
               WHERE ($1::text[] IS NULL OR queue = ANY($1)) \
                 AND ($2::text[] IS NULL OR status = ANY($2::queue_job_status[])) \
               LIMIT $3 + 1 FOR UPDATE SKIP LOCKED \
             ), gone AS ( \
               DELETE FROM queue_jobs WHERE id IN (SELECT id FROM part LIMIT $3) RETURNING 1 \
             ) \
             SELECT (SELECT count(*) FROM gone), (SELECT count(*) FROM part) > $3",
        )
        .bind(i64::from(most))
    }

    /// The statement that counts them.
    #[must_use]
    pub fn count(&self) -> Query<'_, Postgres, PgArguments> {
        self.bind(
            "SELECT count(*) FROM queue_jobs \
             WHERE ($1::text[] IS NULL OR queue = ANY($1)) \
               AND ($2::text[] IS NULL OR status = ANY($2::queue_job_status[]))",
        )
    }

    fn bind(&self, statement: &'static str) -> Query<'_, Postgres, PgArguments> {
        let statuses = self.statuses.as_ref();
        let statuses = statuses.map(|some| some.iter().map(|one| one.as_str()).collect::<Vec<_>>());
        sqlx::query(statement)
            .bind(self.queues.as_deref())
            .bind(statuses)
    }
}

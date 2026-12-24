//! PostgreSQL adapter for atomic DHT source-batch persistence.

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use bitmagnet_db::PgPool;
use bitmagnet_dht::Id20;
use sqlx::{Postgres, QueryBuilder};

use crate::batch_write::DhtBatchWriteError;
use crate::pg_save::{inserts, PgSaver};
use crate::{DhtSourceBatchWriter, DhtSourceWrite};

/// Maximum number of source rows emitted by one dynamic SQL statement.
pub(crate) const PG_DHT_SOURCE_WRITE_CHUNK_LIMIT: usize = 100;

const DHT_SOURCE: &str = "dht";
const UPSERT_PREFIX: &str = "\
INSERT INTO torrents_torrent_sources \
(source, info_hash, seeders, leechers, published_at, seen_count, created_at, updated_at) \
SELECT incoming.source, incoming.info_hash, incoming.seeders, incoming.leechers, \
NULL, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP \
FROM (";
const UPSERT_SUFFIX: &str = "\
) AS incoming(source, info_hash, seeders, leechers) \
WHERE EXISTS (SELECT 1 FROM torrents WHERE torrents.info_hash = incoming.info_hash) \
ON CONFLICT (info_hash, source) DO UPDATE SET \
seeders = EXCLUDED.seeders, \
leechers = EXCLUDED.leechers, \
published_at = EXCLUDED.published_at, \
updated_at = EXCLUDED.updated_at, \
seen_count = torrents_torrent_sources.seen_count + 1";

/// Why a batch is refused before PostgreSQL is asked.
#[derive(Debug, thiserror::Error)]
pub(crate) enum PgDhtSourceBatchWriterError {
    /// An info hash occurred more than once in the supposedly unique batch.
    #[error(
        "duplicate DHT source info hash {info_hash} at indexes {first_index} and {duplicate_index}"
    )]
    DuplicateInfoHash {
        info_hash: Id20,
        first_index: usize,
        duplicate_index: usize,
    },
    /// `seeders` or `leechers` does not fit PostgreSQL's signed `integer` type.
    #[error("DHT source {field} value {value} at index {source_index} exceeds PostgreSQL integer")]
    CountOutOfRange {
        source_index: usize,
        field: &'static str,
        value: u32,
    },
}

/// Saves each batch in one transaction of PostgreSQL.
///
/// - What PostgreSQL would refuse in the batch itself is an error before the transaction begins.
/// - A torrent that is not in the database is left out, and that is no error.
/// - A batch is not tried again, as each time counts as one more time that the torrent was seen. It has
///   a time limit.
/// - It is rejected if nothing of it can be saved, and its outcome is unknown if the `COMMIT` was not
///   answered.
/// - The rows are written in the order of their info hashes. So two writers with the same torrents wait
///   for each other and don't deadlock.
/// - They get the time of PostgreSQL, where Go sends its own.
///
/// Go: `runPersistSources` in `internal/dhtcrawler/persist.go`.
#[derive(Clone, Debug)]
#[must_use = "the adapter must be installed as a DHT source batch writer"]
pub struct PgDhtSourceBatchWriter {
    saver: PgSaver,
}

impl PgDhtSourceBatchWriter {
    /// Wrap an already configured, application-owned pool.
    pub const fn new(pool: PgPool) -> Self {
        Self {
            saver: PgSaver::new(pool),
        }
    }

    /// Gives up a batch after this long, instead of two minutes.
    pub fn with_limit(self, limit: Duration) -> Self {
        Self {
            saver: self.saver.with_limit(limit),
        }
    }
}

#[async_trait]
impl DhtSourceBatchWriter for PgDhtSourceBatchWriter {
    async fn write_batch(&self, sources: &[DhtSourceWrite]) -> Result<(), DhtBatchWriteError> {
        if sources.is_empty() {
            return Ok(());
        }
        let prepared = prepare_sources(sources).map_err(DhtBatchWriteError::rejected)?;
        let inserts = inserts(
            "torrents_torrent_sources",
            &prepared,
            PG_DHT_SOURCE_WRITE_CHUNK_LIMIT,
            build_upsert_query,
        );
        Ok(self.saver.save(inserts, &[]).await?)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PreparedSource {
    info_hash: Id20,
    seeders: i32,
    leechers: i32,
}

fn prepare_sources(
    sources: &[DhtSourceWrite],
) -> Result<Vec<PreparedSource>, PgDhtSourceBatchWriterError> {
    let mut first_indexes = HashMap::with_capacity(sources.len());
    let mut prepared = Vec::with_capacity(sources.len());
    for (source_index, source) in sources.iter().enumerate() {
        if let Some(first_index) = first_indexes.insert(source.info_hash, source_index) {
            return Err(PgDhtSourceBatchWriterError::DuplicateInfoHash {
                info_hash: source.info_hash,
                first_index,
                duplicate_index: source_index,
            });
        }
        let seeders = i32::try_from(source.seeders).map_err(|_| {
            PgDhtSourceBatchWriterError::CountOutOfRange {
                source_index,
                field: "seeders",
                value: source.seeders,
            }
        })?;
        let leechers = i32::try_from(source.leechers).map_err(|_| {
            PgDhtSourceBatchWriterError::CountOutOfRange {
                source_index,
                field: "leechers",
                value: source.leechers,
            }
        })?;
        prepared.push(PreparedSource {
            info_hash: source.info_hash,
            seeders,
            leechers,
        });
    }
    prepared.sort_unstable_by_key(|source| source.info_hash);
    Ok(prepared)
}

fn build_upsert_query(sources: &[PreparedSource]) -> QueryBuilder<Postgres> {
    debug_assert!(!sources.is_empty());
    debug_assert!(sources.len() <= PG_DHT_SOURCE_WRITE_CHUNK_LIMIT);
    let mut query = QueryBuilder::<Postgres>::new(UPSERT_PREFIX);
    query.push_values(sources, |mut row, source| {
        row.push_bind(DHT_SOURCE)
            .push_bind(source.info_hash.as_bytes().as_slice())
            .push_bind(source.seeders)
            .push_bind(source.leechers);
    });
    query.push(UPSERT_SUFFIX);
    query
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::Arc;

    use bitmagnet_db::BoundedError;
    use sqlx::postgres::PgPoolOptions;
    use sqlx::{Arguments, Execute, Type, TypeInfo};

    use super::*;
    use crate::pg_save::PgSaveError;

    fn id(value: usize) -> Id20 {
        let mut bytes = [0_u8; 20];
        bytes[12..].copy_from_slice(&(value as u64).to_be_bytes());
        Id20::from_slice(&bytes).unwrap()
    }

    fn source(value: usize) -> DhtSourceWrite {
        DhtSourceWrite {
            info_hash: id(value),
            seeders: u32::try_from(value).unwrap(),
            leechers: u32::try_from(value * 2).unwrap(),
        }
    }

    fn assert_send_sync<T: Send + Sync>() {}

    fn assert_send_future<F: Future + Send>(future: F) {
        drop(future);
    }

    fn typed_source<E: std::error::Error + 'static>(error: &DhtBatchWriteError) -> &E {
        let source = match error {
            DhtBatchWriteError::Rejected { source }
            | DhtBatchWriteError::OutcomeUnknown { source } => source,
        };
        source
            .downcast_ref()
            .expect("adapter preserves its typed source error")
    }

    fn inspect_query(sources: &[PreparedSource]) -> (String, usize, bool) {
        let mut builder = build_upsert_query(sources);
        let sql = builder.sql().as_str().to_owned();
        let mut query = builder.build().persistent(false);
        let persistent = Execute::persistent(&query);
        let arguments = query
            .take_arguments()
            .unwrap()
            .expect("QueryBuilder supplies arguments");
        (sql, arguments.len(), persistent)
    }

    #[test]
    fn prepared_order_sql_shape_argument_count_and_dynamic_statement_policy_are_exact() {
        let prepared = prepare_sources(&[source(2), source(1)]).unwrap();
        assert_eq!(
            prepared,
            [
                PreparedSource {
                    info_hash: id(1),
                    seeders: 1,
                    leechers: 2,
                },
                PreparedSource {
                    info_hash: id(2),
                    seeders: 2,
                    leechers: 4,
                },
            ]
        );
        let (sql, arguments, persistent) = inspect_query(&prepared);
        assert_eq!(arguments, 8);
        assert!(!persistent);
        assert_eq!(<&str as Type<Postgres>>::type_info().name(), "TEXT");
        assert_eq!(<&[u8] as Type<Postgres>>::type_info().name(), "BYTEA");
        assert_eq!(<i32 as Type<Postgres>>::type_info().name(), "INT4");
        assert_eq!(
            sql,
            "INSERT INTO torrents_torrent_sources (source, info_hash, seeders, leechers, published_at, seen_count, created_at, updated_at) SELECT incoming.source, incoming.info_hash, incoming.seeders, incoming.leechers, NULL, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP FROM (VALUES ($1, $2, $3, $4), ($5, $6, $7, $8)) AS incoming(source, info_hash, seeders, leechers) WHERE EXISTS (SELECT 1 FROM torrents WHERE torrents.info_hash = incoming.info_hash) ON CONFLICT (info_hash, source) DO UPDATE SET seeders = EXCLUDED.seeders, leechers = EXCLUDED.leechers, published_at = EXCLUDED.published_at, updated_at = EXCLUDED.updated_at, seen_count = torrents_torrent_sources.seen_count + 1"
        );
        assert_eq!(DHT_SOURCE, "dht");
        assert!(!sql.contains("RETURNING"));
        let updates = sql.split_once("DO UPDATE SET").unwrap().1;
        assert!(!updates.contains("created_at ="));
        assert!(!updates.contains("import_id"));
    }

    #[test]
    fn chunk_boundaries_never_exceed_one_hundred_and_reset_bind_numbers() {
        assert_eq!(PG_DHT_SOURCE_WRITE_CHUNK_LIMIT, 100);
        let prepared = prepare_sources(&(0..201).map(source).collect::<Vec<_>>()).unwrap();
        assert_eq!(
            prepared
                .chunks(PG_DHT_SOURCE_WRITE_CHUNK_LIMIT)
                .map(<[PreparedSource]>::len)
                .collect::<Vec<_>>(),
            [100, 100, 1]
        );
        for (chunk, expected_arguments) in prepared
            .chunks(PG_DHT_SOURCE_WRITE_CHUNK_LIMIT)
            .zip([400, 400, 4])
        {
            let (sql, arguments, persistent) = inspect_query(chunk);
            assert_eq!(arguments, expected_arguments);
            assert!(sql.contains(&format!("${expected_arguments}")));
            assert!(!sql.contains(&format!("${}", expected_arguments + 1)));
            assert!(!persistent);
        }
        assert_eq!(prepared[99].info_hash, id(99));
        assert_eq!(prepared[100].info_hash, id(100));
        assert_eq!(prepared[200].info_hash, id(200));
    }

    #[test]
    fn duplicate_and_both_postgres_integer_bounds_are_rejected_with_context() {
        let duplicate = prepare_sources(&[source(7), source(8), source(7)]).unwrap_err();
        assert!(matches!(
            duplicate,
            PgDhtSourceBatchWriterError::DuplicateInfoHash {
                info_hash,
                first_index: 0,
                duplicate_index: 2,
            } if info_hash == id(7)
        ));

        let too_large = i32::MAX as u32 + 1;
        for (field, input) in [
            (
                "seeders",
                DhtSourceWrite {
                    seeders: too_large,
                    ..source(1)
                },
            ),
            (
                "leechers",
                DhtSourceWrite {
                    leechers: too_large,
                    ..source(2)
                },
            ),
        ] {
            assert!(matches!(
                prepare_sources(&[source(0), input]),
                Err(PgDhtSourceBatchWriterError::CountOutOfRange {
                    source_index: 1,
                    field: actual_field,
                    value,
                }) if actual_field == field && value == too_large
            ));
        }
        let maximum = DhtSourceWrite {
            seeders: i32::MAX as u32,
            leechers: i32::MAX as u32,
            ..source(3)
        };
        assert_eq!(
            prepare_sources(&[maximum]).unwrap()[0],
            PreparedSource {
                info_hash: id(3),
                seeders: i32::MAX,
                leechers: i32::MAX,
            }
        );
    }

    #[tokio::test]
    async fn empty_short_circuits_and_validation_precedes_begin_on_closed_pool() {
        assert_send_sync::<PgDhtSourceBatchWriter>();
        assert_send_sync::<PgDhtSourceBatchWriterError>();
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://postgres@127.0.0.1:1/unused")
            .unwrap();
        let adapter = PgDhtSourceBatchWriter::new(pool.clone());
        let object: Arc<dyn DhtSourceBatchWriter> = Arc::new(adapter.clone());
        let one = [source(1)];
        assert_send_future(object.write_batch(&one));

        pool.close().await;
        DhtSourceBatchWriter::write_batch(&adapter, &[])
            .await
            .unwrap();

        let duplicate =
            DhtSourceBatchWriter::write_batch(&adapter, &[source(4), source(5), source(4)])
                .await
                .unwrap_err();
        assert!(matches!(&duplicate, DhtBatchWriteError::Rejected { .. }));
        assert!(matches!(
            typed_source::<PgDhtSourceBatchWriterError>(&duplicate),
            PgDhtSourceBatchWriterError::DuplicateInfoHash { .. }
        ));

        for invalid in [
            DhtSourceWrite {
                seeders: i32::MAX as u32 + 1,
                ..source(6)
            },
            DhtSourceWrite {
                leechers: i32::MAX as u32 + 1,
                ..source(7)
            },
        ] {
            let count = DhtSourceBatchWriter::write_batch(&adapter, &[invalid])
                .await
                .unwrap_err();
            assert!(matches!(&count, DhtBatchWriteError::Rejected { .. }));
            assert!(matches!(
                typed_source::<PgDhtSourceBatchWriterError>(&count),
                PgDhtSourceBatchWriterError::CountOutOfRange { .. }
            ));
        }

        let begin = object.write_batch(&one).await.unwrap_err();
        assert!(matches!(&begin, DhtBatchWriteError::Rejected { .. }));
        assert!(matches!(
            typed_source::<PgSaveError>(&begin),
            PgSaveError::Begin(BoundedError::Database(sqlx::Error::PoolClosed))
        ));
    }
}

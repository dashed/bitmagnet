//! PostgreSQL adapter for atomic DHT source-batch persistence.

use std::collections::{HashMap, HashSet};

use async_trait::async_trait;
use bitmagnet_db::PgPool;
use bitmagnet_dht::Id20;
use sqlx::{Postgres, QueryBuilder, Row as _};

use crate::batch_write::{DhtBatchWriteError, DhtBatchWriter};
use crate::pg_save::{Insert, PgSaveLimits, PgSaver};
use crate::DhtSourceWrite;

const TABLE: &str = "torrents_torrent_sources";
// The three lists follow: the info hashes, the seeders and the leechers.
const UPSERT_PREFIX: &str = "\
INSERT INTO torrents_torrent_sources \
(source, info_hash, seeders, leechers, published_at, seen_count, created_at, updated_at) \
SELECT 'dht', incoming.info_hash, incoming.seeders, incoming.leechers, \
NULL, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP \
FROM unnest(";
// `FOR KEY SHARE` locks each torrent against a deletion, and waits for one that has begun. `ORDER BY` has
// PostgreSQL look for all of them before it writes the first row, and then write in this order.
const UPSERT_SUFFIX: &str = "\
) AS incoming(info_hash, seeders, leechers) \
WHERE EXISTS (SELECT FROM torrents WHERE torrents.info_hash = incoming.info_hash FOR KEY SHARE) \
ORDER BY incoming.info_hash \
ON CONFLICT (info_hash, source) DO UPDATE SET \
seeders = EXCLUDED.seeders, \
leechers = EXCLUDED.leechers, \
published_at = EXCLUDED.published_at, \
updated_at = EXCLUDED.updated_at, \
seen_count = torrents_torrent_sources.seen_count + 1 \
RETURNING info_hash";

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
/// - A torrent that is not in the database is left out, also one that is deleted meanwhile. The answer
///   names it, and the others are saved.
/// - All torrents are locked before the first row is written. So a save that waits for a deletion has
///   nothing yet that the deletion could wait for, and what is saved belongs to a torrent.
/// - Each call is one try, with the limits of [`PgSaveLimits`]. A batch that is saved twice counts each of
///   its torrents as seen twice.
/// - The torrents are locked and the rows are written in the order of the info hashes. So two writers with
///   the same torrents wait for each other and don't deadlock.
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
    pub fn new(pool: PgPool) -> Self {
        Self {
            saver: PgSaver::new(pool),
        }
    }

    pub fn with_limits(self, limits: PgSaveLimits) -> Self {
        Self {
            saver: self.saver.with_limits(limits),
        }
    }
}

#[async_trait]
impl DhtBatchWriter<Vec<DhtSourceWrite>> for PgDhtSourceBatchWriter {
    async fn write_batch(
        &self,
        sources: &Vec<DhtSourceWrite>,
    ) -> Result<Vec<Id20>, DhtBatchWriteError> {
        if sources.is_empty() {
            return Ok(vec![]);
        }
        let prepared = prepare_sources(sources).map_err(DhtBatchWriteError::rejected)?;
        let insert = Insert {
            table: TABLE,
            rows: 0..prepared.len(),
            query: build_upsert_query(&prepared),
        };
        let saved = self.saver.save_at_once(insert).await?;
        let saved: HashSet<&[u8]> = saved.iter().map(|row| row.get("info_hash")).collect();
        let torrents = prepared.iter().map(|source| source.info_hash);
        Ok(torrents
            .filter(|torrent| !saved.contains(torrent.as_bytes().as_slice()))
            .collect())
    }

    async fn can_save(&self) -> bool {
        self.saver.can_save().await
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
    let of = |number: fn(&PreparedSource) -> i32| sources.iter().map(number).collect::<Vec<_>>();
    let torrents: Vec<_> = sources
        .iter()
        .map(|one| one.info_hash.as_bytes().to_vec())
        .collect();
    let mut query = QueryBuilder::<Postgres>::new(UPSERT_PREFIX);
    query.push_bind(torrents).push("::bytea[], ");
    query.push_bind(of(|one| one.seeders)).push("::integer[], ");
    query.push_bind(of(|one| one.leechers)).push("::integer[]");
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
    use crate::DhtSourceBatchWriter;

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
        let (DhtBatchWriteError::Busy { source }
        | DhtBatchWriteError::Rejected { source }
        | DhtBatchWriteError::TooMuch { source }
        | DhtBatchWriteError::Failed { source }
        | DhtBatchWriteError::OutcomeUnknown { source }) = error;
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
    fn the_statement_is_exact_and_gets_its_rows_in_order() {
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
        // However many rows there are.
        assert_eq!(arguments, 3);
        assert!(!persistent);
        assert_eq!(
            <Vec<Vec<u8>> as Type<Postgres>>::type_info().name(),
            "BYTEA[]"
        );
        assert_eq!(<Vec<i32> as Type<Postgres>>::type_info().name(), "INT4[]");
        assert_eq!(
            sql,
            "INSERT INTO torrents_torrent_sources (source, info_hash, seeders, leechers, published_at, seen_count, created_at, updated_at) SELECT 'dht', incoming.info_hash, incoming.seeders, incoming.leechers, NULL, 1, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP FROM unnest($1::bytea[], $2::integer[], $3::integer[]) AS incoming(info_hash, seeders, leechers) WHERE EXISTS (SELECT FROM torrents WHERE torrents.info_hash = incoming.info_hash FOR KEY SHARE) ORDER BY incoming.info_hash ON CONFLICT (info_hash, source) DO UPDATE SET seeders = EXCLUDED.seeders, leechers = EXCLUDED.leechers, published_at = EXCLUDED.published_at, updated_at = EXCLUDED.updated_at, seen_count = torrents_torrent_sources.seen_count + 1 RETURNING info_hash"
        );
        let updates = sql.split_once("DO UPDATE SET").unwrap().1;
        assert!(!updates.contains("created_at ="));
        assert!(!updates.contains("import_id"));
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
        let object: Arc<DhtSourceBatchWriter> = Arc::new(adapter.clone());
        let one = vec![source(1)];
        assert_send_future(object.write_batch(&one));

        pool.close().await;
        adapter.write_batch(&vec![]).await.unwrap();
        assert!(!adapter.can_save().await);

        let duplicate = adapter
            .write_batch(&vec![source(4), source(5), source(4)])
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
            let count = adapter.write_batch(&vec![invalid]).await.unwrap_err();
            assert!(matches!(&count, DhtBatchWriteError::Rejected { .. }));
            assert!(matches!(
                typed_source::<PgDhtSourceBatchWriterError>(&count),
                PgDhtSourceBatchWriterError::CountOutOfRange { .. }
            ));
        }

        let begin = object.write_batch(&one).await.unwrap_err();
        assert!(matches!(&begin, DhtBatchWriteError::Busy { .. }));
        assert!(matches!(
            typed_source::<PgSaveError>(&begin),
            PgSaveError::Begin(BoundedError::Database(sqlx::Error::PoolClosed))
        ));
    }
}

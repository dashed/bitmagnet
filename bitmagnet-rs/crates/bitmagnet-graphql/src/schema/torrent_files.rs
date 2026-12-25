//! The `torrent.files` field, on what the service reads.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use async_graphql::{Error, MaybeUndefined, Result};
use bitmagnet_model::{BlobFile, InfoHash};
use bitmagnet_service::catalog::Catalog;

use super::enums::TorrentFilesOrderByField;
use super::inputs::TorrentFilesQueryInput;
use super::objects::{TorrentFile, TorrentFilesQueryResult};
use super::scalars::{DateTime, Hash20};
use super::search_resolvers::parse_file_type_from_extension;

const DEFAULT_LIMIT: u32 = 10;
const ZERO_DATETIME: &str = "0001-01-01T00:00:00Z";
/// Without a list of torrents, Go reads all that it has. This server wants one, and a short one.
const MOST_INFO_HASHES: usize = 32;
/// The most files of one request, which are all in memory at once.
const MOST_FILES: usize = 300_000;

pub(super) async fn resolve(
    catalog: &Catalog,
    input: TorrentFilesQueryInput,
) -> Result<TorrentFilesQueryResult> {
    let info_hashes = parse_hashes(input.info_hashes)?;
    let limit = u64::from(optional_nonnegative(&input.limit, "limit")?.unwrap_or(DEFAULT_LIMIT));
    let page = optional_nonnegative(&input.page, "page")?.map(u64::from);
    let explicit_offset = u64::from(optional_nonnegative(&input.offset, "offset")?.unwrap_or(0));
    let offset = page
        .filter(|value| *value > 0)
        .unwrap_or(1)
        .checked_sub(1)
        .and_then(|page| page.checked_mul(limit))
        .and_then(|page_offset| page_offset.checked_add(explicit_offset))
        .ok_or_else(|| Error::new("page window exceeds supported range"))?;

    let mut files = Vec::new();
    for info_hash in info_hashes {
        // All of them, as they are sorted with those of the other torrents.
        let list = catalog.files(info_hash, |stored| stored.files).await;
        let Some(list) = list.map_err(|error| Error::new(error.to_string()))? else {
            continue;
        };
        files.extend(list.into_iter().map(|file| map_file(info_hash, file)));
        if files.len() > MOST_FILES {
            return Err(Error::new(
                "these torrents have too many files to list them",
            ));
        }
    }

    sort_files(&mut files, input.order_by.as_deref());
    let total = files.len();
    let start = usize::try_from(offset).unwrap_or(total).min(total);
    let end = start
        .saturating_add(usize::try_from(limit).unwrap_or(usize::MAX))
        .min(total);
    let items = files.drain(start..end).collect();
    let total_count = input.total_count.value().copied().unwrap_or(false);
    let has_next_page = input.has_next_page.value().copied().unwrap_or(false) && end < total;

    Ok(TorrentFilesQueryResult {
        has_next_page: Some(has_next_page),
        items,
        total_count: if total_count {
            i64::try_from(total).unwrap_or(i64::MAX)
        } else {
            0
        },
    })
}

fn map_file(info_hash: InfoHash, file: BlobFile) -> TorrentFile {
    let extension = Some(file.extension).filter(|extension| !extension.is_empty());
    TorrentFile {
        created_at: DateTime(ZERO_DATETIME.to_owned()),
        file_type: extension
            .as_deref()
            .and_then(parse_file_type_from_extension),
        extension,
        index: i64::from(file.index),
        info_hash: Hash20(info_hash.to_string()),
        path: file.path,
        size: i64::try_from(file.size).unwrap_or(i64::MAX),
        updated_at: DateTime(ZERO_DATETIME.to_owned()),
    }
}

fn parse_hashes(raw: Option<Vec<Hash20>>) -> Result<BTreeSet<InfoHash>> {
    let raw = raw.ok_or_else(|| Error::new("torrent.files infoHashes must be provided"))?;
    if raw.is_empty() {
        return Err(Error::new("torrent.files infoHashes must not be empty"));
    }
    if raw.len() > MOST_INFO_HASHES {
        return Err(Error::new(format!(
            "torrent.files infoHashes has {} entries, above the limit {MOST_INFO_HASHES}",
            raw.len()
        )));
    }
    raw.into_iter()
        .map(|hash| {
            hash.0
                .parse::<InfoHash>()
                .map_err(|error| Error::new(format!("invalid Hash20: {error}")))
        })
        .collect()
}

fn optional_nonnegative(value: &MaybeUndefined<i32>, field: &str) -> Result<Option<u32>> {
    value
        .value()
        .map(|value| {
            u32::try_from(*value).map_err(|_| Error::new(format!("{field} must be non-negative")))
        })
        .transpose()
}

fn sort_files(
    files: &mut [TorrentFile],
    order_by: Option<&[super::inputs::TorrentFilesOrderByInput]>,
) {
    files.sort_by(|left, right| {
        let Some(order_by) = order_by.filter(|order_by| !order_by.is_empty()) else {
            return left.path.cmp(&right.path);
        };
        for order in order_by {
            let ordering = match order.field {
                TorrentFilesOrderByField::Extension => left.extension.cmp(&right.extension),
                TorrentFilesOrderByField::Index => left.index.cmp(&right.index),
                TorrentFilesOrderByField::Path => left.path.cmp(&right.path),
                TorrentFilesOrderByField::Size => left.size.cmp(&right.size),
            };
            if ordering != Ordering::Equal {
                return if order.descending.value().copied().unwrap_or(false) {
                    ordering.reverse()
                } else {
                    ordering
                };
            }
        }
        Ordering::Equal
    });
}

#[cfg(test)]
mod tests {
    use async_graphql::EmptySubscription;
    use bitmagnet_db::PgPool;

    use super::*;
    use crate::schema::roots::{Mutation, Query};

    #[tokio::test]
    async fn rejects_absent_empty_and_oversized_hash_lists() {
        let pool = PgPool::connect_lazy("postgres://127.0.0.1:1/nothing").expect("a valid address");
        let schema = async_graphql::Schema::build(Query, Mutation, EmptySubscription)
            .data(Catalog::new(pool, std::time::Duration::from_secs(1)))
            .finish();
        let many = ["\"0123456789abcdef0123456789abcdef01234567\""; MOST_INFO_HASHES + 1];
        for (input, message) in [
            ("{}".to_owned(), "infoHashes must be provided"),
            (
                "{ infoHashes: [] }".to_owned(),
                "infoHashes must not be empty",
            ),
            (
                format!("{{ infoHashes: [{}] }}", many.join(",")),
                "above the limit",
            ),
        ] {
            let query = format!("{{ torrent {{ files(input: {input}) {{ totalCount }} }} }}");
            let response = schema.execute(query).await;
            assert_eq!(response.errors.len(), 1);
            assert!(
                response.errors[0].message.contains(message),
                "expected {message:?}, got {:?}",
                response.errors
            );
        }
    }
}

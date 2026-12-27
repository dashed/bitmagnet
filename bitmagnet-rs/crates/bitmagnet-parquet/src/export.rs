//! Reads torrents from PostgreSQL, writes them to the files of a generation, and publishes it.

use std::path::Path;

use anyhow::{Context, Result};
use bitmagnet_db::{stream_changed_torrents, stream_torrents_with_files, PgPool};

use crate::duck::SortLimits;
use crate::fact::SortMode;
#[cfg(any(test, feature = "duckdb-sort"))]
use crate::generation::artifact;
use crate::generation::{Kind, Layout};
use crate::publish::{Change, Draft};
pub use crate::sinks::{BuildStats, Sinks};

/// Sorts the fact file of a draft by extension and size, on disk as far as it does not fit in
/// memory. Readers then skip most row groups, which makes a query for one extension many times
/// faster.
#[cfg(feature = "duckdb-sort")]
fn sort_on_disk(dir: &Path, limits: SortLimits) -> Result<()> {
    let fact = dir.join(artifact::FACT);
    let sorted = dir.join("sorted.parquet");
    crate::duck::with_duckdb(dir, limits, |duckdb| {
        let sort = format!(
            "COPY (SELECT info_hash, file_index, path, extension, size, is_padding \
             FROM read_parquet('{}') ORDER BY extension, size) \
             TO '{}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 1000000);",
            crate::duck::text_of(&fact),
            crate::duck::text_of(&sorted),
        );
        duckdb.execute_batch(&sort).context("sorting the files")
    })?;
    #[allow(clippy::disallowed_methods)] // Nothing leads to a draft.
    std::fs::rename(&sorted, &fact).context("replacing the unsorted file")
}

#[cfg(not(feature = "duckdb-sort"))]
fn sort_on_disk(_: &Path, _: SortLimits) -> Result<()> {
    anyhow::bail!("`--sort external` needs a build with the `duckdb-sort` feature")
}

/// A row gets its time when it is written, and can be seen only after its transaction has
/// committed. So a command reads the changes up to this many seconds ago: whatever has an
/// earlier time can be seen by then, if no transaction takes longer.
pub const CARVE_LAG_SECS: i64 = 30;

/// The changes of `(since, until]`: every torrent that was written and still exists, with its
/// files, and those in `deleted`.
pub(crate) async fn changes(
    pool: &PgPool,
    dir: &Path,
    since: i64,
    until: i64,
    deleted: &[String],
    page_size: i64,
) -> Result<Sinks> {
    let mut sinks = Sinks::create(dir, SortMode::InMemory, true)?;
    let mut cursor = None;
    loop {
        let page = stream_changed_torrents(pool, since, until, cursor.as_ref(), page_size)
            .await
            .context("reading changed torrents")?;
        let Some(last) = page.last() else {
            break;
        };
        cursor = Some(last.info_hash);
        for row in &page {
            sinks.push_torrent(&row.info_hash.to_string(), row.files())?;
        }
    }
    for hash in deleted {
        sinks.push_deleted(hash)?;
    }
    Ok(sinks)
}

/// Publishes a delta with everything that has changed between `since`, where the segments end,
/// and `until`. It replaces the one before, so running it again does no harm.
pub async fn run_delta(
    pool: &PgPool,
    layout: &Layout,
    since: i64,
    until: i64,
    deleted: &[String],
    page_size: i64,
) -> Result<BuildStats> {
    let draft = layout.draft(Kind::Delta)?;
    let sinks = changes(pool, draft.dir(), since, until, deleted, page_size).await?;
    let stats = sinks.finish(draft.dir())?;
    let delta = draft.finish()?;
    layout.publish(Change::Delta { delta, until })?;
    Ok(stats)
}

/// Builds a new base out of every torrent in PostgreSQL. `until` is a time before it began to
/// read, by at least [`CARVE_LAG_SECS`]. Whatever was there before may be damaged.
pub async fn run_compaction(
    pool: &PgPool,
    layout: &Layout,
    until: i64,
    sort: SortMode,
    page_size: i64,
) -> Result<BuildStats> {
    let draft = layout.draft(Kind::Base)?;
    let mut sinks = Sinks::create(draft.dir(), sort, false)?;
    let mut cursor = None;
    loop {
        let page = stream_torrents_with_files(pool, cursor.as_ref(), page_size)
            .await
            .context("reading torrents")?;
        let Some(last) = page.last() else {
            break;
        };
        cursor = Some(last.info_hash);
        for row in &page {
            sinks.push_torrent(&row.info_hash.to_string(), row.files())?;
        }
    }
    publish_base(layout, draft, sinks, until, sort)
}

/// Builds a base without a database, out of lines `info_hash|files_count|blob` in hexadecimal.
/// Only a tree that no other command has written to takes it.
pub fn run_from_hex(layout: &Layout, input: &Path, sort: SortMode) -> Result<BuildStats> {
    let draft = layout.draft(Kind::Base)?;
    let mut sinks = Sinks::create(draft.dir(), sort, false)?;
    let text =
        std::fs::read_to_string(input).with_context(|| format!("reading {}", input.display()))?;
    for line in text.lines() {
        let mut fields = line.splitn(3, '|');
        let (Some(hash), Some(blob)) = (fields.next(), fields.nth(1)) else {
            continue;
        };
        if !blob.is_empty() {
            let blob = hex::decode(blob).context("a blob is not hexadecimal")?;
            sinks.push_torrent(hash, bitmagnet_model::deserialize_files(&blob))?;
        }
    }
    publish_base(layout, draft, sinks, 0, sort)
}

fn publish_base(
    layout: &Layout,
    draft: Draft,
    sinks: Sinks,
    until: i64,
    sort: SortMode,
) -> Result<BuildStats> {
    let stats = sinks.finish(draft.dir())?;
    if let SortMode::External(limits) = sort {
        sort_on_disk(draft.dir(), limits)?;
    }
    let base = draft.finish()?;
    layout.publish(Change::Rebuild { base, until })?;
    Ok(stats)
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests {
    use super::*;
    use bitmagnet_model::{serialize_files, BlobFile};

    fn files(exts: &[(&str, u64)]) -> Vec<BlobFile> {
        exts.iter()
            .enumerate()
            .map(|(i, (path, size))| BlobFile {
                index: i as u32,
                path: (*path).to_owned(),
                extension: "ignored".to_owned(),
                size: *size,
            })
            .collect()
    }

    #[test]
    fn base_sinks_produce_all_artifacts_and_count() {
        let temporary = tempfile::tempdir().unwrap();
        let d = temporary.path();
        let mut s = Sinks::create(d, SortMode::InMemory, false).unwrap();
        s.push_torrent(
            "aa",
            Ok(files(&[("a.mkv", 10), ("b.mkv", 20), ("c.srt", 1)])),
        )
        .unwrap();
        s.push_torrent("bb", Ok(files(&[("d.avi", 5)]))).unwrap();
        let stats = s.finish(d).unwrap();
        assert_eq!(stats.decode.torrents_ok, 2);
        assert_eq!(stats.fact_rows, 4);
        // distinct extensions: mkv, srt, avi
        assert_eq!(stats.agg_ext_rows, 3);
        // per-(torrent,ext): aa->{mkv,srt}=2, bb->{avi}=1 => 3
        assert_eq!(stats.agg_torrent_ext_rows, 3);
        assert_eq!(stats.tombstones, 0);
        assert!(stats.is_clean());
        assert!(d.join(artifact::FACT).exists());
        assert!(d.join(artifact::AGG_EXT).exists());
        assert!(d.join(artifact::AGG_TORRENT_EXT).exists());
        assert!(!d.join(artifact::TOMBSTONES).exists());
    }

    #[test]
    fn decode_error_is_counted_not_fatal() {
        let temporary = tempfile::tempdir().unwrap();
        let d = temporary.path();
        let mut s = Sinks::create(d, SortMode::None, false).unwrap();
        s.push_torrent("aa", Ok(files(&[("a.mkv", 1)]))).unwrap();
        s.push_torrent("bb", bitmagnet_model::deserialize_files(b"garbage"))
            .unwrap();
        let stats = s.finish(d).unwrap();
        assert_eq!(stats.decode.torrents_ok, 1);
        assert_eq!(stats.decode.decode_errors, 1);
        assert!(!stats.is_clean()); // V3 would FAIL — surfaced, not hidden
    }

    #[test]
    fn delta_tombstones_changed_and_deleted() {
        let temporary = tempfile::tempdir().unwrap();
        let d = temporary.path();
        let mut s = Sinks::create(d, SortMode::InMemory, true).unwrap();
        // changed torrent: tombstone + fact rows
        s.push_torrent("aa", Ok(files(&[("a.mkv", 10)]))).unwrap();
        // deleted torrent: tombstone only, no fact rows
        s.push_deleted("bb").unwrap();
        let stats = s.finish(d).unwrap();
        assert_eq!(stats.fact_rows, 1);
        assert_eq!(stats.tombstones, 2);
        assert!(d.join(artifact::TOMBSTONES).exists());
    }

    #[cfg(feature = "duckdb-sort")]
    #[test]
    fn external_sort_orders_ext_size_nulls_last_and_keeps_columns() {
        use arrow::array::Array;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let temporary = tempfile::tempdir().unwrap();
        let d = temporary.path();
        let mut s = Sinks::create(d, SortMode::External(SortLimits::default()), false).unwrap();
        // Arrival order deliberately unsorted; includes a NULL-ext and a pad.
        s.push_torrent("aa", Ok(files(&[("z.srt", 5), ("a.mkv", 9), ("noext", 1)])))
            .unwrap();
        s.push_torrent("bb", Ok(files(&[("b.mkv", 3), (".pad/7", 7)])))
            .unwrap();
        let stats = s.finish(d).unwrap();
        assert_eq!(stats.fact_rows, 5);
        sort_on_disk(d).unwrap();

        let f = std::fs::File::open(d.join(artifact::FACT)).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(f).unwrap();
        assert_eq!(
            reader.schema().fields().len(),
            6,
            "all columns incl. is_padding survive the sort"
        );
        let mut rows: Vec<(Option<String>, u64)> = Vec::new();
        for batch in reader.build().unwrap() {
            let batch = batch.unwrap();
            let ext = batch
                .column(3)
                .as_any()
                .downcast_ref::<arrow::array::StringArray>()
                .unwrap();
            let size = batch
                .column(4)
                .as_any()
                .downcast_ref::<arrow::array::UInt64Array>()
                .unwrap();
            for i in 0..batch.num_rows() {
                rows.push((
                    (!ext.is_null(i)).then(|| ext.value(i).to_owned()),
                    size.value(i),
                ));
            }
        }
        assert_eq!(rows.len(), 5);
        // (extension ASC NULLS LAST, size ASC) — matches opt_ext_cmp/InMemory.
        let expected = vec![
            (Some("mkv".to_owned()), 3),
            (Some("mkv".to_owned()), 9),
            (Some("srt".to_owned()), 5),
            (None, 1),
            (None, 7),
        ];
        assert_eq!(rows, expected);
    }

    #[test]
    fn blob_round_trip_through_sinks() {
        // Tie the real blob serializer to the export path.
        let blob = serialize_files(&files(&[("x.mkv", 7)])).unwrap();
        let decoded = bitmagnet_model::deserialize_files(&blob);
        let temporary = tempfile::tempdir().unwrap();
        let d = temporary.path();
        let mut s = Sinks::create(d, SortMode::None, false).unwrap();
        s.push_torrent("aa", decoded).unwrap();
        let stats = s.finish(d).unwrap();
        assert_eq!(stats.fact_rows, 1);
    }
}

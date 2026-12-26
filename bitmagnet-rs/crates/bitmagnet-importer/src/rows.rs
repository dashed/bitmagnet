//! What a group of items writes, one statement for each table.
//!
//! The functions are in the order in which every writer of a torrent takes its locks (#239), and each
//! statement has its rows in the order of their keys. So two imports, or an import and the crawler, wait
//! for each other and never in a circle.
//!
//! A row is written only if it is new or differs. What was written asks for a job, so an import that is
//! sent again asks for none.

use std::collections::{BTreeMap, BTreeSet};

use bitmagnet_db::{BoundedError, OpenTransaction, SaveError};
use bitmagnet_queue::{
    ensure_jobs_statement, process_torrent_job, ProcessTorrentParams, ProtocolId, QueueJobOptions,
};
use chrono::{DateTime, Utc};
use sqlx::Row as _;

use crate::{Hint, Item};

/// After the torrents that the crawler finds, and before a batch that somebody asks for.
const PRIORITY: i32 = 20;

type InfoHash = [u8; 20];

/// The rows of a group, each key once.
pub(crate) struct Rows<'a> {
    /// The first item of a torrent has it, since one that is there keeps its row.
    torrents: BTreeMap<InfoHash, &'a Item>,
    /// The last hint of a torrent.
    hints: BTreeMap<InfoHash, &'a Hint>,
    /// The last entry of a source for a torrent, with its date.
    links: BTreeMap<(&'a str, InfoHash), Option<DateTime<Utc>>>,
}

impl<'a> Rows<'a> {
    pub(crate) fn of(items: impl IntoIterator<Item = &'a Item>) -> Self {
        let mut rows = Self {
            torrents: BTreeMap::new(),
            hints: BTreeMap::new(),
            links: BTreeMap::new(),
        };
        for item in items {
            rows.torrents.entry(item.info_hash).or_insert(item);
            if let Some(hint) = &item.hint {
                rows.hints.insert(item.info_hash, hint);
            }
            let link = (item.source.as_str(), item.info_hash);
            rows.links.insert(link, item.published_at);
        }
        rows
    }

    /// Makes sure that each source has a row.
    pub(crate) async fn name_sources(&self, mut tx: OpenTransaction<'_>) -> sqlx::Result<()> {
        let names: BTreeSet<&str> = self.links.keys().map(|(source, _)| *source).collect();
        sqlx::query(
            "INSERT INTO torrent_sources (key, name, created_at, updated_at) \
             SELECT key, key, now(), now() \
             FROM unnest($1::text[]) AS new (key) \
             ORDER BY key \
             ON CONFLICT DO NOTHING",
        )
        .bind(Vec::from_iter(names))
        .execute(&mut *tx)
        .await?;
        Ok(())
    }

    /// Saves the torrents that are new, and locks all of them. Gives out the new ones.
    ///
    /// The update never happens, but PostgreSQL locks the row for it. Looking first and inserting then
    /// could end in a deadlock.
    pub(crate) async fn hold_torrents(
        &self,
        tx: OpenTransaction<'_>,
    ) -> sqlx::Result<BTreeSet<InfoHash>> {
        let torrents = || self.torrents.values();
        let query = sqlx::query(
            "INSERT INTO torrents \
               (info_hash, name, size, private, files_status, created_at, updated_at) \
             SELECT info_hash, name, size, private, 'no_info', now(), now() \
             FROM unnest($1::bytea[], $2::text[], $3::bigint[], $4::boolean[]) \
               AS new (info_hash, name, size, private) \
             ORDER BY info_hash \
             ON CONFLICT (info_hash) DO UPDATE SET updated_at = torrents.updated_at WHERE false \
             RETURNING info_hash",
        )
        .bind(Vec::from_iter(
            self.torrents.keys().map(<[u8; 20]>::as_slice),
        ))
        .bind(Vec::from_iter(torrents().map(|item| item.name.as_str())))
        .bind(Vec::from_iter(torrents().map(|item| item.size)))
        .bind(Vec::from_iter(torrents().map(|item| item.private)));
        written(query, tx).await
    }

    /// Saves the hints that are new or differ, and gives out their torrents.
    ///
    /// A line has no languages. They are written as an empty list, as Go's importer does, so that its
    /// hints don't count as different.
    pub(crate) async fn save_hints(
        &self,
        tx: OpenTransaction<'_>,
    ) -> sqlx::Result<BTreeSet<InfoHash>> {
        if self.hints.is_empty() {
            return Ok(BTreeSet::new());
        }
        let hints = || self.hints.values();
        macro_rules! texts {
            ($hint:ident => $text:expr) => {
                Vec::<Option<&str>>::from_iter(hints().map(|$hint| $text))
            };
        }
        let query = sqlx::query(
            "INSERT INTO torrent_hints AS old \
               (info_hash, content_type, content_source, content_id, title, release_year, \
                languages, episodes, video_resolution, video_source, video_codec, video_3d, \
                video_modifier, release_group, created_at, updated_at) \
             SELECT info_hash, content_type, content_source, content_id, title, release_year, \
               '[]', episodes::jsonb, video_resolution, video_source, video_codec, video_3d, \
               video_modifier, release_group, now(), now() \
             FROM unnest($1::bytea[], $2::text[], $3::text[], $4::text[], $5::text[], $6::int[], \
                 $7::text[], $8::text[], $9::text[], $10::text[], $11::text[], $12::text[], \
                 $13::text[]) \
               AS new (info_hash, content_type, content_source, content_id, title, release_year, \
                 episodes, video_resolution, video_source, video_codec, video_3d, video_modifier, \
                 release_group) \
             ORDER BY info_hash \
             ON CONFLICT (info_hash) DO UPDATE SET \
               content_type = EXCLUDED.content_type, \
               content_source = EXCLUDED.content_source, \
               content_id = EXCLUDED.content_id, \
               title = EXCLUDED.title, \
               release_year = EXCLUDED.release_year, \
               languages = EXCLUDED.languages, \
               episodes = EXCLUDED.episodes, \
               video_resolution = EXCLUDED.video_resolution, \
               video_source = EXCLUDED.video_source, \
               video_codec = EXCLUDED.video_codec, \
               video_3d = EXCLUDED.video_3d, \
               video_modifier = EXCLUDED.video_modifier, \
               release_group = EXCLUDED.release_group, \
               updated_at = EXCLUDED.updated_at \
             WHERE (old.content_type, old.content_source, old.content_id, old.title, \
                 old.release_year, old.languages, old.episodes, old.video_resolution, \
                 old.video_source, old.video_codec, old.video_3d, old.video_modifier, \
                 old.release_group) \
               IS DISTINCT FROM (EXCLUDED.content_type, EXCLUDED.content_source, \
                 EXCLUDED.content_id, EXCLUDED.title, EXCLUDED.release_year, EXCLUDED.languages, \
                 EXCLUDED.episodes, EXCLUDED.video_resolution, EXCLUDED.video_source, \
                 EXCLUDED.video_codec, EXCLUDED.video_3d, EXCLUDED.video_modifier, \
                 EXCLUDED.release_group) \
             RETURNING info_hash",
        )
        .bind(Vec::from_iter(self.hints.keys().map(<[u8; 20]>::as_slice)))
        .bind(texts!(hint => Some(hint.content_type.as_str())))
        .bind(texts!(hint => hint.content_source.as_deref()))
        .bind(texts!(hint => hint.content_id.as_deref()))
        .bind(texts!(hint => hint.title.as_deref()))
        .bind(Vec::from_iter(
            hints().map(|hint| hint.release_year.map(i32::from)),
        ))
        .bind(texts!(hint => hint.episodes.as_deref()))
        .bind(texts!(hint => hint.video_resolution.map(|value| value.as_str())))
        .bind(texts!(hint => hint.video_source.map(|value| value.as_str())))
        .bind(texts!(hint => hint.video_codec.map(|value| value.as_str())))
        .bind(texts!(hint => hint.video_3d.map(|value| value.as_str())))
        .bind(texts!(hint => hint.video_modifier.map(|value| value.as_str())))
        .bind(texts!(hint => hint.release_group.as_deref()));
        written(query, tx).await
    }

    /// Saves what the sources say of the torrents, if it is new or its date differs, and gives out their
    /// torrents. `import` is the import that has written a row last.
    pub(crate) async fn save_links(
        &self,
        tx: OpenTransaction<'_>,
        import: &str,
    ) -> sqlx::Result<BTreeSet<InfoHash>> {
        let links = || self.links.keys();
        let query = sqlx::query(
            "INSERT INTO torrents_torrent_sources AS old \
               (source, info_hash, import_id, published_at, created_at, updated_at) \
             SELECT source, info_hash, $1, published_at, now(), now() \
             FROM unnest($2::text[], $3::bytea[], $4::timestamptz[]) \
               AS new (source, info_hash, published_at) \
             ORDER BY source, info_hash \
             ON CONFLICT (source, info_hash) DO UPDATE SET \
               import_id = EXCLUDED.import_id, \
               published_at = EXCLUDED.published_at, \
               updated_at = EXCLUDED.updated_at \
             WHERE old.published_at IS DISTINCT FROM EXCLUDED.published_at \
             RETURNING info_hash",
        )
        .bind(import)
        .bind(Vec::from_iter(links().map(|(source, _)| *source)))
        .bind(Vec::from_iter(links().map(|(_, hash)| hash.as_slice())))
        .bind(Vec::from_iter(self.links.values().copied()));
        written(query, tx).await
    }
}

/// The torrents of the rows that `query` has written.
async fn written(
    query: sqlx::query::Query<'_, sqlx::Postgres, sqlx::postgres::PgArguments>,
    mut tx: OpenTransaction<'_>,
) -> sqlx::Result<BTreeSet<InfoHash>> {
    let rows = query.fetch_all(&mut *tx).await?;
    rows.iter().map(|row| row.try_get("info_hash")).collect()
}

/// Asks for one job that reads all of these torrents once the transaction has committed.
pub(crate) async fn ask_for_a_job(
    changed: BTreeSet<InfoHash>,
    mut tx: OpenTransaction<'_>,
) -> Result<(), SaveError> {
    if changed.is_empty() {
        return Ok(());
    }
    let params = ProcessTorrentParams {
        info_hashes: changed.into_iter().map(ProtocolId::from_bytes).collect(),
        ..ProcessTorrentParams::default()
    };
    let options = QueueJobOptions::default().with_priority(PRIORITY);
    let job =
        process_torrent_job(&params, options).map_err(|error| SaveError::Failed(error.into()))?;
    let statement = ensure_jobs_statement(std::slice::from_ref(&job))
        .map_err(|error| SaveError::Failed(error.into()))?;
    statement
        .execute(&mut *tx)
        .await
        .map_err(BoundedError::from)?;
    Ok(())
}

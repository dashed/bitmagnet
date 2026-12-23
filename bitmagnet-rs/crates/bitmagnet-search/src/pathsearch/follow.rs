//! How the shared [`Follower`](crate::follow::Follower) refreshes the path index.

use std::collections::HashSet;

use anyhow::Context;
use bitmagnet_db::{read_torrents_with_files, ChangeSource, PgPool, TorrentWithBlob};
use bitmagnet_model::InfoHash;
use tracing::warn;

use crate::follow::{FollowedIndex, Refreshed};
use crate::pathsearch::document::PathDocument;
use crate::pathsearch::server::{PathSearchMutation, PathSearchServer};

impl FollowedIndex for PathSearchServer {
    /// A path document is made of the torrent's own row, and nothing else.
    const SOURCES: &'static [ChangeSource] = &[ChangeSource::Deleted, ChangeSource::Torrents];

    async fn refresh(&self, pool: &PgPool, info_hashes: &[InfoHash]) -> anyhow::Result<Refreshed> {
        let rows = read_torrents_with_files(pool, info_hashes)
            .await
            .context("reading changed torrents")?;
        replace_torrents(self, info_hashes, &rows).await
    }

    fn set_watermark_epoch(&self, epoch: i64) {
        PathSearchServer::set_watermark_epoch(self, epoch);
    }
}

/// Replace the documents of `info_hashes` by those of `rows`, in one commit.
///
/// A torrent without a row, without path text or with an undecodable blob has no
/// document, so a re-crawl cannot leave a stale candidate behind.
async fn replace_torrents(
    server: &PathSearchServer,
    info_hashes: &[InfoHash],
    rows: &[TorrentWithBlob],
) -> anyhow::Result<Refreshed> {
    let mut done = Refreshed::default();
    let mut without: HashSet<InfoHash> = info_hashes.iter().copied().collect();
    let mut mutations = Vec::with_capacity(without.len());
    for row in rows {
        match PathDocument::from_torrent(row) {
            Ok(Some(document)) => {
                without.remove(&row.info_hash);
                mutations.push(PathSearchMutation::Replace(document));
            }
            Ok(None) => {}
            Err(error) => {
                done.blob_errors += 1;
                warn!(info_hash = %row.info_hash, %error, "changed torrent has undecodable blob");
            }
        }
    }
    done.present = mutations.len() as u64;
    done.documents = done.present;
    done.absent = without.len() as u64;
    mutations.extend(
        without
            .iter()
            .map(|info_hash| PathSearchMutation::Delete(info_hash.as_slice())),
    );
    server
        .apply_follow_batch(mutations)
        .await
        .context("committing refreshed torrents")?;
    Ok(done)
}

#[cfg(test)]
mod tests {
    use super::{replace_torrents, Refreshed};
    use crate::pathsearch::PathSearchServer;
    use crate::proto::path_search_service_server::PathSearchService;
    use crate::proto::{HealthCheckRequest, PathCandidatesRequest};
    use bitmagnet_db::TorrentWithBlob;
    use bitmagnet_model::{serialize_files, BlobFile, InfoHash};
    use tonic::Request;

    /// Refresh the torrents of these rows.
    async fn refresh(
        server: &PathSearchServer,
        rows: &[TorrentWithBlob],
    ) -> anyhow::Result<Refreshed> {
        let info_hashes: Vec<InfoHash> = rows.iter().map(|row| row.info_hash).collect();
        replace_torrents(server, &info_hashes, rows).await
    }

    fn changed_row(byte: u8, files_status: &str, files_data: Option<Vec<u8>>) -> TorrentWithBlob {
        TorrentWithBlob {
            info_hash: InfoHash::from_slice(&[byte; 20]).unwrap(),
            name: "Release.Name.mkv".to_owned(),
            size: 100,
            files_status: files_status.to_owned(),
            files_count: None,
            published_at: 1_600_000_000,
            files_data,
        }
    }

    fn blob(path: &str) -> Vec<u8> {
        serialize_files(&[BlobFile {
            index: 0,
            path: path.to_owned(),
            extension: "mkv".to_owned(),
            size: 100,
        }])
        .unwrap()
    }

    async fn doc_count(server: &PathSearchServer) -> u64 {
        server
            .health_check(Request::new(HealthCheckRequest {}))
            .await
            .unwrap()
            .into_inner()
            .doc_count
    }

    async fn candidate_total(server: &PathSearchServer, query: &str) -> u64 {
        server
            .path_candidates(Request::new(PathCandidatesRequest {
                query: query.to_owned(),
                limit: 50,
                oversample: 0,
                sort: Vec::new(),
            }))
            .await
            .unwrap()
            .into_inner()
            .candidate_total
    }

    /// The changed-torrent path is the follow loop's core invariant: a torrent
    /// with paths is upserted (delete_term(info_hash)+add), a re-crawl that
    /// changes the fileset supersedes in place (doc_count stays 1; old paths
    /// gone, new present), and a torrent that loses all path text is tombstoned.
    #[tokio::test]
    async fn a_refresh_upserts_supersedes_and_tombstones() {
        let server = PathSearchServer::in_ram().unwrap();

        let batch = refresh(
            &server,
            &[changed_row(
                1,
                "multi",
                Some(blob("Season01/Old.Episode.mkv")),
            )],
        )
        .await
        .unwrap();
        assert_eq!(batch.present, 1);
        assert_eq!(batch.absent, 0);
        assert_eq!(batch.blob_errors, 0);
        assert_eq!(doc_count(&server).await, 1);
        assert_eq!(candidate_total(&server, "old.episode").await, 1);

        // Re-crawl with a new fileset: supersede via delete_term + add. The
        // torrent must not duplicate, and the old path must no longer match.
        let batch = refresh(
            &server,
            &[changed_row(
                1,
                "multi",
                Some(blob("Season02/New.Feature.mkv")),
            )],
        )
        .await
        .unwrap();
        assert_eq!(batch.present, 1);
        assert_eq!(
            doc_count(&server).await,
            1,
            "supersession must not duplicate the torrent doc"
        );
        assert_eq!(
            candidate_total(&server, "old.episode").await,
            0,
            "old path must be gone after supersession"
        );
        assert_eq!(candidate_total(&server, "new.feature").await, 1);

        // The torrent loses its files (multi-file, no blob) but KEEPS its name:
        // under F1 the name is always indexed, so it is re-indexed by name (not
        // tombstoned). The doc survives, its old path is gone, and it is now
        // recalled by its name instead.
        let batch = refresh(&server, &[changed_row(1, "multi", None)])
            .await
            .unwrap();
        assert_eq!(batch.present, 1);
        assert_eq!(batch.absent, 0);
        assert_eq!(batch.blob_errors, 0);
        assert_eq!(doc_count(&server).await, 1);
        assert_eq!(
            candidate_total(&server, "new.feature").await,
            0,
            "old path must be gone once the torrent is re-indexed by name only"
        );
        assert_eq!(candidate_total(&server, "release.name").await, 1);

        // A torrent with NEITHER a name NOR path text is genuinely tombstoned
        // (from_torrent returns None), so no stale candidate survives.
        let mut nameless = changed_row(1, "multi", None);
        nameless.name = "   ".to_owned();
        let batch = refresh(&server, &[nameless]).await.unwrap();
        assert_eq!(batch.present, 0);
        assert_eq!(batch.absent, 1);
        assert_eq!(batch.blob_errors, 0);
        assert_eq!(doc_count(&server).await, 0);
    }

    /// An undecodable blob tombstones the torrent rather than leaving it
    /// pointing at a corrupt path-bag.
    #[tokio::test]
    async fn a_refresh_tombstones_on_corrupt_blob() {
        let server = PathSearchServer::in_ram().unwrap();
        refresh(&server, &[changed_row(2, "multi", Some(blob("Keep.mkv")))])
            .await
            .unwrap();
        assert_eq!(doc_count(&server).await, 1);

        let batch = refresh(
            &server,
            &[changed_row(2, "multi", Some(b"not a zstd frame".to_vec()))],
        )
        .await
        .unwrap();
        assert_eq!(batch.present, 0);
        assert_eq!(batch.absent, 1);
        assert_eq!(batch.blob_errors, 1);
        assert_eq!(
            doc_count(&server).await,
            0,
            "corrupt blob must tombstone, not keep a stale candidate"
        );
    }

    #[tokio::test]
    async fn a_refresh_handles_a_mixed_fetched_page() {
        let server = PathSearchServer::in_ram().unwrap();
        refresh(
            &server,
            &[
                changed_row(2, "multi", Some(blob("Stale.Two.mkv"))),
                changed_row(3, "multi", Some(blob("Stale.Three.mkv"))),
            ],
        )
        .await
        .unwrap();

        let batch = refresh(
            &server,
            &[
                changed_row(1, "multi", Some(blob("Fresh.One.mkv"))),
                changed_row(2, "multi", None),
                changed_row(3, "multi", Some(b"not a zstd frame".to_vec())),
                changed_row(4, "multi", Some(blob("Fresh.Four.mkv"))),
            ],
        )
        .await
        .unwrap();

        // Row 2 (no blob) keeps its name under F1, so it is re-indexed by name —
        // an upsert now, not a skip. Row 3 (corrupt blob) is still a blob-error
        // tombstone.
        assert_eq!(batch.present, 3);
        assert_eq!(batch.absent, 1);
        assert_eq!(batch.blob_errors, 1);
        // Rows 1, 2 (name-only), 4 present; row 3 tombstoned by its corrupt blob.
        assert_eq!(doc_count(&server).await, 3);
        assert_eq!(candidate_total(&server, "fresh.one").await, 1);
        assert_eq!(candidate_total(&server, "fresh.four").await, 1);
        // Row 2's old path is gone (superseded to a name-only doc); row 3 is fully
        // gone. All three surviving docs (1, 2, 4) share the display name, so the
        // name term recalls every one of them — proving name indexing is live for
        // the name-only row too.
        assert_eq!(candidate_total(&server, "stale.two").await, 0);
        assert_eq!(candidate_total(&server, "stale.three").await, 0);
        assert_eq!(candidate_total(&server, "release.name").await, 3);
    }
}

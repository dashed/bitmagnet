//! What the crawler brings to the frame of a program: its start and its work.

use anyhow::Context as _;
use bitmagnet_dht_crawler::{
    DhtCrawlerAppProjection, DhtCrawlerPipelineSupervisor, FileListWriteMode,
};
use bitmagnet_program::{Start, Work};

use crate::{register_writer_metrics, writer_http_router};

/// What the crawler may do in the database in dual-write mode, and has to be allowed to.
const ROLE: &str = include_str!("../../../../testdata/roles/dht_crawler.sql");
/// What the crawler may do in the database in blob-only mode (no `public.torrent_files` grant).
const ROLE_BLOB_ONLY: &str = include_str!("../../../../testdata/roles/dht_crawler_blob_only.sql");

/// Connects to PostgreSQL, checks its schema and what the crawler may do there, binds the UDP socket and builds the crawler.
///
/// The work ends well if a stop from outside ended each part in order and the shutdown summary
/// shows no dropped items or abandoned writes. Nonzero counts are logged. The stages report
/// rejections, timeouts and unknown outcomes of completed writer calls separately.
///
/// # Errors
///
/// If the settings for PostgreSQL are wrong, if it does not answer, if it has another schema than the
/// crawler was told to expect, or if the crawler lacks a right there.
///
/// # Panics
///
/// If it is called twice in a process, as its metrics exist once.
pub async fn crawl(projection: DhtCrawlerAppProjection, start: &mut Start) -> anyhow::Result<Work> {
    let database = bitmagnet_db::DbConfig::from_compatible_env()
        .context("could not load compatible PostgreSQL configuration")?;
    let pool = start.register_acquired(
        "the PostgreSQL pool",
        bitmagnet_db::connect(&database)
            .await
            .context("could not connect to PostgreSQL"),
        |pool| async move { pool.close().await },
    )?;

    let role = match projection
        .downstream
        .persist_torrent
        .plan_config
        .file_list_write_mode
    {
        FileListWriteMode::DualWrite => ROLE,
        FileListWriteMode::BlobOnly => ROLE_BLOB_ONLY,
    };
    let (supervisor, _) = DhtCrawlerPipelineSupervisor::start(projection, &pool, role).await?;
    tracing::info!(dht_addr = %supervisor.local_addr(), "listening to the DHT");
    let observability = supervisor.observability_handle();
    register_writer_metrics(observability.clone());

    Ok(Work::new(
        writer_http_router(observability.clone(), pool),
        |stop| {
            supervisor.run(stop.asked(), move || {
                stop.begin("a part of the crawler has ended")
            })
        },
        move |exit| {
            observability
                .snapshot()
                .downstream
                .check_exit(exit)
                .map_err(|unsaved| {
                    if !unsaved.is_nothing() {
                        tracing::warn!(
                            torrents = unsaved.torrents,
                            torrents_unsure = unsaved.torrents_unsure,
                            scrapes = unsaved.scrapes,
                            scrapes_unsure = unsaved.scrapes_unsure,
                            "bitmagnet-dht-crawler ended before the database had saved these"
                        );
                    }
                    anyhow::anyhow!("the crawler did not stop in order: {exit:?}")
                })
        },
    ))
}

//! What the crawler brings to the frame of a program: its start and its work.

use anyhow::Context as _;
use bitmagnet_dht_crawler::{DhtCrawlerAppProjection, DhtCrawlerPipelineSupervisor};
use bitmagnet_program::{Start, Work};

use crate::{register_writer_metrics, writer_http_router};

/// What the crawler may do in the database, and has to be allowed to.
const ROLE: &str = include_str!("../../../../testdata/roles/dht_crawler.sql");

/// Connects to PostgreSQL, checks its schema and what the crawler may do there, binds the UDP socket and builds the crawler.
///
/// The work ends well if a stop from outside ended each part of it in order, and nothing was left that
/// the database had not saved. Whatever way it ends, the log says how much that was.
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
    let pool = bitmagnet_db::connect(&database)
        .await
        .context("could not connect to PostgreSQL")?;
    let closes = pool.clone();
    start.close_at_the_end("the PostgreSQL pool", async move { closes.close().await });

    let (supervisor, _) = DhtCrawlerPipelineSupervisor::start(projection, &pool, ROLE).await?;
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
            let unsaved = observability.snapshot().downstream.unsaved();
            if !unsaved.is_nothing() {
                tracing::warn!(
                    torrents = unsaved.torrents,
                    torrents_unsure = unsaved.torrents_unsure,
                    scrapes = unsaved.scrapes,
                    scrapes_unsure = unsaved.scrapes_unsure,
                    "bitmagnet-dht-crawler ended before the database had saved these"
                );
            }
            match exit {
                Some(exit) if exit.is_clean_external_shutdown() && unsaved.is_nothing() => Ok(()),
                exit => anyhow::bail!("the crawler did not stop in order: {exit:?}"),
            }
        },
    ))
}

//! Bounded process configuration and ownership for the writer-capable Rust DHT
//! crawler.
//!
//! PostgreSQL connection material is deliberately absent from this crate's Clap
//! configuration. The executable loads the existing redacted
//! `bitmagnet_db::DbConfig` through a separate environment-only boundary. This
//! source composition has not yet passed live PostgreSQL, image, deployment, or
//! restore/rollback admission gates.
//!
//! How it starts, hears signals and ends in time is the same as for every other
//! program, and is in `bitmagnet_program`. Unknown PostgreSQL DSN query keys fail
//! before SQLx can log their values, and remaining DSN parse errors are redacted.

mod app_config;
mod http;
mod process;

pub use app_config::{
    DhtCrawlerWriterAppConfig, DhtCrawlerWriterAppConfigError, DhtCrawlerWriterAppProjection,
    DhtCrawlerWriterProcessTimeout, DhtCrawlerWriterProcessTimeoutError,
    DHT_CRAWLER_WRITER_DEFAULT_PROCESS_TIMEOUT_SECONDS,
    DHT_CRAWLER_WRITER_MAX_PROCESS_TIMEOUT_SECONDS, DHT_CRAWLER_WRITER_MIN_PROCESS_TIMEOUT_SECONDS,
};
pub use http::{
    register_writer_metrics, writer_http_router, DhtCrawlerWriterDatabaseStatus,
    DhtCrawlerWriterRuntimeStatus, DhtCrawlerWriterStatusResponse, DhtCrawlerWriterWriteStatus,
};
pub use process::crawl;

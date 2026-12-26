//! Shared utilities for the bitmagnet Rust workspace: a common [`Error`] type
//! and [`Result`] alias, [`settings`], tracing, metrics, and server bootstrap
//! helpers.

pub mod accept;
#[cfg(all(test, target_os = "linux"))]
#[path = "../tests/support/address.rs"]
mod address;
pub mod backoff;
pub mod go;
pub mod metrics;
pub mod on_disk;
pub mod seldom;
pub mod serve;
pub mod settings;
#[cfg(all(test, target_os = "linux"))]
mod shortage;
pub mod signals;

use thiserror::Error;

/// The workspace-wide error type. Crates extend it as the port grows (e.g. a
/// `Db`/`Search` variant via `#[from]`).
#[derive(Debug, Error)]
pub enum Error {
    /// Invalid or missing configuration.
    #[error("configuration error: {0}")]
    Config(String),

    /// An underlying I/O failure.
    #[error("i/o error: {0}")]
    Io(#[from] std::io::Error),

    /// A failure that does not (yet) have a dedicated variant.
    #[error("{0}")]
    Other(String),
}

/// Convenient `Result` alias defaulting the error type to [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Initialise the global `tracing` subscriber from the `RUST_LOG` environment
/// variable, falling back to `info`. Call once at process startup; calling it
/// again will panic (a global subscriber can only be set once).
pub fn init_tracing() {
    use tracing_subscriber::{fmt, prelude::*, EnvFilter};

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt::layer())
        .init();
}

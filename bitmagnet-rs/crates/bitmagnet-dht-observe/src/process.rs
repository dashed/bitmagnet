//! What the observer brings to the frame of a program: its start, its work, and its limit.

use std::fmt;
use std::num::NonZeroU16;
use std::str::FromStr;
use std::time::Duration;

use bitmagnet_dht_crawler::{DhtCrawlerObserveOnlyConfig, DhtCrawlerObserveOnlySupervisor};
use bitmagnet_program::Work;

use crate::{observe_only_http_router, register_observe_only_metrics};

/// How long the observer may take to bind its UDP socket and to build its tasks.
pub const DHT_OBSERVE_START_TIMEOUT: Duration = Duration::from_secs(20);
/// Default whole-process drain budget.
pub const DHT_OBSERVE_DEFAULT_SHUTDOWN_TIMEOUT_SECONDS: u16 = 20;
/// Largest accepted whole-process drain budget.
pub const DHT_OBSERVE_MAX_SHUTDOWN_TIMEOUT_SECONDS: u16 = 300;

/// Validated positive, operationally bounded whole-process drain budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DhtObserveShutdownTimeout(NonZeroU16);

impl DhtObserveShutdownTimeout {
    /// The production default.
    pub const DEFAULT: Self = Self(
        NonZeroU16::new(DHT_OBSERVE_DEFAULT_SHUTDOWN_TIMEOUT_SECONDS)
            .expect("the default shutdown timeout is nonzero"),
    );

    /// Validate a timeout expressed in whole seconds.
    pub const fn from_seconds(seconds: u64) -> Result<Self, DhtObserveShutdownTimeoutError> {
        if seconds == 0 {
            return Err(DhtObserveShutdownTimeoutError::Zero);
        }
        if seconds > DHT_OBSERVE_MAX_SHUTDOWN_TIMEOUT_SECONDS as u64 {
            return Err(DhtObserveShutdownTimeoutError::TooLarge {
                seconds,
                maximum_seconds: DHT_OBSERVE_MAX_SHUTDOWN_TIMEOUT_SECONDS,
            });
        }
        Ok(Self(
            NonZeroU16::new(seconds as u16).expect("validated seconds are nonzero"),
        ))
    }

    /// Return the configured whole seconds.
    #[must_use]
    pub const fn seconds(self) -> u16 {
        self.0.get()
    }

    /// Return the timeout as a standard duration.
    #[must_use]
    pub const fn duration(self) -> Duration {
        Duration::from_secs(self.seconds() as u64)
    }
}

impl Default for DhtObserveShutdownTimeout {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl fmt::Display for DhtObserveShutdownTimeout {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.seconds().fmt(formatter)
    }
}

impl FromStr for DhtObserveShutdownTimeout {
    type Err = DhtObserveShutdownTimeoutError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let seconds = value
            .parse::<u64>()
            .map_err(|_| DhtObserveShutdownTimeoutError::NotUnsignedInteger)?;
        Self::from_seconds(seconds)
    }
}

/// Invalid whole-process drain budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum DhtObserveShutdownTimeoutError {
    /// The budget was not an unsigned whole-second value.
    #[error("observe-only shutdown timeout must be an unsigned integer number of seconds")]
    NotUnsignedInteger,
    /// Zero cannot bound cleanup meaningfully.
    #[error("observe-only shutdown timeout must be positive")]
    Zero,
    /// The budget would defeat the operational shutdown ceiling.
    #[error("observe-only shutdown timeout {seconds}s exceeds maximum {maximum_seconds}s")]
    TooLarge { seconds: u64, maximum_seconds: u16 },
}

/// Starts the observer. Its work ends well if a stop from outside ended each part of it in order.
///
/// # Panics
///
/// If it is called twice in a process, as its metrics exist once.
pub async fn observe(graph: DhtCrawlerObserveOnlyConfig) -> anyhow::Result<Work> {
    let (supervisor, observability) = DhtCrawlerObserveOnlySupervisor::start(graph).await?;
    tracing::info!(dht_addr = %supervisor.local_addr(), "listening to the DHT");
    register_observe_only_metrics(observability.clone());
    Ok(Work::new(
        observe_only_http_router(observability),
        |stop| {
            supervisor.run(stop.asked(), move || {
                stop.begin("a part of the observer has ended");
            })
        },
        |exit| match exit {
            Some(exit) if exit.is_clean_external_shutdown() => Ok(()),
            exit => anyhow::bail!("the observer did not stop in order: {exit:?}"),
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shutdown_timeout_is_positive_and_bounded() {
        let timeout = DhtObserveShutdownTimeout::from_seconds;
        assert_eq!(DhtObserveShutdownTimeout::DEFAULT.seconds(), 20);
        assert_eq!(timeout(300).unwrap().duration(), Duration::from_secs(300));
        assert_eq!(timeout(0), Err(DhtObserveShutdownTimeoutError::Zero));
        assert_eq!(
            timeout(301),
            Err(DhtObserveShutdownTimeoutError::TooLarge {
                seconds: 301,
                maximum_seconds: 300,
            })
        );
    }
}

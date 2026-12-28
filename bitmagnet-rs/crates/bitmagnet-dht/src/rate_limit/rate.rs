//! A bucket of tokens, without a clock and without a lock.

use std::time::Duration;

use super::DhtInboundRateLimitDenial;

#[cfg(kani)]
mod proofs;

/// Nanoseconds since the limiter was made. 64 bits are enough for 584 years.
pub(super) type Nanos = u64;

/// One token an interval, and so many at once.
#[derive(Clone, Copy)]
pub(super) struct Rate {
    interval: Nanos,
    burst: u32,
}

/// A bucket is kept as one point in time: when it is full again. A token that is taken moves that point on
/// by one interval. A bucket that is full has nothing to remember, so it is as good as none. The default is
/// one that has always been full.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Bucket {
    full: Nanos,
}

/// The next token of a bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Token {
    /// When it can be used, now at the earliest.
    pub(super) ready: Nanos,
    /// The bucket if this one is taken.
    pub(super) left: Bucket,
}

impl Rate {
    /// The interval is a second at most.
    pub(super) const fn new(interval: Duration, burst: u32) -> Self {
        Self {
            interval: interval.as_nanos() as Nanos,
            burst,
        }
    }

    pub(super) const fn with_interval(self, interval: Duration) -> Self {
        Self::new(interval, self.burst)
    }

    pub(super) const fn interval(self) -> Duration {
        Duration::from_nanos(self.interval)
    }

    /// How long an empty bucket takes.
    pub(super) const fn time_to_fill(self) -> Nanos {
        self.interval * self.burst as Nanos
    }

    /// Whether it is time to look for full buckets and to drop them.
    pub(super) fn looks_again(self, looked_at: Nanos, now: Nanos) -> bool {
        now - looked_at >= self.time_to_fill()
    }

    /// The next token of this bucket, or of a full one if there is none.
    pub(super) fn next(self, bucket: Option<Bucket>, now: Nanos) -> Token {
        let full = bucket.map_or(now, |bucket| bucket.full.max(now)) + self.interval;
        Token {
            ready: full.saturating_sub(self.time_to_fill()).max(now),
            left: Bucket { full },
        }
    }

    /// The bucket after a token has come back. Only the last one that was taken can: the later ones already
    /// have their time.
    pub(super) fn after_return(self, bucket: Bucket, token: Token) -> Bucket {
        if bucket == token.left {
            Bucket {
                full: bucket.full - self.interval,
            }
        } else {
            bucket
        }
    }
}

/// Whether a query may be answered now: if both its address and all of them together have a token. If not,
/// neither is taken.
pub(super) fn both(own: Token, total: Token, now: Nanos) -> Result<(), DhtInboundRateLimitDenial> {
    if own.ready > now {
        Err(DhtInboundRateLimitDenial::PerIp)
    } else if total.ready > now {
        Err(DhtInboundRateLimitDenial::Global)
    } else {
        Ok(())
    }
}

impl Bucket {
    pub(super) fn is_full(self, now: Nanos) -> bool {
        self.full <= now
    }
}

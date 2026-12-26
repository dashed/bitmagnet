use bitmagnet_common::metrics::{register_computed_counter, register_computed_gauge};

use crate::{DhtOutboundRateLimiter, Door};

/// Whom one part of a program did not ask, and how many of its questions wait for their turn. The
/// limiter and the door count for themselves, so nobody can be refused without being in here.
#[derive(Clone)]
pub struct NotAsked {
    limiter: DhtOutboundRateLimiter,
    door: Door,
}

/// The counts of [`NotAsked`]. Each is read by itself.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct NotAskedSnapshot {
    /// Questions that wait now, because their address was asked a lot.
    pub waiting: u64,
    /// Questions that were not sent, because too many waited already for the same address.
    pub busy: u64,
    /// Questions that were not sent, because nobody of the public network is at the address.
    pub not_public: u64,
}

/// Who asks. The metrics have its name, as in Go.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WhoAsks {
    /// The DHT node, with its queries.
    DhtServer,
    /// Whoever asks peers for the metadata of a torrent.
    MetaInfoRequester,
}

impl NotAsked {
    #[must_use]
    pub fn new(limiter: &DhtOutboundRateLimiter, door: &Door) -> Self {
        Self {
            limiter: limiter.clone(),
            door: door.clone(),
        }
    }

    #[must_use]
    pub fn snapshot(&self) -> NotAskedSnapshot {
        NotAskedSnapshot {
            waiting: self.limiter.waiting(),
            busy: self.limiter.refused(),
            not_public: self.door.refused(),
        }
    }
}

/// Registers the three metrics of `who`, with the names that they have in Go.
///
/// # Panics
///
/// Panics if called more than once for the same in a process.
pub fn register_not_asked_metrics(
    who: WhoAsks,
    snapshot: impl Fn() -> NotAskedSnapshot + Clone + Send + Sync + 'static,
) {
    let who = match who {
        WhoAsks::DhtServer => "dht_server",
        WhoAsks::MetaInfoRequester => "meta_info_requester",
    };
    let waiting = snapshot.clone();
    register_computed_gauge(
        &format!("bitmagnet_{who}_limiter_waiting"),
        "Number of those who wait for a busy address.",
        move || waiting().waiting as f64,
    );
    let busy = snapshot.clone();
    register_computed_counter(
        &format!("bitmagnet_{who}_limiter_refused_total"),
        "Total number of those who were refused for a busy address.",
        move || busy().busy,
    );
    register_computed_counter(
        &format!("bitmagnet_{who}_refused_addresses_total"),
        "Total number of addresses that nothing was sent to, because they are not public.",
        move || snapshot().not_public,
    );
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::time::Duration;

    use bitmagnet_common::metrics::gather_text;

    use super::*;

    /// Refuses with a real limiter and a real door, and reads what a scrape gets.
    #[tokio::test(start_paused = true)]
    async fn the_metrics_have_go_s_names_and_who_was_refused() {
        let limiter = DhtOutboundRateLimiter::new();
        let door = Door::default();
        let not_asked = NotAsked::new(&limiter, &door);
        register_not_asked_metrics(WhoAsks::DhtServer, move || not_asked.snapshot());
        register_not_asked_metrics(WhoAsks::MetaInfoRequester, NotAskedSnapshot::default);

        let node = SocketAddr::from(([192, 0, 2, 1], 6881));
        let waits: Vec<_> = (0..30)
            .map(|_| {
                let limiter = limiter.clone();
                tokio::spawn(async move { limiter.wait(node).await })
            })
            .collect();
        tokio::task::yield_now().await;
        for ip in ["127.0.0.1:1", "10.0.0.1:1", "192.0.2.1:0", "[::1]:1"] {
            assert!(door.pass(ip.parse().unwrap()).is_err());
        }

        let text = gather_text();
        for (line, kind) in [
            ("bitmagnet_dht_server_limiter_waiting 20", "gauge"),
            ("bitmagnet_dht_server_limiter_refused_total 6", "counter"),
            ("bitmagnet_dht_server_refused_addresses_total 4", "counter"),
            ("bitmagnet_meta_info_requester_limiter_waiting 0", "gauge"),
            (
                "bitmagnet_meta_info_requester_limiter_refused_total 0",
                "counter",
            ),
            (
                "bitmagnet_meta_info_requester_refused_addresses_total 0",
                "counter",
            ),
        ] {
            assert!(text.lines().any(|one| one == line), "{line}");
            let name = line.split(' ').next().unwrap();
            assert!(text.contains(&format!("# TYPE {name} {kind}\n")), "{line}");
        }

        tokio::time::advance(Duration::from_secs(20)).await;
        for wait in waits {
            let _ = wait.await.unwrap();
        }
        assert_eq!(limiter.waiting(), 0);
        // A counter is not added up from one scrape to the next.
        let text = gather_text();
        assert!(text.contains("\nbitmagnet_dht_server_limiter_refused_total 6\n"));
    }
}

//! Lookups that Ephyra picks and shrinks: several hashes at once, each with torrents near the limits and with peers
//! on 127.0.0.1.
//!
//! The model in `metadata_admission.spock` has one hash at a time, and knows only that a name is too short. Here a
//! name has 7 bytes or 8, and several lookups share the stage. What has to come out is worked out below from the
//! torrent and its peers alone, in other words than those of `bitmagnet-metadata-rules`.

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::ops::ControlFlow;
use std::sync::Mutex;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};

use super::torrents::{conversation, Broken, Form, Torrent};
use super::*;
use crate::budget::{Budget, HELD_LIMIT};
use crate::peer_wire_meta_info_requester::drive::{about_metadata, greeting, Peer, PeerEnd};
use crate::{
    dht_persist_torrent_channel, dht_request_meta_info_channel, DhtPeerWireMetaInfoRequester,
    DhtPeerWireMetaInfoRequesterConfig,
};

#[derive(Clone, Copy, Debug, PartialEq)]
enum PeerIs {
    /// It has the torrent.
    Right,
    Closed,
    /// Nobody listens at its address.
    Away,
    AboutAnotherTorrent,
    Unwilling,
    /// It sends something with another hash.
    Lying,
}

#[derive(Clone, Debug)]
struct Looked {
    torrent: Torrent,
    peers: Vec<PeerIs>,
    can_block: bool,
}

#[derive(Clone, Debug)]
struct Lookups {
    places: usize,
    hashes: Vec<Looked>,
}

fn some_text(g: &mut Source, lengths: &[usize]) -> Vec<u8> {
    let mut text = vec![b'x'; *g.pick(lengths)];
    if let Some(byte) = text.last_mut() {
        *byte = *g.weighted(&[(12, b'x'), (1, 0), (1, 0x7f), (1, 0x80), (1, 0xff)]);
    }
    text
}

fn torrent(g: &mut Source, number: usize) -> Torrent {
    let mut form = *g.weighted(&[
        (6, Form::File),
        (6, Form::List),
        (6, Form::Tree),
        (1, Form::Unknown),
    ]);
    let broken = *g.weighted(&[
        (20, None),
        (1, Some(Broken::NoDictionary)),
        (1, Some(Broken::NegativeSize)),
        (1, Some(Broken::TooMuch)),
        (1, Some(Broken::SomethingFollows)),
    ]);
    match broken {
        Some(Broken::TooMuch) => form = Form::List,
        Some(Broken::NegativeSize) if form == Form::Unknown => form = Form::File,
        _ => {}
    }
    let most = i64::MAX.unsigned_abs();
    Torrent {
        form,
        name: some_text(g, &[8, 9, 8, 200, 7, 0]),
        path: some_text(g, &[1, 7, 200]),
        size: *g.weighted(&[
            (3, 1_024),
            (3, 1_025),
            (3, 1 << 40),
            (3, most),
            (1, 1_023),
            (1, 0),
        ]),
        broken,
        by_the_other_hash: g.bool_with(0.1),
        number,
    }
}

fn lookups(g: &mut Source) -> Lookups {
    let hashes = g.int(1..=5usize);
    Lookups {
        places: g.int(1..=3usize),
        hashes: (0..hashes)
            .map(|number| Looked {
                torrent: torrent(g, number),
                peers: (0..g.int(1..=4usize))
                    .map(|_| {
                        *g.weighted(&[
                            (5, PeerIs::Right),
                            (1, PeerIs::Closed),
                            (1, PeerIs::Away),
                            (1, PeerIs::AboutAnotherTorrent),
                            (1, PeerIs::Unwilling),
                            (1, PeerIs::Lying),
                        ])
                    })
                    .collect(),
                can_block: g.bool_with(0.8),
            })
            .collect(),
    }
}

/// As in generation, at least one hash, each with a peer and its own torrent number.
fn shrink(lookups: &Lookups, visit: &mut dyn FnMut(Lookups) -> ControlFlow<()>) -> ControlFlow<()> {
    if lookups.hashes.len() > 1 {
        for at in 0..lookups.hashes.len() {
            let mut fewer = lookups.clone();
            fewer.hashes.remove(at);
            for (number, looked) in fewer.hashes.iter_mut().enumerate() {
                looked.torrent.number = number;
            }
            visit(fewer)?;
        }
    }
    for (hash, looked) in lookups.hashes.iter().enumerate() {
        if looked.peers.len() > 1 {
            for at in 0..looked.peers.len() {
                let mut fewer = lookups.clone();
                fewer.hashes[hash].peers.remove(at);
                visit(fewer)?;
            }
        }
    }
    if lookups.places > 1 {
        let mut fewer = lookups.clone();
        fewer.places = 1;
        visit(fewer)?;
    }
    ControlFlow::Continue(())
}

#[derive(Clone, Debug, PartialEq)]
enum Deserves {
    Save,
    /// To be left alone, for a reason of this kind. Which of our labels a mistake in the bytes has, the parser's own
    /// tests say.
    Rest(&'static str),
    /// To be blocked, for all of these reasons.
    Block(BTreeSet<&'static str>),
}

impl Torrent {
    fn deserves(&self) -> Deserves {
        if self.broken.is_some() || self.form == Form::Unknown {
            return Deserves::Rest("unreadable");
        }
        if self.by_the_other_hash {
            return Deserves::Rest("other_hash");
        }
        let is_shown = |text: &[u8]| text.iter().all(|byte| (1..=0x7f).contains(byte));
        let has_path = self.form != Form::File;
        let mut reasons = BTreeSet::new();
        if self.name.len() <= 7 {
            reasons.insert("short_name");
        }
        if self.size <= 1_023 {
            reasons.insert("small");
        }
        if !is_shown(&self.name) || (has_path && !is_shown(&self.path)) {
            reasons.insert("no_text");
        }
        if reasons.is_empty() {
            Deserves::Save
        } else {
            Deserves::Block(reasons)
        }
    }
}

/// The real requester, but for the check that a peer's address is a public one.
struct ThisMachine(DhtPeerWireMetaInfoRequester);

#[async_trait]
impl DhtMetaInfoRequester for ThisMachine {
    async fn request(
        &self,
        info_hash: InfoHash,
        peer: SocketAddr,
    ) -> Result<DhtHeldInfo, DhtMetaInfoFailure> {
        self.0.request_anybody(info_hash, peer).await
    }
}

struct Blocker {
    /// The hashes that it can't block.
    refuses: BTreeSet<[u8; 20]>,
    asked: Mutex<Vec<[u8; 20]>>,
}

#[async_trait]
impl DhtInfoHashBlocker for Blocker {
    async fn block(&self, info_hash: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
        let hash = *info_hash.as_bytes();
        self.asked.lock().unwrap().push(hash);
        if self.refuses.contains(&hash) {
            return Err("the database is away".into());
        }
        Ok(())
    }
}

/// A peer, if there is one, and its address.
async fn start(peer: PeerIs, torrent: &Torrent) -> (SocketAddr, Option<Peer>) {
    let hash = torrent.hash();
    let has = torrent.conversation();
    let parts = match peer {
        PeerIs::Right => has,
        PeerIs::Closed => Vec::new(),
        // No program has this port.
        PeerIs::Away => return (SocketAddr::from((Ipv4Addr::LOCALHOST, 1)), None),
        PeerIs::AboutAnotherTorrent => vec![greeting("AboutAnotherTorrent", hash)],
        PeerIs::Unwilling => {
            let rejects = about_metadata("d8:msg_typei2e5:piecei0ee", b"");
            [&has[..2], &[rejects]].concat()
        }
        PeerIs::Lying => {
            let mut metadata = torrent.metadata();
            *metadata.last_mut().unwrap() ^= 1;
            conversation(hash, &metadata)
        }
    };
    let peer = Peer::start(parts, PeerEnd::Closes).await;
    (peer.address, Some(peer))
}

/// What is wrong, if these are not the same.
fn same<T: std::fmt::Debug + PartialEq>(what: &str, is: &T, should: &T) -> Result<(), Refusal> {
    if is == should {
        return Ok(());
    }
    let reason = format!("{what} is not as it should be");
    let shown = format!("{what}: {is:?}, and not {should:?}");
    Err(Refusal::new(reason, shown))
}

/// By the end all completed lookups must be in the histogram, even those with no save.
fn check_peers(
    stats: &DhtRequestMetaInfoWorkerStatsHandle,
    expected: &BTreeMap<&str, (u64, f64)>,
) -> Result<(), Refusal> {
    use prometheus::core::Collector as _;

    let families = stats.peers_asked().collect();
    let [family] = families.as_slice() else {
        return Err(Refusal::new("expected one peer histogram", families.len()));
    };
    let mut measured = BTreeMap::new();
    for series in family.get_metric() {
        let [label] = series.get_label() else {
            return Err(Refusal::new(
                "expected one result",
                series.get_label().len(),
            ));
        };
        same("the result label", &label.name(), &"result")?;
        let histogram = series.get_histogram();
        let totals = (histogram.get_sample_count(), histogram.get_sample_sum());
        same(
            "a repeated result",
            &measured.insert(label.value(), totals),
            &None,
        )?;
    }
    same("peers asked per result", &measured, expected)
}

impl Lookups {
    /// Lets the real stage look for all of them. Says what it did, or what is wrong with that.
    fn play(&self) -> Result<Seen, Refusal> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(self.run())
    }

    async fn run(&self) -> Result<Seen, Refusal> {
        let requester = DhtPeerWireMetaInfoRequester::with_config(
            bitmagnet_dht::NodeId::from(*b"-XX0001-us0123456789"),
            Budget::new(HELD_LIMIT),
            // No peer here lets anybody wait.
            DhtPeerWireMetaInfoRequesterConfig {
                connect_timeout: Duration::from_secs(60),
                request_timeout: Duration::from_secs(60),
                ..DhtPeerWireMetaInfoRequesterConfig::default()
            },
        );
        let refuses = self.hashes.iter().filter(|looked| !looked.can_block);
        let blocker = Arc::new(Blocker {
            refuses: refuses.map(|looked| looked.torrent.hash()).collect(),
            asked: Mutex::default(),
        });
        let (input, receiver) = dht_request_meta_info_channel();
        let (torrents, mut saves) = dht_persist_torrent_channel();
        let (stage, stats) = DhtRequestMetaInfoWorker::with_config(
            receiver,
            torrents,
            Arc::new(ThisMachine(requester)),
            Arc::clone(&blocker) as _,
            DhtRequestMetaInfoWorkerConfig {
                max_inflight: NonZeroUsize::new(self.places).unwrap(),
            },
        );

        let mut started = Vec::new();
        for looked in &self.hashes {
            let mut peers = Vec::new();
            for peer in &looked.peers {
                peers.push(start(*peer, &looked.torrent).await);
            }
            let addresses: Vec<_> = peers.iter().map(|(address, _)| *address).collect();
            let request = DhtMetaInfoRequest {
                info_hash: InfoHash::from_slice(&looked.torrent.hash()).unwrap(),
                source_node_addr: addresses[0],
                peers: addresses,
            };
            input.send(request).await.expect("the stage takes it");
            started.push(peers);
        }
        drop(input);
        let exit = stage
            .run(crate::stage::test_stage_stop(std::future::pending()))
            .await;
        same("the end", &exit, &DhtRequestMetaInfoWorkerExit::InputClosed)?;

        let mut saved = BTreeSet::new();
        while let Some(request) = saves.recv().await {
            let hash = *request.info_hash.as_bytes();
            let has = [
                request.meta_info.info_hash_v1(),
                (request.meta_info.info_hash_v2()).map(|hash| *hash.first_chunk().unwrap()),
            ];
            if !has.contains(&Some(hash)) || !saved.insert(hash) {
                let reason = "a hash is saved twice, or as another one";
                return Err(Refusal::new(reason, format!("{hash:02x?}")));
            }
        }

        let (mut to_save, mut to_block) = (BTreeSet::new(), Vec::new());
        let mut should = DhtRequestMetaInfoWorkerStats::default();
        let mut labels: BTreeMap<&str, u64> = BTreeMap::new();
        let mut questions = BTreeMap::new();
        for (looked, peers) in self.hashes.iter().zip(started) {
            let hash = looked.torrent.hash();
            let found = looked.peers.iter().position(|peer| *peer == PeerIs::Right);
            let asked = found.map_or(peers.len(), |at| at + 1);
            for (at, (_, peer)) in peers.into_iter().enumerate() {
                // Nobody who should be left alone may hear from us. A peer that was asked ends with its connection.
                if let Some(Peer { talk, .. }) = peer {
                    if at < asked {
                        talk.await.unwrap();
                    } else if talk.is_finished() {
                        let reason = "a peer was asked for nothing";
                        return Err(Refusal::new(reason, format!("peer {at} of {hash:02x?}")));
                    } else {
                        talk.abort();
                    }
                }
            }
            let failed = asked - usize::from(found.is_some());
            should.peer_occurrences += looked.peers.len() as u64;
            should.request_attempts_started += asked as u64;
            should.request_attempts_failed += failed as u64;
            should.peer_occurrences_skipped += (looked.peers.len() - asked) as u64;
            // The peer can supply the torrent even when it must then be blocked.
            let outcome = found.map(|_| looked.torrent.deserves());
            let result = match outcome {
                Some(Deserves::Save | Deserves::Block(_)) => "found",
                None | Some(Deserves::Rest(_)) => "none",
            };
            let (count, total) = questions.entry(result).or_insert((0, 0.0));
            *count += 1;
            *total += asked as f64;

            let Some(outcome) = outcome else {
                should.all_peers_failed += 1;
                continue;
            };
            should.request_attempts_succeeded += 1;
            match outcome {
                Deserves::Save => {
                    to_save.insert(hash);
                    should.allowed += 1;
                    should.persist_queued += 1;
                }
                Deserves::Rest(why) => {
                    *labels.entry(why).or_default() += 1;
                    should.refused += 1;
                }
                Deserves::Block(reasons) => {
                    to_block.push(hash);
                    should.banned += 1;
                    should.block_calls_started += 1;
                    if looked.can_block {
                        should.block_succeeded += 1;
                    } else {
                        should.block_failed_ignored += 1;
                    }
                    for why in reasons {
                        *labels.entry(why).or_default() += 1;
                    }
                }
            }
        }
        should.dequeued = self.hashes.len() as u64;
        should.tasks_completed = should.dequeued;

        check_peers(&stats, &questions)?;
        let decisions = stats.metadata_policy().map(|counter| counter.get());
        let mut stats = stats.snapshot();
        let mut counted: BTreeMap<&str, u64> = BTreeMap::new();
        for (label, count) in std::mem::take(&mut stats.refusals).by_reason() {
            let label = match label {
                "short_name" | "small" | "no_text" | "other_hash" => label,
                // None of these can be read without breaking first.
                "size" | "files" => "never",
                _ => "unreadable",
            };
            if count > 0 {
                *counted.entry(label).or_default() += count;
            }
        }
        same("saved", &saved, &to_save)?;
        let mut blocked = std::mem::take(&mut *blocker.asked.lock().unwrap());
        blocked.sort_unstable();
        to_block.sort_unstable();
        same("blocked", &blocked, &to_block)?;
        same("the reasons", &counted, &labels)?;
        same("the counters", &stats, &should)?;
        same(
            "local metadata decisions",
            &decisions,
            &[should.allowed, should.banned],
        )?;

        let mut seen = Seen::nothing();
        seen.mark(!saved.is_empty(), "saved");
        seen.mark(stats.block_succeeded > 0, "blocked");
        seen.mark(stats.block_failed_ignored > 0, "blocked by nobody");
        seen.mark(stats.all_peers_failed > 0, "nobody has it");
        for reason in counted.into_keys() {
            seen.mark(true, reason);
        }
        Ok(seen)
    }
}

/// Each of these has to come up. Otherwise the lookups say less than they seem to.
const WANTED: [&str; 9] = [
    "saved",
    "blocked",
    "blocked by nobody",
    "short_name",
    "small",
    "no_text",
    "other_hash",
    "unreadable",
    "nobody has it",
];

#[test]
fn each_hash_gets_what_its_metadata_deserves() {
    let report = bitmagnet_campaign::run(
        &Config::default()
            .name("metadata_admission")
            .seed(20_261_225)
            .tests(1_000)
            // It takes seconds, but many on a machine that is busy with something else.
            .timeout(Duration::from_secs(1_200))
            .no_regressions(),
        lookups.with_shrink(shrink),
        |lookups: Lookups| lookups.play(),
    );
    assert_seen(&report, WANTED.map(|wanted| (wanted, 1)));
}

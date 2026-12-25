//! Lookups that Ephyra picks and shrinks: several hashes at once, each with torrents near the limits and with peers
//! on 127.0.0.1.
//!
//! The model in `metadata_admission.spock` has one hash at a time, and knows only that a name is too short. Here a
//! name has 7 bytes or 8, and several lookups share the stage. What has to come out is worked out below from the
//! torrent and its peers alone, in other words than those of `bitmagnet-metadata-rules`.

use std::collections::{BTreeMap, BTreeSet};
use std::net::Ipv4Addr;
use std::sync::Mutex;

use ephyra::prelude::*;
use ephyra::TestResult;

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
        info_hash: Id20,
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
    async fn block(&self, info_hash: Id20) -> Result<(), RequestMetaInfoCollaboratorError> {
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
fn same<T: std::fmt::Debug + PartialEq>(what: &str, is: &T, should: &T) -> Result<(), String> {
    if is == should {
        return Ok(());
    }
    Err(format!("{what}: {is:?}, and not {should:?}"))
}

impl Lookups {
    /// Lets the real stage look for all of them. Says how each ended, or what is wrong.
    fn play(&self) -> Result<Vec<&'static str>, String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(self.run())
    }

    async fn run(&self) -> Result<Vec<&'static str>, String> {
        let requester = DhtPeerWireMetaInfoRequester::with_config(
            Id20::from_slice(b"-XX0001-us0123456789").unwrap(),
            Budget::new(HELD_LIMIT),
            // No peer here lets anybody wait.
            DhtPeerWireMetaInfoRequesterConfig {
                connect_timeout: Duration::from_secs(60),
                request_timeout: Duration::from_secs(60),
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
                info_hash: Id20::from_slice(&looked.torrent.hash()).unwrap(),
                source_node_addr: addresses[0],
                peers: addresses,
            };
            input.send(request).await.expect("the stage takes it");
            started.push(peers);
        }
        drop(input);
        let exit = stage.run(std::future::pending()).await;
        same("the end", &exit, &DhtRequestMetaInfoWorkerExit::InputClosed)?;

        let mut saved = BTreeSet::new();
        while let Some(request) = saves.recv().await {
            let hash = *request.info_hash.as_bytes();
            let has = [
                request.meta_info.info_hash_v1(),
                (request.meta_info.info_hash_v2()).map(|hash| *hash.first_chunk().unwrap()),
            ];
            if !has.contains(&Some(hash)) || !saved.insert(hash) {
                return Err(format!("{hash:02x?} is saved twice, or as another one"));
            }
        }

        let mut ends = Vec::new();
        let (mut to_save, mut to_block) = (BTreeSet::new(), Vec::new());
        let mut should = DhtRequestMetaInfoWorkerStats::default();
        let mut labels: BTreeMap<&str, u64> = BTreeMap::new();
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
                        return Err(format!("peer {at} of {hash:02x?} was asked for nothing"));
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
            if found.is_none() {
                should.all_peers_failed += 1;
                ends.push("nobody has it");
                continue;
            }
            should.request_attempts_succeeded += 1;
            match looked.torrent.deserves() {
                Deserves::Save => {
                    to_save.insert(hash);
                    should.allowed += 1;
                    should.persist_queued += 1;
                    ends.push("saved");
                }
                Deserves::Rest(why) => {
                    *labels.entry(why).or_default() += 1;
                    should.refused += 1;
                    ends.push(why);
                }
                Deserves::Block(reasons) => {
                    to_block.push(hash);
                    should.banned += 1;
                    should.block_calls_started += 1;
                    if looked.can_block {
                        should.block_succeeded += 1;
                        ends.push("blocked");
                    } else {
                        should.block_failed_ignored += 1;
                        ends.push("blocked by nobody");
                    }
                    for why in reasons {
                        *labels.entry(why).or_default() += 1;
                        ends.push(why);
                    }
                }
            }
        }
        should.dequeued = self.hashes.len() as u64;
        should.tasks_completed = should.dequeued;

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
        Ok(ends)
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
    let report = check(
        &Config::default()
            .name("metadata_admission")
            .seed(20_261_225)
            .tests(1_000)
            // It takes seconds, but many on a machine that is busy with something else.
            .timeout(Duration::from_secs(1_200))
            .no_regressions(),
        lookups,
        |lookups: Lookups| match lookups.play() {
            Ok(ends) => {
                for end in ends {
                    classify(true, end);
                }
                TestResult::Pass
            }
            Err(why) => TestResult::fail(why),
        },
    );
    println!("{report}");
    let missing: Vec<_> = WANTED
        .into_iter()
        .filter(|wanted| !report.labels.contains_key(*wanted))
        .collect();
    report.assert_passed();
    assert!(missing.is_empty(), "no lookup ended with {missing:?}");
}

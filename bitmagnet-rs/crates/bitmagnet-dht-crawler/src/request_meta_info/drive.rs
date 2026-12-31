//! Takes the steps that `spock test` picks from `docs/dev/rust-rewrite/spec/metadata_admission.spock` with the real
//! stage for metadata. `drive-metadata-admission.sh` starts it.
//!
//! What is real: the stage with its counters, the requester, the parser, the rules, and the budget for what peers
//! send. What is not: the peers, who sit at the other end of a stream in memory, the database, and the two stages
//! around this one. The clock is tokio's, paused, and only a step moves it.
//!
//! Each lookup has a stage of its own, which ends with it. So a lookup that is over is one whose stage has ended.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead as _, Write as _};
use std::net::Ipv4Addr;
use std::sync::{Mutex, MutexGuard, PoisonError};

use bitmagnet_dht::{DhtTriedInfoHashes, DhtWhichHashesRest};
use futures::FutureExt as _;
use serde_json::{json, Value};
use tokio::io::{duplex, AsyncWriteExt as _, DuplexStream};
use tokio::runtime::Runtime;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::torrents::{conversation, Broken, Form, Torrent};
use super::*;
use crate::budget::{Budget, Share, HELD_LIMIT};
use crate::peer_wire_meta_info_requester::drive::{about_metadata, greeting};
use crate::routes::{
    dht_persist_torrent_channel_with_capacity, dht_request_meta_info_channel_with_capacity,
};
use crate::{
    DhtPeerWireMetaInfoRequester, DhtPeerWireMetaInfoRequesterConfig, DhtPersistTorrentReceiver,
};

const UNREADABLE: [&str; 2] = ["NoDictionary", "UnknownVersion"];

/// All peers are at this address, and one of them has named each hash.
const PEERS_AT: Ipv4Addr = Ipv4Addr::new(192, 0, 2, 1);

fn lock<T>(of: &Mutex<T>) -> MutexGuard<'_, T> {
    of.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The peer whose turn it is.
struct Asked {
    peer: SocketAddr,
    /// The way to it.
    stream: DuplexStream,
    /// Says that too many wait for its address already.
    is_busy: oneshot::Sender<()>,
}

type Waiting = Arc<Mutex<Option<Asked>>>;

/// Whoever leaves takes the question along.
struct Leaves(Waiting);

impl Drop for Leaves {
    fn drop(&mut self) {
        *lock(&self.0) = None;
    }
}

/// The real requester. Its connections lead to the driver, who also says if an address is busy.
struct Network {
    requester: DhtPeerWireMetaInfoRequester,
    waiting: Waiting,
    bug: Option<String>,
}

#[async_trait]
impl DhtMetaInfoRequester for Network {
    async fn request(
        &self,
        info_hash: InfoHash,
        peer: SocketAddr,
    ) -> Result<DhtHeldInfo, DhtMetaInfoFailure> {
        // Both sides have room for a whole conversation.
        let (ours, stream) = duplex(1 << 20);
        let (is_busy, busy) = oneshot::channel();
        *lock(&self.waiting) = Some(Asked {
            peer,
            stream,
            is_busy,
        });
        let _leaves = Leaves(Arc::clone(&self.waiting));
        let answer = self.requester.request_through(info_hash, peer, ours);
        let answer = tokio::select! {
            answer = answer => answer,
            Ok(()) = busy => Err(DhtMetaInfoFailure::new(Reason::Busy, "its address is busy")),
        };
        answer.map_err(|failure| match (self.bug.as_deref(), failure.reason()) {
            (Some("asks-on-after-a-refusal"), reason) if then(reason) != Then::AskAnother => {
                DhtMetaInfoFailure::of_peer(failure)
            }
            (Some("counts-a-busy-peer-as-a-failed-one"), Reason::Busy) => {
                DhtMetaInfoFailure::of_peer(failure)
            }
            (Some("blocks-what-it-cant-save"), Reason::Odd(_)) => {
                let unwanted = bitmagnet_metadata_rules::Unwanted {
                    name: true,
                    small: false,
                    text: false,
                };
                DhtMetaInfoFailure::new(Reason::Unwanted(unwanted), failure)
            }
            _ => failure,
        })
    }
}

/// The database, as far as it knows blocked hashes.
#[derive(Default)]
struct Blocker {
    blocked: Mutex<BTreeSet<[u8; 20]>>,
    waiting: Mutex<Option<oneshot::Sender<bool>>>,
}

impl Blocker {
    fn is_asked(&self) -> bool {
        lock(&self.waiting)
            .as_ref()
            .is_some_and(|answer| !answer.is_closed())
    }
}

#[async_trait]
impl DhtInfoHashBlocker for Blocker {
    async fn block(&self, info_hash: InfoHash) -> Result<(), RequestMetaInfoCollaboratorError> {
        let (answer, works) = oneshot::channel();
        *lock(&self.waiting) = Some(answer);
        if works.await? {
            lock(&self.blocked).insert(*info_hash.as_bytes());
            Ok(())
        } else {
            Err("the database is away".into())
        }
    }
}

struct Lookup {
    peers: Vec<SocketAddr>,
    /// Which of them have had their turn so far, from 1 on, and their answers.
    had: Vec<(usize, String)>,
    in_time: Option<usize>,
    was_stopped: bool,
    ends_before: BTreeMap<&'static str, u64>,
    ended: Option<Ended>,
    stop: Option<oneshot::Sender<()>>,
    stage: JoinHandle<DhtRequestMetaInfoWorkerExit>,
    stats: DhtRequestMetaInfoWorkerStatsHandle,
    saves: DhtPersistTorrentReceiver,
}

/// What the first stages know once a lookup is over.
struct Ended {
    /// The hash may come again soon.
    comes_again: bool,
    /// How the lookup has ended. There is one end, or none if the crawler stops.
    how: Vec<&'static str>,
}

struct Crawler {
    bug: Option<String>,
    defects: BTreeSet<String>,
    is_just_allowed: bool,
    torrent: Torrent,
    is_saved: bool,
    lookup: Option<Lookup>,
    waiting: Waiting,
    blocker: Arc<Blocker>,
    tried: DhtTriedInfoHashes,
    budget: Budget,
    /// So that the peers fail in different ways.
    failures: usize,
    runtime: Runtime,
}

fn good(number: usize) -> Torrent {
    Torrent {
        form: [Form::File, Form::List, Form::Tree][number % 3],
        name: b"a good torrent".to_vec(),
        path: b"a file".to_vec(),
        size: 1 << 30,
        broken: None,
        by_the_other_hash: false,
        number,
    }
}

/// Whether a torrent can have these defects together. The model says the same in `another_hash`.
fn is_possible(defects: &BTreeSet<String>, is_just_allowed: bool) -> bool {
    let has = |defect: &str| defects.contains(defect);
    let contradictions = [
        has("NoDictionary") && defects.len() > 1,
        has("UnknownVersion") && (has("HashOfTheOtherVersion") || !has("TooSmall")),
        is_just_allowed && (has("ShortName") || has("TooSmall") || has("NoDictionary")),
    ];
    !contradictions.contains(&true)
}

/// One that has these defects. `number` picks which one, if there are several.
fn torrent(defects: &BTreeSet<String>, is_just_allowed: bool, number: usize) -> Torrent {
    let mut torrent = good(number);
    let has = |defect: &str| defects.contains(defect);
    if is_just_allowed {
        torrent.name.truncate(8);
        torrent.size = 1_024;
    }
    if has("ShortName") {
        torrent.name.truncate(7);
    }
    if has("TooSmall") {
        torrent.size = 1_023;
    }
    if has("NoText") {
        // Only two of the forms have a path.
        match number / 3 % 3 {
            0 if torrent.form != Form::File && !has("UnknownVersion") => torrent.path[0] = 0xff,
            1 => torrent.name[0] = 0,
            _ => torrent.name[0] = 0xff,
        }
    }
    if has("UnknownVersion") {
        torrent.form = Form::Unknown;
    }
    torrent.by_the_other_hash = has("HashOfTheOtherVersion");
    if has("NoDictionary") {
        let (broken, form) = [
            (Broken::NoDictionary, torrent.form),
            (Broken::NegativeSize, torrent.form),
            (Broken::TooMuch, Form::List),
            (Broken::SomethingFollows, torrent.form),
        ][number % 4];
        torrent.broken = Some(broken);
        torrent.form = form;
    }
    torrent
}

/// What a refusal under this label is called in the model.
fn outcome_of(label: &str) -> &'static str {
    match label {
        "short_name" | "small" | "no_text" => "Unwanted",
        "other_hash" | "size" | "files" => "Odd",
        _ => "Unreadable",
    }
}

/// How a lookup with this outcome has to end for the first stages.
fn end_of(outcome: &str, is_late: bool) -> &'static str {
    match outcome {
        "Saved" | "Unwanted" => "found",
        "Odd" | "Unreadable" => "unreadable",
        "NoRoom" => "no_room",
        "StayedBusy" if !is_late => "busy",
        _ => "failed",
    }
}

impl Lookup {
    fn is_over(&self) -> bool {
        self.stage.is_finished()
    }

    /// How many peers have not had a turn yet, and who gets another one after them.
    fn turns_left(&self) -> (usize, Vec<usize>) {
        let peers = self.peers.len();
        let first = &self.had[..self.had.len().min(peers)];
        let busy = first.iter().filter(|(_, answer)| answer == "IsBusy");
        let again = busy.skip(self.had.len() - first.len());
        (
            peers - first.len(),
            again.map(|(place, _)| *place).collect(),
        )
    }

    fn place_of(&self, peer: SocketAddr) -> usize {
        let place = self.peers.iter().position(|other| *other == peer);
        place.expect("one of the peers of this hash") + 1
    }

    /// What the stage has counted it as, or what doesn't fit together.
    fn outcome(&self) -> Result<Option<&'static str>, String> {
        let stats = self.stats.snapshot();
        let refusals = stats.refusals.by_reason().filter(|(_, count)| *count > 0);
        let refusals: BTreeSet<_> = refusals.map(|(label, _)| outcome_of(label)).collect();
        let mut outcomes: Vec<_> = refusals.into_iter().collect();
        if stats.allowed > 0 {
            outcomes.push("Saved");
        }
        if stats.all_peers_failed + stats.out_of_time > 0 {
            outcomes.push(match self.ended {
                Some(Ended {
                    comes_again: true, ..
                }) => "NoRoom",
                _ if stats.peer_occurrences_busy > 0 => "StayedBusy",
                _ => "NoPeer",
            });
        }
        let is_late = stats.out_of_time > 0;
        let left = [stats.refused, stats.banned];
        let is_right = match outcomes[..] {
            [] => return Ok(None),
            ["Odd" | "Unreadable"] => left == [1, 0],
            // The stage counts it once the database has answered.
            ["Unwanted"] => left == [0, u64::from(self.is_over() && !self.was_stopped)],
            ["Saved"] => left == [0, 0],
            // For the stage, that is more important than the time.
            ["NoRoom"] => left == [0, 0] && !is_late,
            ["NoPeer" | "StayedBusy"] => left == [0, 0] && is_late == self.in_time.is_some(),
            _ => false,
        };
        let has_to_end = (!self.was_stopped).then(|| end_of(outcomes[0], is_late));
        match &self.ended {
            _ if !is_right => Err(format!("{outcomes:?}, and it counts {stats:?}")),
            Some(ended) if ended.how.iter().copied().ne(has_to_end) => {
                Err(format!("{outcomes:?}, and it ends as {:?}", ended.how))
            }
            _ => Ok(Some(outcomes[0])),
        }
    }
}

impl Crawler {
    fn start(bug: Option<String>) -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        // Outside of the runtime, `Instant::now` gives the real time and not that of the paused clock.
        let tried =
            runtime.block_on(async { DhtTriedInfoHashes::new(Some(DhtWhichHashesRest::Count)) });
        Self {
            bug,
            defects: BTreeSet::new(),
            is_just_allowed: false,
            torrent: good(0),
            is_saved: false,
            lookup: None,
            waiting: Waiting::default(),
            blocker: Arc::default(),
            tried,
            budget: Budget::new(HELD_LIMIT),
            failures: 0,
            runtime,
        }
    }

    /// The first two stages ask this when they hear of the hash.
    fn goes_on(&self) -> bool {
        let hash = self.hash();
        self.runtime
            .block_on(async { self.tried.goes_on(hash, PEERS_AT.into()) })
    }

    /// How many lookups have ended in each way.
    fn ends(&self) -> BTreeMap<&'static str, u64> {
        let mut ends = BTreeMap::new();
        for ([_, _, end], count) in self.tried.counts().lookups {
            *ends.entry(end).or_default() += count;
        }
        ends
    }

    fn hash(&self) -> InfoHash {
        InfoHash::from_slice(&self.torrent.hash()).unwrap()
    }

    fn is_blocked(&self) -> bool {
        lock(&self.blocker.blocked).contains(self.hash().as_bytes())
    }

    fn is_idle(&self) -> bool {
        self.lookup.as_ref().is_none_or(Lookup::is_over)
    }

    /// What it does, or why that can't be.
    fn phase(&self) -> Result<Value, String> {
        let Some(lookup) = self.lookup.as_ref().filter(|lookup| !lookup.is_over()) else {
            return Ok(json!("Idle"));
        };
        if self.blocker.is_asked() {
            return Ok(json!("Blocks"));
        }
        let Some(asked) = lock(&self.waiting).as_ref().map(|asked| asked.peer) else {
            return Err("it waits for nobody".to_owned());
        };
        let (left, again) = lookup.turns_left();
        let next = if left > 0 {
            Some(lookup.peers.len() - left + 1)
        } else {
            again.first().copied()
        };
        if next != Some(lookup.place_of(asked)) {
            return Err(format!("it asks {asked}, whose turn it isn't"));
        }
        let stats = lookup.stats.snapshot();
        Ok(json!({ "Asks": {
            "left": left,
            "again": again,
            "lacked_room": stats.request_attempts_no_memory > 0,
            "stayed_busy": stats.peer_occurrences_busy > 0,
        }}))
    }

    fn counted(&self) -> Result<Option<&'static str>, String> {
        self.lookup.as_ref().map_or(Ok(None), Lookup::outcome)
    }

    /// What can't be, in words. The model has none for it, so its state says only that there is something.
    fn wrong(&self) -> Vec<String> {
        // A stage here handles one lookup. Its local verdict is final even while a block waits.
        let aligned = self.counted().and_then(|counted| {
            if let Some(lookup) = &self.lookup {
                let actual = lookup.stats.metadata_policy().map(|n| n.get());
                let expected = ["Saved", "Unwanted"].map(|v| u64::from(counted == Some(v)));
                if actual != expected {
                    return Err(format!(
                        "local metadata decisions {actual:?}, expected {expected:?}"
                    ));
                }
            }
            Ok(())
        });
        let wrong = [self.phase().err(), aligned.err()];
        wrong.into_iter().flatten().collect()
    }

    fn state(&self) -> Value {
        let mut state = json!({
            "defects": self.defects,
            "is_just_allowed": self.is_just_allowed,
            "phase": self.phase().unwrap_or_else(|_| json!("Idle")),
            "is_saved": self.is_saved,
            "is_blocked": self.is_blocked(),
            "counted": self.counted().unwrap_or_default(),
            "came": null,
            "times": 0,
            "peers": 0,
            "had": [],
            "in_time": null,
            "was_cut_short": false,
            "adds_up": self.wrong().is_empty(),
        });
        if let Some(lookup) = &self.lookup {
            let stats = lookup.stats.snapshot();
            let came = (stats.request_attempts_succeeded > 0).then_some(&self.defects);
            state["came"] = json!(came);
            state["times"] = json!(stats.request_attempts_succeeded);
            state["peers"] = json!(lookup.peers.len());
            let had = lookup.had.iter();
            let had = had.map(|(place, answer)| json!({ "place": place, "answer": answer }));
            state["had"] = had.collect();
            state["in_time"] = json!(lookup.in_time);
            state["was_cut_short"] = json!(lookup.was_stopped || stats.block_failed_ignored > 0);
        }
        state
    }

    /// Lets the stage run until it waits for something from outside.
    fn settle(&mut self) {
        let mut before = Value::Null;
        for _ in 0..1_000 {
            self.runtime.block_on(async {
                for _ in 0..20 {
                    tokio::task::yield_now().await;
                }
            });
            let hash = self.hash();
            if let Some(lookup) = &mut self.lookup {
                while let Ok(request) = lookup.saves.try_recv() {
                    assert_eq!(request.info_hash, hash, "another hash is saved");
                    assert!(!self.is_saved, "it is saved twice");
                    self.is_saved = true;
                }
            }
            self.end();
            let now = self.state();
            if now == before {
                return;
            }
            before = now;
        }
        panic!("the stage never waits: {before}");
    }

    /// Asks the first stages once, as soon as the lookup is over.
    fn end(&mut self) {
        let Some(lookup) = &self.lookup else { return };
        if !lookup.is_over() || lookup.ended.is_some() {
            return;
        }
        let mut how = self.ends();
        how.retain(|end, count| *count > lookup.ends_before[end]);
        let ended = Ended {
            comes_again: self.goes_on(),
            how: how.into_keys().collect(),
        };
        if let Some(lookup) = &mut self.lookup {
            lookup.ended = Some(ended);
        }
    }

    /// Looks for the hash at this many peers.
    fn find(&mut self, peers: usize) {
        let _ = self.goes_on();
        let ends_before = self.ends();
        let peers: Vec<_> = (1..=peers)
            .map(|peer| {
                let port = u16::try_from(peer).unwrap();
                SocketAddr::from((PEERS_AT, port))
            })
            .collect();
        let network = Network {
            requester: DhtPeerWireMetaInfoRequester::with_config(
                bitmagnet_dht::NodeId::from(*b"-XX0001-us0123456789"),
                self.budget.clone(),
                // The time for the hash is up before a peer has taken too long.
                DhtPeerWireMetaInfoRequesterConfig {
                    connect_timeout: TIME_FOR_ONE_HASH * 2,
                    request_timeout: TIME_FOR_ONE_HASH * 2,
                    ..DhtPeerWireMetaInfoRequesterConfig::default()
                },
            ),
            waiting: Arc::clone(&self.waiting),
            bug: self.bug.clone(),
        };
        let (input, receiver) = dht_request_meta_info_channel_with_capacity(NonZeroUsize::MIN);
        let (torrents, saves) = dht_persist_torrent_channel_with_capacity(NonZeroUsize::MIN);
        let (stage, stats) = DhtRequestMetaInfoWorker::new(
            receiver,
            torrents,
            Arc::new(network),
            Arc::clone(&self.blocker) as _,
        );
        let stage = stage.telling(Lookups::heard_by(self.tried.clone()));
        let (stop, stops) = oneshot::channel::<()>();
        let stage = self
            .runtime
            .spawn(stage.run(crate::stage::test_stage_stop(async move {
                let _ = stops.await;
            })));
        let request = DhtMetaInfoRequest {
            info_hash: self.hash(),
            source_node_addr: peers[0],
            peers: peers.clone(),
        };
        let sent = input.send(request).now_or_never();
        assert!(matches!(sent, Some(Ok(()))), "the queue has room");
        self.lookup = Some(Lookup {
            peers,
            had: Vec::new(),
            in_time: None,
            was_stopped: false,
            ends_before,
            ended: None,
            stop: Some(stop),
            stage,
            stats,
            saves,
        });
    }

    /// The peer that is asked sends this, and waits for more questions.
    fn send(&mut self, to: &mut DuplexStream, parts: &[Vec<u8>]) {
        let sent = async {
            for part in parts {
                // The crawler may have left.
                if to.write_all(part).await.is_err() {
                    break;
                }
            }
        };
        sent.now_or_never().expect("the stream has room");
        self.settle();
    }

    /// Takes all the room that peers have, and lets somebody wait for more.
    fn fill(&self) -> (Vec<Share>, JoinHandle<()>) {
        // Outside of the runtime, this would be the real time and not that of the paused clock.
        let now = self.runtime.block_on(async { Instant::now() });
        let later = now + TIME_FOR_ONE_HASH * 2;
        let mut taken = Vec::new();
        loop {
            let free = HELD_LIMIT - self.budget.stats().held;
            if free == 0 {
                break;
            }
            let mut share = self.budget.share();
            let size = free.min(HELD_LIMIT / 256);
            let took = share.resize(size, later).now_or_never();
            assert!(matches!(took, Some(Ok(()))), "there is room for {size}");
            taken.push(share);
        }
        let mut waits = taken.pop().expect("somebody has taken it");
        let waits = self.runtime.spawn(async move {
            let _ = waits.resize(HELD_LIMIT / 128, later).await;
        });
        (taken, waits)
    }

    fn answer(&mut self, answer: &str) -> bool {
        let Some(asked) = self.waiting_peer() else {
            return false;
        };
        let lookup = self.lookup.as_mut().expect("somebody asks");
        let place = lookup.place_of(asked.peer);
        lookup.had.push((place, answer.to_owned()));
        if answer == "IsBusy" {
            asked.is_busy.send(()).expect("the stage waits for it");
            self.settle();
            return true;
        }
        let mut peer = asked.stream;
        let hash = self.torrent.hash();
        let has = self.torrent.conversation();
        match answer {
            "TheMetadata" => self.send(&mut peer, &has),
            "NothingOfUse" => {
                self.failures += 1;
                match self.failures % 4 {
                    // It closes the connection.
                    0 => {}
                    1 => self.send(&mut peer, &[greeting("AboutAnotherTorrent", hash)]),
                    2 => {
                        let rejects = about_metadata("d8:msg_typei2e5:piecei0ee", b"");
                        self.send(&mut peer, &[&has[..2], &[rejects]].concat());
                    }
                    _ => {
                        let mut metadata = self.torrent.metadata();
                        *metadata.last_mut().unwrap() ^= 1;
                        self.send(&mut peer, &conversation(hash, &metadata));
                    }
                }
            }
            "MoreThanFits" => {
                // Whoever has something already and finds no room gives up at once, if another one waits.
                let (first, second) = has.split_at(3);
                self.send(&mut peer, first);
                let (_taken, waits) = self.fill();
                self.settle();
                assert!(!waits.is_finished(), "nobody waits for room");
                self.send(&mut peer, second);
                waits.abort();
            }
            _ => panic!("{answer} is no answer"),
        }
        drop(peer);
        self.settle();
        true
    }

    fn waiting_peer(&self) -> Option<Asked> {
        lock(&self.waiting).take()
    }

    /// Does what the step says, or refuses it if it can't be.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        let took = self.take(action, args);
        // Only now, since the driver itself fills the room for `MoreThanFits`.
        if self.is_idle() {
            assert_eq!(self.budget.stats().held, 0, "nobody needs it any more");
        }
        took
    }

    fn take(&mut self, action: &str, args: &[Value]) -> bool {
        if self.bug.as_deref() == Some("refuses-everything") {
            return false;
        }
        match action {
            "another_hash" => {
                let state = self.state();
                let is_done = !state["counted"].is_null() || state["was_cut_short"] == true;
                if !self.is_idle() || !is_done {
                    return false;
                }
                let defects = args[0].as_array().expect("a set");
                let defects = defects.iter().map(|defect| defect.as_str().unwrap());
                let defects = defects.map(str::to_owned).collect();
                let is_just_allowed = args[1].as_bool().expect("yes or no");
                if !is_possible(&defects, is_just_allowed) {
                    return false;
                }
                (self.defects, self.is_just_allowed) = (defects, is_just_allowed);
                let number = self.torrent.number + 1;
                self.torrent = torrent(&self.defects, self.is_just_allowed, number);
                self.is_saved = false;
                self.lookup = None;
            }
            "finds" => {
                if !self.is_idle() || self.is_saved || self.is_blocked() {
                    return false;
                }
                self.find(usize::try_from(args[0].as_u64().unwrap()).unwrap());
            }
            "asks" => return self.answer(args[0].as_str().expect("an answer")),
            "time_runs_out" => {
                let is_asked = lock(&self.waiting).is_some();
                let Some(lookup) = self.lookup.as_mut().filter(|_| is_asked) else {
                    return false;
                };
                lookup.in_time = Some(lookup.had.len());
                self.runtime
                    .block_on(tokio::time::advance(TIME_FOR_ONE_HASH));
            }
            "blocks" => {
                if !self.blocker.is_asked() {
                    return false;
                }
                let answer = lock(&self.blocker.waiting).take().unwrap();
                let works = args[0].as_bool().expect("yes or no");
                answer.send(works).expect("somebody waits for it");
            }
            "stops" => {
                let Some(lookup) = self.lookup.as_mut().filter(|lookup| !lookup.is_over()) else {
                    return false;
                };
                lookup.was_stopped = true;
                let stop = lookup.stop.take().expect("it stops once");
                stop.send(()).expect("the stage runs");
            }
            _ => panic!("{action} is no step"),
        }
        self.settle();
        true
    }
}

/// So the driver's torrents are what the model says, whatever the stage makes of them.
#[test]
fn a_driven_torrent_has_the_defects_of_its_name() {
    for number in 0..12 {
        for name in ["ShortName", "TooSmall", "NoText", "HashOfTheOtherVersion"] {
            let defects = BTreeSet::from([name.to_owned()]);
            let torrent = torrent(&defects, false, number);
            let metadata = torrent.metadata();
            let checked = bitmagnet_metainfo::CheckedInfo::new(torrent.hash(), &metadata).unwrap();
            let refused = checked.admit().unwrap_err();
            let counts = MetadataCounts::default();
            counts.refuse(refused.reason());
            let counted = counts.get().by_reason().filter(|(_, count)| *count > 0);
            let label = match name {
                "ShortName" => "short_name",
                "TooSmall" => "small",
                "NoText" => "no_text",
                _ => "other_hash",
            };
            assert_eq!(counted.collect::<Vec<_>>(), [(label, 1)], "{number}");
        }
        for name in UNREADABLE {
            let defects = BTreeSet::from([name.to_owned()]);
            let torrent = torrent(&defects, false, number);
            let metadata = torrent.metadata();
            let refused = bitmagnet_metainfo::CheckedInfo::new(torrent.hash(), &metadata)
                .and_then(bitmagnet_metainfo::CheckedInfo::admit)
                .unwrap_err();
            let reason = refused.reason();
            assert!(
                matches!(reason, Reason::Unreadable(_)),
                "{number}: {reason:?}"
            );
        }
        for is_just_allowed in [false, true] {
            let torrent = torrent(&BTreeSet::new(), is_just_allowed, number);
            let metadata = torrent.metadata();
            let checked = bitmagnet_metainfo::CheckedInfo::new(torrent.hash(), &metadata).unwrap();
            assert!(checked.admit().is_ok(), "{number}");
        }
    }
}

/// So a mistake of the driver shows without Spock too.
#[test]
fn the_driver_takes_each_step() {
    let mut crawler = Crawler::start(None);
    let mut step = |action: &str, args: &[Value], phase: &str, counted: Value| {
        assert!(crawler.step(action, args), "{action} {args:?}");
        let state = crawler.state();
        assert!(
            crawler.wrong().is_empty(),
            "{action} {args:?}: {:?}",
            crawler.wrong()
        );
        let is = match &state["phase"] {
            Value::Object(phase) => phase.keys().next().map(String::as_str),
            phase => phase.as_str(),
        };
        assert_eq!(is, Some(phase), "{action} {args:?}: {state}");
        assert_eq!(state["counted"], counted, "{action} {args:?}: {state}");
        state
    };
    let nobody = Value::Null;
    let good = [json!([]), json!(false)];

    // The clock of the runtime gets far ahead of the real one.
    for _ in 0..3 {
        step("finds", &[json!(2)], "Asks", nobody.clone());
        step("asks", &[json!("MoreThanFits")], "Asks", nobody.clone());
        let late = step("time_runs_out", &[], "Idle", json!("NoRoom"));
        assert_eq!(late["in_time"], 1);
        step("another_hash", &good, "Idle", nobody.clone());
    }

    let lookups: [(usize, &[&str], &str); 9] = [
        (1, &["TheMetadata"], "Saved"),
        (1, &["NothingOfUse"], "NoPeer"),
        (1, &["MoreThanFits"], "NoRoom"),
        (2, &["MoreThanFits", "NothingOfUse"], "NoRoom"),
        (3, &["NothingOfUse", "MoreThanFits", "TheMetadata"], "Saved"),
        (1, &["IsBusy", "TheMetadata"], "Saved"),
        (1, &["IsBusy", "IsBusy"], "StayedBusy"),
        (2, &["IsBusy", "NothingOfUse", "NothingOfUse"], "NoPeer"),
        (2, &["IsBusy", "MoreThanFits", "IsBusy"], "NoRoom"),
    ];
    for (peers, answers, counted) in lookups {
        step("finds", &[json!(peers)], "Asks", nobody.clone());
        let (last, others) = answers.split_last().unwrap();
        for answer in others {
            step("asks", &[json!(answer)], "Asks", nobody.clone());
        }
        step("asks", &[json!(last)], "Idle", json!(counted));
        step("another_hash", &good, "Idle", nobody.clone());
    }

    step("finds", &[json!(2)], "Asks", nobody.clone());
    step("asks", &[json!("IsBusy")], "Asks", nobody.clone());
    step("time_runs_out", &[], "Idle", json!("NoPeer"));

    // The first peer was busy in both turns. But the time was up, so the hash rests as after a failure.
    step("finds", &[json!(2)], "Asks", nobody.clone());
    for _ in 0..3 {
        step("asks", &[json!("IsBusy")], "Asks", nobody.clone());
    }
    step("time_runs_out", &[], "Idle", json!("StayedBusy"));

    step("finds", &[json!(1)], "Asks", nobody.clone());
    let stopped = step("stops", &[], "Idle", nobody.clone());
    assert_eq!(stopped["was_cut_short"], true);

    let short = [json!(["ShortName"]), json!(false)];
    step("another_hash", &short, "Idle", nobody.clone());
    step("finds", &[json!(1)], "Asks", nobody.clone());
    step("asks", &[json!("TheMetadata")], "Blocks", json!("Unwanted"));
    let blocked = step("blocks", &[json!(true)], "Idle", json!("Unwanted"));
    assert_eq!(
        (&blocked["is_blocked"], &blocked["is_saved"]),
        (&json!(true), &json!(false))
    );

    // Each torrent, whatever is wrong with it, can lack room first.
    for (defects, counted) in [
        (json!(["HashOfTheOtherVersion"]), "Odd"),
        (
            json!(["HashOfTheOtherVersion", "ShortName", "NoText"]),
            "Odd",
        ),
        (json!(["UnknownVersion", "TooSmall"]), "Unreadable"),
        (json!(["NoDictionary"]), "Unreadable"),
    ] {
        step(
            "another_hash",
            &[defects, json!(false)],
            "Idle",
            nobody.clone(),
        );
        step("finds", &[json!(2)], "Asks", nobody.clone());
        step("asks", &[json!("MoreThanFits")], "Asks", nobody.clone());
        step("asks", &[json!("TheMetadata")], "Idle", json!(counted));
    }

    // Three reasons make one decision, even if the block fails or the crawler stops.
    let three = [json!(["ShortName", "TooSmall", "NoText"]), json!(false)];
    step("another_hash", &three, "Idle", nobody.clone());
    for action in ["blocks", "stops"] {
        step("finds", &[json!(1)], "Asks", nobody.clone());
        step("asks", &[json!("TheMetadata")], "Blocks", json!("Unwanted"));
        let args = (action == "blocks").then_some(Value::Bool(false));
        let end = step(action, args.as_slice(), "Idle", json!("Unwanted"));
        assert_eq!(end["was_cut_short"], true);
        assert_eq!(end["is_blocked"], false);
    }

    // Spock also offers what can't be.
    for (defects, is_just_allowed) in [
        (json!(["NoDictionary", "NoText"]), false),
        (json!(["UnknownVersion"]), false),
        (
            json!(["UnknownVersion", "TooSmall", "HashOfTheOtherVersion"]),
            false,
        ),
        (json!(["ShortName"]), true),
    ] {
        let args = [defects, json!(is_just_allowed)];
        assert!(!crawler.step("another_hash", &args), "{args:?}");
    }
    for (action, args) in [
        ("asks", vec![json!("TheMetadata")]),
        ("time_runs_out", vec![]),
        ("blocks", vec![json!(true)]),
        ("stops", vec![]),
    ] {
        assert!(!crawler.step(action, &args), "{action}");
    }
}

const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_METADATA_ADMISSION";

/// Answers `spock test`. Without it there is nothing to do here.
#[test]
fn drive() {
    let Some(replies) = std::env::var_os(REPLIES) else {
        println!("{REPLIES} is not set, run by spock test");
        return;
    };
    let mut replies = std::fs::OpenOptions::new()
        .write(true)
        .open(replies)
        .expect("open the way back to spock");
    let setup = std::env::var(SETUP).expect("`right`, or a bug");
    let bug = (setup != "right").then_some(setup);
    let mut crawler = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                let crawler = crawler.insert(Crawler::start(bug.clone()));
                json!({ "state": crawler.state() })
            }
            "step" => {
                let crawler = crawler.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = crawler.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                for wrong in crawler.wrong() {
                    eprintln!("{action} doesn't add up: {wrong}");
                }
                json!({ "outcome": outcome, "state": crawler.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}

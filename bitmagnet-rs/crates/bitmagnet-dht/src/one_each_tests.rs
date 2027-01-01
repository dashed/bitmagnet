//! Generated histories: offers, work and stops on the real lanes, beside a list of who is where.

use std::collections::{BTreeSet, VecDeque};
use std::future::Future;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal, Seen};
use tokio::task::JoinSet;

use super::*;

type Key = u8;
/// The key again, and which offer this was.
type Item = (Key, usize);

const KEYS: Key = 5;

#[derive(Clone, Debug, PartialEq)]
enum Step {
    Offer(usize, Key),
    OfferToAny(Key),
    /// Whoever made this offer doesn't wait any longer. The number is one of those that wait.
    GiveUp(usize),
    /// A worker of this lane takes the next item.
    Take(usize),
    /// One of those at work is done, or panics.
    End(usize),
    Panic(usize),
    /// The workers of this lane are gone, and what they had in their queue too.
    Stop(usize),
}

fn history() -> BoxGen<([usize; 3], Vec<Step>)> {
    let lane = || gens::int(0..=2_usize);
    let key = || gens::int(0..=KEYS - 1);
    let one = || gens::int(0..=9_usize);
    let step = gens::frequency(vec![
        (
            8,
            BoxGen::new((lane(), key()).map(|(lane, key)| Step::Offer(lane, key))),
        ),
        (4, BoxGen::new(key().map(Step::OfferToAny))),
        (1, BoxGen::new(one().map(Step::GiveUp))),
        (6, BoxGen::new(lane().map(Step::Take))),
        (3, BoxGen::new(one().map(Step::End))),
        (1, BoxGen::new(one().map(Step::Panic))),
        (1, BoxGen::new(lane().map(Step::Stop))),
    ]);
    let room = || gens::int(1..=2_usize);
    let rooms = (room(), room(), room()).map(|(a, b, c)| [a, b, c]);
    (rooms, gens::vec(step).len(0..=80)).boxed()
}

/// What a worker or a producer does wrong.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Plant {
    Nothing,
    OffersWithoutPermits,
    DropsThePermitWhenTheWorkBegins,
    ForgetsThePermit,
}

type Answer = Result<usize, NotQueued>;

struct Waiting {
    item: Item,
    lanes: BTreeSet<usize>,
    offer: Pin<Box<dyn Future<Output = Answer>>>,
}

impl Waiting {
    fn poll(&mut self) -> Option<Answer> {
        match self
            .offer
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
        {
            Poll::Ready(answer) => Some(answer),
            Poll::Pending => None,
        }
    }
}

type ActiveWork = (usize, Key, Option<Held<Key, Item>>);

struct Lanes {
    real: Rc<OneEach<Key, Item>>,
    receivers: [Option<Receiver<Key, Item>>; 3],
    rooms: [usize; 3],
    plant: Plant,
    // What has to be there.
    queued: [VecDeque<Item>; 3],
    at_work: Vec<ActiveWork>,
    waiting: Vec<Waiting>,
    offers: usize,
}

macro_rules! ensure {
    ($holds:expr, $($text:tt)*) => {
        if !$holds {
            return Err(format!($($text)*));
        }
    };
}

impl Lanes {
    fn new(rooms: [usize; 3], plant: Plant) -> Self {
        let (real, receivers) = OneEach::new(rooms.map(|room| NonZeroUsize::new(room).unwrap()));
        Self {
            real: Rc::new(real),
            receivers: receivers.map(Some),
            rooms,
            plant,
            queued: Default::default(),
            at_work: Vec::new(),
            waiting: Vec::new(),
            offers: 0,
        }
    }

    fn with_workers(&self) -> BTreeSet<usize> {
        (0..3)
            .filter(|lane| self.receivers[*lane].is_some())
            .collect()
    }

    fn has_room(&self, lane: usize) -> bool {
        self.queued[lane].len() < self.rooms[lane]
    }

    /// Everything that has a permit in this lane.
    fn there(&self, lane: usize) -> Vec<Key> {
        let queued = self.queued[lane].iter().map(|(key, _)| *key);
        let at_work = self.at_work.iter().filter(|(at, ..)| *at == lane);
        let waiting = self
            .waiting
            .iter()
            .filter(|wait| wait.lanes.contains(&lane));
        queued
            .chain(at_work.map(|(_, key, _)| *key))
            .chain(waiting.map(|wait| wait.item.0))
            .collect()
    }

    fn step(&mut self, step: &Step) -> Result<(), String> {
        match *step {
            Step::Offer(lane, key) => {
                let item = (key, self.offers);
                let mut to = self.real.lanes()[lane].clone();
                if self.plant == Plant::OffersWithoutPermits {
                    to = to.without_permits();
                }
                let offer = async move {
                    to.reserve(key, item).await.map(|place| {
                        place.fill();
                        lane
                    })
                };
                self.offer(item, [lane].into(), Box::pin(offer))?;
            }
            Step::OfferToAny(key) => {
                let item = (key, self.offers);
                let real = Rc::clone(&self.real);
                let offer = async move { real.offer_to_any(key, item).await };
                self.offer(item, (0..3).collect(), Box::pin(offer))?;
            }
            Step::GiveUp(number) if number < self.waiting.len() => {
                drop(self.waiting.remove(number));
            }
            Step::Take(lane) => {
                let next = self.receivers[lane]
                    .as_mut()
                    .and_then(|from| from.try_recv().ok());
                let expected = self.queued[lane].pop_front();
                ensure!(
                    next.as_ref().map(|held| **held) == expected,
                    "lane {lane} gives {:?}, and {expected:?} is next",
                    next.map(|held| *held)
                );
                if let Some(held) = next {
                    ensure!(held.key() == held.0, "it has another key");
                    let keeps = self.plant != Plant::DropsThePermitWhenTheWorkBegins;
                    self.at_work.push((lane, held.key(), keeps.then_some(held)));
                }
            }
            Step::End(number) if number < self.at_work.len() => {
                let (_, _, held) = self.at_work.remove(number);
                if self.plant == Plant::ForgetsThePermit {
                    #[expect(
                        clippy::mem_forget,
                        reason = "planted bug: simulates leaking a permit"
                    )]
                    std::mem::forget(held);
                }
            }
            Step::Panic(number) if number < self.at_work.len() => {
                let (_, _, held) = self.at_work.remove(number);
                let panics = catch_unwind(AssertUnwindSafe(|| {
                    let _held = held;
                    // Like a panic, but nothing is printed.
                    resume_unwind(Box::new(()));
                }));
                assert!(panics.is_err());
            }
            Step::Stop(lane) => {
                self.receivers[lane] = None;
                self.queued[lane].clear();
            }
            Step::GiveUp(_) | Step::End(_) | Step::Panic(_) => {}
        }
        self.settle()?;
        self.compare()
    }

    /// Makes an offer, and compares the answer with what the list says.
    fn offer(
        &mut self,
        item: Item,
        to: BTreeSet<usize>,
        offer: Pin<Box<dyn Future<Output = Answer>>>,
    ) -> Result<(), String> {
        self.offers += 1;
        let lanes: BTreeSet<_> = to.intersection(&self.with_workers()).copied().collect();
        let is_there = lanes.iter().any(|lane| self.there(*lane).contains(&item.0));
        let has_room = lanes.iter().any(|lane| self.has_room(*lane));
        let mut offer = Waiting { item, lanes, offer };
        let answer = offer.poll();
        match answer {
            Some(Ok(lane)) => {
                ensure!(!is_there, "{item:?} is queued twice");
                ensure!(
                    offer.lanes.contains(&lane) && self.has_room(lane),
                    "{item:?} went to lane {lane}"
                );
                self.queued[lane].push_back(item);
            }
            Some(Err(NotQueued::AlreadyThere)) => ensure!(is_there, "{item:?} was refused"),
            Some(Err(NotQueued::Closed)) => {
                ensure!(offer.lanes.is_empty(), "{item:?} has a lane to go to");
            }
            None => {
                ensure!(!is_there && !has_room, "{item:?} waits");
                ensure!(!offer.lanes.is_empty(), "{item:?} waits for nobody");
                self.waiting.push(offer);
            }
        }
        Ok(())
    }

    /// Those that wait take the room that has become free.
    fn settle(&mut self) -> Result<(), String> {
        let with_workers = self.with_workers();
        let mut number = 0;
        while number < self.waiting.len() {
            self.waiting[number]
                .lanes
                .retain(|lane| with_workers.contains(lane));
            let Some(answer) = self.waiting[number].poll() else {
                number += 1;
                continue;
            };
            let Waiting { item, lanes, .. } = self.waiting.remove(number);
            match answer {
                Ok(lane) => {
                    ensure!(
                        lanes.contains(&lane) && self.has_room(lane),
                        "no room for {item:?}"
                    );
                    // A stop of one lane puts those that wait for several at the end.
                    let first = self.waiting[..number]
                        .iter()
                        .all(|before| !before.lanes.contains(&lane));
                    ensure!(
                        first || with_workers.len() < 3,
                        "{item:?} was not the first"
                    );
                    self.queued[lane].push_back(item);
                }
                Err(NotQueued::Closed) => ensure!(lanes.is_empty(), "{item:?} has a lane to go to"),
                Err(NotQueued::AlreadyThere) => return Err(format!("{item:?} was there first")),
            }
            // It can have had room in another lane, which is for somebody else now.
            number = 0;
        }
        Ok(())
    }

    fn compare(&self) -> Result<(), String> {
        for lane in 0..3 {
            let there = self.there(lane);
            let expected: HashSet<_> = there.iter().copied().collect();
            ensure!(
                there.len() == expected.len(),
                "lane {lane} has one twice: {there:?}"
            );
            let mut keys = self.real.lanes()[lane].keys();
            if self.receivers[lane].is_none() {
                // Nobody can be offered here any more. Who waited for this lane too when it stopped keeps
                // its permit until the offer has its answer. What is at work here has to be there.
                keys.retain(|key| {
                    expected.contains(key) || !self.waiting.iter().any(|wait| wait.item.0 == *key)
                });
            }
            ensure!(
                keys == expected,
                "lane {lane} has permits for {keys:?}, and {expected:?} are there"
            );
        }
        for wait in &self.waiting {
            let stuck = wait.lanes.iter().find(|lane| self.has_room(**lane));
            ensure!(
                stuck.is_none(),
                "{:?} waits, and lane {stuck:?} has room",
                wait.item
            );
        }
        Ok(())
    }

    fn run(&mut self, steps: &[Step]) -> Result<(), String> {
        for step in steps {
            self.step(step)?;
        }
        // In the end everybody goes, in whatever way, and nothing is left behind.
        self.waiting.clear();
        self.at_work.clear();
        self.receivers = [None, None, None];
        let left = self.real.lanes().each_ref().map(Lane::keys);
        ensure!(
            left.iter().all(HashSet::is_empty),
            "{left:?} are never offered again"
        );
        Ok(())
    }
}

fn histories(plant: Plant, tests: u64) -> Report {
    let config = Config::default()
        .name("one_each")
        .seed(20_261_225)
        .tests(tests)
        .no_regressions();
    bitmagnet_campaign::run(
        &config,
        history(),
        move |(rooms, steps): ([usize; 3], Vec<Step>)| match Lanes::new(rooms, plant).run(&steps) {
            Ok(()) => {
                let mut seen = Seen::nothing();
                seen.mark(
                    steps.iter().any(|s| matches!(s, Step::Offer(..))),
                    "direct offer",
                );
                seen.mark(
                    steps.iter().any(|s| matches!(s, Step::OfferToAny(_))),
                    "offer to any",
                );
                seen.mark(
                    steps.iter().any(|s| matches!(s, Step::GiveUp(_))),
                    "give up",
                );
                seen.mark(steps.iter().any(|s| matches!(s, Step::Panic(_))), "panic");
                seen.mark(steps.iter().any(|s| matches!(s, Step::Stop(_))), "stop");
                Ok(seen)
            }
            Err(what) => Err(Refusal::from_message(what)),
        },
    )
}

#[test]
fn a_lane_has_one_of_each_until_the_work_ends() {
    let report = histories(Plant::Nothing, 3_000);
    assert_seen(
        &report,
        [
            ("direct offer", 1),
            ("offer to any", 1),
            ("give up", 1),
            ("panic", 1),
            ("stop", 1),
        ],
    );
}

#[test]
fn who_does_not_keep_to_it_is_noticed() {
    for plant in [
        Plant::OffersWithoutPermits,
        Plant::DropsThePermitWhenTheWorkBegins,
        Plant::ForgetsThePermit,
    ] {
        let report = histories(plant, 1_000);
        assert!(report.failure.is_some(), "nobody noticed {plant:?}");
    }
}

/// Many offers at once, for lanes with several workers, on several threads.
#[derive(Clone, Debug, PartialEq)]
struct Rush {
    room: usize,
    workers: usize,
    /// To this lane, or to any of them, and how that work ends.
    offers: Vec<(Option<usize>, Key, End)>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    Done(u8),
    Panics,
    Aborted,
}

fn rush() -> BoxGen<Rush> {
    let end = gens::frequency(vec![
        (4, BoxGen::new(gens::int(0..=3_u8).map(End::Done))),
        (1, BoxGen::new(gens::int(0..=0_u8).map(|_| End::Panics))),
        (1, BoxGen::new(gens::int(0..=0_u8).map(|_| End::Aborted))),
    ]);
    let lane = gens::int(0..=3_usize).map(|lane| (lane < 3).then_some(lane));
    let offer = (lane, gens::int(0..=KEYS - 1), end);
    (
        gens::int(1..=3_usize),
        gens::int(1..=4_usize),
        gens::vec(offer).len(0..=60),
    )
        .map(|(room, workers, offers)| Rush {
            room,
            workers,
            offers,
        })
        .boxed()
}

/// Is there as long as the work on this key goes on.
struct AtWork<'a>(&'a AtomicUsize);

impl<'a> AtWork<'a> {
    fn new(count: &'a AtomicUsize, most: &AtomicUsize) -> Self {
        most.fetch_max(count.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
        Self(count)
    }
}

impl Drop for AtWork<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

async fn work(
    held: Held<Key, End>,
    counts: Arc<[AtomicUsize; KEYS as usize]>,
    most: Arc<AtomicUsize>,
) {
    let _at_work = AtWork::new(&counts[usize::from(held.key())], &most);
    match *held {
        End::Done(turns) => {
            for _ in 0..turns {
                tokio::task::yield_now().await;
            }
        }
        End::Panics => resume_unwind(Box::new(())),
        End::Aborted => std::future::pending().await,
    }
}

async fn run_workers(
    mut from: Receiver<Key, End>,
    workers: usize,
    most: Arc<AtomicUsize>,
) -> usize {
    let counts = Arc::new(std::array::from_fn(|_| AtomicUsize::new(0)));
    let mut tasks = JoinSet::new();
    let mut begun = 0;
    loop {
        tokio::select! {
            _ = tasks.join_next(), if !tasks.is_empty() => {}
            next = from.recv(), if tasks.len() < workers => {
                let Some(held) = next else { break };
                begun += 1;
                let is_aborted = *held == End::Aborted;
                let task = tasks.spawn(work(held, Arc::clone(&counts), Arc::clone(&most)));
                if is_aborted {
                    task.abort();
                }
            }
        }
    }
    while tasks.join_next().await.is_some() {}
    begun
}

async fn run_rush(rush: Rush) -> Result<(), String> {
    let room = NonZeroUsize::new(rush.room).unwrap();
    let (lanes, receivers) = OneEach::new([room; 3]);
    let lanes = Arc::new(lanes);
    let most = Arc::new(AtomicUsize::new(0));
    let mut stages = JoinSet::new();
    for receiver in receivers {
        stages.spawn(run_workers(receiver, rush.workers, Arc::clone(&most)));
    }
    let mut offers = JoinSet::new();
    for (lane, key, end) in rush.offers {
        let lanes = Arc::clone(&lanes);
        offers.spawn(async move {
            match lane {
                Some(lane) => {
                    let place = lanes.lanes()[lane].reserve(key, end).await;
                    place.map(Place::fill)
                }
                None => lanes.offer_to_any(key, end).await.map(|_| ()),
            }
        });
    }
    let mut queued = 0;
    while let Some(answer) = offers.join_next().await {
        match answer.expect("an offer does not panic") {
            Ok(()) => queued += 1,
            Err(NotQueued::AlreadyThere) => {}
            Err(NotQueued::Closed) => return Err("the workers are there".to_owned()),
        }
    }
    let permits = lanes.lanes()[0].permits.clone();
    drop(lanes);
    let begun: usize = stages.join_all().await.into_iter().sum();
    ensure!(begun == queued, "{queued} were queued, and {begun} came");
    let most = most.load(Ordering::SeqCst);
    ensure!(most <= 1, "{most} at once with the same key");
    let left = permits.lock().len();
    ensure!(left == 0, "{left} keys are never offered again");
    Ok(())
}

#[test]
fn many_at_once_are_one_of_each() {
    let config = Config::default()
        .name("one_each_at_once")
        .seed(20_261_225)
        .tests(300)
        .no_regressions();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    let report = bitmagnet_campaign::run(&config, rush(), move |rush: Rush| {
        match runtime.block_on(run_rush(rush)) {
            Ok(()) => Ok(Seen::from_iter(["concurrent rush"])),
            Err(what) => Err(Refusal::from_message(what)),
        }
    });
    assert_seen(&report, [("concurrent rush", 1)]);
}

#[tokio::test]
async fn offer_to_any_rotates_deterministically_across_open_lanes() {
    let room = NonZeroUsize::new(2).unwrap();
    let (lanes, mut receivers) = OneEach::<u8, u8>::new([room; 3]);

    // When all three lanes have room, consecutive offers rotate deterministically 0, 1, 2, 0, 1, 2
    // and release the permits of the unchosen lanes.
    let mut chosen = Vec::new();
    for key in 0u8..6 {
        let lane = lanes.offer_to_any(key, key).await.unwrap();
        chosen.push(lane);
        for other in 0..3 {
            if other != lane {
                assert!(!lanes.lanes()[other].keys().contains(&key));
            }
        }
    }
    assert_eq!(chosen, vec![0, 1, 2, 0, 1, 2]);

    // Drain lane 1 and close lane 0; the next offer starts at lane 0 (closed -> skipped) and
    // deterministically lands in lane 1 (open with room), releasing lane 2's permit.
    let _ = receivers[0].try_recv().unwrap();
    let _ = receivers[0].try_recv().unwrap();
    receivers[0].close();
    let _ = receivers[1].try_recv().unwrap();
    assert_eq!(lanes.offer_to_any(9, 9).await, Ok(1));
    assert!(!lanes.lanes()[0].keys().contains(&9));
    assert!(lanes.lanes()[1].keys().contains(&9));
    assert!(!lanes.lanes()[2].keys().contains(&9));
}

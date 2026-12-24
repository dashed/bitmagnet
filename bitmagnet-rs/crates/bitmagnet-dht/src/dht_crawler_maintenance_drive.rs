//! Takes the steps `spock test` picks from `docs/dev/rust-rewrite/spec/maintenance_stop.spock` with the
//! real supervisor of the crawler's maintenance. `drive-maintenance-stop.sh` starts it.
//!
//! What is real: how the supervisor starts its children, hears a stop, tells them, waits for them, and
//! what it says at the end. What is not: a child is only a task that ends when a step says so. With the
//! real children, which of them sees a closed queue before it hears the stop is a race. Here it is a
//! step, so the order is the model's.
//!
//! `a_stop_is_clean_in_whatever_order_the_children_hear_it` in `bitmagnet-dht-crawler` has the race
//! itself, with the real children on several threads.

use std::io::{BufRead as _, Write as _};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Waker;

use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

use super::*;

/// How often everybody gets a turn before the driver looks. No chain of wake-ups is as long.
const TURNS: usize = 100;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    HeardTheStop,
    QueueClosed,
    Failed,
    Panicked,
}

struct OnPurpose;

fn name(child: DhtCrawlerMaintenanceChild) -> String {
    format!("{child:?}")
}

fn names(children: &[DhtCrawlerMaintenanceChild]) -> Vec<String> {
    children.iter().copied().map(name).collect()
}

fn parse(value: &Value) -> usize {
    MAINTENANCE_CHILDREN
        .into_iter()
        .position(|child| value.as_str() == Some(&name(child)))
        .unwrap_or_else(|| panic!("{value} is no child"))
}

/// What the real child says after such an end.
fn exit(child: DhtCrawlerMaintenanceChild, end: End) -> ChildExit {
    type Child = DhtCrawlerMaintenanceChild;
    let is_stopped = match end {
        End::HeardTheStop => true,
        End::QueueClosed => false,
        End::Failed => {
            assert_eq!(child, Child::Target, "nobody else can fail");
            return ChildExit::Target(Err(DhtCrawlerTargetError::Entropy(
                getrandom::Error::UNSUPPORTED,
            )));
        }
        End::Panicked => std::panic::panic_any(OnPurpose),
    };
    match child {
        Child::Scheduler => ChildExit::Scheduler(if is_stopped {
            DhtDiscoveredNodeSchedulerExit::Shutdown { pending_dropped: 0 }
        } else {
            DhtDiscoveredNodeSchedulerExit::RoutesClosed { pending_dropped: 0 }
        }),
        Child::Ping => ChildExit::Ping(if is_stopped {
            DhtDiscoveredNodePingWorkerExit::Shutdown {
                queued_dropped: 0,
                queries_cancelled: 0,
            }
        } else {
            DhtDiscoveredNodePingWorkerExit::InputClosed
        }),
        Child::FindNode => ChildExit::FindNode(if is_stopped {
            DhtDiscoveredNodeFindWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 0,
                recursive_nodes_dropped: 0,
            }
        } else {
            DhtDiscoveredNodeFindWorkerExit::InputClosed
        }),
        Child::SampleInfoHashesWorker => ChildExit::SampleInfoHashesWorker(if is_stopped {
            DhtSampleInfoHashesWorkerExit::Shutdown {
                queued_dropped: 0,
                tasks_cancelled: 0,
                triage_hashes_dropped: 0,
                recursive_nodes_dropped: 0,
            }
        } else {
            DhtSampleInfoHashesWorkerExit::InputClosed
        }),
        Child::OldestFind => ChildExit::OldestFind(if is_stopped {
            DhtOldestNodeFindProducerExit::Shutdown {
                selected_dropped: 0,
            }
        } else {
            DhtOldestNodeFindProducerExit::InputClosed {
                selected_dropped: 0,
            }
        }),
        Child::OldestPing => ChildExit::OldestPing(if is_stopped {
            DhtOldestNodePingProducerExit::Shutdown {
                selected_dropped: 0,
            }
        } else {
            DhtOldestNodePingProducerExit::InputClosed {
                selected_dropped: 0,
            }
        }),
        Child::BootstrapPing => ChildExit::BootstrapPing(if is_stopped {
            DhtBootstrapPingProducerExit::Shutdown {
                selected_dropped: 0,
            }
        } else {
            DhtBootstrapPingProducerExit::InputClosed {
                selected_dropped: 0,
            }
        }),
        Child::SampleInfoHashesProducer => ChildExit::SampleInfoHashesProducer(if is_stopped {
            DhtSampleInfoHashesProducerExit::Shutdown {
                selected_dropped: 0,
            }
        } else {
            DhtSampleInfoHashesProducerExit::InputClosed {
                selected_dropped: 0,
            }
        }),
        Child::Target => {
            assert!(is_stopped, "it shares no queue");
            ChildExit::Target(Ok(()))
        }
    }
}

/// What the supervisor has kept of each child's end.
fn kept(children: &DhtCrawlerMaintenanceChildExits) -> [End; 9] {
    let end = |is_stopped| {
        if is_stopped {
            End::HeardTheStop
        } else {
            End::QueueClosed
        }
    };
    [
        end(matches!(
            children.scheduler,
            DhtDiscoveredNodeSchedulerExit::Shutdown { .. }
        )),
        end(matches!(
            children.ping,
            DhtDiscoveredNodePingWorkerExit::Shutdown { .. }
        )),
        end(matches!(
            children.find_node,
            DhtDiscoveredNodeFindWorkerExit::Shutdown { .. }
        )),
        end(matches!(
            children.sample_infohashes_worker,
            DhtSampleInfoHashesWorkerExit::Shutdown { .. }
        )),
        end(matches!(
            children.oldest_find,
            DhtOldestNodeFindProducerExit::Shutdown { .. }
        )),
        end(matches!(
            children.oldest_ping,
            DhtOldestNodePingProducerExit::Shutdown { .. }
        )),
        end(matches!(
            children.bootstrap_ping,
            DhtBootstrapPingProducerExit::Shutdown { .. }
        )),
        end(matches!(
            children.sample_infohashes_producer,
            DhtSampleInfoHashesProducerExit::Shutdown { .. }
        )),
        if children.target.is_ok() {
            End::HeardTheStop
        } else {
            End::Failed
        },
    ]
}

/// The stop from outside.
#[derive(Default)]
struct Outside {
    is_asked: bool,
    /// The next one who looks does not see the stop yet, and the one after that does.
    comes_after_a_look: bool,
    waker: Option<Waker>,
}

impl Outside {
    fn ask(&mut self) {
        self.is_asked = true;
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

/// What the supervisor gave its children, and the way to end each one that runs. They are in the order
/// of `MAINTENANCE_CHILDREN`. It is empty until the supervisor makes them.
#[derive(Default)]
struct Children {
    stop: Option<watch::Receiver<bool>>,
    ends: Vec<Option<oneshot::Sender<End>>>,
}

struct Maintenance {
    bug: Option<String>,
    runtime: Runtime,
    outside: Arc<Mutex<Outside>>,
    says_ready: Arc<AtomicBool>,
    says_it_stops: Arc<AtomicBool>,
    children: Arc<Mutex<Children>>,
    ended: [Option<End>; 9],
    /// Who ended before anybody was told, and whom of them the supervisor saw first. It says that only
    /// at its end. Until then this is what the steps did, and then it is what it says.
    by_itself: Vec<DhtCrawlerMaintenanceChild>,
    early: Vec<DhtCrawlerMaintenanceChild>,
    first: Option<DhtCrawlerMaintenanceChild>,
    task: Option<JoinHandle<DhtCrawlerMaintenanceSupervisorExit>>,
    over: Option<Value>,
}

impl Maintenance {
    fn new(bug: Option<String>) -> Self {
        Self {
            bug,
            runtime: tokio::runtime::Builder::new_current_thread()
                .build()
                .unwrap(),
            outside: Arc::default(),
            says_ready: Arc::default(),
            says_it_stops: Arc::default(),
            children: Arc::default(),
            ended: [None; 9],
            by_itself: Vec::new(),
            early: Vec::new(),
            first: None,
            task: None,
            over: None,
        }
    }

    fn begin(&mut self) {
        let factories = MAINTENANCE_CHILDREN.map(|child| {
            let children = Arc::clone(&self.children);
            let factory: ChildFactory = Box::new(move |stop| {
                let (end, comes) = oneshot::channel();
                let mut children = children.lock().unwrap();
                children.stop = Some(stop.clone());
                children.ends.push(Some(end));
                Box::pin(async move {
                    let end = comes.await.expect("the driver is there");
                    if end == End::HeardTheStop {
                        wait_for_shutdown(stop).await;
                    }
                    exit(child, end)
                })
            });
            factory
        });
        let (publishers, notifications) = DhtCrawlerMaintenanceRunPublishers::channel();
        let (started, stopping) = notifications.into_parts();
        for (mut says, flag) in [(started, &self.says_ready), (stopping, &self.says_it_stops)] {
            let flag = Arc::clone(flag);
            self.runtime.spawn(async move {
                if says.notified().await.is_ok() {
                    flag.store(true, Ordering::SeqCst);
                }
            });
        }
        let outside = Arc::clone(&self.outside);
        let shutdown = poll_fn(move |context| {
            let mut outside = outside.lock().unwrap();
            if outside.is_asked {
                return Poll::Ready(());
            }
            outside.waker = Some(context.waker().clone());
            if std::mem::take(&mut outside.comes_after_a_look) {
                outside.ask();
            }
            Poll::Pending
        });
        let run = run_child_factories_with_notifications(shutdown, factories, Some(publishers));
        self.task = Some(self.runtime.spawn(run));
    }

    /// Lets everybody go on until all of them wait.
    fn settle(&mut self) {
        for _ in 0..TURNS {
            self.runtime.block_on(tokio::task::yield_now());
        }
        if self.task.as_ref().is_some_and(JoinHandle::is_finished) {
            let task = self.task.take().unwrap();
            let exit = self.runtime.block_on(task);
            self.over = Some(self.result(exit));
        }
    }

    fn result(&mut self, exit: Result<DhtCrawlerMaintenanceSupervisorExit, JoinError>) -> Value {
        type Exit = DhtCrawlerMaintenanceSupervisorExit;
        let exit = match exit {
            Ok(exit) => exit,
            Err(error) => {
                let panic = error.into_panic();
                assert!(panic.is::<OnPurpose>(), "it passes the child's panic on");
                return json!("Panics");
            }
        };
        let (first, children) = match &exit {
            Exit::ShutdownBeforeStart => (None, None),
            Exit::Shutdown { children } => (None, Some(children)),
            Exit::Failed { first, children } => (Some(*first), Some(children)),
        };
        if let Some(children) = children {
            assert_eq!(kept(children).map(Some), self.ended, "each child's own end");
        }
        let clean = match self.bug.as_deref() {
            Some("takes-a-closed-queue-for-an-own-end") => {
                first.is_none()
                    && children.is_none_or(|children| kept(children) == [End::HeardTheStop; 9])
            }
            Some("is-clean-after-every-signal") => first.is_none(),
            _ => exit.is_clean_shutdown(),
        };
        self.first = first;
        self.early = children.map_or(Vec::new(), |children| children.ended_early.clone());
        json!({ "Says": {
            "first": self.first.map(name),
            "early": names(&self.early),
            "clean": clean,
        }})
    }

    fn is_begun(&self) -> bool {
        self.children.lock().unwrap().stop.is_some()
    }

    /// Whether the supervisor has told its children, as they see it.
    fn is_told(&self) -> bool {
        let children = self.children.lock().unwrap();
        children.stop.as_ref().is_some_and(|stop| *stop.borrow())
    }

    fn runs(&self, child: usize) -> bool {
        self.is_begun() && self.over.is_none() && self.ended[child].is_none()
    }

    fn end(&mut self, child: usize, end: End) {
        if !self.is_told() {
            self.by_itself.push(MAINTENANCE_CHILDREN[child]);
            self.early.push(MAINTENANCE_CHILDREN[child]);
        }
        self.ended[child] = Some(end);
        let way = self.children.lock().unwrap().ends[child].take();
        assert!(way.is_some_and(|way| way.send(end).is_ok()), "it runs");
    }

    fn state(&self) -> Value {
        let is_told = self.is_told();
        assert_eq!(
            self.says_it_stops.load(Ordering::SeqCst),
            is_told || self.over.is_some(),
            "those around it hear of the stop when the children do"
        );
        let ended = MAINTENANCE_CHILDREN.into_iter().zip(self.ended);
        json!({
            "begun": self.is_begun(),
            "ready": self.says_ready.load(Ordering::SeqCst),
            "asked": self.outside.lock().unwrap().is_asked,
            "told": is_told,
            "ended": ended
                .map(|(child, end)| json!([name(child), end.map(|end| format!("{end:?}"))]))
                .collect::<Vec<_>>(),
            "by_itself": names(&self.by_itself),
            "early": names(&self.early),
            "first": self.first.map(name),
            "over": self.over,
        })
    }

    /// Does what the step says, or refuses it if there is nobody to do it.
    fn step(&mut self, action: &str, args: &[Value]) -> bool {
        if self.bug.as_deref() == Some("refuses-everything") {
            return false;
        }
        let is_asked = self.outside.lock().unwrap().is_asked;
        let child = args.first().map(parse);
        let runs = child.is_none_or(|child| self.runs(child));
        let is_target = child == Some(TARGET);
        let own_end = |child| {
            if child == TARGET {
                End::Failed
            } else {
                End::QueueClosed
            }
        };
        let is_possible = match action {
            "begin" => self.task.is_none() && self.over.is_none(),
            "begin_as_the_stop_comes" => self.task.is_none() && self.over.is_none() && !is_asked,
            "stop_is_asked" => !is_asked && self.over.is_none(),
            "child_hears_the_stop" => runs && self.is_told(),
            "child_finds_a_queue_closed" => {
                runs && !is_target && self.ended[..TARGET].iter().any(Option::is_some)
            }
            "child_ends_by_itself" => runs && !self.is_told(),
            "children_end_as_the_stop_comes" => {
                let other = parse(&args[1]);
                runs && self.runs(other) && other != TARGET && !is_asked && !self.is_told()
            }
            "child_panics" => runs,
            "child_panics_as_the_stop_comes" => runs && !is_asked && !self.is_told(),
            "target_fails_in_the_stop" => self.runs(TARGET) && self.is_told(),
            _ => panic!("{action} is no step"),
        };
        if !is_possible {
            return false;
        }
        match action {
            "begin" => self.begin(),
            "begin_as_the_stop_comes" => {
                self.outside.lock().unwrap().comes_after_a_look = true;
                self.begin();
            }
            "stop_is_asked" => self.outside.lock().unwrap().ask(),
            "child_hears_the_stop" => self.end(child.unwrap(), End::HeardTheStop),
            "child_finds_a_queue_closed" => self.end(child.unwrap(), End::QueueClosed),
            "child_ends_by_itself" => {
                self.first = Some(MAINTENANCE_CHILDREN[child.unwrap()]);
                self.end(child.unwrap(), own_end(child.unwrap()));
            }
            // The children are woken first, and the supervisor sees all of it at once.
            "children_end_as_the_stop_comes" => {
                let (child, other) = (child.unwrap(), parse(&args[1]));
                self.end(child, own_end(child));
                if other != child {
                    self.end(other, own_end(other));
                }
                self.outside.lock().unwrap().ask();
            }
            "child_panics" => {
                if !self.is_told() {
                    self.first = Some(MAINTENANCE_CHILDREN[child.unwrap()]);
                }
                self.end(child.unwrap(), End::Panicked);
            }
            "child_panics_as_the_stop_comes" => {
                self.end(child.unwrap(), End::Panicked);
                self.outside.lock().unwrap().ask();
            }
            "target_fails_in_the_stop" => self.end(TARGET, End::Failed),
            _ => unreachable!(),
        }
        self.settle();
        true
    }
}

const TARGET: usize = 8;
const REPLIES: &str = "SPOCK_DRIVE_REPLIES";
const SETUP: &str = "SPOCK_DRIVE_MAINTENANCE_STOP";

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
    let setup = std::env::var(SETUP).expect("the settings");
    let bug = (!setup.is_empty()).then(|| {
        let bug = setup.strip_prefix("bug=").expect("bug=NAME");
        bug.to_owned()
    });
    let mut maintenance = None;
    for line in std::io::stdin().lock().lines() {
        let request: Value = serde_json::from_str(&line.unwrap()).expect("a request");
        let reply = match request["op"].as_str().unwrap() {
            "reset" => {
                let maintenance = maintenance.insert(Maintenance::new(bug.clone()));
                json!({ "state": maintenance.state() })
            }
            "step" => {
                let maintenance = maintenance.as_mut().expect("a reset");
                let action = request["action"].as_str().unwrap();
                let action = action.rsplit("::").next().unwrap();
                let took = maintenance.step(action, request["args"].as_array().unwrap());
                let outcome = if took { "took" } else { "refused" };
                json!({ "outcome": outcome, "state": maintenance.state() })
            }
            "quit" => break,
            op => panic!("{op} is no request"),
        };
        writeln!(replies, "{reply}").unwrap();
    }
}

//! `dht_limits.spock`: how many queries we answer, and how many we send. The limiters
//! are real, and the clock is Tokio's, which stands still until spock moves it.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bitmagnet_dht::{DhtInboundRateLimitDenial, DhtInboundRateLimiter, DhtOutboundRateLimiter};
use serde_json::{json, Value};
use tokio::runtime::Runtime;
use tokio::task::JoinHandle;

use crate::protocol::{settle, stopped_clock, Drive};
use crate::Outcome;

/// The model's unit of time.
const UNIT: Duration = Duration::from_millis(20);
/// The atoms of the models.
const ADDRESSES: [&str; 2] = ["a", "b"];
/// More than anybody keeps in mind.
const CROWD: u32 = 1_100;

/// What broken limits would do.
#[derive(Clone, Copy, PartialEq)]
enum Bug {
    None,
    NoLimit,
    NoTotal,
    ByPort,
    RefusesEverything,
}

impl Bug {
    fn parse(bug: &[&str]) -> Outcome<Self> {
        Ok(match bug {
            [] => Self::None,
            ["no-limit"] => Self::NoLimit,
            ["no-total"] => Self::NoTotal,
            ["by-port"] => Self::ByPort,
            ["refuses-everything"] => Self::RefusesEverything,
            other => return Err(format!("no bug {other:?}").into()),
        })
    }
}

/// The address of a name. It has another port each time.
fn address(name: &str, port: u16) -> Outcome<SocketAddr> {
    let index = ADDRESSES.iter().position(|one| *one == name);
    let last = u8::try_from(index.ok_or("no such address")?)? + 1;
    Ok((Ipv4Addr::new(192, 0, 2, last), 1_024 + port).into())
}

async fn pause(units: &Value) -> Outcome<()> {
    let units = u32::try_from(units.as_u64().ok_or("no number of units")?)?;
    tokio::time::advance(UNIT * units).await;
    settle().await;
    Ok(())
}

fn name(value: &Value) -> Outcome<&str> {
    Ok(value.as_str().ok_or("no name")?)
}

pub(crate) struct Answers {
    bug: Bug,
    runtime: Runtime,
    /// One for all addresses. Only a broken one has more.
    limiters: BTreeMap<SocketAddr, DhtInboundRateLimiter>,
    decision: Value,
    queries: u16,
}

impl Answers {
    pub(crate) fn new(bug: &[&str]) -> Outcome<Self> {
        Ok(Self {
            bug: Bug::parse(bug)?,
            runtime: stopped_clock()?,
            limiters: BTreeMap::new(),
            decision: json!("Nothing"),
            queries: 0,
        })
    }

    fn admit(&mut self, from: SocketAddr) -> Result<(), DhtInboundRateLimitDenial> {
        let everybody = SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0));
        let (whose, from) = match self.bug {
            Bug::NoLimit => return Ok(()),
            Bug::RefusesEverything => return Err(DhtInboundRateLimitDenial::PerIp),
            Bug::NoTotal => (SocketAddr::new(from.ip(), 0), from),
            Bug::ByPort => {
                let [high, low] = from.port().to_be_bytes();
                (everybody, (Ipv4Addr::new(203, 0, high, low), 1).into())
            }
            Bug::None => (everybody, from),
        };
        self.limiters.entry(whose).or_default().admit(from)
    }
}

impl Drive for Answers {
    fn reset(&mut self) -> Outcome<()> {
        self.limiters.clear();
        self.decision = json!("Nothing");
        self.queries = 0;
        Ok(())
    }

    fn step(&mut self, action: &str, args: &[Value]) -> Outcome<bool> {
        let runtime = self.runtime.handle().clone();
        let _clock = runtime.enter();
        self.decision = match (action, args) {
            ("query", [from]) => {
                self.queries += 1;
                json!(match self.admit(address(name(from)?, self.queries)?) {
                    Ok(()) => "Admitted",
                    Err(DhtInboundRateLimitDenial::PerIp) => "RefusedForAddress",
                    Err(DhtInboundRateLimitDenial::Global) => "RefusedInTotal",
                })
            }
            ("crowd", []) => {
                let crowd = (0..CROWD).map(|n| (Ipv4Addr::from(0x0a00_0000 + n), 6_881));
                let answered = crowd.filter(|from| self.admit((*from).into()).is_ok());
                json!({ "Crowd": { "answered": answered.count() } })
            }
            ("pause", [units]) => {
                self.runtime.block_on(pause(units))?;
                json!("Nothing")
            }
            _ => return Err(format!("no action {action} with {args:?}").into()),
        };
        Ok(true)
    }

    fn state(&mut self) -> Outcome<Value> {
        Ok(json!({ "decision": self.decision }))
    }
}

pub(crate) struct SentQueries {
    runtime: Runtime,
    run: Sender,
}

struct Sender {
    bug: Bug,
    limiter: DhtOutboundRateLimiter,
    /// The queries that were not given up, in the order in which they came.
    asked: BTreeMap<&'static str, Vec<JoinHandle<()>>>,
    queries: u16,
}

impl SentQueries {
    // All reservations use the paused clock, including the limiter's starting instant.
    fn limiter_on(runtime: &Runtime) -> DhtOutboundRateLimiter {
        let _clock = runtime.enter();
        DhtOutboundRateLimiter::new()
    }

    pub(crate) fn new(bug: &[&str]) -> Outcome<Self> {
        let runtime = stopped_clock()?;
        let limiter = Self::limiter_on(&runtime);
        Ok(Self {
            runtime,
            run: Sender {
                bug: Bug::parse(bug)?,
                limiter,
                asked: BTreeMap::new(),
                queries: 0,
            },
        })
    }
}

impl Sender {
    async fn step(&mut self, action: &str, args: &[Value]) -> Outcome<bool> {
        match (action, args) {
            ("ask", [to]) => {
                self.queries += 1;
                let address = address(name(to)?, self.queries)?;
                let limiter = self.limiter.clone();
                let bug = self.bug;
                self.to(to)?.push(tokio::spawn(async move {
                    match bug {
                        Bug::NoLimit => {}
                        Bug::RefusesEverything => std::future::pending().await,
                        _ => limiter.wait(address).await.expect("not that busy"),
                    }
                }));
            }
            ("give_up", [to]) => {
                let last = self.to(to)?.pop_if(|query| !query.is_finished());
                last.ok_or("nothing waits")?.abort();
            }
            ("pause", [units]) => pause(units).await?,
            _ => return Err(format!("no action {action} with {args:?}").into()),
        }
        settle().await;
        Ok(true)
    }

    fn to(&mut self, address: &Value) -> Outcome<&mut Vec<JoinHandle<()>>> {
        Ok(self
            .asked
            .get_mut(name(address)?)
            .ok_or("no such address")?)
    }
}

impl Drive for SentQueries {
    fn reset(&mut self) -> Outcome<()> {
        self.run
            .asked
            .values()
            .flatten()
            .for_each(JoinHandle::abort);
        self.run.asked = ADDRESSES.map(|name| (name, Vec::new())).into();
        self.run.limiter = Self::limiter_on(&self.runtime);
        self.run.queries = 0;
        Ok(())
    }

    fn step(&mut self, action: &str, args: &[Value]) -> Outcome<bool> {
        self.runtime.block_on(self.run.step(action, args))
    }

    fn state(&mut self) -> Outcome<Value> {
        let count = |sent: bool| -> Value {
            let counts = self.run.asked.iter().map(|(name, asked)| {
                let counted = asked.iter().filter(|query| !sent || query.is_finished());
                json!([name, counted.count()])
            });
            counts.collect()
        };
        Ok(json!({ "asked": count(false), "sent": count(true) }))
    }
}

//! A single admitted torrent through the real stages. Release each try
//! separately. The stage sees only the writer's result, never the observer's
//! connection or the choice of which transaction PostgreSQL committed.

use super::*;
use commit_proxy::Fate::{Acknowledged, ReplyLost, RolledBack};
use commit_proxy::{CommitProxy, Fate};

const NAME: &str = "stage-replies";

#[derive(Debug, Default, PartialEq, Eq)]
struct Rows {
    torrents: BTreeMap<String, database::Torrent>,
    sources: Vec<SourceRow>,
    jobs: Vec<Job>,
}

impl Rows {
    async fn read(db: &database::Database) -> Self {
        Self {
            torrents: db.torrents().await,
            sources: source_rows(db).await,
            jobs: db.jobs().await,
        }
    }

    fn check(&self, item: usize, version: u64, refreshed: bool) -> Result<(), Refusal> {
        if version == 0 && *self == Self::default() && !refreshed {
            return Ok(());
        }
        let key = hex(hash(item));
        let wanted = database::Torrent {
            version,
            parts: [0, 0, 1, 0],
        };
        if version == 0 || self.torrents.len() != 1 || self.torrents.get(&key) != Some(&wanted) {
            return Err(Refusal::new(
                "one version for each committed try",
                format!("{self:?}"),
            ));
        }
        let n = i32::try_from(item).expect("a small index");
        let row = (
            key,
            format!("synthetic {item}"),
            4096,
            "dht".to_owned(),
            refreshed.then_some(n + 1),
            refreshed.then_some(n + 9),
            1 + i32::from(refreshed),
        );
        if self.jobs.len() != 1 {
            return Err(Refusal::new(
                "one job for a committed torrent",
                format!("{self:?}"),
            ));
        }
        if self.sources != [row] {
            return Err(Refusal::new(
                "only the answered refresh",
                format!("{self:?}"),
            ));
        }
        Ok(())
    }
}

struct Session<'a> {
    rt: &'a Runtime,
    owner: &'a database::Database,
    db: &'a database::Database,
    pg: Writes,
    proxy: CommitProxy,
}

impl Session<'_> {
    fn attempt(
        &mut self,
        run: &mut Run,
        item: usize,
        stage: &str,
        fate: Fate,
        prior: &Rows,
    ) -> Result<Rows, Refusal> {
        let c = &mut run.crawler;
        if c.asks(stage) != json!([item]) {
            return Err(Refusal::new(
                "the stage must ask about this same hash",
                c.state(),
            ));
        }
        let writer = match stage {
            "SaveTorrent" => &c.database.torrent_writes,
            "SaveSource" => &c.database.source_writes,
            _ => unreachable!(),
        };
        // Open just the desk. A scripted Unheard would skip SQL and answer
        // the retries too. The in-memory tables are not observations here.
        assert!(writer
            .desk
            .answer(|items| items.as_slice() == [item], |_| Wrote::Saved));
        let before = std::thread::scope(|s| {
            let server = s.spawn(|| {
                self.rt.block_on(async {
                    let held = tokio::time::timeout(Duration::from_secs(10), self.proxy.held())
                        .await
                        .expect("one COMMIT from the writer");
                    let rows = Rows::read(self.db).await;
                    held.end(fate).await;
                    rows
                })
            });
            c.settle();
            server.join().expect("observe the held commit")
        });
        if before != *prior {
            return Err(Refusal::new(
                "nothing changed before COMMIT",
                format!("{before:?}"),
            ));
        }
        self.rt.block_on(self.db.no_transaction_of(NAME));
        let after = self.rt.block_on(Rows::read(self.db));
        if !prior.jobs.is_empty() && prior.jobs != after.jobs {
            return Err(Refusal::new(
                "the first pending job survives",
                format!("{after:?}"),
            ));
        }
        Ok(after)
    }

    fn episode(
        &mut self,
        item: usize,
        flip: bool,
        replies: &[Fate],
    ) -> Result<SocketAddr, Refusal> {
        self.rt.block_on(self.owner.empty());
        let mut setup = Run::setup(false, None);
        setup.pg = Some(self.pg.clone());
        let mut run = Run::from_ready(Crawler::start(setup));
        // The ordinary source responder supplies distinct counts for this hash.
        *run.crawler.database.source_events.lock().unwrap() = Some(Vec::new());
        let first = offer(&mut run, item, flip, Some(&DhtTriedInfoHashes::new(None)))?;
        if run.crawler.get_peers.asked() != [(item, first)] {
            return Err(Refusal::new(
                "get-peers must ask the first supplier",
                run.crawler.state(),
            ));
        }
        for stage in ["GetPeers", "MetaInfo"] {
            run.answer(Question { stage, item }, How::Well)?;
        }
        let mut version = 0;
        let mut rows = Rows::default();
        for &fate in replies {
            rows = self.attempt(&mut run, item, "SaveTorrent", fate, &rows)?;
            version += u64::from(fate != RolledBack);
            rows.check(item, version, false)?;
        }
        let heard = replies.last() == Some(&Acknowledged);
        let asked = run.crawler.scrapes.asked();
        if asked.as_slice() != &[(item, first)][..usize::from(heard)] {
            return Err(Refusal::new(
                "only a confirmed torrent reaches its supplier",
                run.crawler.state(),
            ));
        }
        if heard {
            run.answer(
                Question {
                    stage: "Scrape",
                    item,
                },
                How::Well,
            )?;
        }
        run.make(Move::Stop(0), &BTreeSet::new())?;
        if heard {
            rows = self.attempt(&mut run, item, "SaveSource", Acknowledged, &rows)?;
            rows.check(item, version, true)?;
        }
        // Completed uncertainty and abandoning a write at shutdown differ.
        run.is_counted("after the stop")?;
        let stats = run.crawler.snapshot();
        let exit = run.crawler.exit.as_ref().and_then(|e| e.as_ref().ok());
        let t = stats.persist_torrent;
        let s = stats.persist_source;
        let saved = u64::from(heard);
        if stats.check_exit(exit).is_err()
            || (t.dequeued, t.writer_calls, t.writer_halvings) != (1, 1, 0)
            || (t.writer_successes, t.projected_persisted, t.scrape_sent) != (saved, saved, saved)
            || (
                t.writer_outcomes_unknown,
                t.writer_outcome_unknown_projected,
            ) != (1 - saved, 1 - saved)
            || (s.writer_calls, s.sources_persisted) != (saved, saved)
        {
            return Err(Refusal::new(
                "one batch and one final disposition",
                run.crawler.state(),
            ));
        }
        if let Some(job) = rows.jobs.first() {
            rows.jobs[0] = self
                .rt
                .block_on(settle(self.owner, self.db, job, item, version))?;
        }
        if self.rt.block_on(Rows::read(self.db)) != rows {
            return Err(Refusal::new(
                "only the identified job finished",
                format!("{rows:?}"),
            ));
        }
        Ok(first)
    }
}

impl Crawler {
    pub(in crate::pipeline_supervisor::crawler_stages_drive) fn check_replies() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let owner = rt.block_on(database::Database::copy("replies"));
        let db = rt.block_on(owner.reconnected());
        let (proxy, pool) = rt.block_on(async {
            let proxy = CommitProxy::before(crawler::server(&owner).await).await;
            let pool = crawler::pool_through(&proxy, &owner, NAME);
            (proxy, pool)
        });
        let mut session = Session {
            rt: &rt,
            owner: &owner,
            db: &db,
            pg: (rt.handle().clone(), pool),
            proxy,
        };
        let inputs = (gens::int(0..=4usize), gens::bool());
        let report = bitmagnet_campaign::run(
            &campaign("crawler_retry_writes", 2),
            inputs,
            |(item, flip)| {
                let mut seen = Seen::nothing();
                // All seven acknowledged and eight exhausted single-item schedules.
                for silent in 0..=3 {
                    for mask in 0..(1 << silent) {
                        let mut replies: Vec<_> = (0..silent)
                            .map(|n| {
                                if mask & (1 << n) == 0 {
                                    RolledBack
                                } else {
                                    ReplyLost
                                }
                            })
                            .collect();
                        if silent < 3 {
                            replies.push(Acknowledged);
                        }
                        let mut visit = |order| {
                            session
                                .episode(item, order, &replies)
                                .map_err(|why| why.with(format!("{replies:?}")))
                        };
                        if visit(flip)? == visit(!flip)? {
                            return Err(Refusal::new(
                                "the two visits must ask different suppliers",
                                format!("{replies:?}"),
                            ));
                        }
                        seen.mark(true, "both supplier orders");
                        seen.mark(silent < 3 && mask != 0, "confirmed after lost reply");
                        seen.mark(silent == 3 && mask != 0, "unheard with a commit");
                        seen.mark(silent == 3 && mask == 0, "unheard without a commit");
                    }
                }
                Ok(seen)
            },
        );
        rt.block_on(session.pg.1.close());
        rt.block_on(session.proxy.cut());
        rt.block_on(db.pool.close());
        rt.block_on(db.crawler_pool.close());
        rt.block_on(owner.drop());
        assert_agreed(
            &report,
            &[
                "both supplier orders",
                "confirmed after lost reply",
                "unheard with a commit",
                "unheard without a commit",
            ],
        );
        assert_eq!((report.tests, report.iterations), (2, 2));
        assert!(!report.stopped_by_budget && report.discarded == 0);
    }
}

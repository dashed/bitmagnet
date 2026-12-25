//! What becomes of each torrent of a `process_torrent` job, and which jobs do the rest.
//!
//! The worker says what it saw of each torrent ([`Job::after_write`]), or why it wrote nothing
//! ([`Job::stopped`]). The answer is a [`Plan`]: what became of every name in the job, how the job
//! ends, and the jobs that follow. Nothing else makes a plan, so a worker can't call a job done that
//! this crate doesn't call done.
//!
//! What is proven about it is in `bitmagnet-proofs/JobPlan`. The crate has no dependency and is
//! written plainly, with loops over an index, so that it can be translated for that.
//!
//! **What this doesn't know.** It believes what the worker says that it saw. A deadline, a timeout
//! and a panic are about the job as a whole and up to the queue: then there is no plan. So are the
//! number of attempts and the wait before the next one.

/// The info hash of a torrent.
pub type Hash = [u8; 20];

/// A job. `O` is what all the jobs that follow from it take over as it is: the mode, the flags and
/// the name of the workflow.
pub struct Job<O> {
    /// Each torrent once, in the order in which they are first named.
    torrents: Vec<Hash>,
    /// For each name in the job, which of the torrents it means.
    names: Vec<usize>,
    priority: i32,
    options: O,
}

/// What the worker saw of a torrent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Seen {
    /// Its classification is saved, and the commit is confirmed.
    Saved,
    /// It is deleted and its hash is blocked, and the commit is confirmed.
    Deleted,
    /// It is no longer there, and nobody is to bring it back.
    Gone,
    /// Somebody has written it since it was read, so nothing was done with it.
    Changed,
    /// It was not there when the job began.
    Missing,
    /// It could not be classified.
    Failed,
}

/// Why nothing was written.
pub enum Stop {
    /// It may work next time.
    Transient,
    /// Nobody knows whether something was written, because the answer to the commit was lost.
    Unknown,
    /// This worker can't do any job like this for now.
    NotNow,
    /// It would fail again each time.
    Refused(Refusal),
}

/// What is refused.
pub enum Refusal {
    /// The job itself, whatever torrents it has.
    Payload,
    /// These torrents.
    Torrents(Vec<Hash>),
    /// One of the torrents, or all of them together. Nobody knows which.
    Unnamed,
}

/// Who takes jobs from the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Consumer {
    /// Only this kind of worker. What it refuses nobody does.
    Sole,
    /// Another kind too, which may do what this one refuses.
    Shared,
}

/// What became of one name in the job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fate {
    Saved,
    Deleted,
    Gone,
    /// The child with this number does the rest.
    InChild(usize),
    /// Nothing has become of it: the job itself stays in the queue.
    InParent,
    FailedForGood,
}

/// How the job ends.
#[derive(Debug)]
pub enum Verdict {
    /// It is processed, and these jobs do the rest. All of that has to commit together.
    Done(Vec<Child>),
    /// All of it runs again, which uses up an attempt. After the last one it has failed.
    Again,
    /// It stays as if it had never been claimed.
    Leave,
    /// It has failed, whatever attempts are left.
    Failed,
}

/// Why there is a child.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Why {
    /// Its torrents were missing or could not be classified.
    Failed,
    /// Its torrents had changed.
    Changed,
    /// Its torrents are refused. It will fail, and the others have nothing to do with it.
    Refused,
    /// Its torrents are those that were not refused.
    Rest,
    /// It has one torrent, to find out which one is refused.
    Single,
}

/// Which workflow a child names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Workflow {
    /// The same as the job, or none if it names none.
    AsNamed,
    /// The one that the job ran with, by its name.
    Resolved,
}

/// A job that follows from another. Only a [`Plan`] has any.
#[derive(Debug)]
pub struct Child {
    torrents: Vec<Hash>,
    why: Why,
    priority: i32,
}

/// What became of a job.
pub struct Plan<O> {
    verdict: Verdict,
    fates: Vec<Fate>,
    options: O,
}

impl<O> Job<O> {
    /// The job that names these torrents, some of them maybe more than once.
    ///
    /// Each name is compared with those before it. That's slow for 10,000, and a job has about 100.
    #[must_use]
    pub fn new(named: &[Hash], priority: i32, options: O) -> Self {
        let mut torrents = Vec::new();
        let mut names = Vec::new();
        let mut index = 0;
        while index < named.len() {
            let torrent = find(&torrents, &named[index]);
            if torrent == torrents.len() {
                torrents.push(named[index]);
            }
            names.push(torrent);
            index += 1;
        }
        Self {
            torrents,
            names,
            priority,
            options,
        }
    }

    /// Each torrent once, in the order in which they are first named.
    #[must_use]
    pub fn torrents(&self) -> &[Hash] {
        &self.torrents
    }

    /// What follows once the worker has written what it could, and `seen` is what it saw. A torrent
    /// that isn't in it has failed: what nobody says anything about is not done. If one is in it
    /// twice, the first counts.
    ///
    /// If all have failed, the job runs again. Otherwise it is done, with a job for those that
    /// failed and one for those that had changed.
    #[must_use]
    pub fn after_write(self, seen: &[(Hash, Seen)]) -> Plan<O> {
        let failed = self.pick(seen, Seen::Missing, Vec::new());
        let failed = self.pick(seen, Seen::Failed, failed);
        if self.are_all(&failed) {
            return self.whole(Verdict::Again, Fate::InParent);
        }
        let children = self.with(Vec::new(), failed, Why::Failed);
        let place = children.len();
        let changed = self.pick(seen, Seen::Changed, Vec::new());
        let children = self.with(children, changed, Why::Changed);
        let mut fates = Vec::new();
        let mut index = 0;
        while index < self.names.len() {
            fates.push(fate(answer(seen, &self.torrents[self.names[index]]), place));
            index += 1;
        }
        self.into_plan(children, fates)
    }

    /// What follows if nothing was written.
    ///
    /// Where nobody else could do it, a job that is refused is split: into those that are refused and
    /// the others, or into one job for each torrent if nobody knows which one it is. If that leaves it
    /// whole, it fails.
    #[must_use]
    pub fn stopped(self, stop: Stop, consumer: Consumer) -> Plan<O> {
        match stop {
            Stop::Transient | Stop::Unknown => self.whole(Verdict::Again, Fate::InParent),
            Stop::NotNow => self.whole(Verdict::Leave, Fate::InParent),
            Stop::Refused(refusal) => match consumer {
                Consumer::Shared => self.whole(Verdict::Leave, Fate::InParent),
                Consumer::Sole => self.refused(refusal),
            },
        }
    }

    fn refused(self, refusal: Refusal) -> Plan<O> {
        match refusal {
            Refusal::Payload => self.whole(Verdict::Failed, Fate::FailedForGood),
            Refusal::Torrents(refused) => self.without(&refused),
            Refusal::Unnamed => self.one_by_one(),
        }
    }

    /// The refused torrents apart from the others.
    fn without(self, refused: &[Hash]) -> Plan<O> {
        let apart = self.pick_refused(refused, true);
        if apart.is_empty() {
            // Then nobody has said which one it is.
            return self.one_by_one();
        }
        if self.are_all(&apart) {
            return self.whole(Verdict::Failed, Fate::FailedForGood);
        }
        let rest = self.pick_refused(refused, false);
        let children = self.with(Vec::new(), apart, Why::Refused);
        let children = self.with(children, rest, Why::Rest);
        let mut fates = Vec::new();
        let mut index = 0;
        while index < self.names.len() {
            let torrent = &self.torrents[self.names[index]];
            fates.push(fate_beside_refused(is_refused(refused, torrent)));
            index += 1;
        }
        self.into_plan(children, fates)
    }

    fn one_by_one(self) -> Plan<O> {
        if self.torrents.len() < 2 {
            return self.whole(Verdict::Failed, Fate::FailedForGood);
        }
        let mut children = Vec::new();
        let mut torrent = 0;
        while torrent < self.torrents.len() {
            children = self.with(children, alone(self.torrents[torrent]), Why::Single);
            torrent += 1;
        }
        let mut fates = Vec::new();
        let mut index = 0;
        while index < self.names.len() {
            fates.push(Fate::InChild(self.names[index]));
            index += 1;
        }
        self.into_plan(children, fates)
    }

    /// The same for each name in the job.
    fn whole(self, verdict: Verdict, fate: Fate) -> Plan<O> {
        let mut fates = Vec::new();
        let mut index = 0;
        while index < self.names.len() {
            fates.push(fate);
            index += 1;
        }
        Plan {
            verdict,
            fates,
            options: self.options,
        }
    }

    fn into_plan(self, children: Vec<Child>, fates: Vec<Fate>) -> Plan<O> {
        Plan {
            verdict: Verdict::Done(children),
            fates,
            options: self.options,
        }
    }

    /// `children`, and after them one for these torrents, if there are any.
    fn with(&self, mut children: Vec<Child>, torrents: Vec<Hash>, why: Why) -> Vec<Child> {
        if !torrents.is_empty() {
            children.push(Child {
                torrents,
                why,
                priority: self.priority,
            });
        }
        children
    }

    /// Whether `some` of its torrents are all that the job has. It is asked only of a list that has
    /// each once.
    fn are_all(&self, some: &[Hash]) -> bool {
        !some.is_empty() && some.len() == self.torrents.len()
    }

    /// `list`, and after that the torrents with this answer.
    fn pick(&self, seen: &[(Hash, Seen)], what: Seen, mut list: Vec<Hash>) -> Vec<Hash> {
        let mut torrent = 0;
        while torrent < self.torrents.len() {
            if answer(seen, &self.torrents[torrent]) == what {
                list.push(self.torrents[torrent]);
            }
            torrent += 1;
        }
        list
    }

    /// The torrents that are refused, or those that are not.
    fn pick_refused(&self, refused: &[Hash], what: bool) -> Vec<Hash> {
        let mut list = Vec::new();
        let mut torrent = 0;
        while torrent < self.torrents.len() {
            if is_refused(refused, &self.torrents[torrent]) == what {
                list.push(self.torrents[torrent]);
            }
            torrent += 1;
        }
        list
    }
}

impl<O> Plan<O> {
    #[must_use]
    pub const fn verdict(&self) -> &Verdict {
        &self.verdict
    }

    /// What became of each name in the job, in its order.
    #[must_use]
    pub fn fates(&self) -> &[Fate] {
        &self.fates
    }

    /// What every child takes over from the job.
    #[must_use]
    pub const fn options(&self) -> &O {
        &self.options
    }
}

impl Child {
    /// Each once. There is at least one.
    #[must_use]
    pub fn torrents(&self) -> &[Hash] {
        &self.torrents
    }

    #[must_use]
    pub const fn why(&self) -> Why {
        self.why
    }

    /// A job for torrents that had changed is the same job again, for them alone. The others name
    /// the workflow that the job ran with, as in Go.
    #[must_use]
    pub const fn workflow(&self) -> Workflow {
        match self.why {
            Why::Changed => Workflow::AsNamed,
            Why::Failed | Why::Refused | Why::Rest | Why::Single => Workflow::Resolved,
        }
    }

    /// That of the job. Torrents that failed get 0 instead, as in Go.
    #[must_use]
    pub const fn priority(&self) -> i32 {
        match self.why {
            Why::Failed => 0,
            Why::Changed | Why::Refused | Why::Rest | Why::Single => self.priority,
        }
    }

    /// For how many seconds it is left alone. Whoever is writing a torrent that had changed is done
    /// by then, so it is not put back time and again meanwhile.
    #[must_use]
    pub const fn pause(&self) -> u64 {
        match self.why {
            Why::Changed => 5,
            Why::Failed | Why::Refused | Why::Rest | Why::Single => 0,
        }
    }
}

/// Where `hash` is first, or the number of these if it isn't one of them.
fn find(torrents: &[Hash], hash: &Hash) -> usize {
    let mut torrent = 0;
    while torrent < torrents.len() {
        if is_same(&torrents[torrent], hash) {
            return torrent;
        }
        torrent += 1;
    }
    torrent
}

fn is_same(one: &Hash, other: &Hash) -> bool {
    let mut index = 0;
    while index < 20 {
        if one[index] != other[index] {
            return false;
        }
        index += 1;
    }
    true
}

// Aeneas repeats what follows an `if` or a `match` in each of its branches. So these are functions.

const fn fate(seen: Seen, changed: usize) -> Fate {
    match seen {
        Seen::Saved => Fate::Saved,
        Seen::Deleted => Fate::Deleted,
        Seen::Gone => Fate::Gone,
        Seen::Changed => Fate::InChild(changed),
        Seen::Missing | Seen::Failed => Fate::InChild(0),
    }
}

const fn fate_beside_refused(is_refused: bool) -> Fate {
    if is_refused {
        Fate::InChild(0)
    } else {
        Fate::InChild(1)
    }
}

/// `vec![torrent]`, which Aeneas can't translate.
#[expect(clippy::vec_init_then_push)]
fn alone(torrent: Hash) -> Vec<Hash> {
    let mut alone = Vec::new();
    alone.push(torrent);
    alone
}

/// What was seen of this torrent.
fn answer(seen: &[(Hash, Seen)], torrent: &Hash) -> Seen {
    let mut index = 0;
    while index < seen.len() {
        if is_same(&seen[index].0, torrent) {
            return seen[index].1;
        }
        index += 1;
    }
    Seen::Failed
}

fn is_refused(refused: &[Hash], torrent: &Hash) -> bool {
    find(refused, torrent) < refused.len()
}

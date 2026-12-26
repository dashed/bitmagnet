module
/-!
# What becomes of the torrents of a job

Written without the Rust code. `Plan.Accounts` says what has to be true of any plan. `afterWrite` and `stopped`
say which plan it is. `Promises.lean` proves that the Rust code gives that plan, and what follows from it.
-/

@[expose] public section

namespace Bitmagnet.JobPlan

/-- What the worker saw of a torrent. -/
inductive Seen where
  /-- Written, and the commit is confirmed. -/
  | saved | deleted
  /-- No longer there, and nobody is to bring it back. -/
  | gone
  /-- Somebody has written it since it was read. -/
  | changed
  | missing | failed
deriving DecidableEq, Repr

inductive Why where
  | failed | changed | refused | rest | single
deriving DecidableEq, Repr

structure Child (Hash : Type) where
  why : Why
  torrents : List Hash
deriving DecidableEq, Repr

inductive Verdict (Hash : Type) where
  /-- Processed, and these jobs do the rest. -/
  | done (children : List (Child Hash))
  /-- The job runs again, and uses up an attempt. -/
  | again
  /-- As if it had never been claimed. -/
  | leave
  | failed
deriving DecidableEq, Repr

/-- What became of one name in the job. -/
inductive Fate where
  | saved | deleted | gone
  /-- The child with this number does the rest. -/
  | inChild (child : Nat)
  /-- The job itself is still in the queue. -/
  | inParent
  | failedForGood
deriving DecidableEq, Repr

/-- What became of a job: how it ends, and one fate for each name, in the job's order. -/
structure Plan (Hash : Type) where
  verdict : Verdict Hash
  fates : List Fate
deriving DecidableEq, Repr

variable {Hash : Type}

def Verdict.children : Verdict Hash → List (Child Hash)
  | .done children => children
  | _ => []

/-! ## What has to be true of any plan -/

/-- That a name has this fate is no lie: whoever is to do the rest has its torrent, and nobody else has. -/
def Plan.Holds (p : Plan Hash) (name : Hash) (fate : Fate) : Prop :=
  match fate with
  | .inChild k => ∀ i, (∃ c, p.verdict.children[i]? = some c ∧ name ∈ c.torrents) ↔ i = k
  | .inParent => p.verdict = .again ∨ p.verdict = .leave
  | .failedForGood => p.verdict = .failed
  | .saved | .deleted | .gone => (∃ cs, p.verdict = .done cs) ∧ ∀ c ∈ p.verdict.children, name ∉ c.torrents

/-- **Nothing is lost, nothing is there twice, and nothing is made up.** A name is a place in the list `named`,
so a torrent that is named twice has two of them. -/
structure Plan.Accounts (p : Plan Hash) (named : List Hash) : Prop where
  /-- Each name has one fate. -/
  one_each : p.fates.length = named.length
  /-- And it is true. -/
  holds : ∀ x ∈ named.zip p.fates, p.Holds x.1 x.2
  /-- A child has torrents of the job only, each once, and at least one. -/
  children : ∀ c ∈ p.verdict.children, c.torrents ≠ [] ∧ c.torrents.Nodup ∧ ∀ h ∈ c.torrents, h ∈ named

/-! ## Which plan it is -/

variable [DecidableEq Hash]

/-- Each torrent of a job once, in the order in which they are first named. -/
def torrents (named : List Hash) : List Hash := named.eraseDups

def Seen.isDone : Seen → Bool
  | .saved | .deleted | .gone => true
  | _ => false

def Seen.hasFailed : Seen → Bool
  | .missing | .failed => true
  | _ => false

/-- The children among these that have a torrent. -/
def children (of : List (Child Hash)) : List (Child Hash) := of.filter fun c => !c.torrents.isEmpty

/-- The same for each name. -/
def whole (named : List Hash) (v : Verdict Hash) (f : Fate) : Plan Hash := ⟨v, named.map fun _ => f⟩

/-- After a write. If all have failed, the job runs again. Otherwise there is a child for those that failed, the
missing ones first, and one for those that had changed. -/
def afterWrite (named : List Hash) (seen : Hash → Seen) : Plan Hash :=
  if named ≠ [] ∧ ∀ h ∈ named, (seen h).hasFailed then whole named .again .inParent
  else
    let those s := (torrents named).filter fun h => seen h = s
    { verdict := .done (children [⟨.failed, those .missing ++ those .failed⟩, ⟨.changed, those .changed⟩])
      fates := named.map fun h => match seen h with
        | .saved => .saved
        | .deleted => .deleted
        | .gone => .gone
        | .changed => .inChild (if ∃ h ∈ named, (seen h).hasFailed then 1 else 0)
        | .missing | .failed => .inChild 0 }

/-- One child for each torrent. With only one torrent that would be the same job again, so it fails. -/
def oneByOne (named : List Hash) : Plan Hash :=
  if (torrents named).length < 2 then whole named .failed .failedForGood
  else
    { verdict := .done ((torrents named).map fun h => ⟨.single, [h]⟩)
      fates := named.map fun h => .inChild ((torrents named).idxOf h) }

/-- The refused torrents apart from the others. -/
def without (named : List Hash) (refused : Hash → Bool) : Plan Hash :=
  if ∀ h ∈ named, refused h = false then oneByOne named
  else if ∀ h ∈ named, refused h then whole named .failed .failedForGood
  else
    { verdict := .done [⟨.refused, (torrents named).filter refused⟩,
        ⟨.rest, (torrents named).filter fun h => !refused h⟩]
      fates := named.map fun h => .inChild (if refused h then 0 else 1) }

/-- What the worker refuses: the job whatever torrents it has, these torrents, or nobody knows which. -/
inductive Refusal (Hash : Type) where
  | payload
  | torrents (refused : Hash → Bool)
  | unnamed

inductive Stop (Hash : Type) where
  | transient | unknown | notNow
  | refused (what : Refusal Hash)

/-- If nothing was written. `sole` is whether nobody else could do what this worker refuses. -/
def stopped (named : List Hash) (sole : Bool) : Stop Hash → Plan Hash
  | .transient | .unknown => whole named .again .inParent
  | .notNow => whole named .leave .inParent
  | .refused what =>
    if sole then match what with
      | .payload => whole named .failed .failedForGood
      | .torrents refused => without named refused
      | .unnamed => oneByOne named
    else whole named .leave .inParent

end Bitmagnet.JobPlan

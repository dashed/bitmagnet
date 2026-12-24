module

public import Bitmagnet.Queue.BatchPlan

/-!
# The batch planner

A `process_torrent_batch` job reads the torrents that match a selection page by page, and makes one
`process_torrent` job of each page. After about `chunkSize` torrents it stops, and leaves a job of its
own kind that goes on after the last torrent.

What it decides is in `BatchPlan.lean`. The first half of this file is the planner around that, as a
definition that also runs. It stands for `bitmagnet-rs/crates/bitmagnet-queue/src/batch.rs`, for the loop in `batch_handler.rs` and for the two
job constructors in `message.rs`. `../../README.md` says which definition stands for which function, and
how the two are compared. The second half proves what the planner promises.

Left out: the JSON of a job, and the fingerprint that is computed from it.
-/

@[expose] public section

namespace Bitmagnet.Queue

/-! ## Messages and jobs -/

/-- The start of a selection that starts at the beginning. -/
def InfoHash.zero : InfoHash := Vector.replicate 20 0

/-- A value in `ClassifierFlags`. The planner only asks whether one is the boolean `false`, and hands
on the others as they are. -/
inductive FlagValue where
  | bool (value : Bool)
  | other (json : String)
  deriving DecidableEq, Repr

/-- `BTreeMap<String, Value>`: each name once. -/
abbrev Flags := List (String × FlagValue)

/-- `ProcessTorrentBatchParams`. -/
structure BatchMessage where
  infoHashGreaterThan : InfoHash := InfoHash.zero
  updatedBefore : String := "0001-01-01T00:00:00Z"
  classifyMode : Int32 := 0
  classifierWorkflow : String := ""
  classifierFlags : Option Flags := none
  chunkSize : UInt64 := 0
  batchSize : UInt64 := 0
  contentTypes : List (Option String) := []
  orphans : Bool := false
  deriving DecidableEq, Repr

/-- `ProcessTorrentBatchParams::apis_disabled`. -/
def BatchMessage.apisDisabled (message : BatchMessage) : Bool :=
  (message.classifierFlags.bind (·.lookup "apis_enabled")) = some (.bool false)

/-- What a job carries, as a value and not as JSON. -/
inductive Payload where
  /-- `ProcessTorrentParams` -/
  | torrents (classifyMode : Int32) (classifierWorkflow : String) (classifierFlags : Option Flags)
      (infoHashes : List InfoHash)
  | batch (message : BatchMessage)
  deriving DecidableEq, Repr

/-- `QueueJob`, without its fingerprint. -/
structure Job where
  queue : String
  payload : Payload
  status : String := "pending"
  maxRetries : UInt32
  priority : Int32
  archivalSeconds : Nat := 7 * 24 * 60 * 60
  delaySeconds : Nat := 0
  deriving DecidableEq, Repr

/-- `job_for`, with `process_torrent_job` in it. -/
def jobFor (message : BatchMessage) (plan : BatchPlan.Plan) : Job where
  queue := "process_torrent"
  payload := .torrents message.classifyMode message.classifierWorkflow message.classifierFlags plan.hashes
  maxRetries := 2
  priority := plan.priority

/-- The job for a page of a batch. -/
def torrentsJob (message : BatchMessage) (page : List InfoHash) : Job :=
  jobFor message { hashes := page, priority := if message.apisDisabled then 4 else 10 }

/-- `process_torrent_batch_job`, which puts a default in the place of a size of 0. -/
def batchJob (message : BatchMessage) : Job where
  queue := "process_torrent_batch"
  payload := .batch { message with
    batchSize := if message.batchSize = 0 then 100 else message.batchSize
    chunkSize := if message.chunkSize = 0 then 10000 else message.chunkSize }
  maxRetries := 2
  priority := 0

/-! ## The planner -/

/-- What decides whether a torrent matches, wherever the cursor stands. -/
structure Filter where
  updatedBefore : String
  contentTypes : List (Option String)
  orphans : Bool
  deriving DecidableEq, Repr

def BatchMessage.filter (message : BatchMessage) : Filter where
  updatedBefore := message.updatedBefore
  contentTypes := message.contentTypes
  orphans := message.orphans

/-- `BatchSelection`: the next page to ask the database for. -/
structure Selection extends Filter where
  afterExclusive : InfoHash
  orderBy : String
  limit : UInt64
  deriving DecidableEq, Repr

/-- `BatchPlanError`. Making a job cannot fail here, because its JSON is left out. -/
inductive PlanError where
  | finalized
  | invalidPage
  deriving DecidableEq, Repr

/-- `BatchPlan`. -/
structure Plan where
  jobs : List Job
  maxInfoHash : InfoHash
  chunkSize : UInt64
  done : Bool
  deriving DecidableEq, Repr

/-- `BatchPlanner`. Its `chunk` is here as `maxInfoHash`, `chunkSize` and `done`. -/
structure Planner where
  message : BatchMessage
  jobs : List Job
  maxInfoHash : InfoHash
  chunkSize : UInt64
  done : Bool
  finalized : Bool
  deriving DecidableEq, Repr

namespace Planner

def new (message : BatchMessage) : Planner where
  message := message
  jobs := []
  maxInfoHash := message.infoHashGreaterThan
  chunkSize := 0
  done := false
  finalized := false

def selection (p : Planner) : Selection where
  toFilter := p.message.filter
  afterExclusive := p.maxInfoHash
  orderBy := "info_hash_asc"
  limit := p.message.batchSize

/-- The field `chunk`: what the crate `bitmagnet-batch-plan` keeps of a planner. -/
def chunk (p : Planner) : BatchPlan.Chunk where
  request :=
    { after := p.message.infoHashGreaterThan
      pageSize := p.message.batchSize
      chunkSize := p.message.chunkSize
      apisDisabled := p.message.apisDisabled }
  after := p.maxInfoHash
  selected := p.chunkSize
  ended := p.done

def shouldQuery (p : Planner) : Bool :=
  p.chunk.wantsAPage

/-- `add_page`. It gives the planner back in any case, so that a refusal that changes something could
be written down. -/
def addPage (p : Planner) (page : List InfoHash) : Except PlanError Unit × Planner :=
  if p.finalized then
    (.error .finalized, p)
  else
    match p.chunk.page page with
    | none => (.error .invalidPage, p)
    | some (plan, next) => (.ok (), { p with
        jobs := p.jobs ++ (plan.map (jobFor p.message)).toList
        maxInfoHash := next.after
        chunkSize := next.selected
        done := next.ended })

/-- `finalize`. -/
def finalize (p : Planner) : Except PlanError Plan × Planner :=
  if p.finalized then
    (.error .finalized, p)
  else
    let jobs := if p.done then p.jobs else
      p.jobs ++ [batchJob { p.message with infoHashGreaterThan := p.maxInfoHash }]
    (.ok { jobs, maxInfoHash := p.maxInfoHash, chunkSize := p.chunkSize, done := p.done },
      { p with jobs, finalized := true })

end Planner

/-! ## The loops around it -/

private theorem Planner.shouldQuery_eq (p : Planner) :
    p.shouldQuery = (!p.done && (p.chunkSize = 0 || p.chunkSize < p.message.chunkSize)) := rfl

/-- `addPage` and the kernel in one. -/
private theorem Planner.addPage_eq (p : Planner) (page : List InfoHash) : p.addPage page =
    if p.finalized then
      (.error .finalized, p)
    else if h : page = [] then
      (.ok (), { p with done := true })
    else if p.message.batchSize > 0 ∧ page.length > p.message.batchSize.toNat then
      (.error .invalidPage, p)
    else if !BatchPlan.ascendsFrom p.maxInfoHash page then
      (.error .invalidPage, p)
    else
      (.ok (), { p with
        jobs := p.jobs ++ [torrentsJob p.message page]
        maxInfoHash := page.getLast h
        chunkSize := .ofNatClamp (p.chunkSize.toNat + page.length)
        done := p.done || page.length < p.message.batchSize.toNat }) := by
  unfold Planner.addPage BatchPlan.Chunk.page Planner.chunk
  by_cases closed : p.finalized = true
  · simp only [closed, ite_true]
  by_cases empty : page = []
  · simp [closed, empty]
  by_cases large : p.message.batchSize > 0 ∧ page.length > p.message.batchSize.toNat
  · simp only [closed, empty, large, dite_false, ite_true, ite_false, and_self, Bool.false_eq_true]
  by_cases ascends : BatchPlan.ascendsFrom p.maxInfoHash page = true
  · simp only [closed, empty, large, ascends, dite_false, ite_false, Bool.not_true,
      Bool.false_eq_true, Option.map_some, Option.toList_some, torrentsJob]
  · simp only [closed, empty, large, ascends, dite_false, ite_false, ite_true, Bool.not_false,
      Bool.false_eq_true]

/-- What the database answers to each question of a batch, which are counted from its first chunk to
its last. Nothing is assumed about it here: it may answer the same selection in two ways, or out of
order. -/
abbrev Database := Nat → Selection → List InfoHash

/-- How far `fill` still is from its end, at most. -/
def Planner.left (p : Planner) : Nat :=
  if p.done then 0
  else if p.chunkSize = 0 then p.message.chunkSize.toNat + 1
  else p.message.chunkSize.toNat - p.chunkSize.toNat

private theorem toNat_ofNatClamp (n : Nat) :
    (UInt64.ofNatClamp n).toNat = min n (2 ^ 64 - 1) :=
  BitVec.toNat_ofNatClamp (w := 64)

private theorem Planner.left_lt {p q : Planner} {page : List InfoHash} (asks : p.shouldQuery = true)
    (added : p.addPage page = (.ok (), q)) : q.left < p.left := by
  have top := p.message.chunkSize.toNat_lt
  simp only [Planner.shouldQuery_eq, Bool.and_eq_true, Bool.not_eq_true', Bool.or_eq_true,
    decide_eq_true_eq, UInt64.lt_iff_toNat_lt, ← UInt64.toNat_inj, UInt64.toNat_zero] at asks
  rw [Planner.addPage_eq] at added
  split at added
  · simp at added
  split at added
  · simp only [Prod.mk.injEq, true_and] at added
    subst added
    simp only [Planner.left, asks.1, ← UInt64.toNat_inj, UInt64.toNat_zero]
    simp
    split <;> omega
  split at added
  · simp at added
  split at added
  · simp at added
  · rename_i nonempty _ _
    have := List.length_pos_iff.mpr nonempty
    simp only [Prod.mk.injEq, true_and] at added
    subst added
    simp only [Planner.left, asks.1, ← UInt64.toNat_inj, UInt64.toNat_zero, toNat_ofNatClamp]
    simp only [Bool.false_or, Bool.false_eq_true, ite_false]
    split <;> split <;> (try split) <;> omega

/-- The loop in `handle_process_torrent_batch_payload_with_clock`. It ends whatever the database
answers, or else Lean would refuse the definition. -/
def Planner.fill (ask : Database) (asked : Nat) (p : Planner) : Except PlanError (Nat × Planner) :=
  if _asks : p.shouldQuery then
    match added : p.addPage (ask asked p.selection) with
    | (.ok (), next) => next.fill ask (asked + 1)
    | (.error error, _) => .error error
  else
    .ok (asked, p)
termination_by p.left
decreasing_by exact left_lt _asks added

inductive HandleError where
  | batchSizeZero
  | chunkSizeZero
  | plan (error : PlanError)
  deriving DecidableEq, Repr

/-- `handle_process_torrent_batch_payload_with_clock`, from the decoded message to the jobs that it
inserts. An error inserts none. -/
def handle (ask : Database) (asked : Nat) (message : BatchMessage) :
    Except HandleError (Nat × Plan) :=
  if message.batchSize = 0 then .error .batchSizeZero
  else if message.chunkSize = 0 then .error .chunkSizeZero
  else
    match (Planner.new message).fill ask asked with
    | .error error => .error (.plan error)
    | .ok (asked, p) =>
      match p.finalize.1 with
      | .error error => .error (.plan error)
      | .ok plan => .ok (asked, plan)

/-- The message of a batch job. -/
def Job.batchMessage (job : Job) : Option BatchMessage :=
  match job.payload with
  | .batch message => some message
  | .torrents .. => none

/-- The message of the batch job that a chunk leaves, if there is one. -/
def Plan.next (plan : Plan) : Option BatchMessage :=
  plan.jobs.findSome? Job.batchMessage

inductive RunError where
  | handle (error : HandleError)
  /-- There was still a batch job after the given number of chunks. -/
  | unfinished
  deriving DecidableEq, Repr

/-- A whole batch: the handler, then the handler on the job that it left, and so on, for at most
`chunks` jobs. -/
def run (ask : Database) : (chunks asked : Nat) → BatchMessage → Except RunError (List Plan)
  | 0, _, _ => .error .unfinished
  | chunks + 1, asked, message =>
    match handle ask asked message with
    | .error error => .error (.handle error)
    | .ok (asked, plan) =>
      match plan.next with
      | none => .ok [plan]
      | some message =>
        match run ask chunks asked message with
        | .error error => .error error
        | .ok plans => .ok (plan :: plans)

/-! ## What the planner promises

A public theorem is a promise, and has a line in `campaigns.txt`. A private one only helps to prove
others. -/

/-- The torrents that a job names. A batch job names none. -/
def Job.infoHashes (job : Job) : List InfoHash :=
  match job.payload with
  | .torrents _ _ _ infoHashes => infoHashes
  | .batch _ => []

/-- The torrents that a list of jobs names, in order. -/
def infoHashes (jobs : List Job) : List InfoHash :=
  jobs.flatMap Job.infoHashes

/-! ### The order of hashes -/

private theorem not_le {a b : InfoHash} : ¬ a ≤ b ↔ b < a := Vector.not_le
private theorem lt_trans {a b c : InfoHash} : a < b → b < c → a < c := Vector.lt_trans
private theorem lt_irrefl (a : InfoHash) : ¬ a < a := Vector.lt_irrefl a
private theorem le_refl (a : InfoHash) : a ≤ a := Vector.le_refl a
private theorem le_of_lt {a b : InfoHash} : a < b → a ≤ b := Vector.le_of_lt
private theorem lt_of_le_of_lt {a b c : InfoHash} : a ≤ b → b < c → a < c := Vector.lt_of_le_of_lt

private theorem not_lt_zeros : ∀ bytes : List UInt8, ¬ bytes < List.replicate bytes.length 0
  | [] => by simp
  | byte :: rest => by
    simp only [List.length_cons, List.replicate_succ, List.cons_lt_cons_iff, not_or, not_and]
    exact ⟨by simp, fun _ => not_lt_zeros rest⟩

private theorem zero_lt {hash : InfoHash} (named : hash ≠ InfoHash.zero) : InfoHash.zero < hash := by
  refine not_le.mp fun le => named (Vector.le_antisymm le (Vector.not_lt.mp fun lt => ?_))
  have lt : hash.toList < InfoHash.zero.toList := lt
  exact not_lt_zeros hash.toList (by rwa [Vector.length_toList])

private theorem ascendsFrom_iff (previous : InfoHash) (page : List InfoHash) :
    BatchPlan.ascendsFrom previous page = true ↔ (previous :: page).Pairwise (· < ·) := by
  induction page generalizing previous with
  | nil => simp [BatchPlan.ascendsFrom]
  | cons hash rest ih =>
    rw [BatchPlan.ascendsFrom]
    split
    · rename_i le
      simp only [Bool.false_eq_true, false_iff, List.pairwise_cons]
      intro pairs
      exact not_le.mpr (pairs.1 hash (by simp)) le
    · rename_i lt
      rw [ih, List.pairwise_cons (a := previous)]
      refine ⟨fun pairs => ⟨fun a mem => ?_, pairs⟩, fun pairs => pairs.2⟩
      rcases List.mem_cons.mp mem with rfl | mem
      · exact not_le.mp lt
      · exact lt_trans (not_le.mp lt) ((List.pairwise_cons.mp pairs).1 a mem)

/-! ### One call of the planner, in any state -/

private theorem infoHashes_append (a b : List Job) : infoHashes (a ++ b) = infoHashes a ++ infoHashes b := by
  simp [infoHashes]

private theorem infoHashes_torrentsJob (message : BatchMessage) (page : List InfoHash) :
    infoHashes [torrentsJob message page] = page := by
  simp [infoHashes, Job.infoHashes, torrentsJob, jobFor]

/-- Exactly these pages are taken: from an open planner, a page that is not larger than `batchSize`
(if there is one) and whose hashes ascend from the cursor, which is not one of them. -/
theorem addPage_takes_iff (p : Planner) (page : List InfoHash) :
    (p.addPage page).1 = .ok () ↔
      p.finalized = false ∧
      (0 < p.message.batchSize.toNat → page.length ≤ p.message.batchSize.toNat) ∧
      (p.maxInfoHash :: page).Pairwise (· < ·) := by
  rw [Planner.addPage_eq]
  split
  · simp_all
  split
  · simp_all
  split
  · rename_i large
    simp only [reduceCtorEq, false_iff]
    rintro ⟨_, small, _⟩
    exact Nat.not_lt.mpr (small (by simpa [UInt64.lt_iff_toNat_lt] using large.1)) large.2
  split
  · rename_i unordered
    simp only [reduceCtorEq, false_iff]
    rintro ⟨_, _, ascends⟩
    simp [(ascendsFrom_iff _ _).mpr ascends] at unordered
  · rename_i open_ _ small ascends
    simp only [true_iff]
    refine ⟨by simpa using open_, fun positive => ?_, (ascendsFrom_iff _ _).mp (by simpa using ascends)⟩
    simp only [gt_iff_lt, UInt64.lt_iff_toNat_lt, UInt64.toNat_zero, not_and, Nat.not_lt] at small
    exact small positive

/-- A refused page changes nothing, whatever was taken before it. -/
theorem addPage_refusal_changes_nothing (p : Planner) (page : List InfoHash) (error : PlanError)
    (refused : (p.addPage page).1 = .error error) : (p.addPage page).2 = p := by
  rw [Planner.addPage_eq] at refused ⊢
  repeat' split at refused
  all_goals simp_all

/-- What taking a page does: nothing but the end of the selection if the page is empty, and else one
more job, a cursor on the last torrent, and the count. -/
private theorem addPage_ok {p q : Planner} {page : List InfoHash}
    (added : p.addPage page = (.ok (), q)) :
    (page = [] ∧ q = { p with done := true }) ∨
    ∃ nonempty : page ≠ [], q = { p with
      jobs := p.jobs ++ [torrentsJob p.message page]
      maxInfoHash := page.getLast nonempty
      chunkSize := .ofNatClamp (p.chunkSize.toNat + page.length)
      done := p.done || page.length < p.message.batchSize.toNat } := by
  rw [Planner.addPage_eq] at added
  repeat' split at added
  all_goals simp_all

/-- A page that is taken goes behind the torrents that are there already, whole and in its order. -/
theorem addPage_appends (p : Planner) (page : List InfoHash)
    (taken : (p.addPage page).1 = .ok ()) :
    infoHashes (p.addPage page).2.jobs = infoHashes p.jobs ++ page := by
  match added : p.addPage page with
  | (.error _, _) => simp [added] at taken
  | (.ok (), q) =>
    rcases addPage_ok added with ⟨rfl, rfl⟩ | ⟨_, rfl⟩
    · simp
    · exact (infoHashes_append ..).trans (by rw [infoHashes_torrentsJob])

/-- The cursor never goes back, and any torrent moves it forward. -/
theorem addPage_moves_the_cursor_forward (p : Planner) (page : List InfoHash) :
    p.maxInfoHash ≤ (p.addPage page).2.maxInfoHash ∧
    ((p.addPage page).1 = .ok () → page ≠ [] → p.maxInfoHash < (p.addPage page).2.maxInfoHash) := by
  match added : p.addPage page with
  | (.error error, q) =>
    have same : q = p := by simpa [added] using addPage_refusal_changes_nothing p page error
    simp [same]
  | (.ok (), q) =>
    rcases addPage_ok added with ⟨rfl, rfl⟩ | ⟨nonempty, rfl⟩
    · simp
    · have ascends := ((addPage_takes_iff p page).mp (by rw [added])).2.2
      have forward := (List.pairwise_cons.mp ascends).1 _ (List.getLast_mem nonempty)
      exact ⟨le_of_lt forward, fun _ _ => forward⟩

/-- Once a plan is made, the planner takes no page and makes no second plan. -/
theorem finalize_ends_the_planner (p : Planner) (page : List InfoHash) :
    ((p.finalize.2.addPage page).1 = .error .finalized) ∧
    (p.finalize.2.finalize.1 = .error .finalized) := by
  have closed : p.finalize.2.finalized = true := by
    unfold Planner.finalize
    split <;> simp_all
  generalize p.finalize.2 = q at closed ⊢
  simp [Planner.addPage, Planner.finalize, closed]

/-- What holds for the planner of a chunk after each page that it took: `pages` are the ones that
were not empty. -/
private structure Filled (message : BatchMessage) (pages : List (List InfoHash)) (p : Planner) : Prop where
  message_eq : p.message = message
  is_open : p.finalized = false
  jobs_eq : p.jobs = pages.map (torrentsJob message)
  ascends : (message.infoHashGreaterThan :: pages.flatten).Pairwise (· < ·)
  cursor_eq : p.maxInfoHash = (message.infoHashGreaterThan :: pages.flatten).getLast (by simp)
  count_eq : p.chunkSize = .ofNatClamp pages.flatten.length
  sizes : ∀ page ∈ pages, page ≠ [] ∧
    (0 < message.batchSize.toNat → page.length ≤ message.batchSize.toNat)
  bound : 0 < message.batchSize.toNat → 0 < message.chunkSize.toNat →
    pages.flatten.length < message.chunkSize.toNat + message.batchSize.toNat

private theorem Filled.start (message : BatchMessage) : Filled message [] (.new message) where
  message_eq := rfl
  is_open := rfl
  jobs_eq := rfl
  ascends := by simp
  cursor_eq := rfl
  count_eq := by rw [← UInt64.toNat_inj, toNat_ofNatClamp]; rfl
  sizes := by simp
  bound := by simp; omega

private theorem infoHashes_map (message : BatchMessage) (pages : List (List InfoHash)) :
    infoHashes (pages.map (torrentsJob message)) = pages.flatten := by
  induction pages with
  | nil => rfl
  | cons page pages ih =>
    rw [List.map_cons, List.flatten_cons, ← ih]
    rfl

/-- Two ascending lists make one, if the second one ascends from the last hash of the first. -/
private theorem pairwise_append_of_getLast {a : InfoHash} {xs ys : List InfoHash}
    (first : (a :: xs).Pairwise (· < ·))
    (second : ((a :: xs).getLast (by simp) :: ys).Pairwise (· < ·)) :
    (a :: (xs ++ ys)).Pairwise (· < ·) := by
  rw [← List.cons_append, List.pairwise_append]
  have second := List.pairwise_cons.mp second
  refine ⟨first, second.2, fun x inFirst y inSecond => ?_⟩
  have below := second.1 y inSecond
  rw [← List.dropLast_concat_getLast (l := a :: xs) (by simp)] at first inFirst
  rcases List.mem_append.mp inFirst with earlier | last
  · exact lt_trans ((List.pairwise_append.mp first).2.2 x earlier _ (by simp)) below
  · rwa [List.mem_singleton.mp last]

private theorem getLast_cons_append (a : InfoHash) (xs ys : List InfoHash) (nonempty : ys ≠ []) :
    (a :: (xs ++ ys)).getLast (by simp) = ys.getLast nonempty := by
  simp only [← List.cons_append]
  exact List.getLast_append_of_ne_nil _ nonempty

private theorem Filled.step {message : BatchMessage} {pages : List (List InfoHash)} {p q : Planner}
    {page : List InfoHash} (filled : Filled message pages p) (asks : p.shouldQuery = true)
    (added : p.addPage page = (.ok (), q)) :
    (page = [] ∧ q.done = true ∧ q.maxInfoHash = p.maxInfoHash ∧ Filled message pages q) ∨
    (page ≠ [] ∧ q.done = decide (page.length < message.batchSize.toNat) ∧
      Filled message (pages ++ [page]) q) := by
  have ⟨_, small, ascends⟩ := (addPage_takes_iff p page).mp (by rw [added])
  rcases addPage_ok added with ⟨rfl, rfl⟩ | ⟨nonempty, rfl⟩
  · exact .inl ⟨rfl, rfl, rfl, { filled with }⟩
  · obtain ⟨rfl, is_open, jobs_eq, before, cursor_eq, count_eq, sizes, bound⟩ := filled
    simp only [Planner.shouldQuery_eq, Bool.and_eq_true, Bool.not_eq_true', Bool.or_eq_true,
      decide_eq_true_eq, UInt64.lt_iff_toNat_lt, ← UInt64.toNat_inj, UInt64.toNat_zero, count_eq,
      toNat_ofNatClamp] at asks
    have top := p.message.chunkSize.toNat_lt
    refine .inr ⟨nonempty, by simp [asks.1], rfl, is_open, by simp [jobs_eq], ?_, ?_, ?_, ?_, ?_⟩
    · rw [cursor_eq] at ascends
      simpa using pairwise_append_of_getLast before ascends
    · simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil]
      exact (getLast_cons_append _ _ _ nonempty).symm
    · simp only [count_eq, toNat_ofNatClamp, List.flatten_append, List.flatten_cons,
        List.flatten_nil, List.append_nil, List.length_append, ← UInt64.toNat_inj]
      omega
    · intro other mem
      rcases List.mem_append.mp mem with mem | mem
      · exact sizes other mem
      · rw [List.mem_singleton.mp mem]
        exact ⟨nonempty, small⟩
    · intro positiveB positiveC
      have := small positiveB
      simp only [List.flatten_append, List.flatten_cons, List.flatten_nil, List.append_nil,
        List.length_append]
      omega

/-- What each page keeps true holds at the end of the loop, which asks no more. -/
private theorem fill_keeps {ask : Database} (holds : Nat → Planner → Prop)
    (step : ∀ asked p q, holds asked p → p.shouldQuery = true →
      p.addPage (ask asked p.selection) = (.ok (), q) → holds (asked + 1) q)
    {asked asked' : Nat} {p q : Planner} (now : holds asked p)
    (filled : p.fill ask asked = .ok (asked', q)) : holds asked' q ∧ q.shouldQuery = false := by
  induction asked, p using Planner.fill.induct (ask := ask) with
  | case1 asked p asks next added ih =>
    rw [Planner.fill, dite_eq_left asks] at filled
    split at filled
    · rename_i next' added'
      obtain rfl : next' = next := by simpa using added'.symm.trans added
      exact ih (step _ _ _ now asks added) filled
    · simp at filled
  | case2 asked p asks error q' added =>
    rw [Planner.fill, dite_eq_left asks] at filled
    split at filled
    · rename_i added'
      simp [added] at added'
    · simp at filled
  | case3 asked p asks =>
    rw [Planner.fill, dite_eq_right asks] at filled
    simp only [Except.ok.injEq, Prod.mk.injEq] at filled
    obtain ⟨rfl, rfl⟩ := filled
    exact ⟨now, by simpa using asks⟩

private theorem addPage_message {p q : Planner} {page : List InfoHash}
    (added : p.addPage page = (.ok (), q)) : q.message = p.message := by
  rcases addPage_ok added with ⟨_, rfl⟩ | ⟨_, rfl⟩ <;> rfl

/-- If each page is taken, the loop gives no error. -/
private theorem fill_succeeds {ask : Database} (holds : Nat → Planner → Prop)
    (step : ∀ asked p q, holds asked p → p.shouldQuery = true →
      p.addPage (ask asked p.selection) = (.ok (), q) → holds (asked + 1) q)
    (takes : ∀ asked p, holds asked p → p.shouldQuery = true →
      (p.addPage (ask asked p.selection)).1 = .ok ())
    {asked : Nat} {p : Planner} (now : holds asked p) :
    ∃ asked' q, p.fill ask asked = .ok (asked', q) := by
  induction asked, p using Planner.fill.induct (ask := ask) with
  | case1 asked p asks next added ih =>
    have ⟨asked', q, filled⟩ := ih (step _ _ _ now asks added)
    refine ⟨asked', q, ?_⟩
    rw [Planner.fill, dite_eq_left asks]
    split
    · rename_i next' added'
      obtain rfl : next' = next := by simpa using added'.symm.trans added
      exact filled
    · rename_i added'
      simp [added] at added'
  | case2 asked p asks error q added =>
    have := takes _ _ now asks
    simp [added] at this
  | case3 asked p asks =>
    exact ⟨asked, p, by rw [Planner.fill, dite_eq_right asks]⟩

/-- The plan that `finalize` makes of a planner that is still open. -/
private def Planner.plan (p : Planner) : Plan where
  jobs := if p.done then p.jobs else
    p.jobs ++ [batchJob { p.message with infoHashGreaterThan := p.maxInfoHash }]
  maxInfoHash := p.maxInfoHash
  chunkSize := p.chunkSize
  done := p.done

private theorem finalize_open {p : Planner} (is_open : p.finalized = false) :
    p.finalize.1 = .ok p.plan := by
  simp [Planner.finalize, is_open, Planner.plan]

/-- A plan of the handler comes from a planner that asks no more, with the pages it took. -/
private theorem handle_filled {ask : Database} {asked asked' : Nat} {message : BatchMessage}
    {plan : Plan} (made : handle ask asked message = .ok (asked', plan))
    (also : Nat → List (List InfoHash) → Planner → Prop) (start : also asked [] (.new message))
    (step : ∀ asked pages p q, Filled message pages p → also asked pages p →
      p.shouldQuery = true → p.addPage (ask asked p.selection) = (.ok (), q) →
      ask asked p.selection = [] ∧ also (asked + 1) pages q ∨
      ask asked p.selection ≠ [] ∧ also (asked + 1) (pages ++ [ask asked p.selection]) q) :
    ∃ pages p, plan = p.plan ∧ p.shouldQuery = false ∧ Filled message pages p ∧
      also asked' pages p ∧ 0 < message.batchSize.toNat ∧ 0 < message.chunkSize.toNat := by
  unfold handle at made
  split at made
  · simp at made
  split at made
  · simp at made
  rename_i sizeB sizeC
  split at made
  · simp at made
  rename_i asked'' p filled
  have ⟨⟨pages, holds, more⟩, stops⟩ :=
    fill_keeps (fun asked p => ∃ pages, Filled message pages p ∧ also asked pages p)
      (fun asked p q ⟨pages, holds, more⟩ asks added => by
        rcases holds.step asks added, step _ _ _ _ holds more asks added with
          ⟨⟨empty, _, _, holds⟩ | ⟨some_, _, holds⟩, ⟨empty', more⟩ | ⟨some', more⟩⟩
        · exact ⟨pages, holds, more⟩
        · exact absurd empty some'
        · exact absurd empty' some_
        · exact ⟨_, holds, more⟩)
      ⟨[], Filled.start message, start⟩ filled
  rw [finalize_open holds.is_open] at made
  simp only [Except.ok.injEq, Prod.mk.injEq] at made
  obtain ⟨rfl, rfl⟩ := made
  simp only [← UInt64.toNat_inj, UInt64.toNat_zero] at sizeB sizeC
  exact ⟨pages, p, rfl, stops, holds, more, by omega, by omega⟩

private theorem handle_pages {ask : Database} {asked asked' : Nat} {message : BatchMessage}
    {plan : Plan} (made : handle ask asked message = .ok (asked', plan)) :
    ∃ pages p, plan = p.plan ∧ p.shouldQuery = false ∧ Filled message pages p ∧
      0 < message.batchSize.toNat ∧ 0 < message.chunkSize.toNat := by
  have ⟨pages, p, same, stops, filled, _, sizes⟩ := handle_filled made (fun _ _ _ => True) trivial
    (fun _ _ _ _ _ _ _ _ => by simp [Classical.em])
  exact ⟨pages, p, same, stops, filled, sizes⟩

private theorem infoHashes_batchJob (message : BatchMessage) : infoHashes [batchJob message] = [] := rfl

private theorem Filled.infoHashes_plan {message : BatchMessage} {pages : List (List InfoHash)}
    {p : Planner} (filled : Filled message pages p) :
    infoHashes p.plan.jobs = pages.flatten := by
  simp only [Planner.plan]
  split <;> simp [infoHashes_append, infoHashes_batchJob, filled.jobs_eq, infoHashes_map]

/-! ### One chunk, whatever the database answers -/

section
variable {ask : Database} {asked asked' : Nat} {message : BatchMessage} {plan : Plan}

/-- The torrents of a chunk stand in its jobs in ascending order. So none stands there twice, and
the one at the cursor of the message does not. -/
theorem chunk_ascends (made : handle ask asked message = .ok (asked', plan)) :
    (message.infoHashGreaterThan :: infoHashes plan.jobs).Pairwise (· < ·) := by
  have ⟨pages, p, same, _, filled, _⟩ := handle_pages made
  rw [same, filled.infoHashes_plan]
  exact filled.ascends

/-- A chunk goes over its size by less than one page. -/
theorem chunk_is_bounded (made : handle ask asked message = .ok (asked', plan)) :
    (infoHashes plan.jobs).length ≤ message.chunkSize.toNat + message.batchSize.toNat - 1 := by
  have ⟨pages, p, same, _, filled, sizeB, sizeC⟩ := handle_pages made
  have := filled.bound sizeB sizeC
  rw [same, filled.infoHashes_plan]
  omega

/-- `chunk_size` is the number of torrents, or the largest `u64` if there are more. -/
theorem chunk_is_counted (made : handle ask asked message = .ok (asked', plan)) :
    plan.chunkSize = .ofNatClamp (infoHashes plan.jobs).length := by
  have ⟨pages, p, same, _, filled, _⟩ := handle_pages made
  rw [same, filled.infoHashes_plan]
  exact filled.count_eq

/-- The next chunk starts right after the last torrent of this one. -/
theorem chunk_cursor_is_its_last_torrent (made : handle ask asked message = .ok (asked', plan)) :
    plan.maxInfoHash =
      (message.infoHashGreaterThan :: infoHashes plan.jobs).getLast (List.cons_ne_nil _ _) := by
  have ⟨pages, p, same, _, filled, _⟩ := handle_pages made
  simp only [same, filled.infoHashes_plan]
  exact filled.cursor_eq

private theorem findSome_torrents (message : BatchMessage) (pages : List (List InfoHash)) :
    (pages.map (torrentsJob message)).findSome? Job.batchMessage = none := by
  simp [Job.batchMessage, torrentsJob, jobFor]

/-- A chunk that is not the last leaves one batch job: its own message, but for the cursor. The last
one leaves none. -/
theorem chunk_leaves_the_rest (made : handle ask asked message = .ok (asked', plan)) :
    plan.next = if plan.done then none
      else some { message with infoHashGreaterThan := plan.maxInfoHash } := by
  have ⟨pages, p, same, _, filled, sizeB, sizeC⟩ := handle_pages made
  have sizeB : message.batchSize ≠ 0 := by rintro zero; simp [zero] at sizeB
  have sizeC : message.chunkSize ≠ 0 := by rintro zero; simp [zero] at sizeC
  subst same
  simp only [Plan.next, Planner.plan, filled.jobs_eq, filled.message_eq]
  split
  · exact findSome_torrents ..
  · rw [List.findSome?_append, findSome_torrents]
    simp [Job.batchMessage, batchJob, sizeB, sizeC]

/-- A chunk that is not the last has its full size, and the next one starts later. So the job for the
next chunk is another one than the job that is running, and `ON CONFLICT` cannot take it for that. -/
theorem chunk_before_the_last_is_full (made : handle ask asked message = .ok (asked', plan))
    (more : plan.done = false) :
    message.chunkSize.toNat ≤ (infoHashes plan.jobs).length ∧
    message.infoHashGreaterThan < plan.maxInfoHash := by
  have ⟨pages, p, same, stops, filled, sizeB, sizeC⟩ := handle_pages made
  have top := message.chunkSize.toNat_lt
  have count_eq := filled.count_eq
  rw [same] at more
  simp only [Planner.shouldQuery_eq, show p.done = false from more, filled.message_eq, count_eq,
    Bool.not_false, Bool.true_and, Bool.or_eq_false_iff, decide_eq_false_iff_not,
    UInt64.lt_iff_toNat_lt, ← UInt64.toNat_inj, UInt64.toNat_zero, toNat_ofNatClamp] at stops
  rw [same, filled.infoHashes_plan]
  refine ⟨by omega, ?_⟩
  show message.infoHashGreaterThan < p.maxInfoHash
  have nonempty : pages.flatten ≠ [] := by
    intro empty
    simp [empty] at stops
  rw [filled.cursor_eq, List.getLast_cons nonempty]
  exact (List.pairwise_cons.mp filled.ascends).1 _ (List.getLast_mem nonempty)

/-- Every job of a chunk is one of these two, in full. -/
theorem chunk_jobs (made : handle ask asked message = .ok (asked', plan)) :
    ∀ job ∈ plan.jobs,
      (∃ page, page ≠ [] ∧ page.length ≤ message.batchSize.toNat ∧ job = {
        queue := "process_torrent"
        payload := .torrents message.classifyMode message.classifierWorkflow
          message.classifierFlags page
        status := "pending"
        maxRetries := 2
        priority := if message.apisDisabled then 4 else 10
        archivalSeconds := 604800
        delaySeconds := 0 }) ∨
      (plan.done = false ∧ job = {
        queue := "process_torrent_batch"
        payload := .batch { message with infoHashGreaterThan := plan.maxInfoHash }
        status := "pending"
        maxRetries := 2
        priority := 0
        archivalSeconds := 604800
        delaySeconds := 0 }) := by
  have ⟨pages, p, same, _, filled, sizeB, sizeC⟩ := handle_pages made
  have positiveB := sizeB
  have sizeB : message.batchSize ≠ 0 := by rintro zero; simp [zero] at sizeB
  have sizeC : message.chunkSize ≠ 0 := by rintro zero; simp [zero] at sizeC
  subst same
  have ofPages : ∀ job ∈ p.jobs, ∃ page, page ≠ [] ∧ page.length ≤ message.batchSize.toNat ∧
      job = torrentsJob message page := by
    intro job mem
    rw [filled.jobs_eq, List.mem_map] at mem
    obtain ⟨page, mem, rfl⟩ := mem
    exact ⟨page, (filled.sizes page mem).1, (filled.sizes page mem).2 positiveB, rfl⟩
  intro job mem
  simp only [Planner.plan, filled.message_eq] at mem ⊢
  split at mem
  · exact .inl (ofPages job mem)
  · rcases List.mem_append.mp mem with mem | mem
    · exact .inl (ofPages job mem)
    · refine .inr ⟨by simp_all, ?_⟩
      rw [List.mem_singleton.mp mem]
      simp [batchJob, sizeB, sizeC]

/-- Only the boolean `false` lowers the priority. -/
theorem apisDisabled_iff (message : BatchMessage) :
    message.apisDisabled = true ↔
      ∃ flags, message.classifierFlags = some flags ∧
        flags.lookup "apis_enabled" = some (.bool false) := by
  simp [BatchMessage.apisDisabled, Option.bind_eq_some_iff]

end

/-- The handler refuses a size of 0 before it asks anything. The constructor of a batch job never
writes one. -/
theorem handle_refuses_sizes_of_zero (ask : Database) (asked : Nat) (message : BatchMessage)
    (zero : message.batchSize = 0 ∨ message.chunkSize = 0) :
    ∃ error, handle ask asked message = .error error := by
  unfold handle
  split
  · exact ⟨_, rfl⟩
  · exact ⟨.chunkSizeZero, by simp_all⟩

/-! ### A whole batch -/

/-- The table of torrents, as a batch sees it: for each filter the torrents that match, ascending,
which is what `ORDER BY` on the primary key gives. -/
structure Table where
  matching : Filter → List InfoHash
  ascends : ∀ filter, (matching filter).Pairwise (· < ·)

/-- `process_torrent_batch_select_page`: `info_hash > after_exclusive ORDER BY info_hash LIMIT`. -/
def Table.page (table : Table) (selection : Selection) : List InfoHash :=
  ((table.matching selection.toFilter).filter (selection.afterExclusive < ·)).take
    selection.limit.toNat

/-- A database whose table may be another one at each question. -/
def tablesOver (tables : Nat → Table) : Database :=
  fun asked => (tables asked).page

private theorem page_ascends (table : Table) (selection : Selection) :
    (selection.afterExclusive :: table.page selection).Pairwise (· < ·) := by
  refine List.pairwise_cons.mpr ⟨fun hash mem => ?_, ?_⟩
  · simpa using (List.mem_filter.mp (List.mem_of_mem_take mem)).2
  · exact ((table.ascends _).filter _).sublist (List.take_sublist ..)

private theorem page_length (table : Table) (selection : Selection) :
    (table.page selection).length ≤ selection.limit.toNat :=
  List.length_take_le ..

/-- A torrent that matches and is not in the page, although it is above the cursor, is above all of
the page, and the page is full. -/
private theorem page_misses {table : Table} {selection : Selection} {hash : InfoHash}
    (matching : hash ∈ table.matching selection.toFilter) (above : selection.afterExclusive < hash)
    (missed : hash ∉ table.page selection) :
    (∀ other ∈ table.page selection, other < hash) ∧
      (table.page selection).length = selection.limit.toNat := by
  have found : hash ∈ (table.matching selection.toFilter).filter (selection.afterExclusive < ·) :=
    List.mem_filter.mpr ⟨matching, by simpa using above⟩
  have ascends := (table.ascends selection.toFilter).filter (selection.afterExclusive < ·)
  unfold Table.page at missed ⊢
  generalize (table.matching selection.toFilter).filter (selection.afterExclusive < ·) = all at *
  generalize selection.limit.toNat = limit at *
  have rest : hash ∈ all.drop limit := by
    rw [← List.take_append_drop limit all] at found
    exact (List.mem_append.mp found).resolve_left missed
  constructor
  · rw [← List.take_append_drop limit all] at ascends
    exact fun other mem => (List.pairwise_append.mp ascends).2.2 other mem hash rest
  · have := List.length_pos_of_mem rest
    simp only [List.length_drop, List.length_take] at this ⊢
    omega

/-- Between two pages, for a database made of tables: nothing that always matches was passed over,
and nothing was taken that never matched. -/
private structure Read (tables : Nat → Table) (message : BatchMessage) (pages : List (List InfoHash))
    (p : Planner) : Prop where
  complete : ∀ hash, (∀ asked, hash ∈ (tables asked).matching message.filter) →
    message.infoHashGreaterThan < hash → hash ≤ p.maxInfoHash ∨ p.done = true →
    hash ∈ pages.flatten
  sound : ∀ hash ∈ pages.flatten, ∃ asked, hash ∈ (tables asked).matching message.filter

private theorem Read.start (tables : Nat → Table) (message : BatchMessage) :
    Read tables message [] (.new message) where
  complete hash _ above reached := by
    rcases reached with reached | done
    · exact absurd above (Vector.not_lt.mpr reached)
    · simp [Planner.new] at done
  sound := by simp

private theorem Read.step {tables : Nat → Table} {message : BatchMessage} {asked : Nat}
    {pages : List (List InfoHash)} {p q : Planner} (sizeB : 0 < message.batchSize.toNat)
    (filled : Filled message pages p) (read : Read tables message pages p)
    (asks : p.shouldQuery = true)
    (added : p.addPage (tablesOver tables asked p.selection) = (.ok (), q)) :
    tablesOver tables asked p.selection = [] ∧ Read tables message pages q ∨
    tablesOver tables asked p.selection ≠ [] ∧
      Read tables message (pages ++ [tablesOver tables asked p.selection]) q := by
  have limit : p.selection.limit.toNat = message.batchSize.toNat := by
    rw [← filled.message_eq]; rfl
  have filter : p.selection.toFilter = message.filter := by rw [← filled.message_eq]; rfl
  have missed (hash : InfoHash) (always : ∀ asked, hash ∈ (tables asked).matching message.filter)
      (above : p.maxInfoHash < hash) := page_misses (table := tables asked)
        (selection := p.selection) (hash := hash) (filter ▸ always asked) above
  rcases filled.step asks added with ⟨empty, _, cursor, _⟩ | ⟨some_, done, after⟩
  · refine .inl ⟨empty, ⟨fun hash always above _ => read.complete hash always above (.inl ?_),
      read.sound⟩⟩
    by_cases passed : p.maxInfoHash < hash
    · have := (missed hash always passed (by simp [show (tables asked).page _ = [] from empty])).2
      rw [show (tables asked).page _ = [] from empty, limit] at this
      simp at this
      omega
    · exact Vector.not_lt.mp passed
  · refine .inr ⟨some_, ⟨fun hash always above reached => ?_, fun hash mem => ?_⟩⟩
    · rw [List.flatten_append, List.flatten_singleton, List.mem_append]
      by_cases passed : p.maxInfoHash < hash
      · refine .inr (Classical.byContradiction fun absent => ?_)
        have ⟨larger, full⟩ := missed hash always passed absent
        rcases reached with reached | reached
        · have last := larger _ (List.getLast_mem some_)
          rw [after.cursor_eq] at reached
          simp only [List.flatten_append, List.flatten_singleton,
            getLast_cons_append _ _ _ some_] at reached
          exact lt_irrefl _ (lt_of_le_of_lt reached last)
        · rw [done, decide_eq_true_eq] at reached
          have : (tablesOver tables asked p.selection).length = _ := full
          omega
      · exact .inl (read.complete hash always above (.inl (Vector.not_lt.mp passed)))
    · rw [List.flatten_append, List.flatten_singleton, List.mem_append] at mem
      rcases mem with mem | mem
      · exact read.sound hash mem
      · exact ⟨asked, filter ▸ (List.mem_filter.mp (List.mem_of_mem_take mem)).1⟩

/-- What a chunk read from the tables. -/
private theorem chunk_reads {tables : Nat → Table} {asked asked' : Nat} {message : BatchMessage}
    {plan : Plan} (made : handle (tablesOver tables) asked message = .ok (asked', plan)) :
    (∀ hash, (∀ asked, hash ∈ (tables asked).matching message.filter) →
      message.infoHashGreaterThan < hash → hash ≤ plan.maxInfoHash ∨ plan.done = true →
      hash ∈ infoHashes plan.jobs) ∧
    ∀ hash ∈ infoHashes plan.jobs, ∃ asked, hash ∈ (tables asked).matching message.filter := by
  have ⟨_, _, _, _, _, sizeB, _⟩ := handle_pages made
  have ⟨pages, p, same, _, filled, read, _⟩ := handle_filled made
    (fun _ pages p => Read tables message pages p) (Read.start tables message)
    (fun _ _ _ _ filled read asks added => read.step sizeB filled asks added)
  rw [same, filled.infoHashes_plan]
  exact ⟨read.complete, read.sound⟩

/-- The handler refuses no page of a table. -/
private theorem handle_succeeds (tables : Nat → Table) (asked : Nat) (message : BatchMessage)
    (sizeB : 0 < message.batchSize.toNat) (sizeC : 0 < message.chunkSize.toNat) :
    ∃ asked' plan, handle (tablesOver tables) asked message = .ok (asked', plan) := by
  have ⟨asked', q, ok⟩ := fill_succeeds (ask := tablesOver tables) (asked := asked)
    (fun _ p => ∃ pages, Filled message pages p)
    (fun _ _ _ ⟨pages, filled⟩ asks added => by
      rcases filled.step asks added with ⟨_, _, _, filled⟩ | ⟨_, _, filled⟩
      · exact ⟨_, filled⟩
      · exact ⟨_, filled⟩)
    (fun asked p ⟨pages, filled⟩ _ => (addPage_takes_iff _ _).mpr
      ⟨filled.is_open, fun _ => page_length .., page_ascends (tables asked) p.selection⟩)
    ⟨[], Filled.start message⟩
  have ⟨⟨_, filled⟩, _⟩ := fill_keeps (ask := tablesOver tables)
    (fun _ p => ∃ pages, Filled message pages p)
    (fun _ _ _ ⟨pages, filled⟩ asks added => by
      rcases filled.step asks added with ⟨_, _, _, filled⟩ | ⟨_, _, filled⟩
      · exact ⟨_, filled⟩
      · exact ⟨_, filled⟩)
    ⟨[], Filled.start message⟩ ok
  have sizeB : message.batchSize ≠ 0 := by rintro zero; simp [zero] at sizeB
  have sizeC : message.chunkSize ≠ 0 := by rintro zero; simp [zero] at sizeC
  exact ⟨asked', q.plan, by simp [handle, sizeB, sizeC, ok, finalize_open filled.is_open]⟩

/-- What a run is made of: a chunk, and then the run of the batch job that it left, if any. -/
private theorem run_ended {ask : Database} {chunks asked : Nat} {message : BatchMessage}
    {plans : List Plan} (ended : run ask (chunks + 1) asked message = .ok plans) :
    ∃ asked' plan, handle ask asked message = .ok (asked', plan) ∧
      ((plan.done = true ∧ plans = [plan]) ∨
      ∃ rest, plan.done = false ∧ plans = plan :: rest ∧ run ask chunks asked'
        { message with infoHashGreaterThan := plan.maxInfoHash } = .ok rest) := by
  unfold run at ended
  split at ended
  · simp at ended
  rename_i asked' plan made
  refine ⟨asked', plan, made, ?_⟩
  rw [chunk_leaves_the_rest made] at ended
  cases done : plan.done with
  | true =>
    simp only [done, ite_true, Except.ok.injEq] at ended
    exact .inl ⟨rfl, ended.symm⟩
  | false =>
    simp only [done, Bool.false_eq_true, ite_false] at ended
    split at ended
    · simp at ended
    · rename_i rest ran
      exact .inr ⟨rest, rfl, by simpa using ended.symm, ran⟩

private theorem infoHashes_plans (plan : Plan) (plans : List Plan) :
    infoHashes ((plan :: plans).flatMap Plan.jobs) =
      infoHashes plan.jobs ++ infoHashes (plans.flatMap Plan.jobs) := by
  rw [List.flatMap_cons, infoHashes_append]

/-- The torrents of a whole batch stand in its jobs in ascending order, across all chunks, and above
the cursor that the batch started with. So none stands there twice. This holds whatever the database
answers. -/
theorem batch_ascends {ask : Database} {chunks asked : Nat} {message : BatchMessage}
    {plans : List Plan} (ended : run ask chunks asked message = .ok plans) :
    (message.infoHashGreaterThan :: infoHashes (plans.flatMap Plan.jobs)).Pairwise (· < ·) := by
  induction chunks generalizing asked message plans with
  | zero => simp [run] at ended
  | succ chunks ih =>
    have ⟨asked', plan, made, last⟩ := run_ended ended
    have first := chunk_ascends made
    rcases last with ⟨_, rfl⟩ | ⟨rest, _, rfl, ran⟩
    · simpa using first
    · rw [infoHashes_plans]
      have second := ih ran
      simp only [chunk_cursor_is_its_last_torrent made] at second
      exact pairwise_append_of_getLast first second

/-- A batch takes no torrent that matched at none of its questions. -/
theorem batch_takes_only_matches {tables : Nat → Table} {chunks asked : Nat}
    {message : BatchMessage} {plans : List Plan}
    (ended : run (tablesOver tables) chunks asked message = .ok plans) :
    ∀ hash ∈ infoHashes (plans.flatMap Plan.jobs),
      ∃ asked, hash ∈ (tables asked).matching message.filter := by
  induction chunks generalizing asked message plans with
  | zero => simp [run] at ended
  | succ chunks ih =>
    have ⟨asked', plan, made, last⟩ := run_ended ended
    have sound := (chunk_reads made).2
    rcases last with ⟨_, rfl⟩ | ⟨rest, _, rfl, ran⟩
    · simpa using sound
    · intro hash mem
      rw [infoHashes_plans] at mem
      rcases List.mem_append.mp mem with mem | mem
      · exact sound hash mem
      · exact ih ran hash mem

private theorem batch_covers {tables : Nat → Table} {chunks asked : Nat} {message : BatchMessage}
    {plans : List Plan} (ended : run (tablesOver tables) chunks asked message = .ok plans)
    (hash : InfoHash) (always : ∀ asked, hash ∈ (tables asked).matching message.filter)
    (above : message.infoHashGreaterThan < hash) :
    hash ∈ infoHashes (plans.flatMap Plan.jobs) := by
  induction chunks generalizing asked message plans with
  | zero => simp [run] at ended
  | succ chunks ih =>
    have ⟨asked', plan, made, last⟩ := run_ended ended
    have complete := (chunk_reads made).1 hash always above
    rcases last with ⟨done, rfl⟩ | ⟨rest, _, rfl, ran⟩
    · simpa using complete (.inr done)
    · rw [infoHashes_plans, List.mem_append]
      by_cases passed : plan.maxInfoHash < hash
      · exact .inr (ih ran always passed)
      · exact .inl (complete (.inl (Vector.not_lt.mp passed)))

private theorem countP_infoHashes {jobs : List Job} (unique : (infoHashes jobs).Pairwise (· < ·))
    {hash : InfoHash} (mem : hash ∈ infoHashes jobs) :
    jobs.countP (fun job => hash ∈ job.infoHashes) = 1 := by
  induction jobs with
  | nil => simp [infoHashes] at mem
  | cons job jobs ih =>
    have unique : (job.infoHashes ++ infoHashes jobs).Pairwise (· < ·) := unique
    have mem : hash ∈ job.infoHashes ++ infoHashes jobs := mem
    have ⟨_, later, apart⟩ := List.pairwise_append.mp unique
    rw [List.countP_cons]
    by_cases here : hash ∈ job.infoHashes
    · have none : jobs.countP (fun job => hash ∈ job.infoHashes) = 0 := by
        rw [List.countP_eq_zero]
        intro other inJobs inOther
        exact lt_irrefl _ (apart hash here hash
          (List.mem_flatMap.mpr ⟨other, inJobs, by simpa using inOther⟩))
      simp [here, none]
    · simp [here, ih later ((List.mem_append.mp mem).resolve_left here)]

/-- A torrent that matches at every question of a batch, and is above the cursor that the batch
started with, is in exactly one of its jobs once the batch has ended. The other torrents may come,
go or change between any two questions. -/
theorem batch_has_one_job_for_each_torrent {tables : Nat → Table} {chunks asked : Nat}
    {message : BatchMessage} {plans : List Plan}
    (ended : run (tablesOver tables) chunks asked message = .ok plans)
    (hash : InfoHash) (always : ∀ asked, hash ∈ (tables asked).matching message.filter)
    (above : message.infoHashGreaterThan < hash) :
    (plans.flatMap Plan.jobs).countP (fun job => hash ∈ job.infoHashes) = 1 :=
  countP_infoHashes (List.pairwise_cons.mp (batch_ascends ended)).2
    (batch_covers ended hash always above)

/-- The same for a batch from the beginning, and for any torrent whose hash is not all zeros. That no
torrent has that hash is an assumption about the table: the importer refuses one
(`ErrNoInfoHash`), and the crawler checks the metadata of a torrent against its hash. What happens to
one that is there all the same is `known_limit_the_zero_hash_has_no_job`. -/
theorem batch_from_the_beginning_has_one_job_for_each_torrent {tables : Nat → Table}
    {chunks asked : Nat} {message : BatchMessage} {plans : List Plan}
    (beginning : message.infoHashGreaterThan = InfoHash.zero)
    (ended : run (tablesOver tables) chunks asked message = .ok plans)
    (hash : InfoHash) (always : ∀ asked, hash ∈ (tables asked).matching message.filter)
    (named : hash ≠ InfoHash.zero) :
    (plans.flatMap Plan.jobs).countP (fun job => hash ∈ job.infoHashes) = 1 :=
  batch_has_one_job_for_each_torrent ended hash always (beginning ▸ zero_lt named)

/-- Different elements of a list are at most as many as the list has. -/
private theorem length_le_of_subset {xs ys : List InfoHash} (ascends : xs.Pairwise (· < ·))
    (subset : ∀ x ∈ xs, x ∈ ys) : xs.length ≤ ys.length := by
  induction xs generalizing ys with
  | nil => simp
  | cons x xs ih =>
    have ⟨above, ascends⟩ := List.pairwise_cons.mp ascends
    have := ih (ys := ys.erase x) ascends (fun y mem => by
      refine (List.mem_erase_of_ne ?_).mpr (subset y (by simp [mem]))
      rintro rfl
      exact lt_irrefl _ (above _ mem))
    have mem := subset x (by simp)
    have := List.length_pos_of_mem mem
    rw [List.length_erase_of_mem mem] at *
    simp only [List.length_cons]
    omega

private theorem le_getLast {a : InfoHash} {xs : List InfoHash} (ascends : (a :: xs).Pairwise (· < ·)) :
    ∀ x ∈ a :: xs, x ≤ (a :: xs).getLast (by simp) := by
  intro x mem
  rw [← List.dropLast_concat_getLast (l := a :: xs) (by simp)] at ascends mem
  rcases List.mem_append.mp mem with mem | mem
  · exact le_of_lt ((List.pairwise_append.mp ascends).2.2 x mem _ (by simp))
  · exact List.mem_singleton.mp mem ▸ le_refl _

/-- The torrents that a chunk takes are gone from those above the cursor. -/
private theorem fewer_left {cursor : InfoHash} {taken all : List InfoHash}
    (ascends : (cursor :: taken).Pairwise (· < ·)) (within : ∀ hash ∈ taken, hash ∈ all) :
    taken.length + all.countP ((cursor :: taken).getLast (by simp) < ·) ≤
      all.countP (cursor < ·) := by
  have below := le_getLast ascends
  generalize (cursor :: taken).getLast (by simp) = last at below ⊢
  have start := below cursor (by simp)
  rw [List.countP_eq_countP_filter_add all (cursor < ·) (last < ·)]
  have first : taken.length ≤ ((all.filter fun hash => !decide (last < hash)).filter (cursor < ·)).length := by
    refine length_le_of_subset (List.pairwise_cons.mp ascends).2 fun hash mem => ?_
    have := (List.pairwise_cons.mp ascends).1 hash mem
    have := Vector.not_lt.mpr (below hash (by simp [mem]))
    simp_all
  have second : all.countP (last < ·) = (all.filter (last < ·)).countP (cursor < ·) := by
    rw [List.countP_filter]
    refine List.countP_congr fun hash _ => ?_
    simpa using fun above => lt_of_le_of_lt start above
  rw [← List.countP_eq_length_filter] at first
  omega

/-- A batch ends without an error, and it takes at most one chunk more than its torrents fill, if all
that ever matches is in one finite list. -/
theorem batch_ends (tables : Nat → Table) (asked : Nat) (message : BatchMessage)
    (sizeB : 0 < message.batchSize) (sizeC : 0 < message.chunkSize) (all : List InfoHash)
    (within : ∀ asked, ∀ hash ∈ (tables asked).matching message.filter, hash ∈ all) :
    ∃ plans, run (tablesOver tables) (all.length / message.chunkSize.toNat + 1) asked message =
      .ok plans := by
  have sizeB : 0 < message.batchSize.toNat := by simpa [UInt64.lt_iff_toNat_lt] using sizeB
  have sizeC : 0 < message.chunkSize.toNat := by simpa [UInt64.lt_iff_toNat_lt] using sizeC
  have enough : all.countP (message.infoHashGreaterThan < ·) / message.chunkSize.toNat <
      all.length / message.chunkSize.toNat + 1 :=
    Nat.lt_succ_of_le (Nat.div_le_div_right List.countP_le_length)
  generalize all.length / message.chunkSize.toNat + 1 = chunks at enough ⊢
  induction chunks generalizing asked message with
  | zero => simp at enough
  | succ chunks ih =>
    have ⟨asked', plan, made⟩ := handle_succeeds tables asked message sizeB sizeC
    unfold run
    simp only [made, chunk_leaves_the_rest made]
    cases done : plan.done with
    | true => simp
    | false =>
      have full := (chunk_before_the_last_is_full made done).1
      have fewer := fewer_left (all := all) (chunk_ascends made) fun hash mem =>
        have ⟨asked, matching⟩ := (chunk_reads made).2 hash mem
        within asked hash matching
      rw [← chunk_cursor_is_its_last_torrent made] at fewer
      have ⟨rest, ran⟩ := ih asked' { message with infoHashGreaterThan := plan.maxInfoHash }
        ‹_› ‹_› within sizeB sizeC (by
          have := Nat.div_le_div_right (c := message.chunkSize.toNat)
            (Nat.le_trans (Nat.add_le_add_right full _) fewer)
          rw [Nat.add_div_left _ sizeC] at this
          exact Nat.lt_of_succ_lt_succ (Nat.lt_of_le_of_lt this enough))
      simp [ran]

/-- Two ascending lists with the same elements are the same list. -/
private theorem eq_of_ascends {xs ys : List InfoHash} (first : xs.Pairwise (· < ·))
    (second : ys.Pairwise (· < ·)) (same : ∀ hash, hash ∈ xs ↔ hash ∈ ys) : xs = ys := by
  induction xs generalizing ys with
  | nil => exact (List.eq_nil_iff_forall_not_mem.mpr fun y mem => by simpa using (same y).mpr mem).symm
  | cons x xs ih =>
    cases ys with
    | nil => simpa using (same x).mp (by simp)
    | cons y ys =>
      have ⟨aboveX, restX⟩ := List.pairwise_cons.mp first
      have ⟨aboveY, restY⟩ := List.pairwise_cons.mp second
      have heads : x = y := by
        rcases List.mem_cons.mp ((same x).mp (by simp)) with rfl | mem
        · rfl
        · rcases List.mem_cons.mp ((same y).mpr (by simp)) with rfl | mem'
          · rfl
          · exact absurd (lt_trans (aboveY x mem) (aboveX y mem')) (lt_irrefl _)
      subst heads
      congr 1
      refine ih restX restY fun hash => ⟨fun mem => ?_, fun mem => ?_⟩
      · rcases List.mem_cons.mp ((same hash).mp (by simp [mem])) with rfl | mem'
        · exact absurd (aboveX _ mem) (lt_irrefl _)
        · exact mem'
      · rcases List.mem_cons.mp ((same hash).mpr (by simp [mem])) with rfl | mem'
        · exact absurd (aboveY _ mem) (lt_irrefl _)
        · exact mem'

/-- If the table doesn't change, the jobs of a batch name what matches above the cursor: all of it,
in its order, and nothing else. -/
theorem batch_of_an_unchanging_table (table : Table) (asked : Nat) (message : BatchMessage)
    (sizeB : 0 < message.batchSize) (sizeC : 0 < message.chunkSize) :
    ∃ chunks plans, run (tablesOver fun _ => table) chunks asked message = .ok plans ∧
      infoHashes (plans.flatMap Plan.jobs) =
        (table.matching message.filter).filter (message.infoHashGreaterThan < ·) := by
  have ⟨plans, ended⟩ := batch_ends (fun _ => table) asked message sizeB sizeC _
    fun _ hash mem => mem
  refine ⟨_, plans, ended, ?_⟩
  have ⟨above, ascends⟩ := List.pairwise_cons.mp (batch_ascends ended)
  refine eq_of_ascends ascends ((table.ascends _).filter _) fun hash => ?_
  rw [List.mem_filter, decide_eq_true_eq]
  refine ⟨fun mem => ⟨?_, above hash mem⟩, fun ⟨matching, above⟩ =>
    batch_covers ended hash (fun _ => matching) above⟩
  exact (batch_takes_only_matches ended hash mem).elim fun _ matching => matching

/-! ### What is not true

How far the promises above go, each with an example or a general proof. -/

/-- The planner alone would lose the whole selection with a page size of 0: the page is empty, which
means that nothing is left. -/
theorem known_limit_page_size_zero_selects_nothing (table : Table) (message : BatchMessage)
    (zero : message.batchSize = 0) :
    let p := Planner.new message
    (p.addPage (table.page p.selection)).1 = .ok () ∧
    (p.addPage (table.page p.selection)).2.jobs = [] ∧
    (p.addPage (table.page p.selection)).2.done = true := by
  have empty : table.page (Planner.new message).selection = [] := by
    simp [Table.page, Planner.selection, Planner.new, zero]
  simp only [empty]
  exact ⟨rfl, rfl, rfl⟩

private theorem ones_named : (Vector.replicate 20 1 : InfoHash) ≠ InfoHash.zero := fun same => by
  simpa [InfoHash.zero] using congrArg (·[0]) same

private theorem ones_taken {p : Planner} (is_open : p.finalized = false) (start : p.maxInfoHash = InfoHash.zero)
    (size : 1 ≤ p.message.batchSize.toNat) : (p.addPage [.replicate 20 1]).1 = .ok () :=
  (addPage_takes_iff ..).mpr ⟨is_open, fun _ => size, by simpa [start] using zero_lt ones_named⟩

/-- `chunk_is_bounded` needs a chunk size above 0, because the first page is read in any case. -/
theorem known_limit_chunk_size_zero_takes_a_page :
    ∃ (message : BatchMessage) (page : List InfoHash),
      message.chunkSize = 0 ∧ (Planner.new message).shouldQuery = true ∧
      ((Planner.new message).addPage page).1 = .ok () ∧
      message.chunkSize.toNat + message.batchSize.toNat - 1 <
        (infoHashes ((Planner.new message).addPage page).2.jobs).length :=
  have taken : ((Planner.new { batchSize := 1 }).addPage [.replicate 20 1]).1 = .ok () :=
    ones_taken rfl rfl (by decide)
  ⟨{ batchSize := 1 }, [.replicate 20 1], rfl, rfl, taken, by
    rw [addPage_appends _ _ taken]; decide⟩

/-- The cursor is exclusive, so a batch from the beginning, where the cursor is all zeros, leaves
out a torrent whose hash is all zeros, although it matches. -/
theorem known_limit_the_zero_hash_has_no_job {ask : Database} {chunks asked : Nat}
    {message : BatchMessage} {plans : List Plan}
    (beginning : message.infoHashGreaterThan = InfoHash.zero)
    (ended : run ask chunks asked message = .ok plans) :
    InfoHash.zero ∉ infoHashes (plans.flatMap Plan.jobs) := fun mem =>
  lt_irrefl _ (beginning ▸ (List.pairwise_cons.mp (batch_ascends ended)).1 _ mem)

/-- `finalize` before any page leaves a batch job with the same message as the one that is running.
The handler always asks for a page first, see `chunk_before_the_last_is_full`. -/
theorem known_limit_finalize_without_a_page_repeats_the_message (message : BatchMessage) :
    ∃ plan, (Planner.new message).finalize.1 = .ok plan ∧ plan.jobs = [batchJob message] :=
  ⟨_, rfl, rfl⟩

/-- A page after the last one is taken like any other. The handler asks for none, because
`shouldQuery` is false by then. -/
theorem known_limit_a_page_after_the_last_is_taken :
    ∃ (p : Planner) (page : List InfoHash), p.done = true ∧ p.shouldQuery = false ∧
      (p.addPage page).1 = .ok () ∧ infoHashes (p.addPage page).2.jobs ≠ infoHashes p.jobs :=
  let p := ((Planner.new { batchSize := 2, chunkSize := 9 }).addPage []).2
  have taken : (p.addPage [.replicate 20 1]).1 = .ok () := ones_taken rfl rfl (by decide)
  ⟨p, [.replicate 20 1], rfl, rfl, taken, by rw [addPage_appends _ _ taken]; simp⟩

end Bitmagnet.Queue

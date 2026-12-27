import Bitmagnet.Blocking.Versions
import Bitmagnet.Queue.EnsureJob

/-!
# From a version verdict to the next claim

The version comparison supplies one verdict per intended write. Go has at least one save.
A hash missing on the initial read may need another job, but has no classified write to guard.
See the README for the two transaction boundaries and the assumptions on progress.
-/

namespace Bitmagnet.Queue.ChangedVerdict

open Bitmagnet.Blocking.Versions (Verdict)
open Bitmagnet.Queue.EnsureJob (Turn)

structure Target where
  id : Nat
  verdict : Verdict

structure Plan where
  save : Target
  others : List Target
  missing : List Nat

def Plan.targets (p : Plan) : List Target := p.save :: p.others

def Plan.current (p : Plan) : Bool :=
  p.targets.all fun t => decide (t.verdict = .unchanged)

inductive Answer where
  | changed | ordinary | success

/-- Each edit stands for the entire change belonging to that target. An empty subset means no job. -/
structure Result where
  answer : Answer
  edits : List Nat
  subset : List Nat

inductive Rule where
  | before | guarded | enqueueFirst

/-- `rejected` means that a write in the transaction failed and rollback was confirmed. -/
def classify (rule : Rule) (p : Plan) (rejected : Bool) : Result :=
  let write : Result := if rejected then ⟨.ordinary, [], []⟩
                        else ⟨.success, p.targets.map Target.id, p.missing⟩
  match rule with
  | .before => write
  | .guarded => if p.current then write else ⟨.changed, [], []⟩
  | .enqueueFirst => if p.current then write else ⟨.changed, [], p.missing⟩

/-- One changed or gone target rules out every write, including the job for an ordinary failure. -/
theorem one_change_stops_the_whole_plan (p : Plan) (t : Target) (member : t ∈ p.targets)
    (changed : t.verdict ≠ .unchanged) (rejected : Bool) :
    classify .guarded p rejected = ⟨.changed, [], []⟩ := by
  have bad : p.current = false := by
    cases h : p.current with
    | false => rfl
    | true => exact False.elim (changed (of_decide_eq_true (List.all_eq_true.mp h t member)))
  simp [classify, bad]

theorem current_commits_or_rolls_back (p : Plan) (current : ∀ t ∈ p.targets, t.verdict = .unchanged) :
    classify .guarded p false = ⟨.success, p.targets.map Target.id, p.missing⟩ ∧
    classify .guarded p true = ⟨.ordinary, [], []⟩ := by
  have good : p.current = true := List.all_eq_true.mpr fun t member => decide_eq_true (current t member)
  simp [classify, good]

private def mixed : Plan := ⟨⟨1, .changed⟩, [], [2]⟩

theorem without_comparison_a_stale_save_commits :
    classify .before mixed false = ⟨.success, [1], [2]⟩ := rfl

theorem an_early_enqueue_outlives_the_refusal :
    classify .enqueueFirst mixed false = ⟨.changed, [], [2]⟩ ∧
    classify .guarded mixed false = ⟨.changed, [], []⟩ := ⟨rfl, rfl⟩

/-! ## Go settles its original claim in a separate transaction. -/

inductive Fate where
  | accepted | rollback | lostBefore | lostAfter

def Fate.committed : Fate → Bool
  | .accepted | .lostAfter => true
  | .rollback | .lostBefore => false

inductive Problem where
  | clear | prior | ordinary | expired

/-- Identity includes the complete request, job id, fingerprint and deadline. Time is in seconds. -/
structure Job (α : Type) where
  identity : α
  turn : Turn
  limit : Nat
  problem : Problem
  ran : Nat

variable {α : Type}

def Job.charge (j : Job α) : Nat := j.turn.retries + if j.turn.isPending then 0 else 1

def Job.delay (j : Job α) (now : Nat) : Job α :=
  { j with turn := { j.turn with runAfter := now + 5 } }

def Job.attempt (j : Job α) : Job α :=
  { j with turn := { j.turn with retries := j.charge }, ran := j.ran + 1 }

inductive Stage where
  | active | backoff | processed | failed

structure Row (α : Type) where
  stage : Stage
  job : Job α

/-- Resolve an actual call. `backoff + 1` is any positive ordinary retry delay. -/
def settle (j : Job α) (now backoff : Nat) (answer : Answer) (fate : Fate) : Row α :=
  if fate.committed then
    match answer with
    | .changed => ⟨.active, j.delay now⟩
    | .success => ⟨.processed, j.attempt⟩
    | .ordinary =>
      let failed := { j.attempt with problem := Problem.ordinary }
      if j.charge < j.limit then
        ⟨.backoff, { failed with turn := { failed.turn with isPending := false, runAfter := now + backoff + 1 } }⟩
      else ⟨.failed, failed⟩
  else ⟨.active, j⟩

/-- The second result says whether the classifier was called. Expiry is observed at claim time. -/
def poll (r : Row α) (now : Nat) (expired : Bool) (answer : Answer) (fate : Fate) (backoff : Nat) :
    Row α × Bool :=
  match r.stage with
  | .processed | .failed => (r, false)
  | .active | .backoff =>
    if now < r.job.turn.runAfter then (r, false)
    else if expired then (⟨.failed, { r.job with ran := r.job.ran + 1, problem := .expired }⟩, false)
    else (settle r.job now backoff answer fate, true)

theorem a_committed_refusal_moves_only_the_due_time (j : Job α) (now b : Nat) (f : Fate)
    (committed : f.committed = true) :
    settle j now b .changed f = ⟨.active, { j with turn := { j.turn with runAfter := now + 5 } }⟩ := by
  simp [settle, committed, Job.delay]

theorem a_lost_reply_preserves_either_due_time (j : Job α) (now b : Nat) :
    settle j now b .changed .lostBefore = ⟨.active, j⟩ ∧
    settle j now b .changed .rollback = ⟨.active, j⟩ ∧
    settle j now b .changed .lostAfter = ⟨.active, j.delay now⟩ := ⟨rfl, rfl, rfl⟩

theorem no_call_before_due (j : Job α) (now later b : Nat) (early : later < now + 5)
    (expired : Bool) (answer : Answer) (f : Fate) :
    poll ⟨.active, j.delay now⟩ later expired answer f b = (⟨.active, j.delay now⟩, false) := by
  simp [poll, Job.delay, early]

theorem a_stable_revisit_finishes (j : Job α) (now later b : Nat) (due : now + 5 ≤ later) :
    poll ⟨.active, j.delay now⟩ later false .success .accepted b =
      (⟨.processed, { j.delay now with turn := { (j.delay now).turn with retries := j.charge }, ran := j.ran + 1 }⟩, true) := by
  by_cases pending : j.turn.isPending = true <;>
    simp [poll, Job.delay, Nat.not_lt_of_ge due, settle, Fate.committed, Job.attempt, Job.charge, pending]

theorem expiry_prevents_reclassification (j : Job α) (now later b : Nat) (due : now + 5 ≤ later)
    (answer : Answer) (f : Fate) :
    poll ⟨.active, j.delay now⟩ later true answer f b =
      (⟨.failed, { j.delay now with problem := .expired, ran := j.ran + 1 }⟩, false) := by
  simp [poll, Job.delay, Nat.not_lt_of_ge due]

theorem an_ordinary_failure_still_uses_the_retry_limit (j : Job α) (now b : Nat) :
    (settle j now b .ordinary .accepted).stage =
      if j.charge < j.limit then .backoff else .failed := by
  by_cases h : j.charge < j.limit <;> simp [settle, Fate.committed, h]

/-- At the last retry, treating a changed input as a handler error loses the next chance. -/
theorem charging_for_a_change_can_exhaust_a_job :
    let j : Job Nat := ⟨7, ⟨false, 1, 0, 3⟩, 2, .prior, 0⟩
    (settle j 0 0 .ordinary .accepted).stage = .failed ∧
    (settle j 0 0 .changed .accepted).stage = .active := ⟨rfl, rfl⟩

/-- An unchanged later classification of the same request finishes the waiting job.
The caller supplies the fresh plan, a successful transaction, a due poll and a live deadline. -/
theorem a_changed_plan_can_finish_on_the_same_job
    (j : Job α) (now later b : Nat) (due : now + 5 ≤ later)
    (p fresh : Plan) (t : Target) (member : t ∈ p.targets) (changed : t.verdict ≠ .unchanged)
    (current : ∀ x ∈ fresh.targets, x.verdict = .unchanged) :
    poll (settle j now b (classify .guarded p false).answer .accepted) later false
      (classify .guarded fresh false).answer .accepted b =
      (⟨.processed, (j.delay now).attempt⟩, true) := by
  rw [one_change_stops_the_whole_plan p t member changed false, (current_commits_or_rolls_back fresh current).1]
  exact a_stable_revisit_finishes j now later b due

/-! ## Rust has a separate persist and a split at settlement. -/

inductive Owner where
  | original | retry | child

inductive Report where
  | split | retry | error

/-- One changed deletion and one current save, as in ChangedReply. The owner is the only next claim. -/
structure Split where
  saved : Bool
  owner : Owner
  report : Report

def split (persist settlement : Fate) : Split :=
  let acknowledged := match persist with | .accepted => true | _ => false
  let owner := if settlement.committed then
      (if acknowledged then Owner.child else Owner.retry)
    else Owner.original
  let report := match settlement with
    | .accepted => if acknowledged then Report.split else Report.retry
    | _ => Report.error
  ⟨persist.committed, owner, report⟩

theorem losing_the_persist_reply_retries_the_parent :
    split .lostAfter .accepted = ⟨true, .retry, .retry⟩ ∧
    split .rollback .accepted = ⟨false, .retry, .retry⟩ := ⟨rfl, rfl⟩

theorem losing_the_split_reply_keeps_the_child :
    split .accepted .lostAfter = ⟨true, .child, .error⟩ ∧
    split .accepted .rollback = ⟨true, .original, .error⟩ ∧
    split .accepted .accepted = ⟨true, .child, .split⟩ := ⟨rfl, rfl, rfl⟩

/-! ## The existing lock and queue models -/

open Bitmagnet.Blocking.Versions (World Event Tx a_held_torrent_is_as_it_was_read) in
/-- Each admitted edit has the classified torrent and associations. As in the lock proof,
only a hold for deletion also excludes a newly arrived hint. -/
theorem every_admitted_edit_has_its_classified_rows
    {ids : List Nat} {me : Tx} {start w : World} {events : List Event}
    (initial : start.Fresh) (run : start.run {} ids me events = some w) (busy : me ∉ w.used)
    (p : Plan) (answers : ∀ t ∈ p.targets, w.Answers t.id t.verdict)
    (h : Nat) (written : h ∈ (classify .guarded p false).edits) :
    ∃ hold, (h, hold) ∈ w.mine.held ∧
      w.rows ⟨h, .torrent⟩ ≠ none ∧ w.rows ⟨h, .torrent⟩ = w.mine.data ⟨h, .torrent⟩ ∧
      (∀ i ∈ ids, w.rows ⟨h, .content i⟩ = w.mine.data ⟨h, .content i⟩) ∧
      (hold ≠ .save → w.rows ⟨h, .hint⟩ = w.mine.data ⟨h, .hint⟩) := by
  cases current : p.current with
  | false => simp [classify, current] at written
  | true =>
    have valid : ∀ x ∈ p.targets, x.verdict = .unchanged :=
      fun x member => of_decide_eq_true (List.all_eq_true.mp current x member)
    rw [(current_commits_or_rolls_back p valid).1] at written
    rcases List.mem_map.mp written with ⟨t, member, rfl⟩
    have answer := answers t member
    rw [valid t member] at answer
    obtain ⟨hold, held⟩ := answer
    exact ⟨hold, held, a_held_torrent_is_as_it_was_read initial run busy held⟩

/-- A worker returning its claim is `retry next` in EnsureJob. The turn records whether that
actually used a retry. Here the same active row waits with only its due time changed. -/
theorem the_same_queue_row_waits_after_commit
    {P : Type} (w : EnsureJob.World P) (key tx n now b : Nat) (payload : P) (j : Job α)
    (active : w.rows key = some ⟨payload, n, true⟩) (turn : j.turn = w.turn key)
    (claim : w.claim key = some tx) (noInsert : w.added key = none) (noPull : w.pulled key = none)
    (marked : w.marked key = some (.retry (settle j now b .changed .accepted).job.turn)) :
    (w.commit tx).waits key payload ∧ (w.commit tx).turn key = { w.turn key with runAfter := now + 5 } := by
  refine ⟨⟨⟨n, ?_⟩, ?_⟩, ?_⟩
  · simp [EnsureJob.World.commit, noInsert, EnsureJob.World.isEnded, marked, active]
  · simp [EnsureJob.World.commit, EnsureJob.World.without, claim]
  · simp [EnsureJob.World.commit, claim, EnsureJob.World.newest, noPull, marked,
      settle, Fate.committed, Job.delay, turn]

end Bitmagnet.Queue.ChangedVerdict

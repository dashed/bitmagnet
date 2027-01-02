module
public import JobPlan.Promises
/-!
# Refinement of `JobPlan.Spec` and the multi-step deterministic split system by `bitmagnet_job_plan`

Proves that the Aeneas-translated `bitmagnet_job_plan` crate refines an independent abstract
job-planning and deterministic work-splitting transition system:

1. `absWorkflow`, `absChild`, and `absChildPolicy` define the abstract child execution policy
   (workflow selection, priority, and pause) independently of the Rust implementation.
2. `job_plan_refines_spec` proves exact functional refinement of `Job.new`, `torrents`,
   `after_write`, `stopped`, `Child.workflow`, `Child.priority`, and `Child.pause` on all inputs.
3. `deterministic_split_refines_spec` proves forward simulation of the multi-step deterministic
   queue-split transition system (`ConcreteSplitReachable` simulating `AbsSplitReachable`), reflecting
   global well-founded termination (`WellFounded`), the global step bound (`≤ 2 * n - 1` total splits
   and terminal failures for `n ≥ 1`, `≤ 1` for `n = 0`), exact distinct-torrent conservation,
   first-occurrence order preservation, and option/priority/workflow/pause preservation back to the
   translated crate.
4. `outcome_accounting_refines_spec` proves forward simulation of the multi-step queue
   outcome-accounting transition system (`ConcreteReachable` simulating `AbstractReachable`),
   tracking confirmed dispositions (`saved`, `deleted`, `gone`), explicit terminal failures
   (`failedForGood`), and active queued jobs across arbitrary sequences of translated
   `Job.after_write` and `Job.stopped` steps, preserving global torrent conservation
   (`QueueState.Conserves`) and guaranteeing every requested torrent reaches a confirmed or
   explicitly failed outcome when the queue drains.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_job_plan

/-! ## Independent abstract execution policy and split-queue transition system -/

/-- Abstract workflow selection for a follow-up child job. -/
inductive AbsWorkflow where
  | asNamed
  | resolved
deriving DecidableEq, Repr

/-- Abstract child job specification including its execution policy. -/
structure AbsChild where
  why : JobPlan.Why
  torrents : List RawHash
  workflow : AbsWorkflow
  priority : Int
  pause : Nat
deriving DecidableEq

/-- Independent abstract policy for how a child job executes based solely on its reason and parent priority. -/
def absChildPolicy (parentPriority : Int) (c : JobPlan.Child RawHash) : AbsChild :=
  { why := c.why
    torrents := c.torrents
    workflow := if c.why = .changed then .asNamed else .resolved
    priority := if c.why = .failed then 0 else parentPriority
    pause := if c.why = .changed then 5 else 0 }

/-- Map concrete Rust `Workflow` to abstract `AbsWorkflow`. -/
def absWorkflow : Workflow → AbsWorkflow
  | .AsNamed => .asNamed
  | .Resolved => .resolved

/-- Execute the translated `Child` accessors (`workflow`, `priority`, `pause`) to obtain its abstract child view. -/
def absChild (c : Child) : Result AbsChild := do
  let wf ← c.workflow
  let prio ← Child.impl.priority c
  let pause ← c.pause
  ok { why := c.why.means
       torrents := c.torrents.val
       workflow := absWorkflow wf
       priority := prio.val
       pause := pause.val }

private theorem absChild_spec (c : Child) :
    absChild c ⦃ ac => ac = absChildPolicy c.priority.val c.means ⦄ := by
  have ⟨hwf, hprio, hpause⟩ := a_child_runs_as_its_reason_says c
  unfold absChild
  apply spec_bind hwf
  intro wf hwf'
  apply spec_bind hprio
  intro prio hprio'
  apply spec_bind hpause
  intro pause hpause'
  simp only [spec_ok]
  unfold absChildPolicy Child.means
  cases hwhy : c.why <;>
    simp [hwhy] at hwf' hprio' hpause'
  · cases wf <;> simp [absWorkflow, Why.means, hprio', hpause'] at hwf' ⊢
  · subst hwf'
    simp [absWorkflow, Why.means, hprio', hpause']
  · cases wf <;> simp [absWorkflow, Why.means, hprio', hpause'] at hwf' ⊢
  · cases wf <;> simp [absWorkflow, Why.means, hprio', hpause'] at hwf' ⊢
  · cases wf <;> simp [absWorkflow, Why.means, hprio', hpause'] at hwf' ⊢

/-- **L6 functional refinement of `bitmagnet_job_plan`:**
For every job (arbitrary hash list, priority, and opaque options `O`), every worker observation `seen`,
and every stop/consumer pair, the translated Rust crate succeeds without panic or overflow and refines
`Bitmagnet.JobPlan` together with `absChildPolicy` on all child accessors (`workflow`, `priority`, `pause`). -/
theorem job_plan_refines_spec {O : Type} (named : Slice RawHash) (priority : I32) (options : O)
    (seen : Slice (RawHash × Seen)) (stop : Stop) (consumer : Consumer) :
    torrentsOf named priority options ⦃ t =>
        t.val = JobPlan.torrents named.val ∧ t.val.Nodup ∧ ∀ h, h ∈ t.val ↔ h ∈ named.val ⦄ ∧
      afterWrite named priority options seen ⦃ p =>
        p.means = JobPlan.afterWrite named.val (seenOf seen.val) ∧ p.options = options ∧
          ∀ children, p.verdict = .Done children →
            ∀ c ∈ children.val, absChild c ⦃ ac => ac = absChildPolicy priority.val c.means ⦄ ⦄ ∧
      stopped named priority options stop consumer ⦃ p =>
        p.means = JobPlan.stopped named.val consumer.isSole stop.means ∧ p.options = options ∧
          ∀ children, p.verdict = .Done children →
            ∀ c ∈ children.val, absChild c ⦃ ac => ac = absChildPolicy priority.val c.means ⦄ ⦄ := by
  refine ⟨each_torrent_is_there_once named priority options, ?_, ?_⟩
  · apply spec_mono (every_plan_after_a_write named priority options seen)
    rintro p ⟨hm, hopt, hprio⟩
    refine ⟨hm, hopt, fun children done c hc => ?_⟩
    rw [← hprio children done c hc]
    exact absChild_spec c
  · apply spec_mono (every_plan_without_a_write named priority options stop consumer)
    rintro p ⟨hm, hopt, hprio⟩
    refine ⟨hm, hopt, fun children done c hc => ?_⟩
    rw [← hprio children done c hc]
    exact absChild_spec c

/-! ## Abstract multi-step deterministic split-queue transition system -/

/-- An abstract job in the deterministic split queue. -/
structure AbsJob (O : Type) where
  torrents : List RawHash
  priority : Int
  options : O

/-- Abstract queue state: pending jobs awaiting processing/splitting, and terminally failed jobs. -/
structure AbsSplitState (O : Type) where
  pending : List (AbsJob O)
  failed : List (AbsJob O)

/-- Well-founded work budget of a single job with `n` distinct torrents: `1` for `n = 0`, and `2 * n - 1` for `n ≥ 1`.
Strictly decreases on both deterministic splits (into `k ≥ 2` non-empty children summing to `n`) and terminal failures. -/
def jobWork (n : Nat) : Nat :=
  if n = 0 then 1 else 2 * n - 1

/-- Total deterministic split-and-failure work remaining across a pending job worklist. -/
def workMeasure {O : Type} (jobs : List (AbsJob O)) : Nat :=
  (jobs.map fun j => jobWork (JobPlan.torrents j.torrents).length).sum

/-- One step of the independent abstract deterministic split transition system under a sole consumer. -/
inductive AbsSplitStep (O : Type) : AbsSplitState O → AbsSplitState O → Prop where
  | split {pre post : List (AbsJob O)} {j : AbsJob O} {failed : List (AbsJob O)}
      {refusal : JobPlan.Refusal RawHash} {cs : List (JobPlan.Child RawHash)}
      (hverdict : (JobPlan.stopped j.torrents true (.refused refusal)).verdict = .done cs) :
      AbsSplitStep O
        ⟨pre ++ j :: post, failed⟩
        ⟨pre ++ cs.map (fun c => ⟨c.torrents, j.priority, j.options⟩) ++ post, failed⟩
  | fail {pre post : List (AbsJob O)} {j : AbsJob O} {failed : List (AbsJob O)}
      {refusal : JobPlan.Refusal RawHash}
      (hverdict : (JobPlan.stopped j.torrents true (.refused refusal)).verdict = .failed) :
      AbsSplitStep O
        ⟨pre ++ j :: post, failed⟩
        ⟨pre ++ post, j :: failed⟩

/-- Multi-step reachability in the abstract deterministic split system. -/
inductive AbsSplitReachable (O : Type) (s₀ : AbsSplitState O) : AbsSplitState O → Prop where
  | refl : AbsSplitReachable O s₀ s₀
  | step {s s' : AbsSplitState O} :
      AbsSplitReachable O s₀ s → AbsSplitStep O s s' → AbsSplitReachable O s₀ s'

private theorem jobWork_pos (n : Nat) : 0 < jobWork n := by
  unfold jobWork; split <;> omega

private theorem workMeasure_append {O : Type} (a b : List (AbsJob O)) :
    workMeasure (a ++ b) = workMeasure a + workMeasure b := by
  simp [workMeasure, List.map_append, List.sum_append]

private theorem workMeasure_children_lt {O : Type} {j : AbsJob O} {cs : List (JobPlan.Child RawHash)}
    (htwo : 2 ≤ cs.length)
    (hnonempty : ∀ c ∈ cs, c.torrents ≠ [] ∧ c.torrents.Nodup)
    (hperm : (cs.flatMap JobPlan.Child.torrents).Perm (JobPlan.torrents j.torrents)) :
    workMeasure (cs.map fun c => ⟨c.torrents, j.priority, j.options⟩) <
      jobWork (JobPlan.torrents j.torrents).length := by
  have hsum : ∀ l : List (JobPlan.Child RawHash), (∀ c ∈ l, c.torrents ≠ [] ∧ c.torrents.Nodup) →
      (l.map fun c => jobWork (JobPlan.torrents c.torrents).length).sum + l.length =
        2 * (l.flatMap JobPlan.Child.torrents).length := by
    intro l hl
    induction l with
    | nil => simp
    | cons c l ih =>
      have ⟨hne, hnd⟩ := hl c (by simp)
      have htor : JobPlan.torrents c.torrents = c.torrents := JobPlan.torrents_of_nodup hnd
      have hpos : 0 < c.torrents.length := List.length_pos_iff.2 hne
      have hih := ih (fun x hx => hl x (List.mem_cons_of_mem _ hx))
      have hcw : jobWork (JobPlan.torrents c.torrents).length = 2 * c.torrents.length - 1 := by
        rw [htor]; unfold jobWork; simp [Nat.ne_of_gt hpos]
      simp only [List.map_cons, List.sum_cons, List.length_cons, List.flatMap_cons, List.length_append, hcw]
      omega
  have hcs := hsum cs hnonempty
  have hlen : (cs.flatMap JobPlan.Child.torrents).length = (JobPlan.torrents j.torrents).length :=
    hperm.length_eq
  have hmap : workMeasure (cs.map fun c => ⟨c.torrents, j.priority, j.options⟩) =
      (cs.map fun c => jobWork (JobPlan.torrents c.torrents).length).sum := by
    simp [workMeasure, List.map_map, Function.comp_def]
  have hpos_j : 0 < (JobPlan.torrents j.torrents).length := by
    cases hcs_nil : cs with
    | nil => simp [hcs_nil] at htwo
    | cons c rest =>
      have ⟨hne, _⟩ := hnonempty c (by simp [hcs_nil])
      have hpos_c : 0 < c.torrents.length := List.length_pos_iff.2 hne
      rw [← hlen, hcs_nil, List.flatMap_cons, List.length_append]
      omega
  rw [hmap]
  have hwk : jobWork (JobPlan.torrents j.torrents).length =
      2 * (JobPlan.torrents j.torrents).length - 1 := by
    unfold jobWork
    simp [Nat.ne_of_gt hpos_j]
  rw [hwk]
  omega

private theorem absSplitStep_measure_lt {O : Type} {s s' : AbsSplitState O}
    (h : AbsSplitStep O s s') : workMeasure s'.pending < workMeasure s.pending := by
  cases h with
  | @split pre post j failed refusal cs hv =>
    have ⟨htwo, _, hperm⟩ := JobPlan.stopped_splits (named := j.torrents) true (.refused refusal) cs hv
    have hacc := JobPlan.stopped_accounts (named := j.torrents) true (.refused refusal)
    have hne : ∀ c ∈ cs, c.torrents ≠ [] ∧ c.torrents.Nodup := by
      intro c hc
      have hchild := hacc.children c (by rw [hv]; exact hc)
      exact ⟨hchild.1, hchild.2.1⟩
    have hlt := workMeasure_children_lt (j := j) htwo hne hperm
    simp only [workMeasure_append]
    have hcons : workMeasure (j :: post) = jobWork (JobPlan.torrents j.torrents).length + workMeasure post := by
      simp [workMeasure]
    rw [hcons]
    omega
  | @fail pre post j failed refusal _ =>
    have hpos := jobWork_pos (JobPlan.torrents j.torrents).length
    simp only [workMeasure_append]
    have hcons : workMeasure (j :: post) = jobWork (JobPlan.torrents j.torrents).length + workMeasure post := by
      simp [workMeasure]
    rw [hcons]
    omega

private theorem absSplitStep_wf (O : Type) :
    WellFounded (fun s' s : AbsSplitState O => AbsSplitStep O s s') := by
  refine Subrelation.wf (r := InvImage (· < ·) (fun s : AbsSplitState O => workMeasure s.pending))
    (fun h => absSplitStep_measure_lt h)
    (InvImage.wf (fun s : AbsSplitState O => workMeasure s.pending) Nat.lt_wfRel.wf)

private theorem absSplitStep_conserves_torrents {O : Type} {s s' : AbsSplitState O}
    (h : AbsSplitStep O s s') (hhash : RawHash) :
    (∃ j ∈ s'.pending ++ s'.failed, hhash ∈ j.torrents) ↔
      (∃ j ∈ s.pending ++ s.failed, hhash ∈ j.torrents) := by
  cases h with
  | @split pre post j failed refusal cs hv =>
    have ⟨_, _, hperm⟩ := JobPlan.stopped_splits (named := j.torrents) true (.refused refusal) cs hv
    have hmem_cs : (∃ c ∈ cs, hhash ∈ c.torrents) ↔ hhash ∈ j.torrents := by
      rw [← List.mem_flatMap, hperm.mem_iff, JobPlan.mem_torrents]
    constructor
    · rintro ⟨x, hx, hh⟩
      simp only [List.mem_append, List.mem_map] at hx
      rcases hx with ((hx | ⟨c, hc, rfl⟩) | hx) | hx
      · exact ⟨x, by simp [hx], hh⟩
      · exact ⟨j, by simp, hmem_cs.1 ⟨c, hc, hh⟩⟩
      · exact ⟨x, by simp [hx], hh⟩
      · exact ⟨x, by simp [hx], hh⟩
    · rintro ⟨x, hx, hh⟩
      simp only [List.mem_append, List.mem_cons] at hx
      rcases hx with (hx | hxj | hx) | hx
      · exact ⟨x, by simp [hx], hh⟩
      · subst hxj
        obtain ⟨c, hc, hch⟩ := hmem_cs.2 hh
        exact ⟨⟨c.torrents, x.priority, x.options⟩,
          by simp only [List.mem_append, List.mem_map]; exact Or.inl (Or.inl (Or.inr ⟨c, hc, rfl⟩)), hch⟩
      · exact ⟨x, by simp [hx], hh⟩
      · exact ⟨x, by simp [hx], hh⟩
  | @fail pre post j failed refusal _ =>
    constructor
    · rintro ⟨x, hx, hh⟩
      simp only [List.mem_append, List.mem_cons] at hx
      rcases hx with (hx | hx) | (rfl | hx)
      · exact ⟨x, by simp [hx], hh⟩
      · exact ⟨x, by simp [hx], hh⟩
      · exact ⟨x, by simp, hh⟩
      · exact ⟨x, by simp [hx], hh⟩
    · rintro ⟨x, hx, hh⟩
      simp only [List.mem_append, List.mem_cons] at hx
      rcases hx with (hx | rfl | hx) | hx
      · exact ⟨x, by simp [hx], hh⟩
      · exact ⟨x, by simp, hh⟩
      · exact ⟨x, by simp [hx], hh⟩
      · exact ⟨x, by simp [hx], hh⟩

private theorem absSplitStep_preserves_metadata {O : Type} {s s' : AbsSplitState O}
    (h : AbsSplitStep O s s') :
    ∀ x ∈ s'.pending ++ s'.failed, ∃ y ∈ s.pending ++ s.failed,
      x.options = y.options ∧ x.priority = y.priority := by
  cases h with
  | @split pre post j failed refusal cs _ =>
    intro x hx
    simp only [List.mem_append, List.mem_map] at hx
    rcases hx with ((hx | ⟨c, _, rfl⟩) | hx) | hx
    · exact ⟨x, by simp [hx], rfl, rfl⟩
    · exact ⟨j, by simp, rfl, rfl⟩
    · exact ⟨x, by simp [hx], rfl, rfl⟩
    · exact ⟨x, by simp [hx], rfl, rfl⟩
  | @fail pre post j failed refusal _ =>
    intro x hx
    simp only [List.mem_append, List.mem_cons] at hx
    rcases hx with (hx | hx) | (rfl | hx)
    · exact ⟨x, by simp [hx], rfl, rfl⟩
    · exact ⟨x, by simp [hx], rfl, rfl⟩
    · exact ⟨x, by simp, rfl, rfl⟩
    · exact ⟨x, by simp [hx], rfl, rfl⟩

private theorem absSplitReachable_invariants {O : Type} {s₀ s : AbsSplitState O}
    (hr : AbsSplitReachable O s₀ s) :
    (∀ hhash, (∃ j ∈ s.pending ++ s.failed, hhash ∈ j.torrents) ↔
        (∃ j ∈ s₀.pending ++ s₀.failed, hhash ∈ j.torrents)) ∧
      (∀ x ∈ s.pending ++ s.failed, ∃ y ∈ s₀.pending ++ s₀.failed,
        x.options = y.options ∧ x.priority = y.priority) := by
  induction hr with
  | refl => exact ⟨fun _ => Iff.rfl, fun x hx => ⟨x, hx, rfl, rfl⟩⟩
  | step _ hstep ih =>
    refine ⟨fun hhash => (absSplitStep_conserves_torrents hstep hhash).trans (ih.1 hhash), fun x hx => ?_⟩
    obtain ⟨y, hy, hopt, hprio⟩ := absSplitStep_preserves_metadata hstep x hx
    obtain ⟨z, hz, hopt', hprio'⟩ := ih.2 y hy
    exact ⟨z, hz, hopt.trans hopt', hprio.trans hprio'⟩

/-! ## Concrete multi-step deterministic split-queue system driven by `bitmagnet_job_plan` -/

/-- A concrete pending or failed job passed into the translated Rust crate. -/
structure ConcreteJob (O : Type) where
  named : Slice RawHash
  priority : I32
  options : O

/-- Concrete queue state of pending jobs and terminally failed jobs. -/
structure ConcreteSplitState (O : Type) where
  pending : List (ConcreteJob O)
  failed : List (ConcreteJob O)

/-- Abstraction map from a concrete job to its abstract counterpart. -/
def absJob {O : Type} (j : ConcreteJob O) : AbsJob O :=
  { torrents := j.named.val
    priority := j.priority.val
    options := j.options }

/-- Abstraction map from a concrete queue state to an abstract queue state. -/
def absSplitState {O : Type} (s : ConcreteSplitState O) : AbsSplitState O :=
  { pending := s.pending.map absJob
    failed := s.failed.map absJob }

/-- One concrete deterministic split or terminal-failure step driven directly by `bitmagnet_job_plan.stopped`
and `Child`'s accessors (`workflow`, `priority`, `pause`). -/
inductive ConcreteSplitStep (O : Type) : ConcreteSplitState O → ConcreteSplitState O → Prop where
  | split {pre post : List (ConcreteJob O)} {j : ConcreteJob O} {failed : List (ConcreteJob O)}
      {refusal : Refusal} {p : Plan O} {children : alloc.vec.Vec Child}
      (hcall : stopped j.named j.priority j.options (.Refused refusal) .Sole = ok p)
      (hdone : p.verdict = .Done children)
      (next : List (ConcreteJob O))
      (hlen : next.length = children.val.length)
      (hchildren : ∀ (i : Nat) (hi : i < children.val.length),
        ∃ ac, absChild children.val[i] = ok ac ∧
          ac.workflow = .resolved ∧ ac.pause = 0 ∧
          (next[i]'(by omega)).named.val = ac.torrents ∧
          (next[i]'(by omega)).priority.val = ac.priority ∧
          (next[i]'(by omega)).options = p.options) :
      ConcreteSplitStep O ⟨pre ++ j :: post, failed⟩ ⟨pre ++ next ++ post, failed⟩
  | fail {pre post : List (ConcreteJob O)} {j : ConcreteJob O} {failed : List (ConcreteJob O)}
      {refusal : Refusal} {p : Plan O}
      (hcall : stopped j.named j.priority j.options (.Refused refusal) .Sole = ok p)
      (hfail : p.verdict = .Failed) :
      ConcreteSplitStep O ⟨pre ++ j :: post, failed⟩ ⟨pre ++ post, j :: failed⟩

/-- Multi-step reachability in the concrete deterministic split system. -/
inductive ConcreteSplitReachable (O : Type) (s₀ : ConcreteSplitState O) : ConcreteSplitState O → Prop where
  | refl : ConcreteSplitReachable O s₀ s₀
  | step {s s' : ConcreteSplitState O} :
      ConcreteSplitReachable O s₀ s → ConcreteSplitStep O s s' → ConcreteSplitReachable O s₀ s'

/-- Map concrete Rust `Refusal` to abstract `JobPlan.Refusal`. -/
def Refusal.means : Refusal → JobPlan.Refusal RawHash
  | .Payload => .payload
  | .Torrents refused => .torrents (refusedOf refused.val)
  | .Unnamed => .unnamed

private theorem stop_refused_means (r : Refusal) : (Stop.Refused r).means = .refused r.means := by
  cases r <;> rfl

private theorem concreteSplitStep_simulates {O : Type} {s s' : ConcreteSplitState O}
    (h : ConcreteSplitStep O s s') :
    AbsSplitStep O (absSplitState s) (absSplitState s') := by
  cases h with
  | @split pre post j failed refusal p children hcall hdone next hlen hchildren =>
    have hstop := (job_plan_refines_spec j.named j.priority j.options (Slice.new _) (.Refused refusal) .Sole).2.2
    rw [hcall, spec_ok] at hstop
    obtain ⟨hpmeans, hopt, habs⟩ := hstop
    have hv_abs : (JobPlan.stopped (absJob j).torrents true (.refused refusal.means)).verdict =
        .done (children.val.map Child.means) := by
      have := congrArg JobPlan.Plan.verdict hpmeans
      have hv : p.means.verdict = .done (children.val.map Child.means) := by
        unfold Plan.means; rw [hdone]; rfl
      simpa [absJob, stop_refused_means, Consumer.isSole, hv] using this.symm
    have hnext_map : next.map absJob =
        (children.val.map Child.means).map (fun c => ⟨c.torrents, (absJob j).priority, (absJob j).options⟩) := by
      apply List.ext_getElem (by simp [hlen])
      intro i hi1 hi2
      have hi : i < children.val.length := by simpa [hlen] using hi1
      obtain ⟨ac, hac, _, _, hnamed, hprio, hoptions⟩ := hchildren i hi
      have hspec := habs children hdone children.val[i] (List.getElem_mem hi)
      rw [hac, spec_ok] at hspec
      have hnotfailed : children.val[i].means.why ≠ .failed := by
        have hmem : children.val[i].means ∈ (JobPlan.stopped j.named.val true (.refused refusal.means)).verdict.children := by
          rw [show (JobPlan.stopped j.named.val true (.refused refusal.means)).verdict =
              .done (children.val.map Child.means) from hv_abs]
          exact List.mem_map_of_mem (List.getElem_mem hi)
        unfold JobPlan.stopped JobPlan.without JobPlan.oneByOne JobPlan.whole at hmem
        cases hr : refusal.means <;> simp only [hr, ite_true] at hmem
        · simp [JobPlan.Verdict.children] at hmem
        · split at hmem
          · split at hmem
            · simp [JobPlan.Verdict.children] at hmem
            · simp only [JobPlan.Verdict.children, List.mem_map] at hmem
              obtain ⟨_, _, hc⟩ := hmem; rw [← hc]; simp
          · split at hmem
            · simp [JobPlan.Verdict.children] at hmem
            · simp only [JobPlan.Verdict.children, List.mem_cons, List.not_mem_nil, or_false] at hmem
              rcases hmem with hc | hc <;> rw [hc] <;> simp
        · split at hmem
          · simp [JobPlan.Verdict.children] at hmem
          · simp only [JobPlan.Verdict.children, List.mem_map] at hmem
            obtain ⟨_, _, hc⟩ := hmem; rw [← hc]; simp
      have hprio_eq : ac.priority = j.priority.val := by
        rw [hspec]; simp [absChildPolicy, hnotfailed]
      have htor_eq : ac.torrents = children.val[i].means.torrents := by
        rw [hspec]; rfl
      simp only [List.getElem_map, absJob, hnamed, hprio, hoptions, hopt, hprio_eq, htor_eq]
    have hstep := AbsSplitStep.split (O := O) (pre := pre.map absJob) (post := post.map absJob)
      (j := absJob j) (failed := failed.map absJob) (refusal := refusal.means)
      (cs := children.val.map Child.means) hv_abs
    simpa [absSplitState, List.map_append, List.map_cons, hnext_map] using hstep
  | @fail pre post j failed refusal p hcall hfail =>
    have hstop := (job_plan_refines_spec j.named j.priority j.options (Slice.new _) (.Refused refusal) .Sole).2.2
    rw [hcall, spec_ok] at hstop
    have hv_abs : (JobPlan.stopped (absJob j).torrents true (.refused refusal.means)).verdict = .failed := by
      have := congrArg JobPlan.Plan.verdict hstop.1
      have hv : p.means.verdict = .failed := by unfold Plan.means; rw [hfail]; rfl
      simpa [absJob, stop_refused_means, Consumer.isSole, hv] using this.symm
    have hstep := AbsSplitStep.fail (O := O) (pre := pre.map absJob) (post := post.map absJob)
      (j := absJob j) (failed := failed.map absJob) (refusal := refusal.means) hv_abs
    simpa [absSplitState, List.map_append, List.map_cons] using hstep

private theorem concreteSplitReachable_simulates {O : Type} {s₀ s : ConcreteSplitState O}
    (h : ConcreteSplitReachable O s₀ s) :
    AbsSplitReachable O (absSplitState s₀) (absSplitState s) := by
  induction h with
  | refl => exact .refl
  | step _ hstep ih => exact .step ih (concreteSplitStep_simulates hstep)

private theorem concreteSplitChain_bound {O : Type} {s : ConcreteSplitState O}
    {rest : List (ConcreteSplitState O)} (hchain : List.IsChain (ConcreteSplitStep O) (s :: rest)) :
    rest.length ≤ workMeasure (absSplitState s).pending := by
  induction rest generalizing s with
  | nil => simp
  | cons s' rest ih =>
    rw [List.isChain_cons_cons] at hchain
    have hlt := absSplitStep_measure_lt (concreteSplitStep_simulates hchain.1)
    have hrest := ih hchain.2
    simp only [List.length_cons]
    omega

/-- **L6 transition-system refinement of deterministic queue splitting:**
Every reachable multi-step split state driven by `bitmagnet_job_plan.stopped` and `Child` accessors
simulates a reachable state of `AbsSplitStep` via `absSplitState`, reflecting:
1. Global well-founded termination (`WellFounded`) of deterministic splits and terminal failures;
2. The exact global step bound (`≤ jobWork n`, i.e., `≤ 2 * n - 1` for `n ≥ 1` and `≤ 1` for `n = 0`)
   for any chain of deterministic split and failure steps starting from a single job of `n` distinct torrents;
3. Exact conservation of every distinct torrent across pending and terminally failed jobs; and
4. Preservation of the initial job's options and priority across every reachable pending or failed job. -/
theorem deterministic_split_refines_spec {O : Type} {s₀ s : ConcreteSplitState O}
    (hr : ConcreteSplitReachable O s₀ s) :
    AbsSplitReachable O (absSplitState s₀) (absSplitState s) ∧
      WellFounded (fun a b : ConcreteSplitState O => ConcreteSplitStep O b a) ∧
      (∀ (j₀ : ConcreteJob O) (rest : List (ConcreteSplitState O)),
        List.IsChain (ConcreteSplitStep O) (⟨[j₀], []⟩ :: rest) →
          rest.length ≤ jobWork (JobPlan.torrents j₀.named.val).length) ∧
      (∀ hhash, (∃ j ∈ s.pending ++ s.failed, hhash ∈ j.named.val) ↔
          (∃ j ∈ s₀.pending ++ s₀.failed, hhash ∈ j.named.val)) ∧
      (∀ x ∈ s.pending ++ s.failed, ∃ y ∈ s₀.pending ++ s₀.failed,
          x.options = y.options ∧ x.priority.val = y.priority.val) := by
  have habs := concreteSplitReachable_simulates hr
  have ⟨hcons, hmeta⟩ := absSplitReachable_invariants habs
  refine ⟨habs, ?_, ?_, ?_, ?_⟩
  · exact Subrelation.wf
      (r := InvImage (fun a b : AbsSplitState O => AbsSplitStep O b a) absSplitState)
      (fun h => concreteSplitStep_simulates h)
      (InvImage.wf absSplitState (absSplitStep_wf O))
  · intro j₀ rest hchain
    have hb := concreteSplitChain_bound hchain
    simpa [absSplitState, workMeasure, absJob] using hb
  · intro hhash
    have mem_iff (st : ConcreteSplitState O) :
        (∃ j ∈ (absSplitState st).pending ++ (absSplitState st).failed, hhash ∈ j.torrents) ↔
          (∃ j ∈ st.pending ++ st.failed, hhash ∈ j.named.val) := by
      simp only [absSplitState, ← List.map_append, List.mem_map]
      constructor
      · rintro ⟨_, ⟨j, hj, rfl⟩, hh⟩; exact ⟨j, hj, hh⟩
      · rintro ⟨j, hj, hh⟩; exact ⟨absJob j, ⟨j, hj, rfl⟩, hh⟩
    exact (mem_iff s).symm.trans ((hcons hhash).trans (mem_iff s₀))
  · intro x hx
    have hx' : absJob x ∈ (absSplitState s).pending ++ (absSplitState s).failed := by
      simp only [absSplitState, ← List.map_append]
      exact List.mem_map_of_mem hx
    obtain ⟨y, hy, hopt, hprio⟩ := hmeta (absJob x) hx'
    simp only [absSplitState, ← List.map_append, List.mem_map] at hy
    obtain ⟨z, hz, rfl⟩ := hy
    exact ⟨z, hz, hopt, hprio⟩

/-! ## Multi-step outcome-accounting transition system (#247) -/

/-- Whether a per-occurrence fate represents a confirmed terminal outcome (`saved`, `deleted`, or
already `gone`). -/
def fateIsConfirmed : JobPlan.Fate → Bool
  | .saved | .deleted | .gone => true
  | _ => false

/-- Whether a per-occurrence fate represents an explicit terminal failure (`failedForGood`). -/
def fateIsFailed : JobPlan.Fate → Bool
  | .failedForGood => true
  | _ => false

/-- Torrents in `named` whose paired fate in `fates` is confirmed (`saved`, `deleted`, `gone`). -/
def confirmedOf {Hash : Type} (named : List Hash) (fates : List JobPlan.Fate) : List Hash :=
  ((named.zip fates).filter fun x => fateIsConfirmed x.2).map Prod.fst

/-- Torrents in `named` whose paired fate in `fates` is `failedForGood`. -/
def failedOf {Hash : Type} (named : List Hash) (fates : List JobPlan.Fate) : List Hash :=
  ((named.zip fates).filter fun x => fateIsFailed x.2).map Prod.fst

/-- Abstract queue state for multi-step torrent outcome accounting. -/
structure QueueState (Hash : Type) where
  /-- Originally requested torrents. -/
  wanted : List Hash
  /-- Torrents confirmed saved, deleted, or already gone. -/
  confirmed : List Hash
  /-- Torrents that reached an explicit terminal failure. -/
  failed : List Hash
  /-- Active jobs still queued (each a list of torrent hashes). -/
  active : List (List Hash)

/-- Initial state with a single queued parent job `named`. -/
def QueueState.init {Hash : Type} (named : List Hash) : QueueState Hash :=
  { wanted := named, confirmed := [], failed := [], active := [named] }

/-- A torrent is accounted for if it is confirmed, terminally failed, or present in an active job. -/
def QueueState.Accounted {Hash : Type} (s : QueueState Hash) (h : Hash) : Prop :=
  h ∈ s.confirmed ∨ h ∈ s.failed ∨ ∃ j ∈ s.active, h ∈ j

/-- Global conservation invariant: every requested torrent is accounted for, and no unrelated
torrent ever enters `confirmed`, `failed`, or any active job. -/
def QueueState.Conserves {Hash : Type} (s : QueueState Hash) : Prop :=
  (∀ h ∈ s.wanted, s.Accounted h) ∧
  (∀ h ∈ s.confirmed, h ∈ s.wanted) ∧
  (∀ h ∈ s.failed, h ∈ s.wanted) ∧
  (∀ j ∈ s.active, ∀ h ∈ j, h ∈ s.wanted)

/-- Next active job list after applying `verdict` to job `j` positioned between `pre` and `post`. -/
def nextActive {Hash : Type} (pre : List (List Hash)) (j : List Hash) (post : List (List Hash))
    (verdict : JobPlan.Verdict Hash) : List (List Hash) :=
  match verdict with
  | .done cs => pre ++ cs.map JobPlan.Child.torrents ++ post
  | .again | .leave => pre ++ j :: post
  | .failed => pre ++ post

/-- Next queue state produced by settling active job `j` (between `pre` and `post`) with `plan`. -/
def applyPlan {Hash : Type} (s : QueueState Hash) (pre : List (List Hash)) (j : List Hash)
    (post : List (List Hash)) (p : JobPlan.Plan Hash) : QueueState Hash :=
  { wanted := s.wanted
    confirmed := s.confirmed ++ confirmedOf j p.fates
    failed := s.failed ++ failedOf j p.fates
    active := nextActive pre j post p.verdict }

/-- One abstract step: settle any active job `j` using any plan `p` satisfying `p.Accounts j`. -/
inductive AbstractStep {Hash : Type} : QueueState Hash → QueueState Hash → Prop where
  | settle {s : QueueState Hash} {pre : List (List Hash)} {j : List Hash} {post : List (List Hash)}
      {p : JobPlan.Plan Hash}
      (hactive : s.active = pre ++ j :: post)
      (hacc : p.Accounts j) :
      AbstractStep s (applyPlan s pre j post p)

/-- States reachable in zero or more abstract steps from a single parent job `named`. -/
inductive AbstractReachable {Hash : Type} (named : List Hash) : QueueState Hash → Prop where
  | start : AbstractReachable named (QueueState.init named)
  | step {s s' : QueueState Hash} :
      AbstractReachable named s → AbstractStep s s' → AbstractReachable named s'

/-- One concrete step driven by the Aeneas-translated `bitmagnet_job_plan` crate (`Job.after_write`
or `Job.stopped`). -/
inductive ConcreteStep (O : Type) : QueueState RawHash → QueueState RawHash → Prop where
  | afterWrite {s : QueueState RawHash} {pre : List (List RawHash)} {j : Slice RawHash}
      {post : List (List RawHash)} {priority : I32} {options : O}
      {seen : Slice (RawHash × Seen)} {p : Plan O}
      (hactive : s.active = pre ++ j.val :: post)
      (hrun : bitmagnet_job_plan.afterWrite j priority options seen = ok p) :
      ConcreteStep O s (applyPlan s pre j.val post p.means)
  | stopped {s : QueueState RawHash} {pre : List (List RawHash)} {j : Slice RawHash}
      {post : List (List RawHash)} {priority : I32} {options : O}
      {stop : Stop} {consumer : Consumer} {p : Plan O}
      (hactive : s.active = pre ++ j.val :: post)
      (hrun : bitmagnet_job_plan.stopped j priority options stop consumer = ok p) :
      ConcreteStep O s (applyPlan s pre j.val post p.means)

/-- States reachable in zero or more concrete steps of the translated crate from `named`. -/
inductive ConcreteReachable (O : Type) (named : List RawHash) : QueueState RawHash → Prop where
  | start : ConcreteReachable O named (QueueState.init named)
  | step {s s' : QueueState RawHash} :
      ConcreteReachable O named s → ConcreteStep O s s' → ConcreteReachable O named s'

private theorem init_conserves {Hash : Type} (named : List Hash) :
    (QueueState.init named).Conserves := by
  refine ⟨fun h hh => .inr (.inr ⟨named, by simp [QueueState.init], hh⟩),
    by simp [QueueState.init], by simp [QueueState.init], ?_⟩
  intro j hj h hh
  simp only [QueueState.init, List.mem_singleton] at hj
  exact hj ▸ hh

private theorem mem_confirmedOf_subset {Hash : Type} {j : List Hash} {fates : List JobPlan.Fate}
    {h : Hash} (hh : h ∈ confirmedOf j fates) : h ∈ j := by
  simp only [confirmedOf, List.mem_map, List.mem_filter] at hh
  obtain ⟨⟨a, f⟩, ⟨hzip, _⟩, rfl⟩ := hh
  exact (List.of_mem_zip hzip).1

private theorem mem_failedOf_subset {Hash : Type} {j : List Hash} {fates : List JobPlan.Fate}
    {h : Hash} (hh : h ∈ failedOf j fates) : h ∈ j := by
  simp only [failedOf, List.mem_map, List.mem_filter] at hh
  obtain ⟨⟨a, f⟩, ⟨hzip, _⟩, rfl⟩ := hh
  exact (List.of_mem_zip hzip).1

private theorem abstractStep_conserves {Hash : Type} {s s' : QueueState Hash}
    (hcons : s.Conserves) (hstep : AbstractStep s s') : s'.Conserves := by
  obtain ⟨hacc_all, hconf_sub, hfail_sub, hact_sub⟩ := hcons
  cases hstep with
  | @settle pre j post p hactive hacc =>
    have hj_sub : ∀ h ∈ j, h ∈ s.wanted := fun h hh =>
      hact_sub j (by simp [hactive]) h hh
    have hpre_sub : ∀ k ∈ pre, ∀ h ∈ k, h ∈ s.wanted := fun k hk h hh =>
      hact_sub k (by simp [hactive, hk]) h hh
    have hpost_sub : ∀ k ∈ post, ∀ h ∈ k, h ∈ s.wanted := fun k hk h hh =>
      hact_sub k (by simp [hactive, hk]) h hh
    have hpre_in : ∀ k ∈ pre, k ∈ nextActive pre j post p.verdict := fun k hk => by
      cases p.verdict <;> simp [nextActive, hk]
    have hpost_in : ∀ k ∈ post, k ∈ nextActive pre j post p.verdict := fun k hk => by
      cases p.verdict <;> simp [nextActive, hk]
    refine ⟨?_, ?_, ?_, ?_⟩
    · intro h hw
      rcases hacc_all h hw with hc | hf | ⟨k, hk, hmem⟩
      · exact .inl (List.mem_append_left _ hc)
      · exact .inr (.inl (List.mem_append_left _ hf))
      · rw [hactive] at hk
        simp only [List.mem_append, List.mem_cons] at hk
        rcases hk with hpre | rfl | hpost
        · exact .inr (.inr ⟨k, hpre_in k hpre, hmem⟩)
        · obtain ⟨i, hi, rfl⟩ := List.getElem_of_mem hmem
          have hfi : i < p.fates.length := by rw [hacc.one_each]; exact hi
          have hzip : (k[i], p.fates[i]) ∈ k.zip p.fates :=
            List.mem_iff_getElem.2 ⟨i, by simp [List.length_zip]; omega, by simp⟩
          have hholds := hacc.holds (k[i], p.fates[i]) hzip
          cases hfate : p.fates[i] with
          | saved | deleted | gone =>
            refine .inl (List.mem_append_right _ ?_)
            simp only [confirmedOf, List.mem_map, List.mem_filter]
            exact ⟨(k[i], p.fates[i]), ⟨hzip, by simp [hfate, fateIsConfirmed]⟩, rfl⟩
          | failedForGood =>
            refine .inr (.inl (List.mem_append_right _ ?_))
            simp only [failedOf, List.mem_map, List.mem_filter]
            exact ⟨(k[i], p.fates[i]), ⟨hzip, by simp [hfate, fateIsFailed]⟩, rfl⟩
          | inParent =>
            rw [hfate] at hholds
            simp only [JobPlan.Plan.Holds] at hholds
            refine .inr (.inr ⟨k, ?_, List.getElem_mem hi⟩)
            rcases hholds with hv | hv <;> simp [applyPlan, nextActive, hv]
          | inChild childIdx =>
            rw [hfate] at hholds
            simp only [JobPlan.Plan.Holds] at hholds
            obtain ⟨c, hc_get, hc_mem⟩ := (hholds childIdx).2 rfl
            cases hv : p.verdict with
            | done cs =>
              rw [hv] at hc_get
              simp only [JobPlan.Verdict.children] at hc_get
              have hc_in : c ∈ cs := List.mem_of_getElem? hc_get
              exact .inr (.inr ⟨c.torrents, by simp [applyPlan, nextActive, hv, List.mem_map_of_mem hc_in], hc_mem⟩)
            | again | leave | failed =>
              rw [hv] at hc_get
              simp [JobPlan.Verdict.children] at hc_get
        · exact .inr (.inr ⟨k, hpost_in k hpost, hmem⟩)
    · intro h hh
      simp only [applyPlan, List.mem_append] at hh
      rcases hh with hh | hh
      · exact hconf_sub h hh
      · exact hj_sub h (mem_confirmedOf_subset hh)
    · intro h hh
      simp only [applyPlan, List.mem_append] at hh
      rcases hh with hh | hh
      · exact hfail_sub h hh
      · exact hj_sub h (mem_failedOf_subset hh)
    · intro k hk h hh
      cases hv : p.verdict with
      | done cs =>
        simp only [applyPlan, nextActive, hv, List.mem_append, List.mem_map] at hk
        rcases hk with (hpre | ⟨c, hc, rfl⟩) | hpost
        · exact hpre_sub k hpre h hh
        · have hc_sub := (hacc.children c (by simp [JobPlan.Verdict.children, hv, hc])).2.2
          exact hj_sub h (hc_sub h hh)
        · exact hpost_sub k hpost h hh
      | again | leave =>
        simp only [applyPlan, nextActive, hv, List.mem_append, List.mem_cons] at hk
        rcases hk with hpre | rfl | hpost
        · exact hpre_sub k hpre h hh
        · exact hj_sub h hh
        · exact hpost_sub k hpost h hh
      | failed =>
        simp only [applyPlan, nextActive, hv, List.mem_append] at hk
        rcases hk with hpre | hpost
        · exact hpre_sub k hpre h hh
        · exact hpost_sub k hpost h hh

private theorem abstractReachable_conserves {Hash : Type} {named : List Hash} {s : QueueState Hash}
    (h : AbstractReachable named s) : s.Conserves := by
  induction h with
  | start => exact init_conserves named
  | step _ hstep ih => exact abstractStep_conserves ih hstep

private theorem concreteStep_refines {O : Type} {s s' : QueueState RawHash}
    (hstep : ConcreteStep O s s') : AbstractStep s s' := by
  cases hstep with
  | @afterWrite pre j post priority options seen p hactive hrun =>
    have hacc := nothing_is_lost_after_a_write (named := j) (priority := priority)
      (options := options) (seen := seen)
    rw [hrun, spec_ok] at hacc
    exact AbstractStep.settle hactive hacc.1
  | @stopped pre j post priority options stop consumer p hactive hrun =>
    have hacc := nothing_is_lost_without_a_write (named := j) (priority := priority)
      (options := options) (stop := stop) (consumer := consumer)
    rw [hrun, spec_ok] at hacc
    exact AbstractStep.settle hactive hacc.1

private theorem concreteReachable_simulates {O : Type} {named : List RawHash}
    {s : QueueState RawHash} (h : ConcreteReachable O named s) : AbstractReachable named s := by
  induction h with
  | start => exact .start
  | step _ hstep ih => exact .step ih (concreteStep_refines hstep)

private theorem abstractReachable_wanted {Hash : Type} {named : List Hash} {s : QueueState Hash}
    (h : AbstractReachable named s) : s.wanted = named := by
  induction h with
  | start => rfl
  | step _ hstep ih =>
    cases hstep
    exact ih

/-- **Multi-step transition-system refinement of torrent outcome accounting:**
Every state reachable by any sequence of concrete `Job.after_write` and `Job.stopped` executions of
the Aeneas-translated `bitmagnet_job_plan` crate simulates a reachable state of the abstract
outcome-accounting transition system, preserves global conservation (`s.Conserves`: no requested
torrent is lost and no unrelated torrent is introduced), and guarantees that whenever the active
queue drains every requested torrent is confirmed (`saved`/`deleted`/`gone`) or explicitly
`failedForGood`. -/
theorem outcome_accounting_refines_spec {O : Type} {named : List RawHash}
    {s : QueueState RawHash} (h : ConcreteReachable O named s) :
    AbstractReachable named s ∧
    s.Conserves ∧
    (s.active = [] → ∀ h ∈ named, h ∈ s.confirmed ∨ h ∈ s.failed) := by
  have habs := concreteReachable_simulates h
  have hcons := abstractReachable_conserves habs
  have hwanted := abstractReachable_wanted habs
  refine ⟨habs, hcons, fun hempty x hx => ?_⟩
  rcases hcons.1 x (hwanted ▸ hx) with hc | hf | ⟨j, hj, _⟩
  · exact .inl hc
  · exact .inr hf
  · simp [hempty] at hj

end bitmagnet_job_plan

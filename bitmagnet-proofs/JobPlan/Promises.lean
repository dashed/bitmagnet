module
public import JobPlan.Proof.Plans
public import JobPlan.Proof.Stops
/-!
# What becomes of the torrents of a job

`bitmagnet_job_plan` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.

A job is a list of names, `named`, of any length. A torrent that is named twice has two names. `priority` and
`options` are any.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_job_plan

variable {O : Type} (named : Slice RawHash) (priority : I32) (options : O)

/-- A job, and what the worker saw of its torrents. -/
def afterWrite (seen : Slice (RawHash × Seen)) : Result (Plan O) := do
  let job ← Job.new named priority options
  job.after_write seen

/-- A job, and why nothing was written. -/
def stopped (stop : Stop) (consumer : Consumer) : Result (Plan O) := do
  let job ← Job.new named priority options
  job.stopped stop consumer

/-- What the worker is asked about. -/
def torrentsOf : Result (Slice RawHash) := do
  let job ← Job.new named priority options
  Job.impl.torrents job

/-! ## The code does what the specification says -/

/-- The torrents that the worker is asked about: each once, in the order in which they are first named. -/
theorem each_torrent_is_there_once :
    torrentsOf named priority options ⦃ t =>
      t.val = JobPlan.torrents named.val ∧ t.val.Nodup ∧ ∀ h, h ∈ t.val ↔ h ∈ named.val ⦄ := by
  apply spec_bind (new_spec named priority options)
  rintro job ⟨hj, _, _⟩
  unfold Job.impl.torrents
  simp only [spec_ok, alloc.vec.Vec.deref]
  have : (Slice.from job.torrents.val job.torrents.property).val = JobPlan.torrents named.val := by
    simpa using hj.torrents
  rw [this]
  exact ⟨rfl, JobPlan.nodup_torrents _, fun h => JobPlan.mem_torrents⟩

/-- Every plan after a write is that of the specification, with the options and the priority of the job. -/
theorem every_plan_after_a_write (seen : Slice (RawHash × Seen)) :
    afterWrite named priority options seen ⦃ p =>
      p.means = JobPlan.afterWrite named.val (seenOf seen.val) ∧ p.options = options ∧
        ∀ children, p.verdict = .Done children → ∀ c ∈ children.val, c.priority = priority ⦄ := by
  apply spec_bind (new_spec named priority options)
  rintro job ⟨hj, rfl, rfl⟩
  exact spec_mono (after_write_spec hj seen) fun p ⟨h, k⟩ => ⟨h, k.options, k.priority⟩

/-- And so is every plan if nothing was written. -/
theorem every_plan_without_a_write (stop : Stop) (consumer : Consumer) :
    stopped named priority options stop consumer ⦃ p =>
      p.means = JobPlan.stopped named.val consumer.isSole stop.means ∧ p.options = options ∧
        ∀ children, p.verdict = .Done children → ∀ c ∈ children.val, c.priority = priority ⦄ := by
  apply spec_bind (new_spec named priority options)
  rintro job ⟨hj, rfl, rfl⟩
  exact spec_mono (stopped_spec hj stop consumer) fun p ⟨h, k⟩ => ⟨h, k.options, k.priority⟩

variable {named priority options}

/-! ## 1. Nothing is lost -/

/-- **Every name has one fate, and it is true.** If a child is to do the rest, that one has the torrent, once,
and no other has. No child has a torrent that the job doesn't name. And a name is saved, deleted or gone only if
the worker saw that. -/
theorem nothing_is_lost_after_a_write {seen : Slice (RawHash × Seen)} :
    afterWrite named priority options seen ⦃ p =>
      p.means.Accounts named.val ∧ ∀ x ∈ named.val.zip p.means.fates,
        (x.2 = .saved ↔ seenOf seen.val x.1 = .saved) ∧
        (x.2 = .deleted ↔ seenOf seen.val x.1 = .deleted) ∧
        (x.2 = .gone ↔ seenOf seen.val x.1 = .gone) ⦄ := by
  apply spec_mono (every_plan_after_a_write named priority options seen)
  rintro p ⟨hp, _, _⟩
  rw [hp]
  refine ⟨JobPlan.afterWrite_accounts _, ?_⟩
  generalize seenOf seen.val = s
  unfold JobPlan.afterWrite
  split
  · rename_i all
    intro x hx
    obtain ⟨h1, h2⟩ := JobPlan.mem_zip_map hx
    have := all.2 _ h1
    rw [h2]; cases hs : s x.1 <;> simp [hs] at this ⊢
  · intro x hx
    obtain ⟨_, h2⟩ := JobPlan.mem_zip_map hx
    rw [h2]; cases hs : s x.1 <;> simp

/-- **What nobody mentions is not done.** If the worker says nothing about a torrent, it is left in the job, or a
child has it. -/
theorem what_nobody_mentions_is_not_done {seen : Slice (RawHash × Seen)} :
    afterWrite named priority options seen ⦃ p =>
      ∀ x ∈ named.val.zip p.means.fates, (∀ s ∈ seen.val, s.1 ≠ x.1) →
        x.2 = .inParent ∨ ∃ child, x.2 = .inChild child ⦄ := by
  apply spec_mono (every_plan_after_a_write named priority options seen)
  rintro p ⟨hp, _, _⟩ x hx absent
  rw [hp] at hx
  unfold JobPlan.afterWrite at hx
  split at hx
  · exact .inl (JobPlan.mem_zip_map hx).2
  · refine .inr ⟨0, ?_⟩
    rw [(JobPlan.mem_zip_map hx).2, seenOf_absent absent]

/-- **If nothing was written**, that holds too, and no name is saved, deleted or gone. -/
theorem nothing_is_lost_without_a_write {stop : Stop} {consumer : Consumer} :
    stopped named priority options stop consumer ⦃ p =>
      p.means.Accounts named.val ∧ ∀ f ∈ p.means.fates, f ≠ .saved ∧ f ≠ .deleted ∧ f ≠ .gone ⦄ := by
  apply spec_mono (every_plan_without_a_write named priority options stop consumer)
  rintro p ⟨hp, _, _⟩
  rw [hp]
  refine ⟨JobPlan.stopped_accounts _ _, ?_⟩
  unfold JobPlan.stopped JobPlan.without JobPlan.oneByOne JobPlan.whole
  intro f
  repeat' split
  all_goals simp only [List.mem_map]
  all_goals rintro ⟨h, _, rfl⟩
  all_goals simp

/-- A job is done only if every name is saved, deleted, gone or in a child. -/
theorem done_leaves_nothing {p : Plan O} (accounts : p.means.Accounts named.val) {children}
    (done : p.verdict = .Done children) :
    ∀ f ∈ p.means.fates, f ≠ .inParent ∧ f ≠ .failedForGood := by
  intro f hf
  have v : p.means.verdict = .done (children.val.map Child.means) := by
    unfold Plan.means; rw [done]; rfl
  obtain ⟨i, hi, rfl⟩ := List.getElem_of_mem hf
  have hn : i < named.val.length := by rw [← accounts.one_each]; exact hi
  have := accounts.holds (named.val[i], p.means.fates[i])
    (List.mem_iff_getElem.2 ⟨i, by simp [List.length_zip]; omega, by simp⟩)
  constructor <;> intro e <;> rw [e] at this <;> simp [JobPlan.Plan.Holds, v] at this

/-! ## 2. Splits lose nothing, and end -/

/-- **The children of a split are together exactly the torrents of the job.** There are at least two, and each has
fewer torrents than the job. -/
theorem a_split_is_smaller {stop : Stop} {consumer : Consumer} :
    stopped named priority options stop consumer ⦃ p => ∀ children, p.verdict = .Done children →
      2 ≤ children.val.length ∧
      (∀ c ∈ children.val, c.torrents.val.length < (JobPlan.torrents named.val).length) ∧
      (children.val.flatMap fun c => c.torrents.val).Perm (JobPlan.torrents named.val) ⦄ := by
  apply spec_mono (every_plan_without_a_write named priority options stop consumer)
  rintro p ⟨hp, _, _⟩ children done
  have v : p.means.verdict = .done (children.val.map Child.means) := by
    unfold Plan.means; rw [done]; rfl
  obtain ⟨two, small, perm⟩ := JobPlan.stopped_splits _ _ _ (hp ▸ v)
  refine ⟨by simpa using two, fun c hc => ?_, ?_⟩
  · exact small c.means (List.mem_map_of_mem hc)
  · rw [List.flatMap_map] at perm; exact perm

/-- `b` is a job that a split of `a` left. -/
def SplitsInto (O : Type) (a b : Slice RawHash) : Prop :=
  ∃ (priority : I32) (options : O) (stop : Stop) (consumer : Consumer) (p : Plan O) (children : _),
    stopped a priority options stop consumer = ok p ∧ p.verdict = .Done children ∧
    ∃ c ∈ children.val, c.torrents.val = b.val

/-- **Splitting ends**, whatever is refused: a job of `n` torrents is split at most `n - 1` times in a row. -/
theorem splitting_ends {a : Slice RawHash} {rest : List (Slice RawHash)}
    (chain : List.IsChain (SplitsInto O) (a :: rest)) :
    rest.length ≤ (JobPlan.torrents a.val).length - 1 := by
  induction rest generalizing a with
  | nil => simp
  | cons b rest ih =>
    rw [List.isChain_cons_cons] at chain
    obtain ⟨⟨priority, options, stop, consumer, p, children, hp, done, c, hc, hb⟩, chain⟩ := chain
    have := a_split_is_smaller (named := a) (priority := priority) (options := options) (stop := stop)
      (consumer := consumer)
    rw [hp, spec_ok] at this
    have small := (this children done).2.1 c hc
    have accounts := nothing_is_lost_without_a_write (named := a) (priority := priority) (options := options)
      (stop := stop) (consumer := consumer)
    rw [hp, spec_ok] at accounts
    have some_ := (accounts.1.children c.means (by
      unfold Plan.means; rw [done]; exact List.mem_map_of_mem hc)).1
    have some_ : 0 < b.val.length := by rw [← hb]; exact List.length_pos_iff.2 some_
    have few := JobPlan.length_torrents_le b.val
    have more : 0 < (JobPlan.torrents b.val).length :=
      List.length_pos_iff.2 fun h => by simp [JobPlan.torrents_eq_nil.1 h] at some_
    have := ih chain
    rw [hb] at small
    simp only [List.length_cons]
    omega

/-- After a write the job for those that failed is smaller too. Only the one for torrents that had changed can be
as large as the job before it. -/
theorem what_failed_is_smaller {seen : Slice (RawHash × Seen)} :
    afterWrite named priority options seen ⦃ p => ∀ children, p.verdict = .Done children →
      ∀ c ∈ children.val, c.why ≠ .Changed → c.torrents.val.length < (JobPlan.torrents named.val).length ⦄ := by
  apply spec_mono (every_plan_after_a_write named priority options seen)
  rintro p ⟨hp, _, _⟩ children done c hc why
  have := JobPlan.afterWrite_smaller (named := named.val) (seenOf seen.val) c.means (by
    rw [← hp]; unfold Plan.means; rw [done]; exact List.mem_map_of_mem hc)
  exact this (by intro h; apply why; cases hw : c.why <;> simp [Child.means, hw, Why.means] at h ⊢)

/-! ## 3. It doesn't refuse too much -/

/-- **What is fine goes through:** if every torrent is saved, deleted or gone, the job is done, and no job
follows. So a crate that never calls a job done could not have these theorems. -/
theorem what_is_fine_goes_through {seen : Slice (RawHash × Seen)}
    (fine : ∀ h ∈ named.val, (seenOf seen.val h).isDone) :
    afterWrite named priority options seen ⦃ p => p.means.verdict = .done [] ⦄ := by
  apply spec_mono (every_plan_after_a_write named priority options seen)
  rintro p ⟨hp, _, _⟩
  rw [hp]
  generalize seenOf seen.val = s at fine
  have no (v : JobPlan.Seen) (h : v.isDone = false) :
      (JobPlan.torrents named.val).filter (fun h => s h = v) = [] := by
    rw [List.filter_eq_nil_iff]
    intro x hx
    have := fine x (JobPlan.mem_torrents.1 hx)
    simp only [decide_eq_true_eq]
    rintro rfl
    rw [h] at this; simp at this
  unfold JobPlan.afterWrite
  rw [ite_eq_right]
  · simp only
    rw [no _ rfl, no _ rfl, no _ rfl]; rfl
  · rintro ⟨some_, all⟩
    obtain ⟨x, hx⟩ := List.exists_mem_of_ne_nil _ some_
    have a := all x hx
    have b := fine x hx
    cases hs : s x <;> simp [hs, JobPlan.Seen.isDone] at a b

/-- The job runs again after a write exactly if all its torrents have failed, and it has some. It never fails for
good there, and is never left as if nothing had happened. -/
theorem again_only_if_all_failed {seen : Slice (RawHash × Seen)} :
    afterWrite named priority options seen ⦃ p =>
      (p.verdict = .Again ↔ named.val ≠ [] ∧ ∀ h ∈ named.val, (seenOf seen.val h).hasFailed) ∧
        p.verdict ≠ .Leave ∧ p.verdict ≠ .Failed ⦄ := by
  apply spec_mono (every_plan_after_a_write named priority options seen)
  rintro p ⟨hp, _, _⟩
  have hp := congrArg JobPlan.Plan.verdict hp
  unfold JobPlan.afterWrite at hp
  unfold Plan.means at hp
  split at hp
  · rename_i all
    cases hv : p.verdict <;> simp [hv, Verdict.means, JobPlan.whole] at hp ⊢
    exact all
  · rename_i some_
    cases hv : p.verdict <;> simp [hv, Verdict.means] at hp ⊢
    simpa using some_

/-- **A is saved, B has failed, C had changed:** there are exactly two jobs, one for B and one for C. -/
theorem a_saved_b_failed_c_changed {a b c : RawHash} (ab : a ≠ b) (ac : a ≠ c) (bc : b ≠ c)
    {seen : Slice (RawHash × Seen)} (hn : named.val = [a, b, c]) (hs : seen.val = [(a, .Saved), (b, .Failed), (c, .Changed)]) :
    afterWrite named priority options seen ⦃ p => p.means =
      ⟨.done [⟨.failed, [b]⟩, ⟨.changed, [c]⟩], [.saved, .inChild 0, .inChild 1]⟩ ⦄ := by
  apply spec_mono (every_plan_after_a_write named priority options seen)
  rintro p ⟨hp, _, _⟩
  rw [hp, hn, hs]
  have t : JobPlan.torrents [a, b, c] = [a, b, c] := JobPlan.torrents_of_nodup (by simp [ab, ac, bc])
  have sa : seenOf [(a, .Saved), (b, .Failed), (c, .Changed)] a = .saved := by simp [seenOf, Seen.means]
  have sb : seenOf [(a, .Saved), (b, .Failed), (c, .Changed)] b = .failed := by simp [seenOf, Seen.means, ab]
  have sc : seenOf [(a, .Saved), (b, .Failed), (c, .Changed)] c = .changed := by simp [seenOf, Seen.means, ac, bc]
  unfold JobPlan.afterWrite
  simp [t, sa, sb, sc, JobPlan.children]

/-- **A job fails for good** only where nobody else could do it, and only if its payload is refused, if it has a
single torrent, or if every torrent is refused. -/
theorem fails_only_if_nothing_is_left {stop : Stop} {consumer : Consumer} :
    stopped named priority options stop consumer ⦃ p => p.verdict = .Failed →
      consumer = .Sole ∧ (stop = .Refused .Payload ∨
        ((JobPlan.torrents named.val).length < 2 ∧ ∃ refusal, stop = .Refused refusal) ∨
        ∃ refused, stop = .Refused (.Torrents refused) ∧
          ∀ h ∈ named.val, refusedOf refused.val h) ⦄ := by
  apply spec_mono (every_plan_without_a_write named priority options stop consumer)
  rintro p ⟨hp, _, _⟩ failed
  have hp := congrArg JobPlan.Plan.verdict hp
  unfold Plan.means at hp
  rw [failed] at hp
  simp only [Verdict.means] at hp
  have single (h : JobPlan.Verdict.failed = (JobPlan.oneByOne named.val).verdict) :
      (JobPlan.torrents named.val).length < 2 := by
    unfold JobPlan.oneByOne at h
    split at h
    · assumption
    · simp at h
  cases stop with
  | Transient => simp [Stop.means, JobPlan.stopped, JobPlan.whole] at hp
  | Unknown => simp [Stop.means, JobPlan.stopped, JobPlan.whole] at hp
  | NotNow => simp [Stop.means, JobPlan.stopped, JobPlan.whole] at hp
  | Refused refusal =>
    cases consumer with
    | Shared =>
      cases refusal <;> simp [Stop.means, JobPlan.stopped, JobPlan.whole, Consumer.isSole] at hp
    | Sole =>
      refine ⟨rfl, ?_⟩
      cases refusal with
      | Payload => exact .inl rfl
      | Unnamed =>
        simp only [Stop.means, JobPlan.stopped, Consumer.isSole, ite_true] at hp
        exact .inr (.inl ⟨single hp, _, rfl⟩)
      | Torrents refused =>
        simp only [Stop.means, JobPlan.stopped, Consumer.isSole, ite_true] at hp
        unfold JobPlan.without at hp
        split at hp
        · exact .inr (.inl ⟨single hp, _, rfl⟩)
        split at hp
        · rename_i all
          exact .inr (.inr ⟨refused, rfl, all⟩)
        · simp at hp

/-- **If nobody knows whether the commit went through, the job runs again**, and so it does after an error that may
pass. -/
theorem an_unknown_commit_runs_again {consumer : Consumer} :
    stopped named priority options .Unknown consumer ⦃ p => p.verdict = .Again ⦄ ∧
      stopped named priority options .Transient consumer ⦃ p => p.verdict = .Again ⦄ := by
  have (p : Plan O) (h : p.means = JobPlan.whole named.val .again .inParent) : p.verdict = .Again := by
    have h := congrArg JobPlan.Plan.verdict h
    unfold Plan.means at h
    cases hv : p.verdict <;> simp [hv, Verdict.means, JobPlan.whole] at h ⊢
  exact ⟨spec_mono (every_plan_without_a_write named priority options _ consumer) fun p h => this p h.1,
    spec_mono (every_plan_without_a_write named priority options _ consumer) fun p h => this p h.1⟩

/-! ## 4. How a child runs -/

/-- Its reason alone decides it: which workflow it names, its priority, and for how long it is left alone. The
priority of a child is that of the job, by the theorems at the top. -/
theorem a_child_runs_as_its_reason_says (c : Child) :
    c.workflow ⦃ w => w = .AsNamed ↔ c.why = .Changed ⦄ ∧
      Child.impl.priority c ⦃ n =>
        (c.why = .Failed → n = 0#i32) ∧ (c.why ≠ .Failed → n = c.priority) ⦄ ∧
      c.pause ⦃ s => (c.why = .Changed → s = 5#u64) ∧ (c.why ≠ .Changed → s = 0#u64) ⦄ := by
  refine ⟨?_, ?_, ?_⟩
  · unfold Child.workflow; cases h : c.why <;> simp [spec_ok]
  · unfold Child.impl.priority; cases h : c.why <;> simp [spec_ok]
  · unfold Child.pause; cases h : c.why <;> simp [spec_ok]

/-! ## 5. Well-founded progress, order, coalescing, and deterministic split policy -/

/-- The distinct-torrent measure of a job. Every deterministic split strictly decreases it. -/
def splitMeasure (s : Slice RawHash) : Nat := (JobPlan.torrents s.val).length

/-- **Recursive deterministic splitting is well-founded:** the reverse split relation strictly decreases
`splitMeasure`, so no infinite chain of splits can exist. -/
theorem splitting_is_well_founded :
    WellFounded (fun b a : Slice RawHash => SplitsInto O a b) := by
  refine Subrelation.wf (r := InvImage (· < ·) splitMeasure) ?_ (InvImage.wf splitMeasure Nat.lt_wfRel.wf)
  intro b a h
  obtain ⟨priority, options, stop, consumer, p, children, hp, done, c, hc, hb⟩ := h
  have hsmall := a_split_is_smaller (named := a) (priority := priority) (options := options)
    (stop := stop) (consumer := consumer)
  rw [hp, spec_ok] at hsmall
  have hlt := (hsmall children done).2.1 c hc
  have hle := JobPlan.length_torrents_le b.val
  change (JobPlan.torrents b.val).length < (JobPlan.torrents a.val).length
  rw [hb] at hlt
  omega

/-- **Splits preserve first-occurrence order and coalesce duplicate identities:** every child's torrents form a
sublist of `torrents named`, an unnamed split emits singleton children in exact `torrents named` order, and
duplicate occurrences of the same hash always receive the same fate. -/
theorem split_preserves_order_and_coalescing {stop : Stop} {consumer : Consumer} :
    stopped named priority options stop consumer ⦃ p =>
      (∀ children, p.verdict = .Done children →
        (∀ c ∈ children.val, c.torrents.val.Sublist (JobPlan.torrents named.val)) ∧
        (stop = .Refused .Unnamed →
          children.val.flatMap (fun c => c.torrents.val) = JobPlan.torrents named.val)) ∧
      (∀ i j, ∀ hi : i < named.val.length, ∀ hj : j < named.val.length,
        named.val[i] = named.val[j] → p.means.fates[i]? = p.means.fates[j]?) ⦄ := by
  apply spec_mono (every_plan_without_a_write named priority options stop consumer)
  rintro p ⟨hp, _, _⟩
  refine ⟨?_, ?_⟩
  · intro children done
    have hv : p.means.verdict = .done (children.val.map Child.means) := by
      unfold Plan.means; rw [done]; rfl
    refine ⟨fun c hc => ?_, fun hunnamed => ?_⟩
    · have hc' : c.means ∈ (JobPlan.stopped named.val consumer.isSole stop.means).verdict.children := by
        rw [← hp, hv]; exact List.mem_map_of_mem hc
      exact JobPlan.stopped_child_sublist _ _ c.means hc'
    · subst hunnamed
      cases consumer with
      | Shared =>
        have hv' := congrArg JobPlan.Plan.verdict hp
        simp [hv, Stop.means, JobPlan.stopped, Consumer.isSole, JobPlan.whole] at hv'
      | Sole =>
        have hv' := congrArg JobPlan.Plan.verdict hp
        simp only [hv, Stop.means, JobPlan.stopped, Consumer.isSole, ite_true] at hv'
        have htwo : ¬ (JobPlan.torrents named.val).length < 2 := by
          intro hlt
          simp [JobPlan.oneByOne, hlt, JobPlan.whole] at hv'
        have hflat := JobPlan.oneByOne_children_flatMap htwo
        rw [← hv'] at hflat
        simpa [JobPlan.Verdict.children, List.flatMap_map, Child.means] using hflat
  · intro i j hi hj same
    rw [hp]
    exact JobPlan.stopped_same_hash_same_fate _ _ hi hj same

/-- **Coalescing after a write:** duplicate occurrences of the same hash always receive the same fate, while every
distinct hash in `named` remains accounted for independently. -/
theorem after_write_preserves_coalescing {seen : Slice (RawHash × Seen)} :
    afterWrite named priority options seen ⦃ p =>
      ∀ i j, ∀ hi : i < named.val.length, ∀ hj : j < named.val.length,
        named.val[i] = named.val[j] → p.means.fates[i]? = p.means.fates[j]? ⦄ := by
  apply spec_mono (every_plan_after_a_write named priority options seen)
  rintro p ⟨hp, _, _⟩ i j hi hj same
  rw [hp]
  exact JobPlan.afterWrite_same_hash_same_fate _ hi hj same

/-- **Empty, singleton, and repeated-identical-hash jobs terminate as `Failed` without splitting** on any sole
worker refusal, so they can never self-reproduce. -/
theorem singleton_and_repeated_hashes_fail_without_splitting {a : RawHash}
    (same : ∀ h ∈ named.val, h = a) (refusal : Refusal) :
    stopped named priority options (.Refused refusal) .Sole ⦃ p =>
      p.verdict = .Failed ∧ ∀ f ∈ p.means.fates, f = .failedForGood ⦄ := by
  apply spec_mono (every_plan_without_a_write named priority options (.Refused refusal) .Sole)
  rintro p ⟨hp, _, _⟩
  have hle : (JobPlan.torrents named.val).length < 2 :=
    Nat.lt_of_le_of_lt (JobPlan.torrents_length_le_one_of_const same) (by decide)
  have hplan : p.means = JobPlan.whole named.val .failed .failedForGood := by
    rw [hp]
    cases refusal with
    | Payload => rfl
    | Unnamed => simp [Stop.means, JobPlan.stopped, Consumer.isSole, JobPlan.oneByOne, hle]
    | Torrents refused =>
      simp only [Stop.means, JobPlan.stopped, Consumer.isSole, ite_true]
      unfold JobPlan.without
      split
      · simp [JobPlan.oneByOne, hle]
      split
      · rfl
      · rename_i hnotnone hnotall
        exfalso
        simp only [not_forall, Bool.not_eq_false, Bool.not_eq_true] at hnotnone hnotall
        obtain ⟨x, hx, hrx⟩ := hnotnone
        obtain ⟨y, hy, hry⟩ := hnotall
        rw [same x hx] at hrx
        rw [same y hy] at hry
        rw [hrx] at hry
        simp at hry
  refine ⟨?_, ?_⟩
  · have hv := congrArg JobPlan.Plan.verdict hplan
    unfold Plan.means at hv
    cases hv' : p.verdict <;> simp [hv', Verdict.means, JobPlan.whole] at hv ⊢
  · intro f hf
    rw [hplan] at hf
    simp only [JobPlan.whole, List.mem_map] at hf
    obtain ⟨_, _, rfl⟩ := hf
    rfl

/-- **All-refused jobs terminate as `Failed` without splitting** under a sole consumer. -/
theorem all_refused_fails_without_splitting {refused : alloc.vec.Vec RawHash}
    (all : ∀ h ∈ named.val, refusedOf refused.val h = true) :
    stopped named priority options (.Refused (.Torrents refused)) .Sole ⦃ p =>
      p.verdict = .Failed ∧ ∀ f ∈ p.means.fates, f = .failedForGood ⦄ := by
  apply spec_mono (every_plan_without_a_write named priority options (.Refused (.Torrents refused)) .Sole)
  rintro p ⟨hp, _, _⟩
  have hplan : p.means = JobPlan.whole named.val .failed .failedForGood := by
    rw [hp]
    simp only [Stop.means, JobPlan.stopped, Consumer.isSole, ite_true]
    unfold JobPlan.without
    split
    · rename_i hnone
      have hempty : named.val = [] := by
        cases hn : named.val with
        | nil => rfl
        | cons x xs =>
          have h1 := all x (by simp [hn])
          have h2 := hnone x (by simp [hn])
          rw [h1] at h2; simp at h2
      simp [hempty, JobPlan.oneByOne, JobPlan.torrents]
    · rfl
  refine ⟨?_, ?_⟩
  · have hv := congrArg JobPlan.Plan.verdict hplan
    unfold Plan.means at hv
    cases hv' : p.verdict <;> simp [hv', Verdict.means, JobPlan.whole] at hv ⊢
  · intro f hf
    rw [hplan] at hf
    simp only [JobPlan.whole, List.mem_map] at hf
    obtain ⟨_, _, rfl⟩ := hf
    rfl

/-- **Mixed refusal splits deterministically into exactly `[Refused, Rest]`**, both non-empty, strictly smaller
than the job, preserving first-occurrence order, priority, and options. -/
theorem mixed_refusal_splits_into_refused_and_rest {refused : alloc.vec.Vec RawHash}
    (hasRefused : ∃ a ∈ named.val, refusedOf refused.val a = true)
    (hasRest : ∃ b ∈ named.val, refusedOf refused.val b = false) :
    stopped named priority options (.Refused (.Torrents refused)) .Sole ⦃ p =>
      p.options = options ∧
      ∃ children c0 c1, p.verdict = .Done children ∧ children.val = [c0, c1] ∧
        c0.why = .Refused ∧ c1.why = .Rest ∧
        c0.priority = priority ∧ c1.priority = priority ∧
        c0.torrents.val = (JobPlan.torrents named.val).filter (refusedOf refused.val) ∧
        c1.torrents.val = (JobPlan.torrents named.val).filter (fun h => !refusedOf refused.val h) ∧
        0 < c0.torrents.val.length ∧ c0.torrents.val.length < (JobPlan.torrents named.val).length ∧
        0 < c1.torrents.val.length ∧ c1.torrents.val.length < (JobPlan.torrents named.val).length ⦄ := by
  apply spec_mono (every_plan_without_a_write named priority options (.Refused (.Torrents refused)) .Sole)
  rintro p ⟨hp, hopt, hprio⟩
  have hnotnone : ¬ ∀ h ∈ named.val, refusedOf refused.val h = false := by
    intro h; obtain ⟨a, ha, hra⟩ := hasRefused; have := h a ha; rw [hra] at this; simp at this
  have hnotall : ¬ ∀ h ∈ named.val, refusedOf refused.val h = true := by
    intro h; obtain ⟨b, hb, hrb⟩ := hasRest; have := h b hb; rw [hrb] at this; simp at this
  have hplan : p.means =
      { verdict := .done
          [⟨.refused, (JobPlan.torrents named.val).filter (refusedOf refused.val)⟩,
           ⟨.rest, (JobPlan.torrents named.val).filter fun h => !refusedOf refused.val h⟩]
        fates := named.val.map fun h => .inChild (if refusedOf refused.val h then 0 else 1) } := by
    rw [hp]
    simp only [Stop.means, JobPlan.stopped, Consumer.isSole, ite_true, JobPlan.without,
      hnotnone, hnotall, ite_false]
  have hv := congrArg JobPlan.Plan.verdict hplan
  unfold Plan.means at hv
  cases hpv : p.verdict with
  | Again | Leave | Failed => simp [hpv, Verdict.means] at hv
  | Done children =>
    simp only [hpv, Verdict.means, JobPlan.Verdict.done.injEq] at hv
    match hcv : children.val with
    | [] | [_] | _ :: _ :: _ :: _ => simp [hcv] at hv
    | [c0, c1] =>
      simp only [hcv, List.map_cons, List.map_nil, List.cons.injEq, and_true] at hv
      have hw0 : c0.why = .Refused := by
        have := congrArg JobPlan.Child.why hv.1
        cases hw : c0.why <;> simp [Child.means, hw, Why.means] at this ⊢
      have hw1 : c1.why = .Rest := by
        have := congrArg JobPlan.Child.why hv.2
        cases hw : c1.why <;> simp [Child.means, hw, Why.means] at this ⊢
      have ht0 : c0.torrents.val = (JobPlan.torrents named.val).filter (refusedOf refused.val) :=
        congrArg JobPlan.Child.torrents hv.1
      have ht1 : c1.torrents.val = (JobPlan.torrents named.val).filter (fun h => !refusedOf refused.val h) :=
        congrArg JobPlan.Child.torrents hv.2
      have hperm := List.filter_append_perm (refusedOf refused.val) (JobPlan.torrents named.val)
      have hsum := hperm.length_eq
      rw [List.length_append, ← ht0, ← ht1] at hsum
      obtain ⟨a, ha, hra⟩ := hasRefused
      obtain ⟨b, hb, hrb⟩ := hasRest
      have hp0 : 0 < c0.torrents.val.length := by
        rw [ht0]; exact List.length_pos_of_mem (List.mem_filter.2 ⟨JobPlan.mem_torrents.2 ha, hra⟩)
      have hp1 : 0 < c1.torrents.val.length := by
        rw [ht1]; exact List.length_pos_of_mem (List.mem_filter.2 ⟨JobPlan.mem_torrents.2 hb, by simp [hrb]⟩)
      refine ⟨hopt, children, c0, c1, rfl, hcv, hw0, hw1,
        hprio children hpv c0 (by simp [hcv]), hprio children hpv c1 (by simp [hcv]),
        ht0, ht1, hp0, by omega, hp1, by omega⟩

/-- **Whole-job retry and defer stay separate from deterministic splitting:** transient errors, unknown commits,
`NotNow`, and shared-consumer refusals never split or fail for good. -/
theorem whole_job_stops_never_split {consumer : Consumer} (refusal : Refusal) :
    stopped named priority options .Transient consumer ⦃ p =>
        p.verdict = .Again ∧ ∀ f ∈ p.means.fates, f = .inParent ⦄ ∧
      stopped named priority options .Unknown consumer ⦃ p =>
        p.verdict = .Again ∧ ∀ f ∈ p.means.fates, f = .inParent ⦄ ∧
      stopped named priority options .NotNow consumer ⦃ p =>
        p.verdict = .Leave ∧ ∀ f ∈ p.means.fates, f = .inParent ⦄ ∧
      stopped named priority options (.Refused refusal) .Shared ⦃ p =>
        p.verdict = .Leave ∧ ∀ f ∈ p.means.fates, f = .inParent ⦄ := by
  have of_whole (stop : Stop) (c : Consumer) (v : Verdict) (v' : JobPlan.Verdict RawHash)
      (hv : ∀ u : Verdict, u.means = v' → u = v)
      (hspec : JobPlan.stopped named.val c.isSole stop.means = JobPlan.whole named.val v' .inParent) :
      stopped named priority options stop c ⦃ p =>
        p.verdict = v ∧ ∀ f ∈ p.means.fates, f = .inParent ⦄ := by
    apply spec_mono (every_plan_without_a_write named priority options stop c)
    rintro p ⟨hp, _, _⟩
    rw [hspec] at hp
    refine ⟨hv p.verdict (congrArg JobPlan.Plan.verdict hp), fun f hf => ?_⟩
    rw [hp] at hf
    simp only [JobPlan.whole, List.mem_map] at hf
    obtain ⟨_, _, rfl⟩ := hf
    rfl
  refine ⟨?_, ?_, ?_, ?_⟩
  · exact of_whole .Transient consumer .Again .again (fun u hu => by cases u <;> simp [Verdict.means] at hu ⊢) rfl
  · exact of_whole .Unknown consumer .Again .again (fun u hu => by cases u <;> simp [Verdict.means] at hu ⊢) rfl
  · exact of_whole .NotNow consumer .Leave .leave (fun u hu => by cases u <;> simp [Verdict.means] at hu ⊢) rfl
  · exact of_whole (.Refused refusal) .Shared .Leave .leave
      (fun u hu => by cases u <;> simp [Verdict.means] at hu ⊢)
      (by cases refusal <;> rfl)

end bitmagnet_job_plan

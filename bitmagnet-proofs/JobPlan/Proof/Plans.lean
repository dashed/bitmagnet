module
public import JobPlan.Proof.Code
/-! The code gives the plan of the specification after a write. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_job_plan

variable {O : Type}

@[simp] theorem hasFailed_saved : JobPlan.Seen.saved.hasFailed = false := rfl
@[simp] theorem hasFailed_deleted : JobPlan.Seen.deleted.hasFailed = false := rfl
@[simp] theorem hasFailed_gone : JobPlan.Seen.gone.hasFailed = false := rfl
@[simp] theorem hasFailed_changed : JobPlan.Seen.changed.hasFailed = false := rfl
@[simp] theorem hasFailed_missing : JobPlan.Seen.missing.hasFailed = true := rfl
@[simp] theorem hasFailed_failed : JobPlan.Seen.failed.hasFailed = true := rfl

/-- Those that were missing and those that failed are together all that have failed. -/
theorem failed_length (seen : RawHash → JobPlan.Seen) (l : List RawHash) :
    ((l.filter fun h => seen h = .missing) ++ l.filter fun h => seen h = .failed).length =
      (l.filter fun h => (seen h).hasFailed).length := by
  induction l with
  | nil => rfl
  | cons h l ih =>
    rw [List.length_append] at ih ⊢
    cases hs : seen h <;> simp [hs] <;> omega

theorem all_failed {named : List RawHash} (seen : RawHash → JobPlan.Seen) {failed : List RawHash}
    (h : failed = ((JobPlan.torrents named).filter fun h => seen h = .missing) ++
      (JobPlan.torrents named).filter fun h => seen h = .failed) :
    (failed ≠ [] ∧ failed.length = (JobPlan.torrents named).length) ↔
      (named ≠ [] ∧ ∀ h ∈ named, (seen h).hasFailed) := by
  have all : failed.length = (JobPlan.torrents named).length ↔ ∀ h ∈ named, (seen h).hasFailed := by
    rw [h, failed_length, List.length_filter_eq_length_iff]
    simp only [JobPlan.mem_torrents]
  rw [all]
  refine and_congr_left fun every => ?_
  have same := all.2 every
  constructor
  · rintro some_ rfl
    exact some_ (List.eq_nil_of_length_eq_zero (by rw [same]; rfl))
  · rintro some_ rfl
    exact some_ (JobPlan.torrents_eq_nil.1 (List.eq_nil_of_length_eq_zero same.symm))

/-- **After a write** the code gives the plan of the specification. -/
theorem after_write_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) (seen : Slice (RawHash × Seen)) :
    j.after_write seen ⦃ p =>
      p.means = JobPlan.afterWrite named (seenOf seen.val) ∧ p.Keeps j ⦄ := by
  have fits : (JobPlan.torrents named).length ≤ Usize.max := by
    rw [← hj.torrents]; exact j.torrents.property
  have large := max_large
  have least := List.length_filter_le (fun h => (seenOf seen.val h).hasFailed) (JobPlan.torrents named)
  rw [← failed_length, List.length_append] at least
  unfold Job.after_write
  simp only
  apply spec_bind (pick_spec hj seen (what := .Missing) (w := .missing) rfl _ (by simp; omega))
  intro missing hm
  simp only [alloc.vec.Vec.from_val, List.nil_append] at hm
  apply spec_bind (pick_spec hj seen (what := .Failed) (w := .failed) rfl missing (by rw [hm]; omega))
  intro failed hf
  rw [hm] at hf
  apply spec_bind (are_all_spec hj _)
  intro all hall
  have hall : all = decide (named ≠ [] ∧ ∀ h ∈ named, (seenOf seen.val h).hasFailed) := by
    rw [hall]; exact decide_eq_decide.2 (all_failed _ (by simpa [alloc.vec.Vec.deref] using hf))
  unfold JobPlan.afterWrite
  by_cases every : named ≠ [] ∧ ∀ h ∈ named, (seenOf seen.val h).hasFailed
  · rw [hall, decide_eq_true every, ite_eq_left every]
    exact whole_spec hj .Again .InParent (by simp)
  · rw [hall, decide_eq_false every, ite_eq_right every]
    simp only [Bool.false_eq_true, ite_false]
    apply spec_bind (with_spec j _ failed .Failed (by simp; omega))
    rintro first ⟨h1, k1⟩
    simp only [alloc.vec.Vec.from_val, List.map_nil, List.nil_append] at h1
    have size := congrArg List.length h1
    have le := children_length_le [⟨Why.Failed.means, failed.val⟩]
    rw [List.length_map] at size
    simp only [List.length_singleton] at le
    apply spec_bind (pick_spec hj seen (what := .Changed) (w := .changed) rfl _ (by
      have := List.length_filter_le (fun h => seenOf seen.val h = .changed) (JobPlan.torrents named)
      simp; omega))
    intro changed hc
    simp only [alloc.vec.Vec.from_val, List.nil_append] at hc
    apply spec_bind (with_spec j first changed .Changed (by omega))
    rintro both ⟨h2, k2⟩
    rw [h1, children_append] at h2
    -- Where the child of the changed torrents is.
    have place : first.val.length = if ∃ h ∈ named, (seenOf seen.val h).hasFailed then 1 else 0 := by
      have some_ : failed.val = [] ↔ ¬ ∃ h ∈ named, (seenOf seen.val h).hasFailed := by
        rw [← List.length_eq_zero_iff, hf, failed_length, List.length_eq_zero_iff, List.filter_eq_nil_iff]
        simp only [JobPlan.mem_torrents, not_exists, not_and]
      rw [size]
      by_cases none_ : failed.val = []
      · rw [ite_eq_right (some_.1 none_)]; simp [JobPlan.children, none_]
      · rw [ite_eq_left (by simpa using mt some_.2 none_)]; simp [JobPlan.children, none_]
    unfold Job.after_write_loop
    refine spec_bind (fates_of_torrents (fun fates => (j.torrents, j.names, j.priority, j.options, fates)) hj
      (fun h => fateAfter first.val.length (seenOf seen.val h)) ?_ ?_) ?_
    · intro fates i hi length ht
      have : j.names.val.length ≤ Usize.max := j.names.property
      unfold Job.after_write_loop.body
      have more : i < alloc.vec.Vec.len j.names := by scalar_tac
      simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
      step as ⟨n, hn⟩
      have hn : n = j.names.val[i.val] := hn
      subst hn
      step as ⟨h, hh⟩
      apply spec_bind (answer_spec seen h)
      intro s hs
      apply spec_bind (fate_spec s _)
      intro f hf
      step as ⟨next, hnext⟩
      step as ⟨k, hk⟩
      refine ⟨next, k, rfl, hk, ?_⟩
      rw [hnext, List.map_append, List.map_singleton, hf, hs, hh]
      simp
      rfl
    · intro fates i hi
      unfold Job.after_write_loop.body
      have more : ¬ i < alloc.vec.Vec.len j.names := by scalar_tac
      simp only [more, ite_false]
    · rintro _ ⟨fates, rfl, hfates⟩
      unfold Job.into_plan
      refine (spec_ok _).2 ⟨?_, rfl, ?_⟩
      · change JobPlan.Plan.mk (.done (both.val.map Child.means)) (fates.val.map Fate.means) = _
        rw [h2, hfates, hf, hc, place]
        refine congrArg (JobPlan.Plan.mk _) (List.map_congr_left fun h _ => ?_)
        cases seenOf seen.val h <;> rfl
      · rintro _ ⟨⟩
        exact k2 (k1 (by simp))

end bitmagnet_job_plan

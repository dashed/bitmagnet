module
public import JobPlan.Translated
public import JobPlan.Proof.Rules
/-! What the values of the code stand for, and how a job is read: each torrent once, and what each name means. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_job_plan

/-- 20 bytes, as the code has them. -/
abbrev RawHash := Array U8 20#usize

/-! ## What the values of the Rust code stand for -/

def Seen.means : Seen → JobPlan.Seen
  | .Saved => .saved
  | .Deleted => .deleted
  | .Gone => .gone
  | .Changed => .changed
  | .Missing => .missing
  | .Failed => .failed

def Why.means : Why → JobPlan.Why
  | .Failed => .failed
  | .Changed => .changed
  | .Refused => .refused
  | .Rest => .rest
  | .Single => .single

def Child.means (c : Child) : JobPlan.Child RawHash := ⟨c.why.means, c.torrents.val⟩

def Verdict.means : Verdict → JobPlan.Verdict RawHash
  | .Done children => .done (children.val.map Child.means)
  | .Again => .again
  | .Leave => .leave
  | .Failed => .failed

def Fate.means : Fate → JobPlan.Fate
  | .Saved => .saved
  | .Deleted => .deleted
  | .Gone => .gone
  | .InChild child => .inChild child.val
  | .InParent => .inParent
  | .FailedForGood => .failedForGood

variable {O : Type}

def Plan.means (p : Plan O) : JobPlan.Plan RawHash := ⟨p.verdict.means, p.fates.val.map Fate.means⟩

/-- The job of the code is the one that names these torrents. -/
structure Job.Shows (j : Job O) (named : List RawHash) : Prop where
  torrents : j.torrents.val = JobPlan.torrents named
  names : j.names.val.map UScalar.val = named.map (JobPlan.indexOf (JobPlan.torrents named))

/-! ## Finding a torrent -/

theorem is_same_spec (a b : RawHash) : is_same a b ⦃ r => r = decide (a = b) ⦄ := by
  unfold is_same is_same_loop
  apply loop.spec_decr_nat (fun i => 20 - i.val)
    (fun i => i.val ≤ 20 ∧ ∀ j, ∀ hj : j < 20, j < i.val →
      a.val[j]'(by simp; omega) = b.val[j]'(by simp; omega))
  · rintro i ⟨top, same⟩
    unfold is_same_loop.body
    by_cases more : i < 20#usize
    · have hi : i.val < 20 := by scalar_tac
      simp only [more, ite_true]
      step as ⟨x, hx⟩
      step as ⟨y, hy⟩
      by_cases differ : x = y
      · simp only [differ, bne_self_eq_false, Bool.false_eq_true, ite_false]
        step as ⟨next, hnext⟩
        refine ⟨by scalar_tac, fun j hj below => ?_, by scalar_tac⟩
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : j < i.val + 1) with h | rfl
        · exact same j hj h
        · rw [← hx, ← hy, differ]
      · simp only [bne_iff_ne, ne_eq, differ, not_false_eq_true, ite_true, spec_ok]
        symm; rw [decide_eq_false_iff_not]
        rintro rfl
        exact differ (by rw [hx, hy])
    · simp only [more, ite_false, spec_ok]
      symm; rw [decide_eq_true_eq, Std.Array.eq_iff]
      apply List.ext_getElem (by simp)
      intro j h1 _
      have hj : j < 20 := by simpa using h1
      exact same j hj (by scalar_tac)
  · exact ⟨by scalar_tac, fun j _ h => by scalar_tac⟩

theorem take_succ_eq {α : Type} {l : List α} {i : Nat} (hi : i < l.length) :
    l.take (i + 1) = l.take i ++ [l[i]] := by
  rw [List.take_add_one, List.getElem?_eq_getElem hi]; rfl

theorem find_spec (torrents : Slice RawHash) (hash : RawHash) :
    find torrents hash ⦃ i => i.val = JobPlan.indexOf torrents.val hash ⦄ := by
  unfold find find_loop
  apply loop.spec_decr_nat (fun i => torrents.val.length - i.val)
    (fun i => i.val ≤ torrents.val.length ∧ hash ∉ torrents.val.take i.val)
  · rintro i ⟨top, before⟩
    unfold find_loop.body
    simp only
    by_cases more : i < Slice.len torrents
    · have hi : i.val < torrents.val.length := by scalar_tac
      simp only [more, ite_true]
      step as ⟨x, hx⟩
      apply spec_bind (is_same_spec x hash)
      rintro same rfl
      by_cases h : x = hash
      · simp only [h, decide_true, ite_true, spec_ok]
        exact (JobPlan.indexOf_first hi (by rw [← hx, h]) before).symm
      · simp only [h, decide_false, Bool.false_eq_true, ite_false]
        step as ⟨next, hnext⟩
        refine ⟨by scalar_tac, ?_, by scalar_tac⟩
        rw [hnext, take_succ_eq hi, List.mem_append, List.mem_singleton]
        rintro (h' | h')
        · exact before h'
        · exact h (by rw [hx, h'])
    · have hi : i.val = torrents.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      rw [hi, List.take_length] at before
      rw [hi, JobPlan.indexOf_absent before]
  · exact ⟨by scalar_tac, by simp⟩

/-- Adding one element only if something holds. -/
theorem push_if {α : Type} (p : Prop) [Decidable p] (list : alloc.vec.Vec α) (x : α)
    (room : p → list.val.length < Usize.max) :
    (if p then alloc.vec.Vec.push list x else ok list) ⦃ r => r.val = list.val ++ if p then [x] else [] ⦄ := by
  by_cases h : p
  · simp only [h, ite_true]
    exact alloc.vec.Vec.push_spec list x (room h)
  · simp only [h, ite_false, spec_ok, List.append_nil]

/-! ## Reading a job -/

/-- What was read so far keeps its place when a torrent is added. -/
theorem indexOf_snoc {l : List RawHash} (x : RawHash) :
    l.map (JobPlan.indexOf (JobPlan.torrents (l ++ [x]))) = l.map (JobPlan.indexOf (JobPlan.torrents l)) := by
  apply List.map_congr_left
  intro h hh
  rw [JobPlan.torrents_snoc]
  split
  · rfl
  · exact JobPlan.indexOf_snoc_old (JobPlan.mem_torrents.2 hh) x

theorem new_spec (named : Slice RawHash) (priority : I32) (options : O) :
    Job.new named priority options ⦃ j =>
      j.Shows named.val ∧ j.priority = priority ∧ j.options = options ⦄ := by
  unfold Job.new Job.new_loop
  have fits : named.val.length ≤ Usize.max := named.property
  apply spec_bind (Pₘ := fun x : alloc.vec.Vec RawHash × alloc.vec.Vec Usize =>
    x.1.val = JobPlan.torrents named.val ∧
      x.2.val.map UScalar.val = named.val.map (JobPlan.indexOf (JobPlan.torrents named.val)))
  · apply loop.spec_decr_nat (fun x => named.val.length - x.2.2.val)
      (fun x => x.2.2.val ≤ named.val.length ∧
        x.1.val = JobPlan.torrents (named.val.take x.2.2.val) ∧
        x.2.1.val.map UScalar.val =
          (named.val.take x.2.2.val).map (JobPlan.indexOf (JobPlan.torrents (named.val.take x.2.2.val))))
    · rintro ⟨torrents, names, i⟩ ⟨top, ht, hn⟩
      simp only at top ht hn ⊢
      unfold Job.new_loop.body
      simp only
      by_cases more : i < Slice.len named
      · have hi : i.val < named.val.length := by scalar_tac
        have few := JobPlan.length_torrents_le (named.val.take i.val)
        rw [← ht, List.length_take] at few
        have many : names.val.length = i.val := by
          have := congrArg List.length hn
          simp only [List.length_map, List.length_take] at this; omega
        simp only [more, ite_true]
        step as ⟨x, hx⟩
        apply spec_bind (find_spec _ x)
        intro at_ hat
        have hat : at_.val = JobPlan.indexOf torrents.val x := by simpa [alloc.vec.Vec.deref] using hat
        have next_ := take_succ_eq hi
        rw [← hx] at next_
        apply spec_bind (push_if (at_ = alloc.vec.Vec.len torrents) torrents x fun _ => by omega)
        intro torrents' ht'
        step as ⟨names', hn'⟩
        step as ⟨j, hj⟩
        by_cases new : at_ = alloc.vec.Vec.len torrents
        · have absent : x ∉ named.val.take i.val := by
            rw [← JobPlan.mem_torrents, ← ht]
            intro h
            have := JobPlan.indexOf_lt.2 h
            have : at_.val = torrents.val.length := by rw [new]; simp
            omega
          refine ⟨by scalar_tac, ?_, ?_, by scalar_tac⟩
          · rw [ht', ite_eq_left new, hj, next_, JobPlan.torrents_snoc, ite_eq_right absent, ht]
          · rw [hn', hj, next_, List.map_append, List.map_append, indexOf_snoc, ← hn]
            congr 1
            rw [JobPlan.torrents_snoc, ite_eq_right absent, ← ht]
            have : x ∉ torrents.val := by rw [ht, JobPlan.mem_torrents]; exact absent
            simp [new, JobPlan.indexOf_snoc_new this]
        · have there : x ∈ named.val.take i.val := by
            rw [← JobPlan.mem_torrents, ← ht]
            by_contra h
            exact new (UScalar.eq_of_val_eq (by rw [hat, JobPlan.indexOf_absent h]; simp))
          refine ⟨by scalar_tac, ?_, ?_, by scalar_tac⟩
          · rw [ht', ite_eq_right new, List.append_nil, hj, next_, JobPlan.torrents_snoc, ite_eq_left there, ht]
          · rw [hn', hj, next_, List.map_append, List.map_append, indexOf_snoc, ← hn]
            congr 1
            rw [JobPlan.torrents_snoc, ite_eq_left there, ← ht]
            simp [hat]
      · have hi : i.val = named.val.length := by scalar_tac
        simp only [more, ite_false, spec_ok]
        rw [hi, List.take_length] at ht hn
        exact ⟨ht, hn⟩
    · exact ⟨by scalar_tac, by simp [JobPlan.torrents], by simp⟩
  · rintro ⟨torrents, names⟩ ⟨ht, hn⟩
    exact (spec_ok _).2 ⟨⟨ht, hn⟩, rfl, rfl⟩

theorem torrents_spec {j : Job O} {named : List RawHash} (h : j.Shows named) :
    j.torrents.val = JobPlan.torrents named := h.torrents

end bitmagnet_job_plan

module
public import JobPlan.Proof.Code
/-! The code gives the plan of the specification if nothing was written. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_job_plan

variable {O : Type}

def Consumer.isSole : Consumer → Bool
  | .Sole => true
  | .Shared => false

def Stop.means : Stop → JobPlan.Stop RawHash
  | .Transient => .transient
  | .Unknown => .unknown
  | .NotNow => .notNow
  | .Refused .Payload => .refused .payload
  | .Refused (.Torrents refused) => .refused (.torrents (refusedOf refused.val))
  | .Refused .Unnamed => .refused .unnamed

theorem alone_spec (h : RawHash) : alone h ⦃ r => r.val = [h] ⦄ := by
  have large := max_large
  unfold alone
  apply spec_mono (alloc.vec.Vec.push_spec _ h (by simp; omega))
  intro r hr; rw [hr]; simp

theorem one_by_one_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) :
    j.one_by_one ⦃ p => p.means = JobPlan.oneByOne named ∧ p.Keeps j ⦄ := by
  have fits : j.torrents.val.length ≤ Usize.max := j.torrents.property
  unfold Job.one_by_one JobPlan.oneByOne
  simp only
  by_cases few : alloc.vec.Vec.len j.torrents < 2#usize
  · have : (JobPlan.torrents named).length < 2 := by rw [← hj.torrents]; scalar_tac
    simp only [few, ite_true]
    rw [ite_eq_left this]
    exact whole_spec hj .Failed .FailedForGood (by simp)
  · have : ¬ (JobPlan.torrents named).length < 2 := by rw [← hj.torrents]; scalar_tac
    simp only [few, ite_false]
    rw [ite_eq_right this]
    apply spec_bind (Pₘ := fun r : alloc.vec.Vec Child =>
      r.val.map Child.means = j.torrents.val.map (fun h => ⟨.single, [h]⟩) ∧
        ∀ c ∈ r.val, c.priority = j.priority)
    · unfold Job.one_by_one_loop0
      apply loop.spec_decr_nat (fun x => j.torrents.val.length - x.2.val)
        (fun x => x.2.val ≤ j.torrents.val.length ∧
          x.1.val.map Child.means = (j.torrents.val.take x.2.val).map (fun h => ⟨.single, [h]⟩) ∧
          ∀ c ∈ x.1.val, c.priority = j.priority)
      · rintro ⟨children, i⟩ ⟨top, sofar, same⟩
        simp only at top sofar same ⊢
        unfold Job.one_by_one_loop0.body
        simp only
        by_cases more : i < alloc.vec.Vec.len j.torrents
        · have hi : i.val < j.torrents.val.length := by scalar_tac
          have size := congrArg List.length sofar
          simp only [List.length_map, List.length_take] at size
          simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
          step as ⟨x, hx⟩
          apply spec_bind (alone_spec x)
          intro a ha
          apply spec_bind (with_spec j children a .Single (by omega))
          rintro next ⟨hn, kn⟩
          step as ⟨k, hk⟩
          refine ⟨by omega, ?_, kn same, by omega⟩
          rw [hn, sofar, hk, take_succ_eq hi, List.map_append, ha, hx]
          simp [JobPlan.children, Why.means]
        · have hi : i.val = j.torrents.val.length := by scalar_tac
          simp only [more, ite_false, spec_ok]
          rw [hi, List.take_length] at sofar
          exact ⟨sofar, same⟩
      · exact ⟨by simp, by simp, by simp⟩
    · rintro children ⟨hc, kc⟩
      unfold Job.one_by_one_loop1
      refine spec_bind (fates_spec (fun fates => fates) j.names (fun n => .inChild n) ?_ ?_) ?_
      · intro fates i hi length
        have : j.names.val.length ≤ Usize.max := j.names.property
        unfold Job.one_by_one_loop1.body
        have more : i < alloc.vec.Vec.len j.names := by scalar_tac
        simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
        step as ⟨n, hn⟩
        step as ⟨next, hnext⟩
        step as ⟨k, hk⟩
        refine ⟨next, k, rfl, hk, ?_⟩
        rw [hnext, List.map_append, List.map_singleton, ← hn]; rfl
      · intro fates i hi
        unfold Job.one_by_one_loop1.body
        have more : ¬ i < alloc.vec.Vec.len j.names := by scalar_tac
        simp only [more, ite_false]
      · rintro fates ⟨same, eq, hfates⟩
        have eq : same = fates := eq.symm
        rw [eq] at hfates
        unfold Job.into_plan
        refine (spec_ok _).2 ⟨?_, rfl, ?_⟩
        · change JobPlan.Plan.mk (.done (children.val.map Child.means)) (fates.val.map Fate.means) = _
          rw [hc, hfates, names_mean hj, hj.torrents]
          rfl
        · rintro _ ⟨⟩
          exact kc

theorem beside_refused_spec (b : Bool) :
    fate_beside_refused b ⦃ f => f.means = .inChild (if b then 0 else 1) ⦄ := by
  unfold fate_beside_refused
  cases b <;> simp [spec_ok, Fate.means]

theorem without_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) (refused : Slice RawHash) :
    j.without refused ⦃ p =>
      p.means = JobPlan.without named (refusedOf refused.val) ∧ p.Keeps j ⦄ := by
  have large := max_large
  unfold Job.without JobPlan.without
  generalize hr : refusedOf refused.val = r
  apply spec_bind (pick_refused_spec hj refused true)
  intro apart ha
  have ha : apart.val = (JobPlan.torrents named).filter r := by rw [ha, hr]; simp
  step as ⟨b, hb⟩
  have none_ : apart.val = [] ↔ ∀ h ∈ named, r h = false := by
    rw [ha, List.filter_eq_nil_iff]; simp [JobPlan.mem_torrents]
  by_cases empty : apart.val = []
  · have : b = true := by rw [hb]; simp [empty]
    simp only [this, ite_true]
    rw [ite_eq_left (none_.1 empty)]
    exact one_by_one_spec hj
  have : b = false := by rw [← Bool.not_eq_true, hb]; simpa using empty
  simp only [this, Bool.false_eq_true, ite_false]
  rw [ite_eq_right (mt none_.2 empty)]
  apply spec_bind (are_all_spec hj _)
  intro all hall
  have every : (apart.val ≠ [] ∧ apart.val.length = (JobPlan.torrents named).length) ↔ ∀ h ∈ named, r h := by
    rw [ha, List.length_filter_eq_length_iff] at *
    simp only [JobPlan.mem_torrents]
    exact ⟨fun h => h.2, fun h => ⟨empty, h⟩⟩
  have hall : all = decide (∀ h ∈ named, r h) := by
    rw [hall]; refine decide_eq_decide.2 (Iff.trans ?_ every); simp [alloc.vec.Vec.deref]
  by_cases whole_ : ∀ h ∈ named, r h
  · rw [hall, decide_eq_true whole_, ite_eq_left whole_]
    exact whole_spec hj .Failed .FailedForGood (by simp)
  rw [hall, decide_eq_false whole_, ite_eq_right whole_]
  simp only [Bool.false_eq_true, ite_false]
  apply spec_bind (pick_refused_spec hj refused false)
  intro rest hrest
  have hrest : rest.val = (JobPlan.torrents named).filter fun h => !r h := by rw [hrest, hr]; simp
  have some_ : rest.val ≠ [] := by
    rw [hrest]
    simp only [not_forall, Bool.not_eq_true] at whole_
    obtain ⟨h, hh, hs⟩ := whole_
    exact List.ne_nil_of_mem (List.mem_filter.2 ⟨JobPlan.mem_torrents.2 hh, by simp [hs]⟩)
  apply spec_bind (with_spec j _ apart .Refused (by simp; omega))
  rintro first ⟨h1, k1⟩
  simp only [alloc.vec.Vec.from_val, List.map_nil, List.nil_append] at h1
  have size := congrArg List.length h1
  have le := children_length_le [⟨Why.Refused.means, apart.val⟩]
  rw [List.length_map] at size
  simp only [List.length_singleton] at le
  apply spec_bind (with_spec j first rest .Rest (by omega))
  rintro both ⟨h2, k2⟩
  rw [h1, children_append] at h2
  have two : JobPlan.children [⟨Why.Refused.means, apart.val⟩, ⟨Why.Rest.means, rest.val⟩] =
      [⟨.refused, apart.val⟩, ⟨.rest, rest.val⟩] := by
    simp [JobPlan.children, empty, some_, Why.means]
  rw [two, ha, hrest] at h2
  unfold Job.without_loop
  refine spec_bind (fates_of_torrents (fun fates => (j.torrents, j.names, j.priority, j.options, fates)) hj
    (fun h => .inChild (if r h then 0 else 1)) ?_ ?_) ?_
  · intro fates i hi length ht
    have : j.names.val.length ≤ Usize.max := j.names.property
    unfold Job.without_loop.body
    have more : i < alloc.vec.Vec.len j.names := by scalar_tac
    simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
    step as ⟨n, hn⟩
    have hn : n = j.names.val[i.val] := hn
    subst hn
    step as ⟨h, hh⟩
    apply spec_bind (is_refused_spec refused h)
    intro s hs
    apply spec_bind (beside_refused_spec s)
    intro f hf
    step as ⟨next, hnext⟩
    step as ⟨k, hk⟩
    refine ⟨next, k, rfl, hk, ?_⟩
    rw [hnext, List.map_append, List.map_singleton, hf, hs, hh, hr]
    rfl
  · intro fates i hi
    unfold Job.without_loop.body
    have more : ¬ i < alloc.vec.Vec.len j.names := by scalar_tac
    simp only [more, ite_false]
  · rintro _ ⟨fates, rfl, hfates⟩
    unfold Job.into_plan
    refine (spec_ok _).2 ⟨?_, rfl, ?_⟩
    · change JobPlan.Plan.mk (.done (both.val.map Child.means)) (fates.val.map Fate.means) = _
      rw [h2, hfates]
    · rintro _ ⟨⟩
      exact k2 (k1 (by simp))

/-- **If nothing was written** the code gives the plan of the specification. -/
theorem stopped_spec {j : Job O} {named : List RawHash} (hj : j.Shows named) (stop : Stop)
    (consumer : Consumer) :
    j.stopped stop consumer ⦃ p =>
      p.means = JobPlan.stopped named consumer.isSole stop.means ∧ p.Keeps j ⦄ := by
  have whole (v : Verdict) (f : Fate) (h : ∀ children, v ≠ .Done children) := whole_spec hj v f h
  unfold Job.stopped
  cases stop with
  | Transient => exact whole .Again .InParent (by simp)
  | Unknown => exact whole .Again .InParent (by simp)
  | NotNow => exact whole .Leave .InParent (by simp)
  | Refused refusal =>
    cases consumer with
    | Shared => cases refusal <;> exact whole .Leave .InParent (by simp)
    | Sole =>
      unfold Job.refused
      cases refusal with
      | Payload => exact whole .Failed .FailedForGood (by simp)
      | Torrents refused =>
        change j.without (alloc.vec.Vec.deref refused) ⦃ _ ⦄
        refine spec_mono (without_spec hj _) fun p ⟨h, k⟩ => ⟨?_, k⟩
        rw [h]
        simp [Stop.means, JobPlan.stopped, Consumer.isSole, alloc.vec.Vec.deref]
      | Unnamed => exact one_by_one_spec hj

end bitmagnet_job_plan

module
public import SavePlan.Spec
/-! The promises of `Spec.lean`, about the rule there. Nothing here is about the code. -/

@[expose] public section

namespace Bitmagnet.SavePlan

theorem from_the_end {α : Type} {P : List α → Prop} (nil : P []) (add : ∀ l x, P l → P (l ++ [x])) (l : List α) :
    P l := by
  have h : ∀ r : List α, P r.reverse := by
    intro r
    induction r with
    | nil => exact nil
    | cons x r ih => rw [List.reverse_cons]; exact add _ _ ih
  rw [← l.reverse_reverse]; exact h _

theorem judge_append (finds : List Find) (f : Find) :
    judge (finds ++ [f]) = judge finds ++ [(f, f.verdict (judge finds))] := by
  simp [judge, List.foldl_append]

theorem saved_append (finds : List Find) (f : Find) :
    saved (finds ++ [f]) = saved finds ++ if f.verdict (judge finds) = .save then [f] else [] := by
  simp only [saved, judge_append, List.filter_append, List.map_append]
  split <;> simp_all

theorem same_symm (f g : Find) : f.isSameTorrent g = g.isSameTorrent f := by
  simp only [Find.isSameTorrent]
  apply decide_eq_decide.2
  constructor <;> (rintro ⟨a, b, c, d⟩; exact ⟨b, a, d ▸ c, d.symm⟩)

/-- What each verdict says about the finds before. -/
theorem verdict_cases (f : Find) (before : Before) :
    (f.verdict before = .hasAnotherName ∧ (f.isStoredElsewhere = true ∨
      ∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ f.isSameTorrent g.1 = true ∧ g.1.name ≠ f.name)) ∨
    (f.verdict before = .again ∧ ∃ g ∈ before, g.2 ≠ .hasAnotherName ∧ g.1.name = f.name) ∨
    ((f.verdict before = .save ∧ f.isItsMetadata = true ∨ f.verdict before = .wrongMetadata ∧ f.isItsMetadata = false) ∧
      f.isStoredElsewhere = false ∧
      ∀ g ∈ before, g.2 ≠ .hasAnotherName → g.1.name ≠ f.name ∧ f.isSameTorrent g.1 = false) := by
  simp only [Find.verdict]
  split
  · rename_i h
    refine .inl ⟨rfl, h.imp id fun h => ?_⟩
    obtain ⟨g, hg, hs⟩ := List.any_eq_true.1 h
    have hg := List.mem_filter.1 hg
    have hs := of_decide_eq_true hs
    exact ⟨g, hg.1, of_decide_eq_true hg.2, hs⟩
  · rename_i h1
    split
    · rename_i h
      refine .inr (.inl ⟨rfl, ?_⟩)
      obtain ⟨g, hg, hs⟩ := List.any_eq_true.1 h
      have hg := List.mem_filter.1 hg
      exact ⟨g, hg.1, of_decide_eq_true hg.2, of_decide_eq_true hs⟩
    · rename_i h2
      refine .inr (.inr ⟨?_, by simpa using fun h => h1 (.inl h), fun g hg hc => ?_⟩)
      · split <;> simp_all
      · have hg : g ∈ before.filter fun g => decide (g.2 ≠ .hasAnotherName) :=
          List.mem_filter.2 ⟨hg, decide_eq_true hc⟩
        have n : g.1.name ≠ f.name := fun e => h2 (List.any_eq_true.2 ⟨g, hg, decide_eq_true e⟩)
        refine ⟨n, ?_⟩
        cases hs : f.isSameTorrent g.1 with
        | false => rfl
        | true => exact absurd (.inr (List.any_eq_true.2 ⟨g, hg, decide_eq_true ⟨hs, n⟩⟩)) h1

theorem each_has_a_verdict : EachHasAVerdict := by
  intro finds
  induction finds using from_the_end with
  | nil => rfl
  | add l f ih => rw [judge_append, List.map_append, ih]; rfl

theorem mem_saved {f : Find} {finds : List Find} : f ∈ saved finds ↔ (f, .save) ∈ judge finds := by
  simp only [saved, List.mem_map, List.mem_filter]
  constructor
  · rintro ⟨⟨g, v⟩, ⟨h, hv⟩, rfl⟩
    have hv : v = .save := of_decide_eq_true hv
    exact hv ▸ h
  · intro h; exact ⟨_, ⟨h, by simp⟩, rfl⟩

theorem none_twice : NoneTwice := by
  intro finds
  induction finds using from_the_end with
  | nil => exact List.Pairwise.nil
  | add l f ih =>
    rw [saved_append]
    split
    · rename_i hv
      refine List.pairwise_append.2 ⟨ih, List.pairwise_singleton _ _, fun g hg f' hf => ?_⟩
      cases List.mem_singleton.1 hf
      rcases verdict_cases f (judge l) with ⟨h, _⟩ | ⟨h, _⟩ | ⟨_, _, h⟩
      · rw [hv] at h; cases h
      · rw [hv] at h; cases h
      · have := h _ (mem_saved.1 hg) (by simp)
        exact ⟨this.1, by rw [same_symm, this.2]; simp⟩
    · simpa using ih

theorem saved_is_right : SavedIsRight := by
  intro finds
  induction finds using from_the_end with
  | nil => intro f hf; cases hf
  | add l f ih =>
    intro g hg
    rw [saved_append] at hg
    rcases List.mem_append.1 hg with hg | hg
    · exact ih g hg
    · split at hg
      · rename_i hv
        cases List.mem_singleton.1 hg
        rcases verdict_cases f (judge l) with ⟨h, _⟩ | ⟨h, _⟩ | ⟨h, he, _⟩
        · rw [hv] at h; cases h
        · rw [hv] at h; cases h
        · refine ⟨?_, by rw [he]; simp⟩
          rcases h with ⟨_, h⟩ | ⟨h, _⟩
          · exact h
          · rw [hv] at h; cases h
      · cases hg

/-- Whatever counts for later finds has its name saved. -/
theorem what_counts_is_saved (finds : List Find) (right : ∀ f ∈ finds, f.isItsMetadata = true) :
    ∀ g ∈ judge finds, g.2 ≠ .hasAnotherName → ∃ s ∈ saved finds, s.name = g.1.name := by
  induction finds using from_the_end with
  | nil => intro g hg; cases hg
  | add l f ih =>
    have ih := ih fun f hf => right f (List.mem_append_left _ hf)
    have more {n : Name} : (∃ s ∈ saved l, s.name = n) → ∃ s ∈ saved (l ++ [f]), s.name = n :=
      fun ⟨s, hs, e⟩ => ⟨s, by rw [saved_append]; exact List.mem_append_left _ hs, e⟩
    intro g hg hc
    rw [judge_append] at hg
    rcases List.mem_append.1 hg with hg | hg
    · exact more (ih g hg hc)
    · cases List.mem_singleton.1 hg
      rcases verdict_cases f (judge l) with ⟨h, _⟩ | ⟨_, g, hg, hc, e⟩ | ⟨h | h, _⟩
      · exact absurd h hc
      · exact more (by rw [← e]; exact ih g hg hc)
      · exact ⟨f, by rw [saved_append, ite_eq_left h.1]; exact List.mem_append_right _ (List.mem_singleton.2 rfl), rfl⟩
      · have := right f (List.mem_append_right _ (List.mem_singleton.2 rfl))
        rw [h.2] at this; cases this

theorem judged_is_found {g : Find × Verdict} {finds : List Find} (h : g ∈ judge finds) : g.1 ∈ finds := by
  have := List.mem_map_of_mem (f := Prod.fst) h
  rwa [each_has_a_verdict finds] at this

theorem nothing_is_lost : NothingIsLost := by
  intro finds right
  induction finds using from_the_end with
  | nil => intro f hf; cases hf
  | add l f ih =>
    have counts := what_counts_is_saved _ right
    have ih := ih fun f hf => right f (List.mem_append_left _ hf)
    have before {g : Find × Verdict} (hg : g ∈ judge l) : g ∈ judge (l ++ [f]) := by
      rw [judge_append]; exact List.mem_append_left _ hg
    intro g hg
    rcases List.mem_append.1 hg with hg | hg
    · refine (ih g hg).imp id fun ⟨s, hs, h⟩ => ⟨s, by rw [saved_append]; exact List.mem_append_left _ hs, ?_⟩
      exact h.imp id fun ⟨h, hh, e⟩ => ⟨h, List.mem_append_left _ hh, e⟩
    · cases List.mem_singleton.1 hg
      rcases verdict_cases f (judge l) with ⟨_, h | ⟨g, hg, hc, hs, _⟩⟩ | ⟨_, g, hg, hc, e⟩ | ⟨h | h, _⟩
      · exact .inl h
      · obtain ⟨s, hs', e⟩ := counts g (before hg) hc
        exact .inr ⟨s, hs', .inr ⟨g.1, List.mem_append_left _ (judged_is_found hg), e.symm, hs⟩⟩
      · obtain ⟨s, hs, e'⟩ := counts g (before hg) hc
        exact .inr ⟨s, hs, .inl (e'.trans e)⟩
      · exact .inr ⟨f, by rw [saved_append, ite_eq_left h.1]; exact List.mem_append_right _ (List.mem_singleton.2 rfl), .inl rfl⟩
      · have := right f (List.mem_append_right _ (List.mem_singleton.2 rfl))
        rw [h.2] at this; cases this

theorem chunks_are_right (α : Type) : ChunksAreRight α := by
  intro atMost rows
  induction rows using chunks.induct atMost with
  | case1 => rw [chunks]; exact ⟨rfl, fun c hc => by cases hc⟩
  | case2 x rows ih =>
    rw [chunks]
    refine ⟨by rw [List.flatten_cons, ih.1, List.take_append_drop], fun c hc => ?_⟩
    rcases List.mem_cons.1 hc with rfl | hc
    · simp only [List.length_take, List.length_cons]; omega
    · exact ih.2 c hc

def nearer (n : Name) : Option Name → Option Name
  | none => some n
  | some old => if n < old then some n else some old

theorem LeastName.one_more {rows : List (Full × Name)} {key : Full} {old : Option Name}
    (h : LeastName rows key old) (n : Name) :
    LeastName ((key, n) :: rows) key (nearer n old) := by
  cases old with
  | none =>
    rw [nearer, LeastName]
    refine ⟨.head _, fun m hm => ?_⟩
    rcases List.mem_cons.mp hm with e | earlier
    · have eq : m = n := congrArg Prod.snd e
      rw [eq]; exact List.le_refl n
    · exact False.elim (h m earlier)
  | some old =>
    rw [LeastName] at h
    rw [nearer]
    by_cases smaller : n < old
    · rw [ite_eq_left smaller, LeastName]
      refine ⟨.head _, fun m hm => ?_⟩
      rcases List.mem_cons.mp hm with e | earlier
      · have eq : m = n := congrArg Prod.snd e
        rw [eq]; exact List.le_refl n
      · exact List.le_trans (List.le_of_lt smaller) (h.2 m earlier)
    · rw [ite_eq_right smaller, LeastName]
      refine ⟨.tail _ h.1, fun m hm => ?_⟩
      rcases List.mem_cons.mp hm with e | earlier
      · have eq : m = n := congrArg Prod.snd e
        rw [eq]; exact List.not_lt.mp smaller
      · exact h.2 m earlier

theorem LeastName.other {rows : List (Full × Name)} {key full : Full} {old : Option Name}
    (h : LeastName rows key old) (ne : key ≠ full) (n : Name) :
    LeastName ((full, n) :: rows) key old := by
  cases old <;> simpa [LeastName, ne] using h

theorem Resolves.more {q : List Full} {seen : List (Full × Name)} {xs : List (Full × Option Name)}
    (h : Resolves q seen xs) (unique : q.Nodup) (i : Nat) (hi : i < xs.length) (n : Name) :
    Resolves q ((xs[i].1, n) :: seen) (xs.set i (xs[i].1, nearer n xs[i].2)) := by
  have within : i < (xs.map Prod.fst).length := by simpa using hi
  constructor
  · rw [List.map_set]
    apply Eq.trans _ h.1
    simpa only [List.getElem_map] using List.set_getElem_self within
  · intro p hp
    obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hp
    have hj' : j < xs.length := by simpa using hj
    by_cases same : i = j
    · subst j
      rw [List.getElem_set_self]
      exact LeastName.one_more (h.2 _ (List.getElem_mem hi)) n
    · rw [List.getElem_set_ne same]
      refine LeastName.other (h.2 _ (List.getElem_mem hj')) ?_ n
      intro eq
      have nd : (xs.map Prod.fst).Nodup := by rw [h.1]; exact unique
      apply same
      exact nd.eq_of_getElem_eq within (by simpa using hj' : j < (xs.map Prod.fst).length)
        (by simpa only [List.getElem_map] using eq.symm)

theorem Resolves.reverse {q : List Full} {seen : List (Full × Name)} {xs : List (Full × Option Name)}
    (h : Resolves q seen.reverse xs) : Resolves q seen xs := by
  refine ⟨h.1, ?_⟩
  rintro ⟨k, opt⟩ member
  cases opt <;> simpa [LeastName] using h.2 _ member

end Bitmagnet.SavePlan

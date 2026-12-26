module
public import Unchanged.Proof.Rounds
/-! How the code begins: each torrent once, with the version that is named first. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace Bitmagnet.Unchanged

variable {Hash Text : Type} [DecidableEq Hash] [DecidableEq Text]

omit [DecidableEq Text] in
theorem once_snoc (l : List (Hash × Version Text)) (x : Hash × Version Text) :
    once (l ++ [x]) = if x.1 ∈ l.map Prod.fst then once l else once l ++ [x] := by
  induction l with
  | nil => simp [once]
  | cons y l ih =>
    simp only [List.cons_append, once, ih, List.map_cons, List.mem_cons]
    by_cases there : x.1 ∈ l.map Prod.fst
    · simp only [there, ite_true, or_true]
    · rw [ite_eq_right there]
      by_cases same : x.1 = y.1 <;> simp [there, same, List.filter_append]

omit [DecidableEq Text] in
theorem mem_once {l : List (Hash × Version Text)} {h : Hash} :
    h ∈ (once l).map Prod.fst ↔ h ∈ l.map Prod.fst := by
  induction l with
  | nil => simp [once]
  | cons y l ih =>
    simp only [List.mem_map, once, List.mem_cons, List.mem_filter] at ih ⊢
    constructor
    · rintro ⟨z, rfl | ⟨hz, _⟩, rfl⟩
      · exact ⟨z, .inl rfl, rfl⟩
      · obtain ⟨w, hw, same⟩ := ih.1 ⟨z, hz, rfl⟩; exact ⟨w, .inr hw, same⟩
    · rintro ⟨z, rfl | hz, rfl⟩
      · exact ⟨z, .inl rfl, rfl⟩
      · by_cases same : z.1 = y.1
        · exact ⟨y, .inl rfl, same.symm⟩
        · obtain ⟨w, hw, eq⟩ := ih.2 ⟨z, hz, rfl⟩
          exact ⟨w, .inr ⟨hw, by simpa [eq] using same⟩, eq⟩

omit [DecidableEq Text] in
theorem nodup_once (l : List (Hash × Version Text)) : ((once l).map Prod.fst).Nodup := by
  induction l with
  | nil => simp [once]
  | cons y l ih =>
    simp only [once, List.map_cons, List.nodup_cons]
    refine ⟨?_, ?_⟩
    · simp only [List.mem_map, List.mem_filter, not_exists, not_and]
      rintro z ⟨_, other⟩ same
      simp [same] at other
    · exact ih.sublist (List.filter_sublist.map _)

omit [DecidableEq Text] in
/-- Every version that is compared is one that was read. -/
theorem once_subset (l : List (Hash × Version Text)) : once l ⊆ l := by
  induction l with
  | nil => simp [once]
  | cons y l ih =>
    simp only [once]
    intro z hz
    rcases List.mem_cons.1 hz with rfl | hz
    · simp
    · exact List.mem_cons_of_mem _ (ih (List.mem_filter.1 hz).1)

end Bitmagnet.Unchanged

namespace bitmagnet_unchanged

theorem placeOf_here {l : List (RawHash × Version)} {i : Nat} (hi : i < l.length) :
    placeOf l l[i].1 = i ↔ l[i].1 ∉ (meaning (l.take i)).map Prod.fst := by
  rw [placeOf, List.findIdx_eq hi]
  simp only [decide_true, true_and, decide_eq_false_iff_not, meaning, List.map_map, List.mem_map, not_exists, not_and,
    Function.comp]
  constructor
  · intro before x hx same
    obtain ⟨j, hj, rfl⟩ := List.getElem_of_mem hx
    rw [List.length_take] at hj
    rw [List.getElem_take] at same
    exact before j (by omega) same
  · intro absent j below same
    refine absent l[j] ?_ same
    rw [List.mem_take_iff_getElem]
    exact ⟨j, by omega, rfl⟩

theorem new_spec (all : alloc.vec.Vec (RawHash × Version)) (hold : Hold) :
    Rounds.new all hold ⦃ r => r.Fine ∧ r.hold = hold ∧ r.read = all ∧
      r.means = Unchanged.begin (meaning all.val) ⦄ := by
  have fits := all.property
  unfold Rounds.new Rounds.new_loop
  apply spec_bind (Pₘ := fun left : alloc.vec.Vec Usize => left.val.length ≤ all.val.length ∧
    (∀ p ∈ left.val, p.val < all.val.length) ∧ at_ all.val left.val = Unchanged.once (meaning all.val))
  · apply loop.spec_decr_nat (fun x => all.val.length - x.2.val)
      (fun x => x.2.val ≤ all.val.length ∧ x.1.val.length ≤ x.2.val ∧ (∀ p ∈ x.1.val, p.val < x.2.val) ∧
        at_ all.val x.1.val = Unchanged.once (meaning (all.val.take x.2.val)))
    · rintro ⟨left, i⟩ ⟨top, few, below, sofar⟩
      simp only at top few below sofar ⊢
      unfold Rounds.new_loop.body
      simp only
      by_cases more : i < alloc.vec.Vec.len all
      · have hi : i.val < all.val.length := by scalar_tac
        simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
        step as ⟨h, v, hx⟩
        have hx : all.val[i.val] = (h, v) := hx.symm
        apply spec_bind (find_spec all.deref h)
        intro place hplace
        have hplace : place.val = placeOf all.val h := by simpa [alloc.vec.Vec.deref] using hplace
        apply spec_bind (push_if (place = i) left i fun _ => by omega)
        intro left' hleft
        step as ⟨next, hnext⟩
        have first : place = i ↔ h ∉ (meaning (all.val.take i.val)).map Prod.fst := by
          have := placeOf_here hi
          rw [hx] at this
          rw [← this, ← hplace]
          exact ⟨fun h => by rw [h], fun h => UScalar.eq_of_val_eq h⟩
        have step_ : meaning (all.val.take next.val) = meaning (all.val.take i.val) ++ [(h, v.means)] := by
          rw [hnext, take_succ_eq hi, hx]; simp [meaning]
        refine ⟨by omega, ?_, ?_, ?_, by omega⟩
        · rw [hleft, hnext, List.length_append]; split <;> simp <;> omega
        · intro p hp
          rw [hleft] at hp
          rcases List.mem_append.1 hp with hp | hp
          · have := below p hp; omega
          · split at hp
            · rw [List.mem_singleton.1 hp]; omega
            · cases hp
        · rw [hleft, step_, Unchanged.once_snoc, at_append, sofar]
          by_cases new : place = i
          · have absent := first.1 new
            simp only [new, ite_true, absent, ite_false]
            rw [at_single hi, hx]
          · have there := not_not.1 fun absent => new (first.2 absent)
            simp only [new, ite_false, there, ite_true, at_nil, List.append_nil]
      · have hi : i.val = all.val.length := by scalar_tac
        simp only [more, ite_false, spec_ok]
        rw [hi] at few below sofar
        rw [List.take_length] at sofar
        exact ⟨few, below, sofar⟩
    · exact ⟨by simp, by simp, by simp, by simp [at_nil, meaning, Unchanged.once]⟩
  · rintro left ⟨few, places, once_⟩
    refine (spec_ok _).2 ⟨⟨places, by simpa using few⟩, rfl, rfl, ?_⟩
    simp only [Rounds.means, once_, Unchanged.begin]
    rfl

end bitmagnet_unchanged

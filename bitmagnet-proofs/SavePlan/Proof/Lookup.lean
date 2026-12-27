module
public import SavePlan.Proof.Code
/-! One page of stored v2 hashes. The position is a suggestion, checked against the full hash. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.SavePlan (Full Name LeastName Resolves nearer)

namespace bitmagnet_save_plan

private theorem byte_toNat (b : U8) : (byte b).toNat = b.val := rfl

private theorem bytes_lt {a b : Array U8 20#usize} :
    bytes a < bytes b ↔ ∃ i, ∃ hi : i < 20,
      (∀ j, ∀ hj : j < i, a.val[j]'(by simp; omega) = b.val[j]'(by simp; omega)) ∧
      (a.val[i]'(by simp; omega)).val < (b.val[i]'(by simp; omega)).val := by
  rw [List.lt_iff_exists]
  constructor
  · rintro (⟨_, tooShort⟩ | ⟨i, hi, _, same, lt⟩)
    · simp [bytes] at tooShort
    refine ⟨i, by simpa [bytes] using hi, fun j hj => ?_, ?_⟩
    · simpa [bytes, byte_inj] using same j hj
    · simpa only [bytes, List.getElem_map, UInt8.lt_iff_toNat_lt, byte_toNat] using lt
  · rintro ⟨i, hi, same, lt⟩
    refine Or.inr ⟨i, by simpa [bytes] using hi, by simpa [bytes] using hi, fun j hj => ?_, ?_⟩
    · simpa [bytes, byte_inj] using same j hj
    · simpa only [bytes, List.getElem_map, UInt8.lt_iff_toNat_lt, byte_toNat] using lt

theorem smaller_spec (a b : Array U8 20#usize) : stored.smaller a b ⦃ r => r = decide (bytes a < bytes b) ⦄ := by
  unfold stored.smaller stored.smaller_loop
  apply loop.spec_decr_nat (fun i => 20 - i.val)
    (fun i => i.val ≤ 20 ∧ ∀ j, ∀ hj : j < 20, j < i.val →
      a.val[j]'(by simp; omega) = b.val[j]'(by simp; omega))
  · rintro i ⟨top, same⟩
    unfold stored.smaller_loop.body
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
        rw [Bool.eq_iff_iff, decide_eq_true_eq, decide_eq_true_eq, bytes_lt]
        constructor
        · intro lt
          refine ⟨i.val, hi, fun j hj => same j (by omega) hj, ?_⟩
          rw [← hx, ← hy]; scalar_tac
        · rintro ⟨k, hk, before, lt⟩
          rcases Nat.lt_trichotomy k i.val with h | rfl | h
          · rw [same k hk h] at lt; omega
          · rw [← hx, ← hy] at lt; scalar_tac
          · exact absurd (by rw [hx, hy]; exact before i.val h) differ
    · have hi : i.val = 20 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      symm
      rw [decide_eq_false_iff_not, bytes_lt]
      rintro ⟨k, hk, _, lt⟩
      rw [same k hk (by omega)] at lt; omega
  · exact ⟨by scalar_tac, fun j _ h => by scalar_tac⟩

private def vacant (full : Array U8 32#usize) :
    Array U8 32#usize × Option (Array U8 20#usize) := (full, none)

theorem new_lookup_spec (q : Slice (Array U8 32#usize)) :
    stored.Lookup.new q ⦃ t => Resolves (q.val.map bytes) [] (choices t) ⦄ := by
  have loop_ok :
      stored.Lookup.new_loop q (alloc.vec.Vec.with_capacity _ (Slice.len q)) 0#usize
      ⦃ t => t.val = q.val.map vacant ⦄ := by
    unfold stored.Lookup.new_loop
    apply loop.spec_decr_nat (fun x => q.val.length - x.2.val)
      (fun x => x.2.val ≤ q.val.length ∧ x.1.val = (q.val.take x.2.val).map vacant)
    · rintro ⟨table, i⟩ ⟨top, done⟩
      simp only at top done ⊢
      unfold stored.Lookup.new_loop.body
      by_cases more : i < Slice.len q
      · have hi : i.val < q.val.length := by scalar_tac
        simp only [more, ite_true]
        apply spec_bind (Slice.index_usize_spec q i hi)
        intro full hf
        have fits : table.val.length < Usize.max := by
          have := Slice.length_ineq q
          rw [done, List.length_map, List.length_take, Nat.min_eq_left top]
          omega
        apply spec_bind (alloc.vec.Vec.push_spec table (full, none) fits)
        intro added ha
        step as ⟨next, hn⟩
        refine ⟨by omega, ?_, by omega⟩
        rw [ha, done, hn, List.take_add_one, List.getElem?_eq_getElem hi, hf, List.map_append]
        rfl
      · have eq : i.val = q.val.length := by scalar_tac
        simp only [more, ite_false, spec_ok]
        rw [done, eq, List.take_length]
    · exact ⟨by simp, by simp [alloc.vec.Vec.with_capacity, alloc.vec.Vec.new]⟩
  unfold stored.Lookup.new
  apply spec_bind loop_ok
  intro t ht
  refine (spec_ok _).2 ⟨?_, ?_⟩
  · simp [choices, ht, List.map_map, Function.comp_def, vacant]
  · intro p hp
    rw [choices, ht] at hp
    obtain ⟨_, hx, rfl⟩ := List.mem_map.mp hp
    obtain ⟨_, _, rfl⟩ := List.mem_map.mp hx
    simp [vacant, LeastName]

private theorem put_spec (t : stored.Lookup) (i : Usize) (hi : i.val < t.val.length)
    (n : Array U8 20#usize) :
    (do
      let ((a, _), back) ← alloc.vec.Vec.index_mut (core.slice.index.SliceIndexUsizeSlice
        ((Array U8 32#usize) × Option (Array U8 20#usize))) t i
      ok (some (back (a, some n)))) ⦃ r =>
        r = some (alloc.vec.Vec.set t i (t.val[i.val].1, some n)) ⦄ := by
  simp only [alloc.vec.Vec.index_mut_slice_index]
  apply spec_bind (alloc.vec.Vec.index_mut_usize_spec t i hi)
  rintro ⟨⟨a, old⟩, back⟩ ⟨h, hb⟩
  change (a, old) = t.val[i.val] at h
  change back = alloc.vec.Vec.set t i at hb
  rw [hb, ← h]
  exact (spec_ok _).2 rfl

theorem with_row_spec {t : stored.Lookup} {q : List Full} {seen : List (Full × Name)}
    (unique : q.Nodup) (h : Resolves q seen (choices t)) (row : LookupRow) :
    stored.Lookup.with_row t row.position row.full row.primary ⦃ r =>
      match r with
      | none => ¬ row.placed q
      | some next => row.placed q ∧ Resolves q (row.pair :: seen) (choices next) ⦄ := by
  rcases row with ⟨_ | i, full, n⟩
  · simp [stored.Lookup.with_row, LookupRow.placed]
  simp only [stored.Lookup.with_row]
  by_cases inside : i < alloc.vec.Vec.len t
  · have hi : i.val < t.val.length := by simpa using inside
    have hj : i.val < (choices t).length := by simpa [choices] using hi
    simp only [inside, ite_true, alloc.vec.Vec.index_slice_index]
    apply spec_bind (alloc.vec.Vec.index_usize_spec t i hi)
    rintro ⟨a, old⟩ ha
    have item : (choices t)[i.val] = (bytes a, old.map bytes) := by
      simp only [choices, List.getElem_map, ← ha]
    have place : (LookupRow.mk (some i) full n).placed q ↔ bytes a = bytes full := by
      rw [← h.1]
      simp only [LookupRow.placed, List.getElem?_map, List.getElem?_eq_getElem hj, item,
        Option.map_some, Option.some.injEq]
    apply spec_bind (is_same_full_spec a full)
    rintro value rfl
    by_cases same : bytes a = bytes full
    · simp only [same, decide_true, ite_true]
      have correct := place.mpr same
      have more := Resolves.more h unique i.val hj (bytes n)
      rw [item] at more
      have put : choices (alloc.vec.Vec.set t i (t.val[i.val].1, some n)) =
          (choices t).set i.val (bytes a, some (bytes n)) := by
        simp only [choices, alloc.vec.Vec.set_val_eq, List.map_set, ← ha, Option.map_some]
      cases old with
      | none =>
        refine spec_mono (put_spec t i hi n) ?_
        rintro value rfl
        refine ⟨correct, ?_⟩
        rw [put]
        simpa only [LookupRow.pair, same, Option.map_none, nearer] using more
      | some known =>
        apply spec_bind (smaller_spec n known)
        rintro value rfl
        by_cases lt : bytes n < bytes known
        · simp only [lt, decide_true, ite_true]
          refine spec_mono (put_spec t i hi n) ?_
          rintro value rfl
          refine ⟨correct, ?_⟩
          rw [put]
          simpa only [LookupRow.pair, same, Option.map_some, nearer, ite_eq_left lt] using more
        · simp only [lt, decide_false, Bool.false_eq_true, ite_false, spec_ok]
          refine ⟨correct, ?_⟩
          have keep : (choices t).set i.val (bytes a, some (bytes known)) = choices t := by
            simpa only [item, Option.map_some] using List.set_getElem_self hj
          have preserve : Resolves q ((bytes a, bytes n) :: seen) (choices t) := by
            simpa only [Option.map_some, nearer, ite_eq_right lt, keep] using more
          simpa only [LookupRow.pair, same] using preserve
    · simp only [same, decide_false, Bool.false_eq_true, ite_false, spec_ok]
      exact mt place.mp same
  · have past : (choices t).length ≤ i.val := by
      have : ¬ i.val < t.val.length := by simpa using inside
      simp only [choices, List.length_map]; omega
    simp only [inside, ite_false, spec_ok]
    rw [← h.1]
    simp [LookupRow.placed, List.getElem?_eq_none past]

theorem takeRows_spec {t : stored.Lookup} {q : List Full} {seen : List (Full × Name)}
    (unique : q.Nodup) (h : Resolves q seen (choices t)) (rows : List LookupRow) :
    takeRows t rows ⦃ r => match r with
      | none => ∃ bad ∈ rows, ¬ bad.placed q
      | some answer => (∀ row ∈ rows, row.placed q) ∧
          Resolves q ((rows.map LookupRow.pair).reverse ++ seen) (choices answer) ⦄ := by
  induction rows generalizing t seen with
  | nil =>
    have ready : stored.Lookup.names t ⦃ r => r = t ⦄ := (spec_ok _).2 rfl
    simp only [takeRows, List.map_nil, List.reverse_nil, List.nil_append]
    apply spec_bind ready
    rintro table rfl
    exact (spec_ok _).2 ⟨fun _ member => False.elim (List.not_mem_nil member), h⟩
  | cons row later ih =>
    simp only [takeRows]
    apply spec_bind (with_row_spec unique h row)
    rintro (_ | next) hs
    · exact (spec_ok _).2 ⟨row, .head _, hs⟩
    · change row.placed q ∧ Resolves q (row.pair :: seen) (choices next) at hs
      refine spec_mono (ih hs.2) ?_
      rintro (_ | answer) result
      · obtain ⟨bad, member, wrong⟩ := result
        exact ⟨bad, .tail _ member, wrong⟩
      · obtain ⟨placed, least⟩ := result
        refine ⟨?_, ?_⟩
        · intro r hr
          rcases List.mem_cons.mp hr with rfl | inRest
          · exact hs.1
          · exact placed r inRest
        · simpa only [List.map_cons, List.reverse_cons, List.append_assoc, List.singleton_append] using least

theorem resolve_spec (asked : Slice (Array U8 32#usize)) (rows : List LookupRow)
    (unique : (asked.val.map bytes).Nodup) :
    resolve asked rows ⦃ r => match r with
      | none => ∃ bad ∈ rows, ¬ bad.placed (asked.val.map bytes)
      | some answer => (∀ row ∈ rows, row.placed (asked.val.map bytes)) ∧
          Resolves (asked.val.map bytes) (rows.map LookupRow.pair) (choices answer) ⦄ := by
  unfold resolve
  apply spec_bind (new_lookup_spec asked)
  intro t ht
  refine spec_mono (takeRows_spec unique ht rows) ?_
  rintro (_ | answer) h
  · exact h
  · refine ⟨h.1, Resolves.reverse ?_⟩
    simpa only [List.append_nil] using h.2

end bitmagnet_save_plan

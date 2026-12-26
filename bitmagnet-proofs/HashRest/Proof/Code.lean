module
public import HashRest.Proof.Entries
/-! What the translated code finds in a bucket, and what the end of a lookup makes of it. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open HashRest

namespace bitmagnet_hash_rest

/-- The entries have what the places have. -/
def Looks (now : Nat) (bucket : List Entry) (b : List Place) : Prop := List.Forall₂ (Holds now) bucket b

variable {now : Nat} {bucket : Slice Entry} {b : List Place}

theorem Looks.get (h : Looks now bucket.val b) (i : Nat) (lt : i < bucket.val.length) :
    ∃ x, b[i]? = some x ∧ Holds now bucket.val[i] x := by
  have lt' : i < b.length := h.length_eq ▸ lt
  exact ⟨b[i], List.getElem?_eq_getElem lt', (List.forall₂_iff_get.1 h).2 i lt lt'⟩

/-- Whether an entry is that of this print. -/
def isOf (p : Nat) (e : Entry) : Prop := e.bits.val ≠ 0 ∧ e.bits.val / 8388608 = p

theorem place_of_spec (bucket : Slice Entry) (print : U64) :
    place_of bucket print ⦃ r => r.val ≤ bucket.val.length ∧
      (∀ (i : Nat) (lt : i < bucket.val.length), i < r.val → ¬ isOf print.val bucket.val[i]) ∧
      ∀ lt : r.val < bucket.val.length, isOf print.val bucket.val[r.val] ⦄ := by
  unfold place_of place_of_loop
  apply loop.spec_decr_nat (fun s => bucket.val.length - s.val)
    (fun s => s.val ≤ bucket.val.length ∧
      ∀ (i : Nat) (lt : i < bucket.val.length), i < s.val → ¬ isOf print.val bucket.val[i])
  · rintro s ⟨top, before⟩
    unfold place_of_loop.body
    simp only
    by_cases more : s < Slice.len bucket
    · have lt : s.val < bucket.val.length := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Slice.index_usize_spec bucket s lt)
      intro e he
      have goes_on (no : ¬ isOf print.val bucket.val[s.val]) (i : Nat) (hi : i < bucket.val.length)
          (h : i < s.val + 1) : ¬ isOf print.val bucket.val[i] := by
        by_cases same : i = s.val
        · subst same; exact no
        · exact before i hi (by omega)
      apply spec_bind (is_free_spec e)
      intro free hfree
      by_cases f : free
      · rw [ite_eq_left f]
        step as ⟨t, ht⟩
        have empty : e.bits.val = 0 := by simpa [f] using hfree
        refine ⟨by omega, fun i hi h => goes_on ?_ i hi (by omega), by omega⟩
        rw [← he]; exact fun h => h.1 empty
      · rw [ite_eq_right f]
        have used : e.bits.val ≠ 0 := by simpa [f] using hfree
        apply spec_bind (print_spec e)
        intro q hq
        by_cases same : q = print
        · simp only [same, bne_self_eq_false, Bool.false_eq_true, ite_false, spec_ok]
          exact ⟨top, before, fun _ => ⟨by rw [← he]; exact used, by rw [← he, ← hq, same]⟩⟩
        · have ne : (q != print) = true := by simpa using same
          simp only [ne, ite_true]
          step as ⟨t, ht⟩
          refine ⟨by omega, fun i hi h => goes_on ?_ i hi (by omega), by omega⟩
          rw [← he]
          rintro ⟨_, h⟩
          exact same (by scalar_tac)
    · have : s.val = bucket.val.length := by scalar_tac
      simp only [more, ite_false, spec_ok]
      exact ⟨top, before, fun lt => absurd lt (by omega)⟩
  · exact ⟨by simp, fun i _ h => absurd h (by simp)⟩

theorem Holds.isOf_iff {e : Entry} {x : Place} {p : Nat} (h : Holds now e x) : isOf p e ↔ ∃ f, x = some (p, f) := by
  match x, h with
  | none, h =>
    have h : e.bits.val = 0 := h
    simp [isOf, h]
  | some (q, f), ⟨h, fits⟩ =>
    have none' := fits.number_ne
    simp only [isOf, h, fits.print_of, Option.some.injEq, Prod.mk.injEq]
    exact ⟨fun h => ⟨f, h.2, rfl⟩, fun ⟨_, h, _⟩ => ⟨none', h⟩⟩

/-- Where the hash is, or the length if the bucket has nothing about it. -/
theorem place_says (looks : Looks now bucket.val b) (print : U64) : place_of bucket print ⦃ r =>
    (r.val < bucket.val.length ∧ ∃ f, b[r.val]? = some (some (print.val, f))) ∨
      (r.val = bucket.val.length ∧ Says b print.val none) ⦄ := by
  apply spec_mono (place_of_spec bucket print)
  rintro r ⟨top, before, here⟩
  by_cases lt : r.val < bucket.val.length
  · obtain ⟨x, hx, holds⟩ := looks.get r.val lt
    obtain ⟨f, rfl⟩ := holds.isOf_iff.1 (here lt)
    exact .inl ⟨lt, f, hx⟩
  · refine .inr ⟨by omega, fun i e hi => ?_⟩
    have lt' : i < bucket.val.length := looks.length_eq ▸ lt_of_get hi
    obtain ⟨x, hx, holds⟩ := looks.get i lt'
    obtain rfl := Option.some.inj (hx.symm.trans hi)
    exact before i lt' (by omega) (holds.isOf_iff.2 ⟨e, rfl⟩)

/-- Whether the hashes of a group rest at all. -/
def mayRest : Group → Bool
  | .AsBefore => false
  | .ByHash => true
  | .ByAddress => true

theorem may_rest_eq (g : Group) : may_rest g = ok (mayRest g) := by cases g <;> rfl

theorem known_spec (looks : Looks now bucket.val b) (u : Unique b) (key : Key) (now' : U64) (same : now'.val = now)
    {k : Option HashRest.Entry} (has : Says b (key.mark.val / 8388608) k) :
    known bucket key now' ⦃ r => r.failures.val = failuresOf k ∧ r.rests = restsAt (mayRest key.group) now k ⦄ := by
  unfold known
  apply spec_bind REST_OF_MARK_spec
  intro i hi
  step as ⟨print, hprint⟩
  rw [hi] at hprint
  rw [← hprint] at has
  apply spec_bind (place_says looks print)
  rintro at1 (⟨lt, f, hf⟩ | ⟨out, no⟩)
  · obtain rfl := Says.same u has (k' := some f) ⟨_, hf⟩
    have less : at1 < Slice.len bucket := by scalar_tac
    simp only [less, ite_true]
    obtain ⟨x, hx, holds⟩ := looks.get at1.val lt
    obtain rfl := Option.some.inj (hx.symm.trans hf)
    obtain ⟨bits, fits⟩ := holds
    apply spec_bind (Slice.index_usize_spec bucket at1 lt)
    intro e he
    rw [← he] at bits
    apply spec_bind (failures_spec e (by rw [bits, fits.failures_of]; omega))
    intro n hn
    rw [bits, fits.failures_of] at hn
    rw [may_rest_eq]
    simp only [bind_ok]
    cases hg : mayRest key.group with
    | false => simp [restsAt, failuresOf, hn]
    | true =>
      simp only [ite_true]
      apply spec_bind (ends_spec e now')
      intro m hm
      rw [bits, same, fits.ends_of] at hm
      apply spec_bind OVER_spec
      intro o ho
      simp only [spec_ok]
      refine ⟨by simp [failuresOf, hn], ?_⟩
      simp only [restsAt, Option.elim, Bool.true_and, decide_eq_decide]
      have := fits.lately
      constructor <;> intro h <;> scalar_tac
  · obtain rfl := Says.same u has no
    have more : ¬ at1 < Slice.len bucket := by scalar_tac
    simp only [more, ite_false, spec_ok]
    simp [restsAt, failuresOf]

end bitmagnet_hash_rest

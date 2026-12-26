module
public import HashRest.Translated
public import HashRest.Proof.Numbers
public import HashRest.Proof.Bucket
/-! What the translated code reads from one entry, and what it writes. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open HashRest

namespace bitmagnet_hash_rest

/-- What ends with a value that has a property gives a value. -/
theorem value_of {α : Type} {m : Result α} {p : α → Prop} (h : m ⦃ r => p r ⦄) : ∃ r, m = ok r ∧ p r := by
  cases m using Result.cases with
  | ret r => exact ⟨r, rfl, by simpa using h⟩
  | vis e k => simp at h
  | div => simp at h

theorem REST_OF_MARK_spec : REST_OF_MARK ⦃ r => r.val = 8388608 ⦄ := by
  unfold REST_OF_MARK FAILURES MINUTES
  exact spec_mono (UScalar.mul_spec (by scalar_tac)) fun r h => by simpa using h

theorem OVER_spec : OVER ⦃ r => r.val = 1048215 ⦄ := by
  unfold OVER MINUTES LONGEST
  step as ⟨i, hi⟩
  step as ⟨r, hr⟩
  scalar_tac

/-- An entry that the code can have made, whatever it is about. -/
def Sound (e : Entry) : Prop := e.bits.val = 0 ∨ 1 ≤ e.bits.val % 8 ∧ e.bits.val % 8 ≤ 5

/-- The entry has what is remembered of a hash, or nothing. -/
def Holds (now : Nat) (e : Entry) : Place → Prop
  | none => e.bits.val = 0
  | some (p, x) => e.bits.val = number p x ∧ Fits now p x

variable {now : Nat} {e : Entry} {x : Place}

theorem Holds.sound (h : Holds now e x) : Sound e := by
  match x, h with
  | none, h => exact .inl h
  | some (p, y), h => exact .inr (by rw [h.1, h.2.failures_of]; have := h.2.few; omega)

theorem is_free_spec (e : Entry) : e.is_free ⦃ r => (r = true) = (e.bits.val = 0) ⦄ := by
  unfold Entry.is_free
  simp only [spec_ok, decide_eq_true_eq, eq_iff_iff]
  constructor <;> intro h <;> scalar_tac

theorem print_spec (e : Entry) : e.print ⦃ r => r.val = e.bits.val / 8388608 ⦄ := by
  unfold Entry.print
  apply spec_bind REST_OF_MARK_spec
  intro i hi
  step as ⟨r, hr⟩
  rw [hr, hi]

theorem failures_spec (e : Entry) (some' : 1 ≤ e.bits.val % 8) :
    e.failures ⦃ r => r.val = e.bits.val % 8 - 1 ⦄ := by
  unfold Entry.failures FAILURES
  step as ⟨i, hi⟩
  step as ⟨r, hr⟩
  scalar_tac

theorem ends_spec (e : Entry) (now : U64) : e.ends now ⦃ r =>
    r.val = (e.bits.val / 8 % 1048576 + 1048576 - now.val % 1048576 + 1048215) % 1048576 ⦄ := by
  unfold Entry.ends FAILURES MINUTES
  step as ⟨a, ha⟩
  step as ⟨b, hb⟩
  step as ⟨c, hc⟩
  step as ⟨d, hd⟩
  step as ⟨f, hf⟩
  apply spec_bind OVER_spec
  intro g hg
  step as ⟨i, hi⟩
  step as ⟨r, hr⟩
  scalar_tac

theorem new_spec (print now minutes failures : U64) (small : print.val < 2199023255552) (few : failures.val ≤ 4)
    (short : minutes.val ≤ 360) :
    Entry.new print now minutes failures ⦃ r =>
      r.bits.val = number print.val ⟨failures.val, now.val + minutes.val⟩ ⦄ := by
  unfold Entry.new FAILURES MINUTES
  step as ⟨a, ha⟩
  step as ⟨b, hb⟩
  step as ⟨c, hc⟩
  step as ⟨d, hd⟩
  step as ⟨f, hf⟩
  step as ⟨g, hg⟩
  step as ⟨i, hi⟩
  step as ⟨r, hr⟩
  unfold number
  scalar_tac

end bitmagnet_hash_rest

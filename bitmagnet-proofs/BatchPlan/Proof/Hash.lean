module
public import Aeneas
public import Bitmagnet.Queue.BatchPlan
/-! The 20 bytes of the Rust code as an `InfoHash`, and what its order means. -/

@[expose] public section

open Aeneas Aeneas.Std Result
open Bitmagnet.Queue

namespace bitmagnet_batch_plan

/-- 20 bytes, as the code has them. -/
abbrev RawHash := Array U8 20#usize

def byteOf (b : U8) : UInt8 := ⟨b.bv⟩

/-- The hash that 20 bytes stand for. -/
def hashOf (a : RawHash) : InfoHash := ⟨(a.val.map byteOf).toArray, by simp⟩

theorem byteOf_toNat (b : U8) : (byteOf b).toNat = b.val := rfl

theorem byteOf_injective {a b : U8} (h : byteOf a = byteOf b) : a = b := by
  have h : a.bv = b.bv := by simpa only [byteOf, UInt8.ofBitVec.injEq] using h
  cases a; cases b
  exact congrArg UScalar.mk h

theorem getElem_hashOf (a : RawHash) (i : Nat) (hi : i < 20) :
    (hashOf a)[i] = byteOf (a.val[i]'(by simp; omega)) := by
  simp [hashOf]

theorem hashOf_injective {a b : RawHash} (h : hashOf a = hashOf b) : a = b := by
  rw [Std.Array.eq_iff]
  apply List.ext_getElem (by simp)
  intro i h1 h2
  have hi : i < 20 := by simpa using h1
  have : (hashOf a)[i] = (hashOf b)[i] := by rw [h]
  rw [getElem_hashOf a i hi, getElem_hashOf b i hi] at this
  exact byteOf_injective this

/-- **The order of two hashes** is that of PostgreSQL's `bytea`: the first byte that differs decides, and
bytes are numbers from 0 to 255. -/
theorem hashOf_lt {a b : RawHash} :
    hashOf a < hashOf b ↔ ∃ i, ∃ hi : i < 20,
      (∀ j, ∀ hj : j < i, a.val[j]'(by simp; omega) = b.val[j]'(by simp; omega)) ∧
      (a.val[i]'(by simp; omega)).val < (b.val[i]'(by simp; omega)).val := by
  rw [Vector.lt_iff_exists]
  constructor
  · rintro ⟨i, hi, same, lt⟩
    refine ⟨i, hi, fun j hj => ?_, ?_⟩
    · have := same j hj
      rw [getElem_hashOf _ _ (by omega), getElem_hashOf _ _ (by omega)] at this
      exact byteOf_injective this
    · rwa [getElem_hashOf _ _ hi, getElem_hashOf _ _ hi, UInt8.lt_iff_toNat_lt] at lt
  · rintro ⟨i, hi, same, lt⟩
    refine ⟨i, hi, fun j hj => ?_, ?_⟩
    · rw [getElem_hashOf _ _ (by omega), getElem_hashOf _ _ (by omega), same j hj]
    · rwa [getElem_hashOf _ _ hi, getElem_hashOf _ _ hi, UInt8.lt_iff_toNat_lt]

end bitmagnet_batch_plan

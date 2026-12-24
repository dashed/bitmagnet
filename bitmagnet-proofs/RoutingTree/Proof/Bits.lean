module
/-! Facts about bits that are not about the Rust code. -/

@[expose] public section

namespace Bitmagnet.Bits

variable {w : Nat}

/-- How many first bits two strings share. -/
def shared (a b : BitVec w) : Nat := (a ^^^ b).clz.toNat

theorem clz_toNat_le (x : BitVec w) : x.clz.toNat ≤ w := by
  have := BitVec.clz_le (x := x)
  simpa [BitVec.le_def, Nat.mod_eq_of_lt Nat.lt_two_pow_self] using this

theorem msb_false_of_lt_clz (x : BitVec w) {j : Nat} (h : j < x.clz.toNat) : x.getMsbD j = false := by
  have hw := clz_toNat_le x
  have hlt := BitVec.toNat_lt_two_pow_sub_clz (x := x)
  rw [BitVec.getMsbD_eq_getLsbD, BitVec.getLsbD]
  simp only [Bool.and_eq_false_iff]
  right
  apply Nat.testBit_lt_two_pow
  exact Nat.lt_of_lt_of_le hlt (Nat.pow_le_pow_right (by omega) (by omega))

theorem msb_true_at_clz (x : BitVec w) (h : x.clz.toNat < w) : x.getMsbD x.clz.toNat = true := by
  have hw : 0 < w := by omega
  have hx : x ≠ 0#w := by
    intro h0
    have := (BitVec.clz_eq_iff_eq_zero (x := x)).2 h0
    rw [this] at h
    simp [Nat.mod_eq_of_lt Nat.lt_two_pow_self] at h
  have := BitVec.getLsbD_true_clz_of_ne_zero hw hx
  rw [BitVec.getMsbD_eq_getLsbD]
  simp [h, this]

theorem clz_eq_of {x : BitVec w} {i : Nat} (hi : i < w) (h0 : ∀ j < i, x.getMsbD j = false)
    (h1 : x.getMsbD i = true) : x.clz.toNat = i := by
  rcases Nat.lt_trichotomy x.clz.toNat i with h | h | h
  · have := msb_true_at_clz x (by omega)
    rw [h0 _ h] at this; contradiction
  · exact h
  · rw [msb_false_of_lt_clz x h] at h1; contradiction

theorem clz_eq_width {x : BitVec w} (h0 : ∀ j < w, x.getMsbD j = false) : x.clz.toNat = w := by
  have := clz_toNat_le x
  rcases Nat.lt_or_ge x.clz.toNat w with h | h
  · have h1 := msb_true_at_clz x h
    rw [h0 _ h] at h1; contradiction
  · omega

theorem le_shared {a b : BitVec w} {d : Nat} (hd : d ≤ w)
    (h : ∀ j < d, a.getMsbD j = b.getMsbD j) : d ≤ shared a b := by
  rcases Nat.lt_or_ge (shared a b) d with hlt | hge
  · have := msb_true_at_clz (a ^^^ b) (by unfold shared at hlt; omega)
    have h' := h _ hlt
    unfold shared at h'
    simp [h'] at this
  · exact hge

theorem agree_of_lt_shared {a b : BitVec w} {j : Nat} (h : j < shared a b) :
    a.getMsbD j = b.getMsbD j := by
  have := msb_false_of_lt_clz (a ^^^ b) h
  have hj : j < w := Nat.lt_of_lt_of_le h (clz_toNat_le _)
  simpa [hj] using this

theorem shared_eq {a b : BitVec w} {d : Nat} (hd : d < w)
    (h : ∀ j < d, a.getMsbD j = b.getMsbD j) (hne : a.getMsbD d ≠ b.getMsbD d) : shared a b = d := by
  apply clz_eq_of hd
  · intro j hj; simp [h j hj]
  · simp [hne]

theorem lt_shared {a b : BitVec w} {d : Nat} (hd : d < w)
    (h : ∀ j < d, a.getMsbD j = b.getMsbD j) (he : a.getMsbD d = b.getMsbD d) : d < shared a b :=
  le_shared (d := d + 1) hd fun j hj => by
    rcases Nat.lt_succ_iff_lt_or_eq.1 hj with h' | rfl
    · exact h j h'
    · exact he

theorem eq_of_agree {a b : BitVec w} (h : ∀ j < w, a.getMsbD j = b.getMsbD j) : a = b := by
  apply BitVec.eq_of_getMsbD_eq
  intro i hi; exact h i hi

theorem nat_lt_of_testBit {a b k : Nat} (ha : a.testBit k = false) (hb : b.testBit k = true)
    (h : ∀ j, k < j → a.testBit j = b.testBit j) : a < b := by
  have hq : a / 2 ^ (k + 1) = b / 2 ^ (k + 1) := by
    apply Nat.eq_of_testBit_eq
    intro i
    rw [Nat.testBit_div_two_pow, Nat.testBit_div_two_pow]
    exact h _ (by omega)
  have ha' : a / 2 ^ k % 2 = 0 := by
    have := ha; rw [Nat.testBit_eq_decide_div_mod_eq] at this; simp at this; omega
  have hb' : b / 2 ^ k % 2 = 1 := by
    have := hb; rw [Nat.testBit_eq_decide_div_mod_eq] at this; simpa using this
  rw [Nat.pow_succ, ← Nat.div_div_eq_div_mul, ← Nat.div_div_eq_div_mul] at hq
  rcases Nat.lt_or_ge a b with hlt | hge
  · exact hlt
  · have := Nat.div_le_div_right (c := 2 ^ k) hge
    omega

/-- Of two strings, the one with a 0 at the first difference is the smaller number. -/
theorem lt_of_first {a b : BitVec w} {d : Nat} (hd : d < w)
    (h : ∀ j < d, a.getMsbD j = b.getMsbD j) (ha : a.getMsbD d = false) (hb : b.getMsbD d = true) :
    a < b := by
  rw [BitVec.lt_def]
  apply nat_lt_of_testBit (k := w - 1 - d)
  · simpa [BitVec.getMsbD_eq_getLsbD, hd, BitVec.getLsbD] using ha
  · simpa [BitVec.getMsbD_eq_getLsbD, hd, BitVec.getLsbD] using hb
  · intro j hj
    rcases Nat.lt_or_ge j w with hjw | hjw
    · have := h (w - 1 - j) (by omega)
      simp only [BitVec.getMsbD_eq_getLsbD, BitVec.getLsbD] at this
      have e : w - 1 - (w - 1 - j) = j := by omega
      have e' : w - 1 - j < w := by omega
      simpa [e, e'] using this
    · rw [Nat.testBit_lt_two_pow, Nat.testBit_lt_two_pow]
      · exact Nat.lt_of_lt_of_le b.isLt (Nat.pow_le_pow_right (by omega) hjw)
      · exact Nat.lt_of_lt_of_le a.isLt (Nat.pow_le_pow_right (by omega) hjw)

end Bitmagnet.Bits

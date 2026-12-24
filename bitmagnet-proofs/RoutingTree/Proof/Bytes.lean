module
public import RoutingTree.Proof.Bits
/-! The number that some bytes spell, first byte first, and its bits. -/

@[expose] public section

namespace Bitmagnet.Bits

/-- The number that the bytes spell, first byte first. -/
def number (l : List (BitVec 8)) : Nat := l.foldl (fun n b => 256 * n + b.toNat) 0

theorem number_append (l : List (BitVec 8)) (b : BitVec 8) :
    number (l ++ [b]) = 2 ^ 8 * number l + b.toNat := by simp [number]

theorem number_bit (n : Nat) : ∀ l : List (BitVec 8), l.length = n → ∀ j, j < 8 * n →
    (number l).testBit j = (l[n - 1 - j / 8]?.getD 0).getLsbD (j % 8) := by
  induction n with
  | zero => intro l _ j hj; omega
  | succ n ih =>
    intro l hl j hj
    obtain ⟨t, b, rfl⟩ : ∃ t b, l = t ++ [b] :=
      ⟨l.dropLast, l.getLast (by rintro rfl; simp at hl), (List.dropLast_concat_getLast _).symm⟩
    have ht : t.length = n := by simpa using hl
    rw [number_append, Nat.testBit_two_pow_mul_add _ b.isLt]
    split
    · rename_i h
      have h1 : j / 8 = 0 := by omega
      have h2 : j % 8 = j := by omega
      simp [h1, h2, ← ht, BitVec.getLsbD]
    · rename_i h
      rw [ih t ht (j - 8) (by omega)]
      have h1 : (j - 8) % 8 = j % 8 := by omega
      have h2 : n - 1 - (j - 8) / 8 = n + 1 - 1 - j / 8 := by omega
      rw [h1, h2, List.getElem?_append_left (by omega)]

theorem msb_number {l : List (BitVec 8)} (hl : l.length = 20) {i : Nat} (hi : i < 160) :
    (BitVec.ofNat 160 (number l)).getMsbD i = (l[i / 8]?.getD 0).getMsbD (i % 8) := by
  have h1 : 20 - 1 - (159 - i) / 8 = i / 8 := by omega
  have h2 : (159 - i) % 8 = 7 - i % 8 := by omega
  have h3 : i % 8 < 8 := by omega
  have h4 : 160 - 1 - i = 159 - i := by omega
  rw [BitVec.getMsbD_eq_getLsbD, BitVec.getMsbD_eq_getLsbD, BitVec.getLsbD_ofNat, h4,
    number_bit 20 l hl _ (by omega), h1, h2]
  simp [hi, h3]
  omega

end Bitmagnet.Bits

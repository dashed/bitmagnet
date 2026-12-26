module
public import HashRest.Proof.Histories
/-! How an entry becomes one number: the print, 20 bits for the minute, and 3 for the failures and one more. -/

@[expose] public section

namespace HashRest

/-- The number of an entry. The minutes begin again after 2 ^ 20 of them. -/
def number (p : Nat) (e : Entry) : Nat := (p * 1048576 + e.over % 1048576) * 8 + e.failures + 1

/-- What the number has to do with the entry in the minute `now`: its rest is over in six hours or before, and it was
over less than two years ago. -/
structure Fits (now p : Nat) (e : Entry) : Prop where
  print : p < 2199023255552
  few : e.failures ≤ 4
  soon : e.over ≤ now + 360
  lately : now + 360 < e.over + 1048576

variable {now later p : Nat} {e : Entry}

theorem Fits.number_lt (h : Fits now p e) : number p e < 2 ^ 64 := by
  have := h.print; have := h.few
  unfold number
  omega

theorem Fits.number_ne (_ : Fits now p e) : number p e ≠ 0 := by unfold number; omega

theorem Fits.print_of (h : Fits now p e) : number p e / 8388608 = p := by
  have := h.few
  unfold number
  omega

theorem Fits.failures_of (h : Fits now p e) : number p e % 8 = e.failures + 1 := by
  have := h.few
  unfold number
  omega

theorem Fits.minute_of (h : Fits now p e) : number p e / 8 % 1048576 = e.over % 1048576 := by
  have := h.few
  unfold number
  omega

/-- The later a rest is over, the larger is what the code compares. -/
theorem Fits.ends_of (h : Fits now p e) :
    (number p e / 8 % 1048576 + 1048576 - now % 1048576 + 1048215) % 1048576 = e.over + 1048215 - now := by
  rw [h.minute_of]
  have := h.soon; have := h.lately
  omega

theorem Fits.goes_on (h : Fits now p e) (from' : now ≤ later) (young : later + 360 < 1048576) : Fits later p e :=
  ⟨h.print, h.few, by have := h.soon; omega, by omega⟩

/-- Whatever a number says about the minute, it is over at some point in the next six hours. -/
theorem over_in_time (m now : Nat) : ∃ d ≤ 360,
    (m % 1048576 + 1048576 - (now + d) % 1048576 + 1048215) % 1048576 ≤ 1048215 := by
  by_cases h : (m % 1048576 + 1048576 - now % 1048576 + 1048215) % 1048576 ≤ 1048215
  · exact ⟨0, by omega, by simpa using h⟩
  · exact ⟨(m % 1048576 + 1048576 - now % 1048576 + 1048215) % 1048576 - 1048215, by omega, by omega⟩

end HashRest

/-!
# When the crawler needs new counts

The file information is complete. PostgreSQL and the clock supply signed Unix microseconds.
Compare the elapsed time in nanoseconds with the supplied minimum age. Rust instead subtracts
whole microseconds from the clock. The two comparisons agree on this timestamp grid.
-/

namespace Bitmagnet.Crawler.Rescrape

def ask (now : Int) (ageNs : Nat) (counted : Option Int) (seeders leechers : Bool) : Bool :=
  match counted with
  | none => true
  | some t => !seeders || !leechers || decide ((ageNs : Int) < (now - t) * 1000)

theorem missing (now : Int) (ageNs : Nat) (counted : Option Int) (seeders leechers : Bool)
    (absent : counted = none ∨ seeders = false ∨ leechers = false) :
    ask now ageNs counted seeders leechers = true := by
  rcases absent with gone | gone | gone
  · subst counted
    rfl
  · subst seeders
    cases counted <;> rfl
  · subst leechers
    cases counted <;> cases seeders <;> rfl

theorem before_cutoff (now t : Int) (ageNs : Nat) :
    ask now ageNs (some t) true true = true ↔ t < now - ((ageNs / 1000 : Nat) : Int) := by
  simp [ask]
  omega

theorem zero_only_if_older (now t : Int) :
    ask now 0 (some t) true true = true ↔ t < now := by
  rw [before_cutoff]
  simp

theorem at_or_after_cutoff (now t : Int) (ageNs : Nat)
    (recent : now - ((ageNs / 1000 : Nat) : Int) ≤ t) :
    ask now ageNs (some t) true true = false := by
  have never := mt (before_cutoff now t ageNs).mp (Int.not_lt.mpr recent)
  exact Bool.eq_false_iff.mpr never

end Bitmagnet.Crawler.Rescrape

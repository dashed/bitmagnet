module
public import StagePlaces.Spec
import Mathlib.Tactic.Ring
/-! The best split in whole places: how to recognize it, and what follows from being it. Nothing here is about code. -/

@[expose] public section

namespace StagePlaces

variable {n : Nat}

/-- `needs` is the least number of places that is enough. All else here rests on that. -/
theorem Stages.needs_le_iff (c : Stages n) {saved ticks : Nat} (pos : 0 < ticks) {i : Fin n} {places : Nat} :
    c.needs saved ticks i ≤ places ↔ 1 ≤ places ∧ saved * c.held i ≤ places * ticks := by
  unfold Stages.needs
  rw [Nat.max_le, Nat.div_le_iff_le_mul_add_pred pos, Nat.mul_comm ticks places]
  omega

theorem Stages.one_le_needs (c : Stages n) (saved ticks : Nat) (i : Fin n) : 1 ≤ c.needs saved ticks i :=
  Nat.le_max_left _ _

theorem Stages.needs_carries (c : Stages n) {saved ticks : Nat} (pos : 0 < ticks) :
    Carries c.held (c.needs saved ticks) saved ticks :=
  fun _ => ((c.needs_le_iff pos).1 (Nat.le_refl _)).2

theorem Stages.needs_mono (c : Stages n) {less more ticks : Nat} (pos : 0 < ticks) (le : less ≤ more) (i : Fin n) :
    c.needs less ticks i ≤ c.needs more ticks i :=
  (c.needs_le_iff pos).2 ⟨c.one_le_needs .., (Nat.mul_le_mul_right _ le).trans (c.needs_carries pos i)⟩

theorem Stages.needs_nothing (c : Stages n) {ticks : Nat} (pos : 0 < ticks) : c.needs 0 ticks = fun _ => 1 := by
  funext i
  exact Nat.le_antisymm ((c.needs_le_iff pos).2 ⟨Nat.le_refl 1, by simp⟩) (c.one_le_needs ..)

theorem Stages.price_mono (c : Stages n) {less more : Fin n → Nat} (le : ∀ i, less i ≤ more i) :
    c.price less ≤ c.price more :=
  Finset.sum_le_sum fun i _ => Nat.mul_le_mul_left _ (le i)

/-- With fewer places, but one for each stage, a split is still allowed. -/
theorem Stages.Allows.fewer {c : Stages n} {budget : Nat} {less more : Fin n → Nat} (allowed : c.Allows budget more)
    (one : ∀ i, 1 ≤ less i) (le : ∀ i, less i ≤ more i) : c.Allows budget less :=
  ⟨one, fun i most mem => (le i).trans (allowed.usable i most mem), (c.price_mono le).trans allowed.within⟩

/-- Some stage is at least as tight as each of the others. -/
theorem exists_tightest {held places : Fin n → Nat} (pos : ∀ i, 0 < held i) (some : Fin n) :
    ∃ j, ∀ i, IsAsTight held places j i := by
  have : ∀ s : Finset (Fin n), s.Nonempty → ∃ j ∈ s, ∀ i ∈ s, IsAsTight held places j i := by
    intro s nonempty
    induction nonempty using Finset.Nonempty.cons_induction with
    | singleton a => exact ⟨a, by simp, fun i mem => by rw [Finset.mem_singleton.1 mem]; exact Nat.le_refl _⟩
    | cons a s new _ ih =>
      obtain ⟨j, mem, least⟩ := ih
      rcases Nat.le_total (places a * held j) (places j * held a) with le | le
      · refine ⟨a, by simp, fun i there => ?_⟩
        rcases Finset.mem_cons.1 there with rfl | there
        · exact Nat.le_refl _
        · refine Nat.le_of_mul_le_mul_right ?_ (pos j)
          calc places a * held i * held j = places a * held j * held i := by ring
            _ ≤ places j * held a * held i := Nat.mul_le_mul_right _ le
            _ = places j * held i * held a := by ring
            _ ≤ places i * held j * held a := Nat.mul_le_mul_right _ (least i there)
            _ = places i * held a * held j := by ring
      · refine ⟨j, by simp [mem], fun i there => ?_⟩
        rcases Finset.mem_cons.1 there with rfl | there
        · exact le
        · exact least i there
  obtain ⟨j, _, least⟩ := this Finset.univ ⟨some, Finset.mem_univ _⟩
  exact ⟨j, fun i => least i (Finset.mem_univ i)⟩

/-- No split that is allowed is faster, and each that is as fast has at least these places in every stage. -/
structure Stages.IsBest (c : Stages n) (budget : Nat) (places : Fin n → Nat) : Prop where
  allowed : c.Allows budget places
  fastest : ∀ other, c.Allows budget other → ∀ saved ticks,
    Carries c.held other saved ticks → Carries c.held places saved ticks
  least : ∀ other, (∀ i, 1 ≤ other i) →
    (∀ saved ticks, Carries c.held places saved ticks → Carries c.held other saved ticks) → ∀ i, places i ≤ other i

/-- **It is enough to try whole numbers of places in each stage by itself.** A rate is the highest if it fits, and is no
lower than any `k / held i` that does: a split is as fast as its tightest stage, and that has a whole number of
places. -/
theorem Stages.needs_is_best (c : Stages n) {budget saved ticks : Nat} (pos : 0 < ticks) (held : ∀ i, 0 < c.held i)
    (fits : c.Allows budget (c.needs saved ticks))
    (top : ∀ i k, c.Allows budget (c.needs k (c.held i)) → k * ticks ≤ saved * c.held i) :
    c.IsBest budget (c.needs saved ticks) := by
  refine ⟨fits, fun other allowed torrents time carries i => ?_, fun other one as_fast i => ?_⟩
  · obtain ⟨j, tightest⟩ := exists_tightest (places := other) held i
    have rate := top j (other j) <| allowed.fewer (c.one_le_needs _ _) fun i =>
      (c.needs_le_iff (held j)).2 ⟨allowed.one i, tightest i⟩
    have slower : torrents * ticks ≤ saved * time := by
      refine Nat.le_of_mul_le_mul_right ?_ (held j)
      calc torrents * ticks * c.held j = torrents * c.held j * ticks := by ring
        _ ≤ other j * time * ticks := Nat.mul_le_mul_right _ (carries j)
        _ = other j * ticks * time := by ring
        _ ≤ saved * c.held j * time := Nat.mul_le_mul_right _ rate
        _ = saved * time * c.held j := by ring
    refine Nat.le_of_mul_le_mul_right ?_ pos
    calc torrents * c.held i * ticks = torrents * ticks * c.held i := by ring
      _ ≤ saved * time * c.held i := Nat.mul_le_mul_right _ slower
      _ = saved * c.held i * time := by ring
      _ ≤ c.needs saved ticks i * ticks * time := Nat.mul_le_mul_right _ (c.needs_carries pos i)
      _ = c.needs saved ticks i * time * ticks := by ring
  · exact (c.needs_le_iff pos).2 ⟨one i, as_fast _ _ (c.needs_carries pos) i⟩

/-- What a rate needs is allowed, if the rate fits into an allowed split and into the limits. -/
theorem Stages.IsBest.carries_if_allowed {c : Stages n} {budget saved ticks : Nat} {places : Fin n → Nat}
    (best : c.IsBest budget places) (pos : 0 < ticks) {other : Fin n → Nat} (one : ∀ i, 1 ≤ other i)
    (within : c.price other ≤ budget) (carries : Carries c.held other saved ticks)
    (limits : ∀ i, ∀ most ∈ c.most i, saved * c.held i ≤ most * ticks) : Carries c.held places saved ticks := by
  refine best.fastest (c.needs saved ticks) ⟨c.one_le_needs _ _, fun i most mem => ?_, ?_⟩ _ _ (c.needs_carries pos)
  · exact (c.needs_le_iff pos).2 ⟨(best.allowed.one i).trans (best.allowed.usable i most mem), limits i most mem⟩
  · exact (c.price_mono fun i => (c.needs_le_iff pos).2 ⟨one i, carries i⟩).trans within

theorem Stages.IsBest.larger_budget {c : Stages n} {less more : Nat} {few many : Fin n → Nat} (le : less ≤ more)
    (best : c.IsBest less few) (better : c.IsBest more many) (i : Fin n) : few i ≤ many i :=
  best.least many better.allowed.one
    (better.fastest few ⟨best.allowed.one, best.allowed.usable, best.allowed.within.trans le⟩) i

theorem Stages.IsBest.limits {c : Stages n} {budget : Nat} {limited free : Fin n → Nat} (best : c.IsBest budget limited)
    (without : c.withoutLimits.IsBest budget free) (saved ticks : Nat) :
    Carries c.held limited saved ticks ↔
      Carries c.held free saved ticks ∧ ∀ i, ∀ most ∈ c.most i, saved * c.held i ≤ most * ticks := by
  constructor
  · intro carries
    refine ⟨without.fastest limited ⟨best.allowed.one, by simp [Stages.withoutLimits], best.allowed.within⟩ _ _ carries,
      fun i most mem => (carries i).trans (Nat.mul_le_mul_right _ (best.allowed.usable i most mem))⟩
  · rintro ⟨carries, limits⟩
    rcases Nat.eq_zero_or_pos ticks with rfl | pos
    · exact fun i => by simpa using carries i
    · exact best.carries_if_allowed pos without.allowed.one without.allowed.within carries limits

/-- One place in each stage is the cheapest split of all. -/
theorem Stages.allows_some_iff (c : Stages n) (budget : Nat) :
    (∃ split, c.Allows budget split) ↔ c.Allows budget (fun _ => 1) :=
  ⟨fun ⟨_, allowed⟩ => allowed.fewer (fun _ => Nat.le_refl 1) allowed.one, fun allowed => ⟨_, allowed⟩⟩

/-- Rounding costs at most one place in each stage: a rate fits if the budget without these is enough for it. -/
theorem Stages.needs_price (c : Stages n) {budget saved ticks : Nat} (pos : 0 < ticks) (enough : c.oneEach ≤ budget)
    (rate : saved * c.perTorrent ≤ (budget - c.oneEach) * ticks) : c.price (c.needs saved ticks) ≤ budget := by
  have each (i : Fin n) : c.needs saved ticks i * ticks ≤ ticks + saved * c.held i := by
    have : c.needs saved ticks i ≤ 1 + saved * c.held i / ticks := by
      refine (c.needs_le_iff pos).2 ⟨Nat.le_add_right 1 _, ?_⟩
      have := Nat.lt_div_mul_add (a := saved * c.held i) pos
      rw [Nat.add_mul, Nat.one_mul]
      omega
    calc c.needs saved ticks i * ticks ≤ (1 + saved * c.held i / ticks) * ticks := Nat.mul_le_mul_right _ this
      _ = ticks + saved * c.held i / ticks * ticks := by ring
      _ ≤ ticks + saved * c.held i := Nat.add_le_add_left (Nat.div_mul_le_self _ _) _
  refine Nat.le_of_mul_le_mul_right ?_ pos
  calc c.price (c.needs saved ticks) * ticks = ∑ i, c.cost i * (c.needs saved ticks i * ticks) := by
        rw [Stages.price, Finset.sum_mul]
        exact Finset.sum_congr rfl fun i _ => by ring
    _ ≤ ∑ i, c.cost i * (ticks + saved * c.held i) := Finset.sum_le_sum fun i _ => Nat.mul_le_mul_left _ (each i)
    _ = c.oneEach * ticks + saved * c.perTorrent := by
        simp only [Stages.oneEach, Stages.perTorrent, Finset.sum_mul, Finset.mul_sum, ← Finset.sum_add_distrib]
        exact Finset.sum_congr rfl fun i _ => by ring
    _ ≤ c.oneEach * ticks + (budget - c.oneEach) * ticks := Nat.add_le_add_left rate _
    _ = budget * ticks := by rw [← Nat.add_mul, Nat.add_sub_cancel' enough]

end StagePlaces

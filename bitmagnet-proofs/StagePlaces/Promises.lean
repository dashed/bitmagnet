module
public import StagePlaces.Proof.Places
public import StagePlaces.Proof.Runs
public import StagePlaces.Proof.Split
import Mathlib.Tactic.Ring
/-!
# The stage with the fewest places for its work is the brake

The first half is about any stages with a fixed number of places, and any way to use them (`IsRun`). `saved` torrents
in so many `ticks` is a rate, so `a * d ≤ b * c` stands for `a / b ≤ c / d`.

The second half is about `bitmagnet_stage_places`, the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that
the call `f x` ends, without a panic and without an overflow, and that its result has the property `P`. `stagesOf`
and `placesOf` only read the numbers of the code.
-/

@[expose] public section

namespace StagePlaces

variable {n : Nat}

/-! ## What places can do -/

/-- **No run saves more than its tightest stage lets through:** `saved / ticks ≤ places i / held i` for every stage.
Nothing is assumed about the order of the work, or that it is any good. -/
theorem no_run_saves_more_than_a_stage_lets_through {held places : Fin n → Nat} {saved ticks : Nat}
    {pieces : Fin n → List Piece} (run : IsRun held places saved ticks pieces) (i : Fin n) :
    saved * held i ≤ places i * ticks :=
  run.carries i

/-- **And that can be reached.** If so many `torrents` come in every `period` ticks, and no stage has fewer places
than they need, then a run saves them all. It goes through the stages in order, and takes the time of one torrent
longer than they needed to come in. The pieces of work last a whole number of periods. -/
theorem what_the_places_let_through_is_reached (each lasts places : Fin n → Nat) (torrents period batches : Nat)
    (pos : 0 < period) (whole : ∀ i, period ∣ lasts i)
    (enough : ∀ i, torrents * (each i * lasts i) ≤ places i * period) :
    ∃ pieces, IsRun (fun i => each i * lasts i) places (batches * torrents) (batches * period + ∑ i, lasts i) pieces ∧
      InOrder pieces ∧ ∀ i, ∀ torrent < batches * torrents,
        placeTime ((pieces i).filter (·.torrent = torrent)) = each i * lasts i := by
  refine ⟨steady torrents period batches each lasts, ⟨fun i p mem => ?_, fun i tick => ?_, fun i => ?_⟩,
    steady_in_order _ _ _ _ _, fun i torrent lt => steady_each lt⟩
  · obtain ⟨lt, start, eq⟩ := mem_steady mem
    have := before_add_le_sum lasts i
    have : p.torrent / torrents * period ≤ batches * period :=
      Nat.mul_le_mul_right _ (Nat.div_lt_of_lt_mul (by rwa [Nat.mul_comm])).le
    omega
  · refine (steady_limit pos (whole i) tick).trans ?_
    obtain ⟨q, eq⟩ := whole i
    refine Nat.le_of_mul_le_mul_right ?_ pos
    calc torrents * each i * (lasts i / period) * period = torrents * (each i * lasts i) := by
          rw [eq, Nat.mul_div_cancel_left _ pos]; ring
      _ ≤ places i * period := enough i
  · exact (steady_placeTime ..).ge

/-! ## What a budget can do -/

/-- **No split saves more than `budget / perTorrent`**, whatever it is. -/
theorem no_split_saves_more_than_the_budget_allows (c : Stages n) {places : Fin n → Nat} {budget saved ticks : Nat}
    {pieces : Fin n → List Piece} (within : c.price places ≤ budget)
    (run : IsRun c.held places saved ticks pieces) : saved * c.perTorrent ≤ budget * ticks :=
  (run.carries.costs).trans (Nat.mul_le_mul_right _ within)

/-- **Places in proportion to `held` get there.** To save `torrents` in each tick, they cost exactly the least that
any split does, and a run saves so many. -/
theorem places_in_proportion_are_the_best (cost each lasts : Fin n → Nat) (torrents batches : Nat) :
    let c : Stages n := ⟨cost, fun i => each i * lasts i⟩
    let places := fun i => torrents * c.held i
    c.price places = torrents * c.perTorrent ∧
      ∃ pieces, IsRun c.held places (batches * torrents) (batches + ∑ i, lasts i) pieces ∧ InOrder pieces := by
  refine ⟨?_, ?_⟩
  · simp only [Stages.price, Stages.perTorrent, Finset.mul_sum]
    exact Finset.sum_congr rfl fun i _ => by ring
  · obtain ⟨pieces, run, order, _⟩ := what_the_places_let_through_is_reached each lasts
      (fun i => torrents * (each i * lasts i)) torrents 1 batches Nat.one_pos (fun i => Nat.one_dvd _)
      (fun i => by rw [Nat.mul_one])
    exact ⟨pieces, by simpa using run, order⟩

/-! ## More places for one stage -/

/-- **More places for a stage change nothing, exactly if another stage is at least as tight.** That goes for two that
are equally tight, too. -/
theorem more_places_change_nothing_iff_another_is_as_tight {held places : Fin n → Nat} (pos : ∀ i, 0 < held i)
    {j : Fin n} {more : Nat} (lt : places j < more) :
    (∀ saved ticks, Carries held (Function.update places j more) saved ticks ↔ Carries held places saved ticks) ↔
      ∃ i, i ≠ j ∧ IsAsTight held places i j :=
  more_changes_nothing_iff pos lt

/-- **Up to the second tightest they help in full:** as long as stage `j` stays the tightest, its places alone say how
much goes through, `more / held j`. -/
theorem more_places_for_the_tightest_help {held places : Fin n → Nat} {j : Fin n} (pos : 0 < held j) {more : Nat}
    (still : ∀ i, i ≠ j → IsAsTight held (Function.update places j more) j i) (saved ticks : Nat) :
    Carries held (Function.update places j more) saved ticks ↔ saved * held j ≤ more * ticks := by
  rw [carries_update_iff]
  refine ⟨And.left, fun here => ⟨here, fun i ne => ?_⟩⟩
  simpa [ne] using (still i ne).lets_through pos (by simpa using here)

/-- **And no further:** however many places stage `j` gets, no run saves more than the others let through. -/
theorem more_places_help_only_up_to_the_second {held places : Fin n → Nat} {j : Fin n} {more saved ticks : Nat}
    {pieces : Fin n → List Piece} (run : IsRun held (Function.update places j more) saved ticks pieces)
    (i : Fin n) (ne : i ≠ j) : saved * held i ≤ places i * ticks := by
  simpa [ne] using run.carries i

end StagePlaces

/-! ## The code -/

namespace bitmagnet_stage_places

open Aeneas Aeneas.Std Result WP
open StagePlaces

variable {N : Usize}

/-- **`places` has an answer whenever one is possible:** if every number of every stage is at least 1, and there is any
way to give each stage a place within the budget. -/
theorem places_has_an_answer_iff_there_is_one (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => out.isSome ↔
      (∀ i, 0 < (stagesOf stages).cost i ∧ 0 < (stagesOf stages).held i) ∧
        ∃ split, (∀ i, 1 ≤ split i) ∧ (stagesOf stages).price split ≤ budget.val ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  have least : (stagesOf stages).price (fun _ => 1) = (stagesOf stages).oneEach := by
    simp [Stages.price, Stages.oneEach]
  rintro (_ | places) said
  · refine iff_of_false (by simp) ?_
    rintro ⟨positive, split, one, within⟩
    rcases said with not | less
    · exact not positive
    · have : (stagesOf stages).oneEach ≤ (stagesOf stages).price split :=
        Finset.sum_le_sum fun i _ => Nat.le_mul_of_pos_right _ (one i)
      omega
  · exact iff_of_true rfl ⟨said.1, fun _ => 1, fun _ => Nat.le_refl 1, least ▸ said.2.1⟩

/-- **They stay within the budget, and each stage has a place.** -/
theorem the_places_stay_within_the_budget (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => ∀ places, out = some places →
      (stagesOf stages).price (placesOf places) ≤ budget.val ∧ ∀ i, 1 ≤ placesOf places i ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  rintro _ said places rfl
  obtain ⟨_, enough, eq⟩ := said
  rw [eq]
  exact ⟨Stages.split_price _ _ enough, fun i => Nat.le_add_right 1 _⟩

/-- **They lose no more than one place in each stage costs.** No split within the budget saves more than
`budget / perTorrent`. With these places a run saves every `torrents / period` up to
`(budget - oneEach) / perTorrent`, whatever the pieces of work are that `held` is made of. -/
theorem the_places_save_what_the_budget_allows (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => ∀ places, out = some places →
      ∀ (each lasts : Fin N.val → Nat) (torrents period batches : Nat), 0 < period → (∀ i, period ∣ lasts i) →
        (∀ i, (stagesOf stages).held i = each i * lasts i) →
        torrents * (stagesOf stages).perTorrent ≤ (budget.val - (stagesOf stages).oneEach) * period →
        ∃ pieces, IsRun (stagesOf stages).held (placesOf places) (batches * torrents)
          (batches * period + ∑ i, lasts i) pieces ∧ InOrder pieces ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  rintro _ said places rfl each lasts torrents period batches pos whole held rate
  obtain ⟨positive, _, eq⟩ := said
  have costs (i : Fin N.val) : 0 < (stagesOf stages).perTorrent := by
    have one := Finset.single_le_sum (f := fun i => (stagesOf stages).cost i * (stagesOf stages).held i)
      (fun _ _ => Nat.zero_le _) (Finset.mem_univ i)
    exact (Nat.mul_pos (positive i).1 (positive i).2).trans_le one
  have : (stagesOf stages).held = fun i => each i * lasts i := funext held
  obtain ⟨pieces, run, order, _⟩ := what_the_places_let_through_is_reached each lasts (placesOf places) torrents
    period batches pos whole fun i => by
      rw [eq, ← held i]
      exact Stages.split_carries _ (costs i) rate i
  exact ⟨pieces, this ▸ run, order⟩

end bitmagnet_stage_places

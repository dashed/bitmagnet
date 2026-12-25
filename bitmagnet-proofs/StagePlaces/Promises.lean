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
and `placesOf` only read the numbers of the code. `Allows` says which splits there are to choose from: one place at
least in each stage, no more than its limit `most`, and no more than the budget in all.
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

/-- **A rate limit is as good as a number of places.** If stage `i` starts at most `starts` pieces of work in any
`period`, and none of them holds its place for longer than `periods` of these, then the run is also one with
`starts * periods` places in that stage, however many it has. So by the first theorem it saves no more than these let
through, and more places there change nothing. -/
theorem a_rate_limit_is_a_number_of_places {held places : Fin n → Nat} {saved ticks : Nat}
    {pieces : Fin n → List Piece} (run : IsRun held places saved ticks pieces) {i : Fin n}
    {starts period periods : Nat} (limit : StartsAtMost starts period (pieces i))
    (short : ∀ p ∈ pieces i, p.held ≤ periods * period) :
    IsRun held (Function.update places i (starts * periods)) saved ticks pieces := by
  refine ⟨run.ends, fun j tick => ?_, run.needs⟩
  by_cases same : j = i
  · subst same
    simpa using atWork_le_of_startsAtMost limit short tick
  · simpa [same] using run.limit j tick

/-! ## What a budget can do -/

/-- **No split saves more than `budget / perTorrent`**, whatever it is. -/
theorem no_split_saves_more_than_the_budget_allows (c : Stages n) {places : Fin n → Nat} {budget saved ticks : Nat}
    {pieces : Fin n → List Piece} (within : c.price places ≤ budget)
    (run : IsRun c.held places saved ticks pieces) : saved * c.perTorrent ≤ budget * ticks :=
  (run.carries.costs).trans (Nat.mul_le_mul_right _ within)

/-- **Places in proportion to `held` get there.** To save `torrents` in each tick, they cost exactly the least that
any split does, and a run saves so many. -/
theorem places_in_proportion_are_the_best (cost each lasts : Fin n → Nat) (torrents batches : Nat) :
    let c : Stages n := ⟨cost, fun i => each i * lasts i, fun _ => none⟩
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

/-- **`places` has an answer exactly if one is possible:** if `cost` and `held` of every stage are at least 1, and there
is any split to choose. -/
theorem places_has_an_answer_iff_there_is_one (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => out.isSome ↔
      (∀ i, 0 < (stagesOf stages).cost i ∧ 0 < (stagesOf stages).held i) ∧
        ∃ split, (stagesOf stages).Allows budget.val split ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  rintro (_ | places) said
  · exact iff_of_false (by simp) fun ⟨positive, possible⟩ => said.elim (· positive) (· possible)
  · exact iff_of_true rfl ⟨said.1, _, said.2.allowed⟩

/-- **They stay within the budget, each stage has a place, and none has more than its limit.** -/
theorem the_places_stay_within_the_budget (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => ∀ places, out = some places →
      (stagesOf stages).price (placesOf places) ≤ budget.val ∧ (∀ i, 1 ≤ placesOf places i) ∧
        ∀ i, ∀ most ∈ (stagesOf stages).most i, placesOf places i ≤ most ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  rintro _ said places rfl
  exact ⟨said.2.allowed.within, said.2.allowed.one, said.2.allowed.usable⟩

/-- **No split is faster:** whatever rate `saved / ticks` goes through all stages of any other split that there is to
choose, goes through all stages of this one. -/
theorem no_split_within_the_budget_is_faster (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => ∀ places, out = some places →
      ∀ other, (stagesOf stages).Allows budget.val other → ∀ saved ticks,
        Carries (stagesOf stages).held other saved ticks →
          Carries (stagesOf stages).held (placesOf places) saved ticks ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  rintro _ said places rfl
  exact said.2.fastest

/-- **None that is as fast costs less.** It has at least as many places in every single stage. That goes for any split
with a place in each stage, also for one above the budget or above a limit. -/
theorem none_as_fast_costs_less (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => ∀ places, out = some places →
      ∀ other, (∀ i, 1 ≤ other i) →
        (∀ saved ticks, Carries (stagesOf stages).held (placesOf places) saved ticks →
          Carries (stagesOf stages).held other saved ticks) →
        (∀ i, placesOf places i ≤ other i) ∧
          (stagesOf stages).price (placesOf places) ≤ (stagesOf stages).price other ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  rintro _ said places rfl other one as_fast
  have le := said.2.least other one as_fast
  exact ⟨le, Stages.price_mono _ le⟩

/-- **A larger budget is never worse:** it has an answer too, and no stage has fewer places in it. -/
theorem a_larger_budget_is_never_worse (less more : U64) (le : less.val ≤ more.val) (stages : Array Stage N) :
    places less stages ⦃ out => places more stages ⦃ out' => ∀ few, out = some few →
      ∃ many, out' = some many ∧ ∀ i, placesOf few i ≤ placesOf many i ⦄ ⦄ := by
  refine spec_mono (places_spec less stages) fun out said => ?_
  refine spec_mono (places_spec more stages) ?_
  rintro out' said' few rfl
  obtain ⟨positive, best⟩ := said
  rcases out' with _ | many
  · have allowed := best.allowed
    exact (said'.elim (· positive) (· ⟨_, allowed.one, allowed.usable, allowed.within.trans le⟩)).elim
  · exact ⟨many, rfl, best.larger_budget le said'.2⟩

/-- **What a rate limit does to the best rate:** it is the lower one of the best rate without any limits and of what each
limit lets through, `most / held i`. A rate goes through this split exactly if it goes through the best split of the same
stages without limits, and through each limit. -/
theorem a_rate_limit_caps_the_best_rate (budget : U64) (stages free : Array Stage N)
    (same : stagesOf free = (stagesOf stages).withoutLimits) :
    places budget stages ⦃ out => places budget free ⦃ out' => ∀ limited, out = some limited →
      ∃ unlimited, out' = some unlimited ∧ ∀ saved ticks,
        (Carries (stagesOf stages).held (placesOf limited) saved ticks ↔
          Carries (stagesOf stages).held (placesOf unlimited) saved ticks ∧
            ∀ i, ∀ most ∈ (stagesOf stages).most i, saved * (stagesOf stages).held i ≤ most * ticks) ⦄ ⦄ := by
  refine spec_mono (places_spec budget stages) fun out said => ?_
  refine spec_mono (places_spec budget free) ?_
  rintro out' said' limited rfl
  obtain ⟨positive, best⟩ := said
  rcases out' with _ | unlimited
  · simp only [same] at said'
    have allowed := best.allowed
    exact (said'.elim (· positive) (· ⟨_, allowed.one, by simp [Stages.withoutLimits], allowed.within⟩)).elim
  · have without := said'.2
    rw [same] at without
    exact ⟨unlimited, rfl, best.limits without⟩

/-- **Whole numbers cost no more than one place in each stage.** No split within the budget saves more than
`budget / perTorrent`. With these places a run saves every `torrents / period` up to
`(budget - oneEach) / perTorrent` that the limits let through, whatever the pieces of work are that `held` is made
of. -/
theorem the_places_save_what_the_budget_allows (budget : U64) (stages : Array Stage N) :
    places budget stages ⦃ out => ∀ places, out = some places →
      ∀ (each lasts : Fin N.val → Nat) (torrents period batches : Nat), 0 < period → (∀ i, period ∣ lasts i) →
        (∀ i, (stagesOf stages).held i = each i * lasts i) →
        torrents * (stagesOf stages).perTorrent ≤ (budget.val - (stagesOf stages).oneEach) * period →
        (∀ i, ∀ most ∈ (stagesOf stages).most i, torrents * (stagesOf stages).held i ≤ most * period) →
        ∃ pieces, IsRun (stagesOf stages).held (placesOf places) (batches * torrents)
          (batches * period + ∑ i, lasts i) pieces ∧ InOrder pieces ⦄ := by
  refine spec_mono (places_spec budget stages) ?_
  rintro _ said places rfl each lasts torrents period batches pos whole held rate limits
  have best := said.2
  have enough : (stagesOf stages).oneEach ≤ budget.val := by
    have := ((stagesOf stages).price_mono best.allowed.one).trans best.allowed.within
    simpa [Stages.price, Stages.oneEach] using this
  have carries := best.carries_if_allowed pos (Stages.one_le_needs _ _ _) (Stages.needs_price _ pos enough rate)
    (Stages.needs_carries _ pos) limits
  have : (stagesOf stages).held = fun i => each i * lasts i := funext held
  obtain ⟨pieces, run, order, _⟩ := what_the_places_let_through_is_reached each lasts (placesOf places) torrents
    period batches pos whole fun i => by rw [← held i]; exact carries i
  exact ⟨pieces, this ▸ run, order⟩

end bitmagnet_stage_places

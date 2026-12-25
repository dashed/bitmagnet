module
public import StagePlaces.Spec
import Mathlib.Order.Interval.Finset.Nat
import Mathlib.Tactic.Ring
/-! What a run can do, and a run that does it. -/

@[expose] public section

namespace StagePlaces

variable {n : Nat}

/-- Two ways to count the same: piece by piece, and tick by tick. -/
theorem placeTime_eq (pieces : List Piece) (ticks : Nat) (ends : ∀ p ∈ pieces, p.start + p.held ≤ ticks) :
    placeTime pieces = ∑ tick ∈ Finset.range ticks, atWork pieces tick := by
  induction pieces with
  | nil => simp [placeTime, atWork]
  | cons p rest ih =>
    have one : ∑ tick ∈ Finset.range ticks, (if p.isAtWork tick then 1 else 0) = p.held := by
      have here := ends p (by simp)
      rw [← Finset.card_filter]
      have : (Finset.range ticks).filter (fun tick => p.isAtWork tick = true) = Finset.Ico p.start (p.start + p.held) := by
        ext tick
        simp only [Piece.isAtWork, Finset.mem_filter, Finset.mem_range, Finset.mem_Ico, Bool.and_eq_true,
          decide_eq_true_eq]
        omega
      rw [this, Nat.card_Ico]
      omega
    have others := ih fun q hq => ends q (by simp [hq])
    simp only [placeTime, atWork, List.map_cons, List.sum_cons, List.countP_cons] at others ⊢
    rw [Finset.sum_add_distrib, one, others, Nat.add_comm]

theorem IsRun.carries {held places : Fin n → Nat} {saved ticks : Nat} {pieces : Fin n → List Piece}
    (run : IsRun held places saved ticks pieces) : Carries held places saved ticks := by
  intro i
  refine (run.needs i).trans ?_
  rw [placeTime_eq (pieces i) ticks (run.ends i)]
  refine (Finset.sum_le_sum fun tick _ => run.limit i tick).trans ?_
  simp [Nat.mul_comm]

theorem Carries.costs {c : Stages n} {places : Fin n → Nat} {saved ticks : Nat}
    (carries : Carries c.held places saved ticks) : saved * c.perTorrent ≤ c.price places * ticks := by
  simp only [Stages.perTorrent, Stages.price, Finset.mul_sum, Finset.sum_mul]
  refine Finset.sum_le_sum fun i _ => ?_
  calc saved * (c.cost i * c.held i) = c.cost i * (saved * c.held i) := by ring
    _ ≤ c.cost i * (places i * ticks) := Nat.mul_le_mul_left _ (carries i)
    _ = c.cost i * places i * ticks := by ring

/-! ## A rate limit -/

theorem countP_le_add {α : Type} {p q r : α → Bool} (cover : ∀ a, p a → q a ∨ r a) (l : List α) :
    l.countP p ≤ l.countP q + l.countP r := by
  induction l with
  | nil => simp
  | cons a l ih =>
    have := cover a
    simp only [List.countP_cons]
    cases hp : p a <;> cases hq : q a <;> cases hr : r a <;> simp_all <;> omega

/-- Whoever starts at most `starts` pieces in each `period`, and is done with each after `periods` of them, never has
more than `starts * periods` in hand. -/
theorem atWork_le_of_startsAtMost {starts period periods : Nat} {pieces : List Piece}
    (limit : StartsAtMost starts period pieces) (short : ∀ p ∈ pieces, p.held ≤ periods * period) (tick : Nat) :
    atWork pieces tick ≤ starts * periods := by
  have started (q : Nat) :
      pieces.countP (fun p => p.start ≤ tick && tick < p.start + q * period) ≤ starts * q := by
    induction q with
    | zero =>
      refine Nat.le_of_eq (List.countP_eq_zero.2 fun p _ => ?_)
      simp only [Nat.zero_mul, Nat.add_zero, Bool.and_eq_true, decide_eq_true_eq]
      omega
    | succ q ih =>
      have window := limit (tick + 1 - (q + 1) * period)
      refine (countP_le_add (fun p => ?_) pieces).trans (Nat.add_le_add ih window)
      simp only [Bool.and_eq_true, decide_eq_true_eq, Nat.add_mul, Nat.one_mul]
      omega
  refine (List.countP_mono_left fun p mem => ?_).trans (started periods)
  have := short p mem
  simp only [Piece.isAtWork, Bool.and_eq_true, decide_eq_true_eq]
  omega

/-! ## Steady work -/

/-- When stage `i` can begin with what came in at tick 0. -/
def before (lasts : Fin n → Nat) (i : Fin n) : Nat := ∑ j ∈ Finset.univ.filter (· < i), lasts j

theorem before_add_le {lasts : Fin n → Nat} {i j : Fin n} (lt : i < j) : before lasts i + lasts i ≤ before lasts j := by
  unfold before
  rw [Nat.add_comm, ← Finset.sum_insert (by simp)]
  refine Finset.sum_le_sum_of_subset fun k hk => ?_
  simp only [Finset.mem_insert, Finset.mem_filter, Finset.mem_univ, true_and] at hk ⊢
  rcases hk with rfl | hk
  · exact lt
  · exact hk.trans lt

theorem before_add_le_sum (lasts : Fin n → Nat) (i : Fin n) : before lasts i + lasts i ≤ ∑ j, lasts j := by
  unfold before
  rw [Nat.add_comm, ← Finset.sum_insert (by simp)]
  exact Finset.sum_le_sum_of_subset (Finset.subset_univ _)

/-- Every `period` ticks so many `torrents` come in. Each needs `each i` pieces of work in stage `i`, which last
`lasts i` ticks and start together, as soon as the stage before is done. -/
def steady (torrents period batches : Nat) (each lasts : Fin n → Nat) (i : Fin n) : List Piece :=
  (List.range (batches * torrents)).flatMap fun t =>
    List.replicate (each i) ⟨t, t / torrents * period + before lasts i, lasts i⟩

theorem mem_steady {torrents period batches : Nat} {each lasts : Fin n → Nat} {i : Fin n} {p : Piece}
    (mem : p ∈ steady torrents period batches each lasts i) :
    p.torrent < batches * torrents ∧ p.start = p.torrent / torrents * period + before lasts i ∧ p.held = lasts i := by
  simp only [steady, List.mem_flatMap, List.mem_range, List.mem_replicate] at mem
  obtain ⟨t, lt, _, rfl⟩ := mem
  exact ⟨lt, rfl, rfl⟩

theorem steady_in_order (torrents period batches : Nat) (each lasts : Fin n → Nat) :
    InOrder (steady torrents period batches each lasts) := by
  intro i j lt p hp q hq same
  obtain ⟨_, start, held⟩ := mem_steady hp
  obtain ⟨_, start', _⟩ := mem_steady hq
  have := before_add_le (lasts := lasts) lt
  rw [start, held, start', same]
  omega

theorem steady_placeTime (torrents period batches : Nat) (each lasts : Fin n → Nat) (i : Fin n) :
    placeTime (steady torrents period batches each lasts i) = batches * torrents * (each i * lasts i) := by
  simp only [placeTime, steady]
  induction batches * torrents with
  | zero => simp
  | succ k ih =>
    rw [List.range_succ, List.flatMap_append, List.map_append, List.sum_append, ih]
    simp [Nat.add_mul]

/-- Each torrent gets the work that it needs. -/
theorem steady_each {torrents period batches : Nat} {each lasts : Fin n → Nat} {i : Fin n} {torrent : Nat}
    (lt : torrent < batches * torrents) :
    placeTime ((steady torrents period batches each lasts i).filter (·.torrent = torrent)) = each i * lasts i := by
  simp only [steady]
  generalize batches * torrents = all at lt
  induction all with
  | zero => omega
  | succ k ih =>
    rw [List.range_succ, List.flatMap_append, List.filter_append]
    rcases Nat.lt_succ_iff_lt_or_eq.1 lt with less | rfl
    · have : k ≠ torrent := by omega
      simpa [placeTime, List.filter_replicate, this] using ih less
    · have none : ((List.range torrent).flatMap fun t => List.replicate (each i)
          (⟨t, t / torrents * period + before lasts i, lasts i⟩ : Piece)).filter (·.torrent = torrent) = [] := by
        simp only [List.filter_eq_nil_iff, List.mem_flatMap, List.mem_range, List.mem_replicate]
        rintro p ⟨t, less, _, rfl⟩
        simpa using (by omega : t ≠ torrent)
      rw [none]
      simp [placeTime]

theorem steady_limit {torrents period batches : Nat} {each lasts : Fin n → Nat} {i : Fin n} (pos : 0 < period)
    (whole : period ∣ lasts i) (tick : Nat) :
    atWork (steady torrents period batches each lasts i) tick ≤ torrents * each i * (lasts i / period) := by
  obtain ⟨q, eq⟩ := whole
  have count : atWork (steady torrents period batches each lasts i) tick =
      each i * ((Finset.range (batches * torrents)).filter fun t =>
        t / torrents * period + before lasts i ≤ tick ∧
          tick < t / torrents * period + before lasts i + lasts i).card := by
    rw [Finset.card_filter, Finset.mul_sum]
    simp only [atWork, steady]
    induction batches * torrents with
    | zero => simp
    | succ k ih =>
      rw [List.range_succ, List.flatMap_append, List.countP_append, ih, Finset.sum_range_succ]
      simp only [List.flatMap_cons, List.flatMap_nil, List.append_nil, List.countP_replicate, Piece.isAtWork,
        Bool.and_eq_true, decide_eq_true_eq]
      split <;> simp
  rw [count, eq, Nat.mul_div_cancel_left _ pos]
  rcases Nat.eq_zero_or_pos torrents with rfl | some
  · simp
  let x := (tick - before lasts i) / period
  have sub : ((Finset.range (batches * torrents)).filter fun t =>
      t / torrents * period + before lasts i ≤ tick ∧ tick < t / torrents * period + before lasts i + period * q) ⊆
      Finset.Ico ((x + 1 - q) * torrents) ((x + 1) * torrents) := by
    intro t ht
    simp only [Finset.mem_filter, Finset.mem_Ico] at ht ⊢
    obtain ⟨_, from_, to_⟩ := ht
    have low : t / torrents ≤ x := (Nat.le_div_iff_mul_le pos).2 (by omega)
    have high : x < t / torrents + q := by
      refine (Nat.div_lt_iff_lt_mul pos).2 ?_
      rw [Nat.add_mul, Nat.mul_comm q period]
      have := Nat.mul_le_mul_right period low
      omega
    have down : x + 1 - q ≤ t / torrents := Nat.sub_le_of_le_add high
    exact ⟨(Nat.le_div_iff_mul_le some).1 down, (Nat.div_lt_iff_lt_mul some).1 (Nat.lt_succ_of_le low)⟩
  have card := Finset.card_le_card sub
  rw [Nat.card_Ico, ← Nat.sub_mul] at card
  calc _ ≤ each i * ((x + 1 - (x + 1 - q)) * torrents) := Nat.mul_le_mul_left _ card
    _ ≤ each i * (q * torrents) := Nat.mul_le_mul_left _ (Nat.mul_le_mul_right _ (by omega))
    _ = torrents * each i * q := by ring

end StagePlaces

/-!
# Accounting for occurrences across crawler stages

Each observation is a settled prefix. An outstanding request belongs to an item
the stage has taken but has neither handed on nor counted as an exit. More items
can still be held, for example in a batch waiting for its last row.
-/

namespace Bitmagnet.Crawler.Flow

structure Stage where
  received : Nat
  taken : Nat
  passed : Nat
  ended : Nat
  dropped : Nat
  unsure : Nat
  asked : Nat

def Stage.left (s : Stage) : Nat := s.ended + s.dropped + s.unsure

def Stage.inside (s : Stage) : Nat :=
  (s.received - s.taken) + (s.taken - (s.passed + s.left))

def Stage.fits (drained : Bool) (s : Stage) : Bool :=
  decide (s.taken ≤ s.received ∧ s.passed + s.left + s.asked ≤ s.taken ∧
    (drained = true → s.received = s.passed + s.left))

/-- For a stage producing one result per successful item, a handoff needs
a result and an outstanding request still needs an item of its own. -/
def Stage.resultsFit (s : Stage) (results : Nat) : Bool :=
  decide (s.passed ≤ results ∧ results + s.ended + s.unsure + s.asked ≤ s.taken)

/-- Each result has been handed on, was dropped, or still waits for room.
Some drops may have happened before a result was produced. -/
theorem Stage.results_fit_iff (s : Stage) (results : Nat) (drained : Bool)
    (ok : s.fits drained = true) :
    s.resultsFit results = true ↔ ∃ lost waiting : Nat,
      results = s.passed + lost + waiting ∧ lost ≤ s.dropped ∧
      s.passed + s.left + s.asked + waiting ≤ s.taken ∧
      (drained = true → waiting = 0) := by
  simp only [Stage.fits, decide_eq_true_eq] at ok
  simp only [Stage.resultsFit, decide_eq_true_eq]
  simp only [Stage.left] at ok ⊢
  constructor
  · intro bounds
    let lost := min s.dropped (results - s.passed)
    refine ⟨lost, results - (s.passed + lost), ?_⟩
    dsimp [lost]
    refine ⟨by omega, by omega, by omega, ?_⟩
    intro done
    have := ok.2.2 done
    omega
  · rintro ⟨lost, waiting, eq, drops, room, _⟩
    omega

/-- Each handoff counts once at each end. Only a new input adds to the total. -/
def accepts (drained : Bool) (offered : Nat) (stages : List Stage) : Bool :=
  stages.all (Stage.fits drained) &&
    (stages.map Stage.received).sum == offered + (stages.map Stage.passed).sum

private theorem combine (drained : Bool) (stages : List Stage)
    (fits : stages.all (Stage.fits drained) = true) :
    (stages.map Stage.received).sum = (stages.map Stage.passed).sum +
      (stages.map Stage.left).sum + (stages.map Stage.inside).sum ∧
    (drained = true → (stages.map Stage.inside).sum = 0) := by
  induction stages with
  | nil => simp
  | cons s rest ih =>
    simp only [List.all_cons, Bool.and_eq_true, Stage.fits, decide_eq_true_eq] at fits
    have tail := ih fits.2
    have localFits := fits.1
    simp only [List.map_cons, List.sum_cons]
    rw [Stage.inside]
    constructor
    · omega
    · intro done
      have empty := localFits.2.2 done
      have allEmpty := tail.2 done
      omega

/-- At every accepted prefix, every input is still inside or counted at an exit.
At drain, the exit counts alone account for all inputs. This counts occurrences while leaving
identity to the caller. -/
theorem counted (drained : Bool) (offered : Nat) (stages : List Stage)
    (checked : accepts drained offered stages = true) :
    offered = (stages.map Stage.inside).sum + (stages.map Stage.left).sum ∧
    (drained = true → offered = (stages.map Stage.left).sum) := by
  simp only [accepts, Bool.and_eq_true, beq_iff_eq] at checked
  have total := combine drained stages checked.1
  constructor
  · omega
  · intro done
    have empty := total.2 done
    omega

/-- Restore inputs already counted as duplicates at this stage. -/
def Stage.withDuplicates (s : Stage) (extra : Nat) : Stage :=
  {s with received := s.received + extra, taken := s.taken + extra, ended := s.ended + extra}

/-- A check on distinct inputs also accounts for any extra occurrences that
Triage took and counted as duplicates before sending anything on. -/
theorem accepts_with_duplicates (drained : Bool) (n extra : Nat) (s : Stage) (pre post : List Stage) :
    accepts drained (n + extra) (pre ++ s.withDuplicates extra :: post) = true ↔
      accepts drained n (pre ++ s :: post) = true := by
  have same : (s.withDuplicates extra).fits drained = true ↔ s.fits drained = true := by
    unfold Stage.fits
    constructor <;> intro h <;> apply decide_eq_true <;>
      have hs := of_decide_eq_true h
    all_goals
      simp only [Stage.left, Stage.withDuplicates] at hs ⊢
      rcases hs with ⟨a, b, done⟩
      refine ⟨by omega, by omega, ?_⟩
      intro over
      specialize done over
      omega
  simp only [accepts, Bool.and_eq_true, List.all_append, List.all_cons, same, beq_iff_eq,
    List.map_append, List.map_cons, List.sum_append, List.sum_cons]
  simp only [Stage.withDuplicates]
  constructor <;> rintro ⟨fits, total⟩ <;> exact ⟨fits, by omega⟩

/-- Restore those occurrences to the number offered and the exits.
The caller still has to observe that each duplicate ended here. -/
theorem counted_with_duplicates (drained : Bool) (n extra : Nat) (s : Stage) (pre post : List Stage)
    (normalized : accepts drained n (pre ++ s :: post) = true) :
    let actual := pre ++ s.withDuplicates extra :: post
    n + extra = (actual.map Stage.inside).sum + (actual.map Stage.left).sum ∧
    (drained = true → n + extra = (actual.map Stage.left).sum) :=
  counted _ _ _ ((accepts_with_duplicates drained n extra s pre post).2 normalized)

/-!
## A closed sequence of observations

Count one move when a stage takes an occurrence and one when it hands it
on or records its exit. An interrupted queued item does both at once.
The wait for an answer or for room on the way back makes no move.
-/

def Stage.moves (s : Stage) : Nat := s.taken + s.passed + s.left

/-- Moves still to make or skipped by leaving here. A queued occurrence
also needs its take. Each further stage would take and dispose of it. -/
def Stage.unused (s : Stage) (after : Nat) : Nat :=
  (s.received - s.taken) + s.inside + 2 * after * (s.inside + s.left)

private theorem Stage.budget (s : Stage) (after : Nat) (fits : s.fits false = true) :
    s.moves + s.unused after + 2 * after * s.passed = (2 * after + 2) * s.received := by
  simp only [Stage.fits, decide_eq_true_eq] at fits
  have split : s.inside + s.left + s.passed = s.received := by
    unfold Stage.inside
    omega
  have cost := congrArg (fun n => 2 * after * n) split
  simp only [Nat.mul_add] at cost
  simp only [moves, unused, Nat.mul_add, Nat.add_mul]
  omega

/-- The reader checks the names and order of the exit reasons before
forming the per-stage sums. Keep each count as well as the sum. -/
def exitsGrow (before after : List Nat) : Bool :=
  before.isEqv after (fun a b => decide (a ≤ b))

/-- Once an exit is counted, its reason cannot lose a count over any
finite sequence of accepted observations. -/
theorem exit_mono (p : Nat → List Nat) {i j : Nat} (later : i ≤ j)
    (inOrder : ∀ k, i ≤ k → k < j → exitsGrow (p k) (p (k+1)) = true)
    (reason : Nat) (early : reason < (p i).length) :
    ∃ late : reason < (p j).length, (p i)[reason] ≤ (p j)[reason] := by
  induction later with
  | refl => exact ⟨early, Nat.le_refl _⟩
  | @step k bound ih =>
    obtain ⟨prev, le⟩ := ih fun n h hn => inOrder n h (Nat.lt_succ_of_lt hn)
    have step := inOrder k bound (Nat.lt_succ_self _)
    unfold exitsGrow at step
    obtain ⟨same, grows⟩ := (List.isEqv_eq_true_iff_getElem _).mp step
    exact ⟨same ▸ prev, Nat.le_trans le (of_decide_eq_true (grows reason prev))⟩

structure Pipeline where
  triage : Stage
  peers : Stage
  metadata : Stage
  torrent : Stage
  scrape : Stage
  source : Stage
  direct : Nat
  saved : Nat

namespace Pipeline

def stages (p : Pipeline) := [p.triage, p.peers, p.metadata, p.torrent, p.scrape, p.source]

def valid (p : Pipeline) (drained : Bool) : Bool :=
  accepts drained p.triage.received p.stages && decide (
    p.triage.passed = p.peers.received + p.direct ∧
    p.peers.passed = p.metadata.received ∧ p.metadata.passed = p.torrent.received ∧
    p.torrent.passed + p.direct = p.scrape.received ∧
    p.scrape.passed = p.source.received ∧ p.source.passed = 0)

def moves (p : Pipeline) : Nat := (p.stages.map Stage.moves).sum

def unused (p : Pipeline) : Nat :=
  p.triage.unused 5 + p.peers.unused 4 + p.metadata.unused 3 + p.torrent.unused 2 +
    p.scrape.unused 1 + p.source.unused 0

/-- A direct scrape skips three stages. Repeated inputs are separate
occurrences, including those that leave immediately at triage. -/
theorem budget (p : Pipeline) (ok : p.valid false = true) :
    p.moves + 6 * p.direct + p.unused = 12 * p.triage.received := by
  simp only [valid, accepts, Bool.and_eq_true, decide_eq_true_eq] at ok
  have fits := List.all_eq_true.mp ok.1.1
  have t := p.triage.budget 5 (fits _ (by simp [stages]))
  have g := p.peers.budget 4 (fits _ (by simp [stages]))
  have m := p.metadata.budget 3 (fits _ (by simp [stages]))
  have w := p.torrent.budget 2 (fits _ (by simp [stages]))
  have s := p.scrape.budget 1 (fits _ (by simp [stages]))
  have e := p.source.budget 0 (fits _ (by simp [stages]))
  simp only [moves, stages, List.map_cons, List.map_nil, List.sum_cons, List.sum_nil, unused]
  omega

private def extendsStage (a b : Stage) : Bool := decide (
  a.received ≤ b.received ∧ a.taken ≤ b.taken ∧ a.passed ≤ b.passed ∧
  a.ended ≤ b.ended ∧ a.dropped ≤ b.dropped ∧ a.unsure ≤ b.unsure)

/-- A current request can go away. Cumulative dispositions cannot.
Check each route into Scrape separately even when their sum grows. -/
def follows (a b : Pipeline) : Bool :=
  decide (a.direct ≤ b.direct) && (a.stages.zipWith extendsStage b.stages).all id

/-- The progress argument only needs the stage counters. The driver
also reports the cumulative number of confirmed saves. -/
def followsWithSaves (a b : Pipeline) : Bool :=
  a.follows b && decide (a.saved ≤ b.saved)

/-- A confirmed save stays counted through any finite sequence of
observations, even if its pending handoff is later dropped. -/
theorem saved_mono (p : Nat → Pipeline) {i j : Nat} (later : i ≤ j)
    (inOrder : ∀ k, i ≤ k → k < j → (p k).followsWithSaves (p (k+1)) = true) :
    (p i).saved ≤ (p j).saved := by
  induction later with
  | refl => exact Nat.le_refl _
  | @step k bound ih =>
    have step := inOrder k bound (Nat.lt_succ_self _)
    simp only [followsWithSaves, Bool.and_eq_true, decide_eq_true_eq] at step
    exact Nat.le_trans (ih fun n h hn => inOrder n h (Nat.lt_succ_of_lt hn)) step.2

private theorem ordered (a b : Pipeline) (checked : a.follows b = true) : a.moves ≤ b.moves := by
  simp [follows, stages, extendsStage] at checked
  simp [moves, stages, Stage.moves, Stage.left]
  omega

/-- Once intake has closed, assume an occupied pipeline eventually
takes, hands on or terminates some occurrence. There may be arbitrarily
many unchanged observations in between. This is a fairness assumption
on the workers and their environment, including the stop deadline. -/
theorem drains (p : Nat → Pipeline) (inputs : Nat)
    (closed : ∀ i, (p i).triage.received = inputs)
    (validSteps : ∀ i, (p i).valid false = true)
    (inOrder : ∀ i, (p i).follows (p (i+1)) = true)
    (fair : ∀ i, 0 < ((p i).stages.map Stage.inside).sum →
      ∃ j, i < j ∧ (p i).moves < (p j).moves) :
    ∃ t, ∀ i, t ≤ i → ((p i).stages.map Stage.inside).sum = 0 ∧
      inputs = ((p i).stages.map Stage.left).sum := by
  have maximum (bound : Nat) (upper : ∀ i, (p i).moves ≤ bound) :
      ∃ t, ∀ j, (p j).moves ≤ (p t).moves := by
    induction bound with
    | zero => exact ⟨0, fun j => Nat.le_trans (upper j) (Nat.zero_le _)⟩
    | succ k ih =>
      by_cases h : ∃ t, (p t).moves = k+1
      · obtain ⟨t, ht⟩ := h
        exact ⟨t, fun j => ht.symm ▸ upper j⟩
      exact ih fun i => Nat.le_of_lt_succ (Nat.lt_of_le_of_ne (upper i) (fun e => h ⟨i, e⟩))
  obtain ⟨t, maximal⟩ := maximum (12 * inputs) fun i => by
    have eq := budget (p i) (validSteps i)
    rw [closed i] at eq
    omega
  refine ⟨t, fun i later => ?_⟩
  have reached : (p t).moves ≤ (p i).moves := by
    induction later with
    | refl => exact Nat.le_refl _
    | step _ ih => exact Nat.le_trans ih (ordered _ _ (inOrder _))
  have done : ((p i).stages.map Stage.inside).sum = 0 := by
    apply Nat.eq_zero_of_not_pos
    intro live
    obtain ⟨j, _, step⟩ := fair i live
    exact (Nat.not_lt_of_ge (Nat.le_trans (maximal j) reached)) step
  have check := validSteps i
  simp only [valid, Bool.and_eq_true] at check
  have accounted := (counted _ _ _ check.1).1
  rw [done, Nat.zero_add, closed i] at accounted
  exact ⟨done, accounted⟩

end Pipeline

end Bitmagnet.Crawler.Flow

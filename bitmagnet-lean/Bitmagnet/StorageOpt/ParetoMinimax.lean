/-!
# CEGIS soundness, Pareto dominance, minimax optimality, and branch-and-bound (#796)

Formal, unbounded mathematical foundations for offline storage-design search:

1. Explicit verification outcomes (`provedSound`, `refuted`, `unknown`) and
   CEGIS counterexample / family pruning soundness (`cegis_refuted_never_sound`,
   `cegis_sound_never_pruned`, `cegis_family_pruning_sound`,
   `cegis_admitted_sound_only`).
2. Exact non-negative rational objective arithmetic (`PosRat`) with strictly
   positive denominators, Pareto dominance order properties
   (`pareto_dominates_irrefl`, `pareto_dominates_trans`,
   `pareto_dominates_asymm`), and guaranteed non-emptiness of the Pareto
   frontier on every finite nonempty feasible sound set
   (`pareto_frontier_nonempty`).
3. Finite minimax optimality certificate (`minimax_witness_optimal`) and exact
   branch-and-bound pruning soundness for both scalar minimax
   (`branch_and_bound_pruning_sound`) and multi-objective Pareto search
   (`branch_and_bound_pareto_pruning_sound`).
4. Direction monotonicity for normalized cost ratios (`cost_ratio_monotone`)
   and inverted throughput penalties (`throughput_penalty_antitone`,
   `throughput_penalty_strict_antitone`).
5. Negative-control theorems proving that treating `unknown` as sound admits
   unsound designs (`negative_control_unknown_as_sound_admits_invalid`) and
   reversing throughput direction selects a strictly Pareto-dominated design
   (`negative_control_reversed_throughput_selects_dominated`).
-/

namespace Bitmagnet.StorageOpt.ParetoMinimax

/-!
## Exact non-negative rationals with strictly positive denominators
-/

/-- Non-negative rational number `num / den` with strictly positive denominator. -/
structure PosRat where
  num : Nat
  den : Nat
  denPos : 0 < den
  deriving Repr

/-- Exact order `a ≤ b` via cross-multiplication (`a.num * b.den ≤ b.num * a.den`). -/
def PosRat.le (a b : PosRat) : Prop :=
  a.num * b.den ≤ b.num * a.den

/-- Exact strict order `a < b` via cross-multiplication (`a.num * b.den < b.num * a.den`). -/
def PosRat.lt (a b : PosRat) : Prop :=
  a.num * b.den < b.num * a.den

private theorem posRat_le_refl (a : PosRat) : PosRat.le a a :=
  Nat.le_refl _

private theorem posRat_lt_irrefl (a : PosRat) : ¬ PosRat.lt a a :=
  Nat.lt_irrefl _

private theorem posRat_le_trans {a b c : PosRat}
    (hab : PosRat.le a b) (hbc : PosRat.le b c) : PosRat.le a c := by
  unfold PosRat.le at *
  have h1 : a.num * b.den * c.den ≤ b.num * a.den * c.den :=
    Nat.mul_le_mul_right c.den hab
  have h2 : b.num * c.den * a.den ≤ c.num * b.den * a.den :=
    Nat.mul_le_mul_right a.den hbc
  have hmid : b.num * a.den * c.den = b.num * c.den * a.den := by
    rw [Nat.mul_assoc, Nat.mul_comm a.den c.den, ← Nat.mul_assoc]
  have hchain : a.num * b.den * c.den ≤ c.num * b.den * a.den :=
    Nat.le_trans h1 (hmid ▸ h2)
  have hleft : a.num * b.den * c.den = (a.num * c.den) * b.den := by
    rw [Nat.mul_assoc, Nat.mul_comm b.den c.den, ← Nat.mul_assoc]
  have hright : c.num * b.den * a.den = (c.num * a.den) * b.den := by
    rw [Nat.mul_assoc, Nat.mul_comm b.den a.den, ← Nat.mul_assoc]
  rw [hleft, hright] at hchain
  exact Nat.le_of_mul_le_mul_right hchain b.denPos

private theorem posRat_lt_of_lt_of_le {a b c : PosRat}
    (hab : PosRat.lt a b) (hbc : PosRat.le b c) : PosRat.lt a c := by
  unfold PosRat.lt PosRat.le at *
  have h1 : a.num * b.den * c.den < b.num * a.den * c.den :=
    Nat.mul_lt_mul_of_pos_right hab c.denPos
  have h2 : b.num * c.den * a.den ≤ c.num * b.den * a.den :=
    Nat.mul_le_mul_right a.den hbc
  have hmid : b.num * a.den * c.den = b.num * c.den * a.den := by
    rw [Nat.mul_assoc, Nat.mul_comm a.den c.den, ← Nat.mul_assoc]
  have hchain : a.num * b.den * c.den < c.num * b.den * a.den :=
    Nat.lt_of_lt_of_le h1 (hmid ▸ h2)
  have hleft : a.num * b.den * c.den = (a.num * c.den) * b.den := by
    rw [Nat.mul_assoc, Nat.mul_comm b.den c.den, ← Nat.mul_assoc]
  have hright : c.num * b.den * a.den = (c.num * a.den) * b.den := by
    rw [Nat.mul_assoc, Nat.mul_comm b.den a.den, ← Nat.mul_assoc]
  rw [hleft, hright] at hchain
  exact Nat.lt_of_mul_lt_mul_right hchain

private theorem posRat_lt_of_le_of_lt {a b c : PosRat}
    (hab : PosRat.le a b) (hbc : PosRat.lt b c) : PosRat.lt a c := by
  unfold PosRat.lt PosRat.le at *
  have h1 : a.num * b.den * c.den ≤ b.num * a.den * c.den :=
    Nat.mul_le_mul_right c.den hab
  have h2 : b.num * c.den * a.den < c.num * b.den * a.den :=
    Nat.mul_lt_mul_of_pos_right hbc a.denPos
  have hmid : b.num * a.den * c.den = b.num * c.den * a.den := by
    rw [Nat.mul_assoc, Nat.mul_comm a.den c.den, ← Nat.mul_assoc]
  have hchain : a.num * b.den * c.den < c.num * b.den * a.den :=
    Nat.lt_of_le_of_lt h1 (hmid ▸ h2)
  have hleft : a.num * b.den * c.den = (a.num * c.den) * b.den := by
    rw [Nat.mul_assoc, Nat.mul_comm b.den c.den, ← Nat.mul_assoc]
  have hright : c.num * b.den * a.den = (c.num * a.den) * b.den := by
    rw [Nat.mul_assoc, Nat.mul_comm b.den a.den, ← Nat.mul_assoc]
  rw [hleft, hright] at hchain
  exact Nat.lt_of_mul_lt_mul_right hchain

private theorem posRat_not_lt_of_le {a b : PosRat} (h : PosRat.le a b) : ¬ PosRat.lt b a := by
  unfold PosRat.le PosRat.lt at *
  omega

/-!
## 1. CEGIS verification statuses and counterexample pruning soundness
-/

/-- Explicit verification verdict returned by the independent correctness
checker. `unknown` (timeout, budget exhaustion, missing evidence) is explicitly
distinct from `provedSound` and `refuted`. -/
inductive VerificationStatus (Input : Type) where
  | provedSound
  | refuted (counterexample : Input)
  | unknown (reason : String)
  deriving Repr, DecidableEq

/-- A candidate design `c` is sound with respect to an independent oracle check
`check` iff it satisfies `check` on every input. -/
def IsSound {Candidate Input : Type} (check : Candidate → Input → Bool) (c : Candidate) : Prop :=
  ∀ x : Input, check c x = true

/-- Whether candidate `c` passes every counterexample currently stored in `bank`. -/
def passesBank {Candidate Input : Type} (check : Candidate → Input → Bool)
    (bank : List Input) (c : Candidate) : Bool :=
  bank.all (fun x => check c x)

/-- Strict CEGIS admission gate: only `provedSound` is admitted; both `refuted`
and `unknown` are rejected. -/
def admitStrict {Input : Type} : VerificationStatus Input → Bool
  | .provedSound => true
  | .refuted _ => false
  | .unknown _ => false

/-- Soundness of refutation: any candidate refuted by a concrete counterexample
input `x` is never sound. -/
theorem cegis_refuted_never_sound {Candidate Input : Type}
    (check : Candidate → Input → Bool) (c : Candidate) (x : Input)
    (hfail : check c x = false) :
    ¬ IsSound check c := by
  intro hsound
  have htrue := hsound x
  rw [hfail] at htrue
  cases htrue

/-- Soundness of counterexample-bank pruning: a genuinely sound candidate passes
every finite bank of counterexamples, so counterexample pruning never removes
any sound candidate. -/
theorem cegis_sound_never_pruned {Candidate Input : Type}
    (check : Candidate → Input → Bool) (bank : List Input) (c : Candidate)
    (hsound : IsSound check c) :
    passesBank check bank c = true := by
  unfold passesBank
  simp only [List.all_eq_true]
  intro x _
  exact hsound x

/-- Soundness of family-level pruning: if a family predicate `inFamily` has a
proven family-wide unsoundness justification (every member admits a failing
counterexample), then pruning `inFamily` eliminates zero sound candidates. -/
theorem cegis_family_pruning_sound {Candidate Input : Type}
    (check : Candidate → Input → Bool) (inFamily : Candidate → Prop)
    (hjustify : ∀ c, inFamily c → ∃ x : Input, check c x = false)
    (c : Candidate) (hsound : IsSound check c) :
    ¬ inFamily c := by
  intro hfam
  rcases hjustify c hfam with ⟨x, hfail⟩
  exact cegis_refuted_never_sound check c x hfail hsound

/-- Soundness of the strict admission gate: if a checker returns `provedSound`
only for sound candidates, then `admitStrict` admits only sound candidates and
rejects every `refuted` or `unknown` verdict. -/
theorem cegis_admitted_sound_only {Candidate Input : Type}
    (check : Candidate → Input → Bool)
    (verify : Candidate → VerificationStatus Input)
    (hchecker : ∀ c, verify c = .provedSound → IsSound check c)
    (c : Candidate) (hadmit : admitStrict (verify c) = true) :
    IsSound check c := by
  cases hv : verify c with
  | provedSound => exact hchecker c hv
  | refuted ce =>
    rw [hv] at hadmit
    cases hadmit
  | unknown r =>
    rw [hv] at hadmit
    cases hadmit

/-!
## 2. Pareto dominance and non-emptiness of the Pareto frontier
-/

/-- Componentwise `≤` on equal-length objective vectors (all objectives
oriented so smaller is better). -/
def VecLe (a b : List PosRat) : Prop :=
  a.length = b.length ∧
    ∀ (i : Nat) (ha : i < a.length) (hb : i < b.length), PosRat.le a[i] b[i]

/-- Pareto dominance: `a` dominates `b` iff `a` and `b` have the same dimension,
`a[i] ≤ b[i]` for every coordinate `i`, and `a[j] < b[j]` for at least one
coordinate `j`. -/
def Dominates (a b : List PosRat) : Prop :=
  VecLe a b ∧
    ∃ (j : Nat) (ha : j < a.length) (hb : j < b.length), PosRat.lt a[j] b[j]

/-- Pareto dominance is irreflexive: no objective vector dominates itself. -/
theorem pareto_dominates_irrefl (a : List PosRat) : ¬ Dominates a a := by
  rintro ⟨_, j, ha, _, hlt⟩
  exact posRat_lt_irrefl a[j] hlt

/-- Pareto dominance is transitive. -/
theorem pareto_dominates_trans {a b c : List PosRat}
    (hab : Dominates a b) (hbc : Dominates b c) : Dominates a c := by
  rcases hab with ⟨⟨hlen_ab, hle_ab⟩, j, haj, hbj, hlt_ab⟩
  rcases hbc with ⟨⟨hlen_bc, hle_bc⟩, _, _, _, _⟩
  refine ⟨⟨hlen_ab.trans hlen_bc, ?_⟩, ?_⟩
  · intro i hai hci
    have hbi : i < b.length := hlen_ab ▸ hai
    exact posRat_le_trans (hle_ab i hai hbi) (hle_bc i hbi hci)
  · have hcj : j < c.length := hlen_bc ▸ hbj
    exact ⟨j, haj, hcj, posRat_lt_of_lt_of_le hlt_ab (hle_bc j hbj hcj)⟩

/-- Pareto dominance is asymmetric: if `a` dominates `b`, then `b` does not
dominate `a`. -/
theorem pareto_dominates_asymm {a b : List PosRat} (hab : Dominates a b) : ¬ Dominates b a := by
  intro hba
  exact pareto_dominates_irrefl a (pareto_dominates_trans hab hba)

/-- Non-emptiness of the Pareto frontier: every finite nonempty list of
objective vectors contains at least one element not dominated by any element in
the list. -/
theorem pareto_frontier_nonempty (xs : List (List PosRat)) (hne : xs ≠ []) :
    ∃ x ∈ xs, ∀ y ∈ xs, ¬ Dominates y x := by
  induction xs with
  | nil => exact absurd rfl hne
  | cons a rest ih =>
    cases rest with
    | nil =>
      refine ⟨a, List.mem_cons_self, ?_⟩
      intro y hy
      rcases List.mem_cons.mp hy with rfl | hnil
      · exact pareto_dominates_irrefl _
      · cases hnil
    | cons b tail =>
      rcases ih (by simp) with ⟨m, hm_mem, hm_nondom⟩
      by_cases hadom : Dominates a m
      · refine ⟨a, List.mem_cons_self, ?_⟩
        intro y hy
        rcases List.mem_cons.mp hy with rfl | hy_rest
        · exact pareto_dominates_irrefl _
        · intro hya
          exact hm_nondom y hy_rest (pareto_dominates_trans hya hadom)
      · refine ⟨m, List.mem_cons_of_mem a hm_mem, ?_⟩
        intro y hy
        rcases List.mem_cons.mp hy with rfl | hy_rest
        · exact hadom
        · exact hm_nondom y hy_rest

/-!
## 3. Minimax optimality witness and branch-and-bound pruning soundness
-/

/-- Finite optimality witness certificate: if `w ∈ S` and `obj w ≤ obj c` for
every `c ∈ S`, then no candidate in `S` achieves a strictly better objective
than `w`. -/
theorem minimax_witness_optimal {Candidate : Type}
    (obj : Candidate → PosRat) (S : List Candidate) (w : Candidate)
    (_hw : w ∈ S) (hcert : ∀ c ∈ S, PosRat.le (obj w) (obj c)) :
    ∀ c ∈ S, ¬ PosRat.lt (obj c) (obj w) := by
  intro c hc
  exact posRat_not_lt_of_le (hcert c hc)

/-- Scalar branch-and-bound pruning soundness: if `lb` is a valid lower bound on
every candidate in subspace `sub` (`∀ c ∈ sub, lb ≤ obj c`) and an incumbent
`best` satisfies `obj best < lb`, then `obj best < obj c` for every `c ∈ sub`.
Pruning `sub` therefore preserves the optimal objective AND all exact ties. -/
theorem branch_and_bound_pruning_sound {Candidate : Type}
    (obj : Candidate → PosRat) (sub : List Candidate) (lb : PosRat) (best : Candidate)
    (hlb : ∀ c ∈ sub, PosRat.le lb (obj c))
    (hcut : PosRat.lt (obj best) lb) :
    ∀ c ∈ sub, PosRat.lt (obj best) (obj c) := by
  intro c hc
  exact posRat_lt_of_lt_of_le hcut (hlb c hc)

/-- Multi-objective Pareto branch-and-bound pruning soundness: if `lb` is a
componentwise lower bound on every objective vector in `sub` and `best`
dominates `lb`, then `best` dominates every objective vector in `sub`, so
pruning `sub` loses zero Pareto-optimal candidates. -/
theorem branch_and_bound_pareto_pruning_sound
    (sub : List (List PosRat)) (lb best : List PosRat)
    (hlb : ∀ v ∈ sub, VecLe lb v)
    (hdom : Dominates best lb) :
    ∀ v ∈ sub, Dominates best v := by
  intro v hv
  rcases hdom with ⟨⟨hlen_bl, hle_bl⟩, j, hbj, hlj, hlt_bl⟩
  rcases hlb v hv with ⟨hlen_lv, hle_lv⟩
  refine ⟨⟨hlen_bl.trans hlen_lv, ?_⟩, ?_⟩
  · intro i hbi hvi
    have hli : i < lb.length := hlen_bl ▸ hbi
    exact posRat_le_trans (hle_bl i hbi hli) (hle_lv i hli hvi)
  · have hvj : j < v.length := hlen_lv ▸ hlj
    exact ⟨j, hbj, hvj, posRat_lt_of_lt_of_le hlt_bl (hle_lv j hlj hvj)⟩

/-!
## 4. Direction monotonicity for cost ratios and inverted throughput penalties
-/

/-- Normalized cost ratio `candidate / baseline` for minimization metrics
(disk, latency, WAL, memory, freshness lag). -/
def costRatio (candidate baseline : Nat) (hbase : 0 < baseline) : PosRat :=
  ⟨candidate, baseline, hbase⟩

/-- Normalized throughput penalty `baseline / candidate` for maximization metrics
(ingest and query throughput), oriented so smaller penalty is better. -/
def throughputPenalty (candidate baseline : Nat) (hcand : 0 < candidate) : PosRat :=
  ⟨baseline, candidate, hcand⟩

/-- Direction monotonicity for cost minimization: lower raw cost yields lower or
equal normalized cost ratio. -/
theorem cost_ratio_monotone (c₁ c₂ baseline : Nat) (hbase : 0 < baseline) (hle : c₁ ≤ c₂) :
    PosRat.le (costRatio c₁ baseline hbase) (costRatio c₂ baseline hbase) := by
  unfold PosRat.le costRatio
  exact Nat.mul_le_mul_right baseline hle

/-- Direction antitonicity for throughput maximization: higher throughput yields
lower or equal throughput penalty (`baseline / candidate`). -/
theorem throughput_penalty_antitone (t₁ t₂ baseline : Nat)
    (ht₁ : 0 < t₁) (ht₂ : 0 < t₂) (hle : t₁ ≤ t₂) :
    PosRat.le (throughputPenalty t₂ baseline ht₂) (throughputPenalty t₁ baseline ht₁) := by
  unfold PosRat.le throughputPenalty
  exact Nat.mul_le_mul_left baseline hle

/-- Strict direction antitonicity for throughput maximization when baseline is
positive: strictly higher throughput yields strictly lower throughput penalty. -/
theorem throughput_penalty_strict_antitone (t₁ t₂ baseline : Nat)
    (hbase : 0 < baseline) (ht₁ : 0 < t₁) (ht₂ : 0 < t₂) (hlt : t₁ < t₂) :
    PosRat.lt (throughputPenalty t₂ baseline ht₂) (throughputPenalty t₁ baseline ht₁) := by
  unfold PosRat.lt throughputPenalty
  exact Nat.mul_lt_mul_of_pos_left hlt hbase

/-!
## 5. Negative-control theorems
-/

/-- Buggy permissive admission gate that erroneously treats `unknown` as sound. -/
def buggyAdmitUnknown {Input : Type} : VerificationStatus Input → Bool
  | .provedSound => true
  | .refuted _ => false
  | .unknown _ => true

/-- Negative control #1: treating `unknown` (timeout or missing evidence) as
sound admits an explicitly unsound candidate. -/
theorem negative_control_unknown_as_sound_admits_invalid :
    ∃ (check : Unit → Nat → Bool) (status : VerificationStatus Nat),
      buggyAdmitUnknown status = true ∧
      admitStrict status = false ∧
      ¬ IsSound check () := by
  refine ⟨fun _ _ => false, .unknown "solver_timeout", rfl, rfl, ?_⟩
  intro hsound
  have h := hsound 0
  cases h

/-- Negative control #2: reversing the throughput direction (minimizing
`candidate / baseline` instead of `baseline / candidate`) selects a strictly
lower-throughput candidate that is strictly Pareto-dominated by a higher-
throughput candidate with identical disk and latency. -/
theorem negative_control_reversed_throughput_selects_dominated :
    ∃ (disk lat baseline tSlow tFast : Nat)
      (hbase : 0 < baseline) (hslow : 0 < tSlow) (hfast : 0 < tFast),
      let vecFast : List PosRat := [
        costRatio disk baseline hbase,
        costRatio lat baseline hbase,
        throughputPenalty tFast baseline hfast
      ]
      let vecSlow : List PosRat := [
        costRatio disk baseline hbase,
        costRatio lat baseline hbase,
        throughputPenalty tSlow baseline hslow
      ]
      Dominates vecFast vecSlow ∧
      PosRat.lt (costRatio tSlow baseline hbase) (costRatio tFast baseline hbase) := by
  refine ⟨2, 1, 2, 1, 2, Nat.zero_lt_succ 1, Nat.zero_lt_succ 0, Nat.zero_lt_succ 1, ?_, ?_⟩
  · refine ⟨⟨rfl, ?_⟩, 2, by decide, by decide, ?_⟩
    · intro i hi _
      match i with
      | 0 => exact posRat_le_refl _
      | 1 => exact posRat_le_refl _
      | 2 =>
        simp [PosRat.le, throughputPenalty]
      | _ + 3 =>
        exfalso
        simp only [List.length_cons, List.length_nil] at hi
        omega
    · simp [PosRat.lt, throughputPenalty]
  · simp [PosRat.lt, costRatio]

end Bitmagnet.StorageOpt.ParetoMinimax

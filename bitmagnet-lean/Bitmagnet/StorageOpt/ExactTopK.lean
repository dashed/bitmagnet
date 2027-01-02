/-!
# Exact Top-K Early Termination and Bound Soundness (#806)

Formalizes the complete total order over search hits matching
`bitmagnet-rs/crates/bitmagnet-search-query/src/order.rs` (L118-186),
proves when early termination of an exact top-k ranked scan yields the
EXACT same `(items, has_next_page)` as an exhaustive full scan, and
proves boundary tightness / negative controls for every unsound shortcut:

1. `gtKey` forms a strict total order on distinct `(score, tieSecondary, rowId)`.
2. `exact_early_stop_sound` & `scanWithEarlyStop_sound`:
   Given a proven upper bound on unseen eligible rows, stopping once the
   top `offset + limit + (if wantNextPage then 1 else 0)` buffer is full
   and its weakest threshold strictly dominates the unseen bound produces
   the exact same `(items, hasNextPage)` as `fullScanPage`.
3. `unestablished_bound_never_stops`: when `bound = none`, exact evaluation
   never early-stops (`skipped = 0`).
4. `independent_totals_cannot_use_stopped_buffer`: two streams can have
   identical stopped top-k outcomes while having different total eligible counts,
   proving totals and facets must remain independent from top-k early stop.
5. Negative controls (exact counterexamples):
   - `tie_without_tiebreak_dominance_unsound`: stopping on `thresh.score >= U`
     without tie-break dominance drops a winning tied row.
   - `arbitrary_newest_n_for_exact_relevance_unsound`: newest-N cutoff drops a
     higher-scoring older hit and is unsound for exact relevance.
   - `filter_after_newest_cutoff_unsound`: applying a filter after the Torznab
     newest-N cutoff drops eligible hits evicted by newer ineligible rows.
   - `lookahead_omitted_breaks_has_next_page`: stopping with buffer `offset + limit`
     instead of `offset + limit + 1` breaks `hasNextPage`.
-/

namespace Bitmagnet.StorageOpt.ExactTopK

/-- A search candidate with complete total-order key `(score, tieSecondary, rowId)`,
    publication timestamp `publishedAt` (for Torznab newest-N comparison), and
    filter eligibility `eligible`. -/
structure Hit where
  score : Nat
  tieSecondary : Nat
  rowId : Nat
  publishedAt : Nat
  eligible : Bool
  deriving Repr, DecidableEq

/-- Complete lexicographic descending precedence `(score, tieSecondary, rowId)`.
    Ascending orders map into the same order via key inversion. -/
def gtKey (a b : Hit) : Bool :=
  decide (a.score > b.score) ||
    (decide (a.score = b.score) &&
      (decide (a.tieSecondary > b.tieSecondary) ||
        (decide (a.tieSecondary = b.tieSecondary) && decide (a.rowId > b.rowId))))

/-- Strict precedence proposition corresponding to `gtKey`. -/
def Precedes (a b : Hit) : Prop :=
  gtKey a b = true

/-- Equality on the complete ordering tuple `(score, tieSecondary, rowId)`. -/
def SameOrderKey (a b : Hit) : Prop :=
  a.score = b.score ∧ a.tieSecondary = b.tieSecondary ∧ a.rowId = b.rowId

private theorem gtKey_eq_true_iff (a b : Hit) :
    gtKey a b = true ↔
      a.score > b.score ∨
        (a.score = b.score ∧
          (a.tieSecondary > b.tieSecondary ∨
            (a.tieSecondary = b.tieSecondary ∧ a.rowId > b.rowId))) := by
  simp [gtKey, Bool.or_eq_true, Bool.and_eq_true]

theorem precedes_irrefl (a : Hit) : ¬ Precedes a a := by
  unfold Precedes
  rw [gtKey_eq_true_iff]
  omega

theorem precedes_asym {a b : Hit} (h : Precedes a b) : ¬ Precedes b a := by
  unfold Precedes at *
  rw [gtKey_eq_true_iff] at *
  omega

theorem precedes_trans {a b c : Hit} (hab : Precedes a b) (hbc : Precedes b c) :
    Precedes a c := by
  unfold Precedes at *
  rw [gtKey_eq_true_iff] at *
  omega

theorem precedes_trichotomy (a b : Hit) :
    Precedes a b ∨ SameOrderKey a b ∨ Precedes b a := by
  unfold Precedes SameOrderKey
  rw [gtKey_eq_true_iff, gtKey_eq_true_iff]
  omega

private theorem gtKey_false_of_precedes {a b : Hit} (h : Precedes a b) :
    gtKey b a = false := by
  cases hba : gtKey b a with
  | false => rfl
  | true => exact absurd hba (precedes_asym h)

private theorem precedes_of_ge_and_precedes {a b c : Hit}
    (hab : gtKey b a = false) (hbc : Precedes b c) : Precedes a c := by
  have hnotba : ¬ Precedes b a := by
    unfold Precedes
    rw [hab]
    decide
  rcases precedes_trichotomy a b with hlt | hsame | hgt
  · exact precedes_trans hlt hbc
  · unfold Precedes at *
    rw [gtKey_eq_true_iff] at *
    rcases hsame with ⟨hs, ht, hr⟩
    omega
  · exact absurd hgt hnotba

private theorem precedes_of_precedes_and_ge {a b c : Hit}
    (hab : Precedes a b) (hbc : gtKey c b = false) : Precedes a c := by
  have hnotcb : ¬ Precedes c b := by
    unfold Precedes
    rw [hbc]
    decide
  rcases precedes_trichotomy b c with hlt | hsame | hgt
  · exact precedes_trans hab hlt
  · unfold Precedes at *
    rw [gtKey_eq_true_iff] at *
    rcases hsame with ⟨hs, ht, hr⟩
    omega
  · exact absurd hgt hnotcb

/-- Insert `x` into a descending-sorted list using `gtKey`. -/
def insertSorted (x : Hit) : List Hit → List Hit
  | [] => [x]
  | y :: ys => if gtKey x y then x :: y :: ys else y :: insertSorted x ys

/-- Insert `x` into `acc` only when `x.eligible = true`. -/
def insertEligible (acc : List Hit) (x : Hit) : List Hit :=
  if x.eligible then insertSorted x acc else acc

/-- Exhaustive full-scan sort of all eligible rows in `rows`. -/
def fullSort (rows : List Hit) : List Hit :=
  rows.foldl insertEligible []

/-- Bounded top-`k` insertion step. -/
def insertTopK (k : Nat) (acc : List Hit) (x : Hit) : List Hit :=
  if x.eligible then (insertSorted x acc).take k else acc

/-- Streaming top-`k` fold over `rows` (without early termination). -/
def topKFold (k : Nat) (acc : List Hit) (rows : List Hit) : List Hit :=
  rows.foldl (insertTopK k) acc

/-- Number of top-ranked rows needed to answer `(offset, limit, wantNextPage)` exactly. -/
def needed (offset limit : Nat) (wantNextPage : Bool) : Nat :=
  offset + limit + if wantNextPage then 1 else 0

/-- Observable page answer `(items, hasNextPage)`. -/
structure PageResult where
  items : List Hit
  hasNextPage : Bool
  deriving Repr, DecidableEq

/-- Extract `(items, hasNextPage)` from a sorted list of hits. -/
def extractPage (sorted : List Hit) (offset limit : Nat) (wantNextPage : Bool) : PageResult :=
  {
    items := (sorted.drop offset).take limit
    hasNextPage := wantNextPage && decide (sorted.length > offset + limit)
  }

/-- Exhaustive full-scan reference answer. -/
def fullScanPage (rows : List Hit) (offset limit : Nat) (wantNextPage : Bool) : PageResult :=
  extractPage (fullSort rows) offset limit wantNextPage

/-- Total count of eligible rows (independent of top-k window). -/
def totalEligible (rows : List Hit) : Nat :=
  (rows.filter (·.eligible)).length

/-- Proven upper bound on every unseen eligible row's rank. -/
inductive ScoreBound where
  /-- Every unseen eligible row `u` satisfies `u.score ≤ maxScore`. -/
  | scoreOnly (maxScore : Nat)
  /-- Every unseen eligible row `u` satisfies `¬ Precedes u (maxScore, maxSecondary, maxRowId)`. -/
  | withTie (maxScore : Nat) (maxSecondary : Nat) (maxRowId : Nat)
  deriving Repr, DecidableEq

/-- Synthetic hit representing a `withTie` bound key. -/
def boundHit (maxScore maxSecondary maxRowId : Nat) : Hit :=
  {
    score := maxScore
    tieSecondary := maxSecondary
    rowId := maxRowId
    publishedAt := 0
    eligible := true
  }

/-- What it means for a `ScoreBound` to validly upper-bound an unseen eligible hit `u`. -/
def ScoreBound.ValidFor (b : ScoreBound) (u : Hit) : Prop :=
  match b with
  | .scoreOnly maxScore => u.score ≤ maxScore
  | .withTie maxScore maxSecondary maxRowId =>
    gtKey u (boundHit maxScore maxSecondary maxRowId) = false

/-- Validity of an optional upper bound across an entire unseen suffix. -/
def ValidBoundFor (ob : Option ScoreBound) (unseen : List Hit) : Prop :=
  match ob with
  | none => True
  | some b => ∀ u, u ∈ unseen → u.eligible = true → b.ValidFor u

/-- Last (weakest) element of a descending-sorted buffer. -/
def lastHit? : List Hit → Option Hit
  | [] => none
  | [x] => some x
  | _ :: xs => lastHit? xs

/-- Authoritative exact early-stop predicate.
    - When `k = 0` (`offset = 0, limit = 0, wantNextPage = false`), no rows are needed.
    - When `bound = none` (unestablished), MUST NOT stop for `k > 0`.
    - When `buf.length < k`, buffer is not full so MUST NOT stop.
    - For `scoreOnly maxScore`, requires STRICT `thresh.score > maxScore` so tied scores
      with better tie-breakers cannot be missed.
    - For `withTie`, requires strict dominance under complete order `gtKey thresh boundHit`. -/
def canEarlyStop (k : Nat) (buf : List Hit) (bound : Option ScoreBound) : Bool :=
  if k == 0 then
    true
  else if buf.length < k then
    false
  else
    match bound, lastHit? buf with
    | none, _ => false
    | _, none => false
    | some (.scoreOnly maxScore), some thresh =>
      decide (thresh.score > maxScore)
    | some (.withTie maxScore maxSecondary maxRowId), some thresh =>
      gtKey thresh (boundHit maxScore maxSecondary maxRowId)

/-- A step in an upper-bound-annotated candidate stream. -/
structure ScanStep where
  hit : Hit
  boundAfter : Option ScoreBound
  deriving Repr, DecidableEq

/-- Observable result of a stepwise early-stopping scan. -/
structure ScanOutcome where
  page : PageResult
  stoppedEarly : Bool
  scanned : Nat
  skipped : Nat
  deriving Repr, DecidableEq

/-- Recursive worker for `scanWithEarlyStop`. -/
def scanLoop (k offset limit : Nat) (wantNextPage : Bool)
    (buf : List Hit) (scanned : Nat) : List ScanStep → ScanOutcome
  | [] =>
    {
      page := extractPage buf offset limit wantNextPage
      stoppedEarly := false
      scanned := scanned
      skipped := 0
    }
  | step :: rest =>
    let buf' := insertTopK k buf step.hit
    let scanned' := scanned + 1
    if canEarlyStop k buf' step.boundAfter then
      {
        page := extractPage buf' offset limit wantNextPage
        stoppedEarly := !rest.isEmpty
        scanned := scanned'
        skipped := rest.length
      }
    else
      scanLoop k offset limit wantNextPage buf' scanned' rest

/-- Exact top-k scan with proven early termination. -/
def scanWithEarlyStop (steps : List ScanStep) (offset limit : Nat) (wantNextPage : Bool) :
    ScanOutcome :=
  let k := needed offset limit wantNextPage
  if k == 0 then
    {
      page := extractPage [] offset limit wantNextPage
      stoppedEarly := !steps.isEmpty
      scanned := 0
      skipped := steps.length
    }
  else
    scanLoop k offset limit wantNextPage [] 0 steps

/-- Every step's `boundAfter` validly upper-bounds all remaining hits in the stream. -/
def StepsBoundsValid : List ScanStep → Prop
  | [] => True
  | step :: rest =>
    ValidBoundFor step.boundAfter (rest.map (·.hit)) ∧ StepsBoundsValid rest

/-! ### Core sorting & top-k buffer lemmas -/

/-- Descending sortedness predicate: no later element strictly precedes an earlier element. -/
def IsSorted (xs : List Hit) : Prop :=
  List.Pairwise (fun a b => gtKey b a = false) xs

private theorem insertSorted_take_eq (k : Nat) (x : Hit) (xs : List Hit) :
    (insertSorted x (xs.take k)).take k = (insertSorted x xs).take k := by
  induction k generalizing xs with
  | zero => simp
  | succ k ih =>
    cases xs with
    | nil => simp [insertSorted]
    | cons y ys =>
      simp only [List.take_succ_cons, insertSorted]
      by_cases hxy : gtKey x y = true
      · simp only [hxy, ↓reduceIte, List.take_succ_cons]
        cases k with
        | zero => simp
        | succ m =>
          simp only [List.take_succ_cons]
          have hmin : min m (m + 1) = m := by omega
          simp [List.take_take, hmin]
      · simp only [hxy, Bool.false_eq_true, ↓reduceIte, List.take_succ_cons]
        rw [ih ys]

private theorem topKFold_take_eq (k : Nat) (acc rows : List Hit) :
    topKFold k (acc.take k) rows = (rows.foldl insertEligible acc).take k := by
  induction rows generalizing acc with
  | nil => rfl
  | cons r rs ih =>
    simp only [topKFold, List.foldl_cons, insertTopK, insertEligible]
    cases r.eligible with
    | false => exact ih acc
    | true =>
      simp only [↓reduceIte]
      rw [insertSorted_take_eq]
      exact ih (insertSorted r acc)

/-- Maintaining a bounded top-`k` buffer equals taking the first `k` elements of `fullSort`. -/
theorem topKFold_eq_fullSort_take (k : Nat) (rows : List Hit) :
    topKFold k [] rows = (fullSort rows).take k := by
  have h := topKFold_take_eq k [] rows
  simpa [fullSort] using h

private theorem insertSorted_isSorted {x : Hit} {xs : List Hit} (h : IsSorted xs) :
    IsSorted (insertSorted x xs) := by
  induction h with
  | nil =>
    exact List.Pairwise.cons (fun _ hmem => by cases hmem) List.Pairwise.nil
  | @cons y ys hrel hys ih =>
    simp only [insertSorted]
    by_cases hxy : gtKey x y = true
    · simp only [hxy, ↓reduceIte]
      refine List.Pairwise.cons ?_ (List.Pairwise.cons hrel hys)
      intro z hz
      simp only [List.mem_cons] at hz
      rcases hz with rfl | hzy
      · exact gtKey_false_of_precedes hxy
      · exact gtKey_false_of_precedes (precedes_of_precedes_and_ge hxy (hrel z hzy))
    · simp only [hxy, Bool.false_eq_true, ↓reduceIte]
      refine List.Pairwise.cons ?_ ih
      intro z hz
      have hmem : z = x ∨ z ∈ ys := by
        clear hrel hys ih hxy
        induction ys with
        | nil =>
          simp only [insertSorted, List.mem_singleton] at hz
          exact Or.inl hz
        | cons w ws ihw =>
          simp only [insertSorted] at hz
          split at hz
          · simp only [List.mem_cons] at hz
            rcases hz with rfl | rfl | hws
            · exact Or.inl rfl
            · exact Or.inr (List.mem_cons_self ..)
            · exact Or.inr (List.mem_cons_of_mem _ hws)
          · simp only [List.mem_cons] at hz
            rcases hz with rfl | hrec
            · exact Or.inr (List.mem_cons_self ..)
            · rcases ihw hrec with rfl | hws
              · exact Or.inl rfl
              · exact Or.inr (List.mem_cons_of_mem _ hws)
      rcases hmem with rfl | hzys
      · cases hxy' : gtKey z y with
        | false => rfl
        | true => exact absurd hxy' hxy
      · exact hrel z hzys

private theorem isSorted_take {xs : List Hit} (k : Nat) (h : IsSorted xs) :
    IsSorted (xs.take k) := by
  induction xs generalizing k with
  | nil => simp [IsSorted]
  | cons x xs ih =>
    cases k with
    | zero => simp [IsSorted]
    | succ k =>
      cases h with
      | cons hrel hxs =>
        simp only [List.take_succ_cons]
        refine List.Pairwise.cons ?_ (ih k hxs)
        intro z hz
        exact hrel z (List.mem_of_mem_take hz)

private theorem fullSort_isSorted (rows : List Hit) : IsSorted (fullSort rows) := by
  suffices ∀ acc, IsSorted acc → IsSorted (rows.foldl insertEligible acc) from
    this [] List.Pairwise.nil
  induction rows with
  | nil => intro acc h; exact h
  | cons r rs ih =>
    intro acc h
    simp only [List.foldl_cons, insertEligible]
    cases r.eligible with
    | false => exact ih acc h
    | true => exact ih (insertSorted r acc) (insertSorted_isSorted h)

private theorem topKFold_isSorted (k : Nat) (acc rows : List Hit) (h : IsSorted acc) :
    IsSorted (topKFold k acc rows) := by
  induction rows generalizing acc with
  | nil => exact h
  | cons r rs ih =>
    simp only [topKFold, List.foldl_cons, insertTopK]
    cases r.eligible with
    | false => exact ih acc h
    | true => exact ih _ (isSorted_take k (insertSorted_isSorted h))

private theorem topKFold_length_le (k : Nat) (acc rows : List Hit) (h : acc.length ≤ k) :
    (topKFold k acc rows).length ≤ k := by
  induction rows generalizing acc with
  | nil => exact h
  | cons r rs ih =>
    simp only [topKFold, List.foldl_cons, insertTopK]
    cases r.eligible with
    | false => exact ih acc h
    | true =>
      apply ih
      simp only [↓reduceIte, List.length_take]
      exact Nat.min_le_left ..

private theorem gtKey_self_false (x : Hit) : gtKey x x = false := by
  cases h : gtKey x x with
  | false => rfl
  | true => exact absurd h (precedes_irrefl x)

private theorem lastHit?_all_ge {xs : List Hit} {thresh : Hit}
    (hsort : IsSorted xs) (hlast : lastHit? xs = some thresh) :
    ∀ y, y ∈ xs → gtKey thresh y = false := by
  induction xs with
  | nil => cases hlast
  | cons x xs ih =>
    cases xs with
    | nil =>
      simp only [lastHit?, Option.some.injEq] at hlast
      subst hlast
      intro y hy
      simp only [List.mem_singleton] at hy
      subst hy
      exact gtKey_self_false y
    | cons z zs =>
      cases hsort with
      | cons hrel htail =>
        simp only [lastHit?] at hlast
        have hmem_last : thresh ∈ z :: zs := by
          clear hrel htail ih
          induction zs generalizing z with
          | nil =>
            simp only [lastHit?, Option.some.injEq] at hlast
            subst hlast
            exact List.mem_cons_self ..
          | cons w ws ihw =>
            simp only [lastHit?] at hlast
            exact List.mem_cons_of_mem _ (ihw w hlast)
        intro y hy
        rcases List.mem_cons.mp hy with rfl | hyt
        · exact hrel thresh hmem_last
        · exact ih htail hlast y hyt

private theorem insertSorted_append_when_worse {u : Hit} {xs : List Hit}
    (h : ∀ y, y ∈ xs → gtKey u y = false) :
    insertSorted u xs = xs ++ [u] := by
  induction xs with
  | nil => rfl
  | cons x xs ih =>
    simp only [insertSorted]
    have hx : gtKey u x = false := h x (List.mem_cons_self ..)
    simp only [hx, Bool.false_eq_true, ↓reduceIte]
    rw [ih (fun y hy => h y (List.mem_cons_of_mem _ hy))]
    rfl

private theorem insertTopK_noop_when_full_and_worse {k : Nat} {buf : List Hit} {u : Hit}
    (hlen : buf.length = k) (hworse : ∀ y, y ∈ buf → gtKey u y = false) :
    insertTopK k buf u = buf := by
  simp only [insertTopK]
  cases u.eligible with
  | false => rfl
  | true =>
    simp only [↓reduceIte, insertSorted_append_when_worse hworse]
    rw [← hlen, List.take_left]

/-- If `canEarlyStop` holds for a valid bound on `u`, then the buffer's weakest threshold
    strictly precedes `u` under the complete total order `gtKey`. -/
theorem canEarlyStop_blocks_unseen {k : Nat} {buf : List Hit} {b : ScoreBound} {u : Hit}
    (hk : k > 0) (hstop : canEarlyStop k buf (some b) = true) (hvalid : b.ValidFor u) :
    ∃ thresh, lastHit? buf = some thresh ∧ Precedes thresh u := by
  unfold canEarlyStop at hstop
  have hk0 : (k == 0) = false := by
    simp only [beq_eq_false_iff_ne]
    omega
  rw [hk0] at hstop
  simp only [Bool.false_eq_true, ↓reduceIte] at hstop
  by_cases hlt : buf.length < k
  · simp [hlt] at hstop
  · simp only [hlt, ↓reduceIte] at hstop
    cases hlast : lastHit? buf with
    | none => simp [hlast] at hstop
    | some thresh =>
      refine ⟨thresh, rfl, ?_⟩
      simp only [hlast] at hstop
      cases b with
      | scoreOnly maxScore =>
        simp only [ScoreBound.ValidFor] at hvalid
        simp only [decide_eq_true_eq] at hstop
        unfold Precedes
        rw [gtKey_eq_true_iff]
        omega
      | withTie maxScore maxSecondary maxRowId =>
        simp only [ScoreBound.ValidFor] at hvalid
        simp only at hstop
        exact precedes_of_precedes_and_ge hstop hvalid

private theorem topKFold_unchanged_after_stop {k : Nat} {buf : List Hit}
    {bound : Option ScoreBound} {unseen : List Hit}
    (hsort : IsSorted buf)
    (hlenle : buf.length ≤ k)
    (hstop : canEarlyStop k buf bound = true)
    (hvalid : ValidBoundFor bound unseen) :
    topKFold k buf unseen = buf := by
  by_cases hk : k = 0
  · subst hk
    have hbuf : buf = [] := List.eq_nil_of_length_eq_zero (Nat.le_zero.mp hlenle)
    subst hbuf
    clear hsort hlenle hstop hvalid
    induction unseen with
    | nil => rfl
    | cons u us ih =>
      simp only [topKFold, List.foldl_cons, insertTopK]
      cases u.eligible with
      | false => simpa [topKFold] using ih
      | true => simpa [topKFold] using ih
  · have hkpos : k > 0 := Nat.pos_of_ne_zero hk
    cases bound with
    | none =>
      unfold canEarlyStop at hstop
      have hk0 : (k == 0) = false := by simp [hk]
      rw [hk0] at hstop
      simp only [Bool.false_eq_true, ↓reduceIte] at hstop
      split at hstop <;> cases hstop
    | some b =>
      have hlenge : ¬ buf.length < k := by
        intro hlt
        unfold canEarlyStop at hstop
        have hk0 : (k == 0) = false := by simp [hk]
        rw [hk0] at hstop
        simp [hlt] at hstop
      have hleneq : buf.length = k := by omega
      induction unseen with
      | nil => rfl
      | cons u us ih =>
        simp only [topKFold, List.foldl_cons]
        have hstep : insertTopK k buf u = buf := by
          cases helig : u.eligible with
          | false => simp [insertTopK, helig]
          | true =>
            have hvu : b.ValidFor u := hvalid u (List.mem_cons_self ..) helig
            rcases canEarlyStop_blocks_unseen hkpos hstop hvu with ⟨thresh, hlast, hprec⟩
            apply insertTopK_noop_when_full_and_worse hleneq
            intro y hy
            have hge : gtKey thresh y = false := lastHit?_all_ge hsort hlast y hy
            exact gtKey_false_of_precedes (precedes_of_ge_and_precedes hge hprec)
        rw [hstep]
        exact ih (fun v hv hvelig => hvalid v (List.mem_cons_of_mem _ hv) hvelig)

private theorem extractPage_take_needed (sorted : List Hit) (offset limit : Nat)
    (wantNextPage : Bool) :
    extractPage (sorted.take (needed offset limit wantNextPage)) offset limit wantNextPage =
      extractPage sorted offset limit wantNextPage := by
  unfold extractPage needed
  congr 1
  · rw [List.drop_take, List.take_take]
    have hmin : min limit (offset + limit + (if wantNextPage then 1 else 0) - offset) = limit := by
      cases wantNextPage <;> omega
    rw [hmin]
  · cases wantNextPage with
    | false => simp
    | true =>
      simp only [↓reduceIte, Bool.true_and, List.length_take]
      by_cases h : sorted.length > offset + limit
      · have hmin : min (offset + limit + 1) sorted.length > offset + limit := by omega
        simp [h, hmin]
      · have hmin : ¬ (min (offset + limit + 1) sorted.length > offset + limit) := by omega
        simp [h, hmin]

/-! ### Main Soundness Theorems -/

/-- **Main Exact Early-Stop Soundness Theorem:**
    If `buf` is the exact top-`k` (`k = offset + limit + (if wantNextPage then 1 else 0)`)
    buffer over the seen prefix `seen`, and `canEarlyStop k buf bound = true` for a bound
    that validly upper-bounds every unseen eligible row in `unseen`, then stopping early
    produces the **exact same `(items, hasNextPage)`** as an exhaustive full scan over
    `seen ++ unseen`. -/
theorem exact_early_stop_sound (seen unseen : List Hit) (offset limit : Nat)
    (wantNextPage : Bool) (bound : Option ScoreBound)
    (hstop : canEarlyStop (needed offset limit wantNextPage)
               (topKFold (needed offset limit wantNextPage) [] seen) bound = true)
    (hvalid : ValidBoundFor bound unseen) :
    extractPage (topKFold (needed offset limit wantNextPage) [] seen) offset limit wantNextPage =
      fullScanPage (seen ++ unseen) offset limit wantNextPage := by
  let k := needed offset limit wantNextPage
  have hsort : IsSorted (topKFold k [] seen) := topKFold_isSorted k [] seen List.Pairwise.nil
  have hlen : (topKFold k [] seen).length ≤ k := topKFold_length_le k [] seen (Nat.zero_le k)
  have hunchanged : topKFold k (topKFold k [] seen) unseen = topKFold k [] seen :=
    topKFold_unchanged_after_stop hsort hlen hstop hvalid
  have happend : topKFold k [] (seen ++ unseen) = topKFold k [] seen := by
    simpa [topKFold, List.foldl_append] using hunchanged
  unfold fullScanPage
  rw [← extractPage_take_needed (fullSort (seen ++ unseen)) offset limit wantNextPage]
  rw [← topKFold_eq_fullSort_take k (seen ++ unseen)]
  rw [happend]

private theorem scanLoop_sound (k offset limit : Nat) (wantNextPage : Bool)
    (buf : List Hit) (scanned : Nat) (steps : List ScanStep)
    (hsort : IsSorted buf)
    (hlen : buf.length ≤ k)
    (hvalid : StepsBoundsValid steps) :
    (scanLoop k offset limit wantNextPage buf scanned steps).page =
      extractPage (topKFold k buf (steps.map (·.hit))) offset limit wantNextPage := by
  induction steps generalizing buf scanned with
  | nil => rfl
  | cons step rest ih =>
    rcases hvalid with ⟨hbound, hrest⟩
    simp only [scanLoop, List.map_cons, topKFold, List.foldl_cons]
    let buf' := insertTopK k buf step.hit
    have hsort' : IsSorted buf' := by
      simpa [buf', topKFold] using topKFold_isSorted k buf [step.hit] hsort
    have hlen' : buf'.length ≤ k := by
      simpa [buf', topKFold] using topKFold_length_le k buf [step.hit] hlen
    by_cases hstop : canEarlyStop k buf' step.boundAfter = true
    · simp only [buf', hstop, ↓reduceIte]
      have hunchanged : topKFold k buf' (rest.map (·.hit)) = buf' :=
        topKFold_unchanged_after_stop hsort' hlen' hstop hbound
      simpa [buf', topKFold] using congrArg (fun b => extractPage b offset limit wantNextPage) hunchanged.symm
    · simp only [buf', hstop, Bool.false_eq_true, ↓reduceIte]
      exact ih buf' (scanned + 1) hsort' hlen' hrest

/-- **End-to-End Stepwise Scan Soundness Theorem:**
    Running `scanWithEarlyStop` over any stream whose step bounds validly upper-bound
    all remaining unseen eligible rows yields the **exact same `(items, hasNextPage)`**
    as `fullScanPage`. -/
theorem scanWithEarlyStop_sound (steps : List ScanStep) (offset limit : Nat)
    (wantNextPage : Bool) (hvalid : StepsBoundsValid steps) :
    (scanWithEarlyStop steps offset limit wantNextPage).page =
      fullScanPage (steps.map (·.hit)) offset limit wantNextPage := by
  unfold scanWithEarlyStop fullScanPage
  dsimp only
  by_cases hk0 : needed offset limit wantNextPage = 0
  · have hbeq : (needed offset limit wantNextPage == 0) = true := by simp [hk0]
    rw [hbeq]
    simp only [↓reduceIte]
    rw [← extractPage_take_needed (fullSort (steps.map (·.hit))) offset limit wantNextPage]
    simp [hk0]
  · have hbeq : (needed offset limit wantNextPage == 0) = false := by simp [hk0]
    rw [hbeq]
    simp only [Bool.false_eq_true, ↓reduceIte]
    rw [scanLoop_sound (needed offset limit wantNextPage) offset limit wantNextPage [] 0 steps
      List.Pairwise.nil (Nat.zero_le _) hvalid]
    rw [topKFold_eq_fullSort_take (needed offset limit wantNextPage) (steps.map (·.hit))]
    rw [extractPage_take_needed]

private theorem scanLoop_accounting (k offset limit : Nat) (wantNextPage : Bool)
    (buf : List Hit) (scanned : Nat) (steps : List ScanStep) :
    (scanLoop k offset limit wantNextPage buf scanned steps).scanned +
      (scanLoop k offset limit wantNextPage buf scanned steps).skipped =
        scanned + steps.length := by
  induction steps generalizing buf scanned with
  | nil => simp [scanLoop]
  | cons step rest ih =>
    simp only [scanLoop, List.length_cons]
    split
    · dsimp only
      omega
    · have h := ih (insertTopK k buf step.hit) (scanned + 1)
      omega

/-- Every candidate in the stream is accounted for: `scanned + skipped = steps.length`. -/
theorem scanWithEarlyStop_accounting (steps : List ScanStep) (offset limit : Nat)
    (wantNextPage : Bool) :
    (scanWithEarlyStop steps offset limit wantNextPage).scanned +
      (scanWithEarlyStop steps offset limit wantNextPage).skipped = steps.length := by
  unfold scanWithEarlyStop
  dsimp only
  split
  · simp
  · simpa using scanLoop_accounting (needed offset limit wantNextPage) offset limit wantNextPage [] 0 steps

/-- **Unestablished Bound Refusal Theorem:**
    When no upper bound is established (`bound = none`), exact evaluation MUST NOT
    early-stop for any non-empty request (`k > 0`). -/
theorem unestablished_bound_never_stops (k : Nat) (buf : List Hit) (hk : k > 0) :
    canEarlyStop k buf none = false := by
  unfold canEarlyStop
  have hk0 : (k == 0) = false := by
    simp only [beq_eq_false_iff_ne]
    omega
  rw [hk0]
  simp only [Bool.false_eq_true, ↓reduceIte]
  split <;> rfl

private theorem scanLoop_none_scans_all (k offset limit : Nat) (wantNextPage : Bool)
    (hk : k > 0) (buf : List Hit) (scanned : Nat) (steps : List ScanStep)
    (hnone : ∀ s, s ∈ steps → s.boundAfter = none) :
    (scanLoop k offset limit wantNextPage buf scanned steps).skipped = 0 ∧
      (scanLoop k offset limit wantNextPage buf scanned steps).stoppedEarly = false := by
  induction steps generalizing buf scanned with
  | nil => simp [scanLoop]
  | cons step rest ih =>
    have hs : step.boundAfter = none := hnone step (List.mem_cons_self ..)
    simp only [scanLoop, hs, unestablished_bound_never_stops k _ hk, Bool.false_eq_true, ↓reduceIte]
    exact ih (insertTopK k buf step.hit) (scanned + 1)
      (fun s hmem => hnone s (List.mem_cons_of_mem _ hmem))

/-- When every step has `boundAfter = none` and `needed > 0`, `scanWithEarlyStop` scans
    all rows (`skipped = 0`, `stoppedEarly = false`). -/
theorem scanWithEarlyStop_unestablished_scans_all (steps : List ScanStep)
    (offset limit : Nat) (wantNextPage : Bool)
    (hk : needed offset limit wantNextPage > 0)
    (hnone : ∀ s, s ∈ steps → s.boundAfter = none) :
    (scanWithEarlyStop steps offset limit wantNextPage).skipped = 0 ∧
      (scanWithEarlyStop steps offset limit wantNextPage).stoppedEarly = false := by
  unfold scanWithEarlyStop
  dsimp only
  have hk0 : (needed offset limit wantNextPage == 0) = false := by
    simp only [beq_eq_false_iff_ne]
    omega
  rw [hk0]
  simp only [Bool.false_eq_true, ↓reduceIte]
  exact scanLoop_none_scans_all (needed offset limit wantNextPage) offset limit wantNextPage
    hk [] 0 steps hnone

/-! ### Independent Totals & Facets Separation -/

/-- Stopping early on a top-k page leaves unseen rows uninspected, so two streams can
    produce the **identical** early-stopped top-k `ScanOutcome` while having **different**
    total eligible counts. Totals and facets must therefore remain independent queries. -/
theorem independent_totals_cannot_use_stopped_buffer :
    ∃ (s1 s2 : List ScanStep),
      StepsBoundsValid s1 ∧
      StepsBoundsValid s2 ∧
      scanWithEarlyStop s1 0 1 false = scanWithEarlyStop s2 0 1 false ∧
      (scanWithEarlyStop s1 0 1 false).stoppedEarly = true ∧
      totalEligible (s1.map (·.hit)) ≠ totalEligible (s2.map (·.hit)) := by
  let winner : Hit := { score := 100, tieSecondary := 1, rowId := 1, publishedAt := 10, eligible := true }
  let unseenEligible : Hit := { score := 10, tieSecondary := 1, rowId := 2, publishedAt := 9, eligible := true }
  let unseenIneligible : Hit := { score := 10, tieSecondary := 1, rowId := 2, publishedAt := 9, eligible := false }
  let s1 : List ScanStep := [
    { hit := winner, boundAfter := some (.scoreOnly 50) },
    { hit := unseenEligible, boundAfter := none }
  ]
  let s2 : List ScanStep := [
    { hit := winner, boundAfter := some (.scoreOnly 50) },
    { hit := unseenIneligible, boundAfter := none }
  ]
  refine ⟨s1, s2, ?_, ?_, rfl, rfl, ?_⟩
  · refine ⟨?_, trivial, trivial⟩
    intro u hu helig
    simp only [List.map_cons, List.map_nil, List.mem_singleton] at hu
    subst hu
    simp [ScoreBound.ValidFor, unseenEligible]
  · refine ⟨?_, trivial, trivial⟩
    intro u hu helig
    simp only [List.map_cons, List.map_nil, List.mem_singleton] at hu
    subst hu
    simp [unseenIneligible] at helig
  · decide

/-! ### Negative Controls & Boundary Tightness (Exact Counterexamples) -/

/-- Buggy early-stop predicate that stops on `thresh.score >= maxScore` without checking
    tie-breaker dominance when scores tie. -/
def buggyCanEarlyStopOnScoreTie (k : Nat) (buf : List Hit) (bound : Option ScoreBound) : Bool :=
  if k == 0 then
    true
  else if buf.length < k then
    false
  else
    match bound, lastHit? buf with
    | none, _ => false
    | _, none => false
    | some (.scoreOnly maxScore), some thresh =>
      decide (thresh.score ≥ maxScore)
    | some (.withTie maxScore maxSecondary maxRowId), some thresh =>
      gtKey thresh (boundHit maxScore maxSecondary maxRowId)

/-- **Negative Control 1 (Tie Boundary Tightness):**
    Stopping when `thresh.score = U` without tie-break dominance can drop a winning
    tied row (exact counterexample). The authoritative `canEarlyStop` refuses to stop. -/
theorem tie_without_tiebreak_dominance_unsound :
    ∃ (seen unseen : List Hit) (maxScore : Nat),
      ValidBoundFor (some (.scoreOnly maxScore)) unseen ∧
      buggyCanEarlyStopOnScoreTie (needed 0 1 false) (topKFold (needed 0 1 false) [] seen)
        (some (.scoreOnly maxScore)) = true ∧
      canEarlyStop (needed 0 1 false) (topKFold (needed 0 1 false) [] seen)
        (some (.scoreOnly maxScore)) = false ∧
      extractPage (topKFold (needed 0 1 false) [] seen) 0 1 false ≠
        fullScanPage (seen ++ unseen) 0 1 false := by
  let seenHit : Hit := { score := 50, tieSecondary := 1, rowId := 1, publishedAt := 10, eligible := true }
  let betterTied : Hit := { score := 50, tieSecondary := 2, rowId := 2, publishedAt := 9, eligible := true }
  refine ⟨[seenHit], [betterTied], 50, ?_, rfl, rfl, ?_⟩
  · intro u hu _
    simp only [List.mem_singleton] at hu
    subst hu
    simp [ScoreBound.ValidFor, betterTied]
  · decide

/-- Newest-first ordering matching `newest.rs` (`published_at DESC, id DESC`). -/
def gtNewest (a b : Hit) : Bool :=
  decide (a.publishedAt > b.publishedAt) ||
    (decide (a.publishedAt = b.publishedAt) && decide (a.rowId > b.rowId))

def insertNewest (x : Hit) : List Hit → List Hit
  | [] => [x]
  | y :: ys => if gtNewest x y then x :: y :: ys else y :: insertNewest x ys

def sortNewest (rows : List Hit) : List Hit :=
  rows.foldl (fun acc x => insertNewest x acc) []

/-- Torznab bounded newest-N contract (`newest.rs`): filter eligible FIRST, take newest `ranked`,
    then rank by exact relevance order. -/
def torznabNewestPage (rows : List Hit) (ranked offset limit : Nat)
    (wantNextPage : Bool) : PageResult :=
  let filtered := rows.filter (·.eligible)
  let newest := (sortNewest filtered).take ranked
  fullScanPage newest offset limit wantNextPage

/-- Buggy Torznab variant: take newest `ranked` BEFORE applying the filter, then filter. -/
def buggyFilterAfterCutoffPage (rows : List Hit) (ranked offset limit : Nat)
    (wantNextPage : Bool) : PageResult :=
  let newest := (sortNewest rows).take ranked
  fullScanPage newest offset limit wantNextPage

/-- **Negative Control 2 (Arbitrary Newest-N Unsound for Exact Relevance):**
    Applying a newest-N cutoff drops a higher-scoring older hit outside newest-N, so it
    disagrees with exact relevance `fullScanPage`. -/
theorem arbitrary_newest_n_for_exact_relevance_unsound :
    ∃ (rows : List Hit) (ranked : Nat),
      torznabNewestPage rows ranked 0 1 false ≠ fullScanPage rows 0 1 false := by
  let newerLow : Hit := { score := 10, tieSecondary := 1, rowId := 2, publishedAt := 200, eligible := true }
  let olderHigh : Hit := { score := 99, tieSecondary := 1, rowId := 1, publishedAt := 100, eligible := true }
  refine ⟨[newerLow, olderHigh], 1, ?_⟩
  decide

/-- **Negative Control 3 (Filter After Cutoff Unsound for Torznab Newest-N):**
    Applying a filter AFTER taking the newest-N rows lets newer ineligible rows consume
    cutoff slots and evict eligible older hits. -/
theorem filter_after_newest_cutoff_unsound :
    ∃ (rows : List Hit) (ranked : Nat),
      buggyFilterAfterCutoffPage rows ranked 0 1 false ≠
        torznabNewestPage rows ranked 0 1 false := by
  let newerIneligible : Hit := { score := 10, tieSecondary := 1, rowId := 2, publishedAt := 200, eligible := false }
  let olderEligible : Hit := { score := 50, tieSecondary := 1, rowId := 1, publishedAt := 100, eligible := true }
  refine ⟨[newerIneligible, olderEligible], 1, ?_⟩
  decide

/-- **Negative Control 4 (Omitting +1 Lookahead Breaks `hasNextPage`):**
    Stopping with buffer size `offset + limit` (omitting `+1` lookahead when
    `wantNextPage = true`) yields the wrong `hasNextPage` even when `items` match. -/
theorem lookahead_omitted_breaks_has_next_page :
    ∃ (seen unseen : List Hit) (maxScore : Nat),
      ValidBoundFor (some (.scoreOnly maxScore)) unseen ∧
      canEarlyStop 1 (topKFold 1 [] seen) (some (.scoreOnly maxScore)) = true ∧
      extractPage (topKFold 1 [] seen) 0 1 true ≠ fullScanPage (seen ++ unseen) 0 1 true := by
  let first : Hit := { score := 100, tieSecondary := 1, rowId := 1, publishedAt := 10, eligible := true }
  let second : Hit := { score := 10, tieSecondary := 1, rowId := 2, publishedAt := 9, eligible := true }
  refine ⟨[first], [second], 50, ?_, rfl, ?_⟩
  · intro u hu _
    simp only [List.mem_singleton] at hu
    subst hu
    simp [ScoreBound.ValidFor, second]
  · decide

end Bitmagnet.StorageOpt.ExactTopK

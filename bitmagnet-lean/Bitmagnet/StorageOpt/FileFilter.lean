/-!
# Canonical file-search semantics and partition summary optimality (#794, #797)

Formal specification and unbounded mathematical proofs for exact same-file
`(extension, [min_size, max_size])` existence queries over torrent file lists
and finite partition occupancy summaries:

1. Explicit file-list evidence states (`knownComplete`, `absentByPolicy`,
   `partialList`, `stale`, `missing`, `damaged`), cleanly separating domain
   absence from unavailable, stale, partial, or damaged evidence.
2. Tri-state soundness (`triState_yes_sound`, `triState_no_sound`) and exact
   fallback equivalence (`triState_fallback_exact`) for arbitrary finite
   partitions, arbitrary size sets, and arbitrary inclusive intervals.
3. Non-complete list states and non-current summaries never return a definitive
   `yes`/`no` answer (`nonComplete_or_nonCurrent_never_definitive`).
4. Completeness / no unnecessary fallback (`triState_no_unnecessary_fallback`):
   for any valid finite partition of an admitted domain, a current occupancy
   summary returns `unknown .boundaryStraddle` if and only if two admitted
   subsets with the exact same occupancy summary disagree on the query.
5. Information-theoretic lower bounds (#797):
   - For single lower-bound queries (`size ≥ t`), per-extension maximum plus an
     absent state (`Option Nat`) is both sufficient (`lowerBound_max_sufficient`)
     and minimal (`lowerBound_max_minimal`).
   - For arbitrary inclusive intervals `[lo, hi]`, singleton queries `[x, x]`
     prove that any exact zero-fallback summary must distinguish every distinct
     size set (`range_exact_must_distinguish_subsets`).
6. Concrete counterexample theorems (`count_sum_min_max_insufficient` and
   `cross_file_ext_size_rejected`).
-/

namespace Bitmagnet.StorageOpt.FileFilter

/-- Inclusive size interval `[min, max]`. -/
structure SizeInterval where
  min : Nat
  max : Nat
  deriving Repr, DecidableEq

def SizeInterval.contains (iv : SizeInterval) (sz : Nat) : Bool :=
  decide (iv.min ≤ sz ∧ sz ≤ iv.max)

/-- Single-character extension normalization matching BitMagnet's PostgreSQL/Go
semantics for ASCII plus Turkish dotted `İ`, Kelvin `K`, and long `ſ`. -/
def normalizeExtChar (c : Char) : Char :=
  if c == 'İ' then 'i'
  else if c == 'K' then 'k'
  else if c == 'ſ' then 's'
  else c.toLower

def normalizeExtension (ext : String) : String :=
  String.ofList (ext.toList.map normalizeExtChar)

private def isAsciiAlnumLower (c : Char) : Bool :=
  ('a' ≤ c && c ≤ 'z') || ('0' ≤ c && c ≤ '9')

/-- Extracts the lowercase extension (without dot) from a file path, matching
`bitmagnet_model::file_extension_from_path` (`[^/.]\.([a-z0-9]+)$` after
one-to-one lowercasing). Returns `""` when there is no valid extension. -/
def fileExtensionFromPath (path : String) : String :=
  let chars := path.toList.map normalizeExtChar
  let rev := chars.reverse
  let rec takeExt (xs : List Char) (acc : List Char) : Option (List Char × List Char) :=
    match xs with
    | [] => none
    | '.' :: rest => some (acc, rest)
    | c :: rest => takeExt rest (c :: acc)
  match takeExt rev [] with
  | none => ""
  | some (ext, beforeDot) =>
    match beforeDot with
    | [] => ""
    | prev :: _ =>
      if prev == '/' || prev == '.' then ""
      else if ext.isEmpty || !ext.all isAsciiAlnumLower then ""
      else String.ofList ext

/-- A single torrent file entry. Duplicate paths, duplicate indices, empty
extensions, and Unicode paths are preserved without deduplication. -/
structure FileEntry where
  index : Nat
  path : String
  extension : String
  size : Nat
  deriving Repr, DecidableEq

/-- Effective lowercase extension for a file entry: uses the stored extension
when non-empty, otherwise derives it from `path`. -/
def effectiveExtension (f : FileEntry) : String :=
  if f.extension.isEmpty then
    fileExtensionFromPath f.path
  else
    normalizeExtension f.extension

/-- Non-complete evidence states where a definitive domain answer cannot be
claimed from the file list alone. -/
inductive EvidenceStatus where
  | absentByPolicy
  | partialList
  | stale
  | missing
  | damaged
  deriving Repr, DecidableEq

/-- Explicit state of a torrent's file list. -/
inductive FileListState where
  | knownComplete (files : List FileEntry)
  | absentByPolicy
  | partialList (files : List FileEntry)
  | stale (files : List FileEntry)
  | missing
  | damaged
  deriving Repr, DecidableEq

def FileListState.unavailableStatus : FileListState → Option EvidenceStatus
  | .knownComplete _ => none
  | .absentByPolicy => some .absentByPolicy
  | .partialList _ => some .partialList
  | .stale _ => some .stale
  | .missing => some .missing
  | .damaged => some .damaged

/-- Freshness of a compact summary relative to the authoritative file list. -/
inductive SummaryFreshness where
  | current
  | stale
  | absent
  deriving Repr, DecidableEq

/-- Same-file existence query: one extension and one inclusive size interval
evaluated on the same file. -/
structure FileFilterQuery where
  extension : String
  interval : SizeInterval
  deriving Repr, DecidableEq

/-- Independent full-list oracle outcome: either a definitive Boolean domain
answer (only for `knownComplete`) or an explicit unavailable evidence status. -/
inductive OracleOutcome where
  | definitive (matched : Bool)
  | unavailable (status : EvidenceStatus)
  deriving Repr, DecidableEq

/-- Explicit reason a summary decision cannot decide definitively and must
fall back to the authoritative full list. -/
inductive FallbackReason where
  | boundaryStraddle
  | staleSummary
  | missingSummary
  | incompleteEvidence (status : EvidenceStatus)
  | outOfDomain
  deriving Repr, DecidableEq

/-- Tri-state summary decision. -/
inductive SummaryDecision where
  | yes
  | no
  | unknown (reason : FallbackReason)
  deriving Repr, DecidableEq

/-- Same-file predicate: `file` matches both the normalized extension and the
inclusive size interval. -/
def fileMatches (f : FileEntry) (q : FileFilterQuery) : Bool :=
  (effectiveExtension f == normalizeExtension q.extension) && q.interval.contains f.size

/-- Independent full-list scan oracle. -/
def evalFullList (st : FileListState) (q : FileFilterQuery) : OracleOutcome :=
  match st with
  | .knownComplete files => .definitive (files.any (fun f => fileMatches f q))
  | .absentByPolicy => .unavailable .absentByPolicy
  | .partialList _ => .unavailable .partialList
  | .stale _ => .unavailable .stale
  | .missing => .unavailable .missing
  | .damaged => .unavailable .damaged

/-- Extracts the sizes of all files matching `ext` (preserving duplicates). -/
def sizesForExtension (files : List FileEntry) (ext : String) : List Nat :=
  let target := normalizeExtension ext
  (files.filter (fun f => effectiveExtension f == target)).map FileEntry.size

private theorem any_fileMatches_iff_sizesForExtension (files : List FileEntry) (q : FileFilterQuery) :
    files.any (fun f => fileMatches f q) = (sizesForExtension files q.extension).any q.interval.contains := by
  unfold sizesForExtension fileMatches
  dsimp only
  induction files with
  | nil => rfl
  | cons f rest ih =>
    simp only [List.any_cons, List.filter_cons]
    cases hext : (effectiveExtension f == normalizeExtension q.extension) with
    | false =>
      simp only [Bool.false_and, Bool.false_or, Bool.false_eq_true, ↓reduceIte, ih]
    | true =>
      simp only [Bool.true_and, ↓reduceIte, List.map_cons, List.any_cons, ih]

/-- Group occupancy bit: whether at least one observed size belongs to `g`. -/
def groupOccupied (sizes : List Nat) (g : List Nat) : Bool :=
  sizes.any (fun s => g.contains s)

/-- Occupancy summary vector: one bit per group in `groups`. -/
def summaryOf (groups : List (List Nat)) (sizes : List Nat) : List Bool :=
  groups.map (groupOccupied sizes)

/-- Whether all observed sizes belong to at least one group of `groups`. -/
def allSizesInGroups (groups : List (List Nat)) (sizes : List Nat) : Bool :=
  sizes.all (fun s => groups.any (fun g => g.contains s))

/-- Whether a nonempty group is wholly contained inside `iv`. -/
def groupContained (iv : SizeInterval) (g : List Nat) : Bool :=
  !g.isEmpty && g.all iv.contains

/-- Whether every element of `g` lies outside `iv`. -/
def groupDisjoint (iv : SizeInterval) (g : List Nat) : Bool :=
  g.all (fun s => !iv.contains s)

/-- Core tri-state decision over aligned `(groups, occ)` pairs. -/
def decideGroups (groups : List (List Nat)) (occ : List Bool) (allInDomain : Bool)
    (iv : SizeInterval) : SummaryDecision :=
  let pairs := groups.zip occ
  if pairs.any (fun p => p.2 && groupContained iv p.1) then
    .yes
  else if allInDomain && pairs.all (fun p => !p.2 || groupDisjoint iv p.1) then
    .no
  else if !allInDomain then
    .unknown .outOfDomain
  else
    .unknown .boundaryStraddle

/-- Full tri-state summary decision incorporating file-list evidence state and
summary freshness. -/
def evalSummary (status : Option EvidenceStatus) (freshness : SummaryFreshness)
    (groups : List (List Nat)) (occ : List Bool) (allInDomain : Bool)
    (iv : SizeInterval) : SummaryDecision :=
  match status with
  | some st => .unknown (.incompleteEvidence st)
  | none =>
    match freshness with
    | .stale => .unknown .staleSummary
    | .absent => .unknown .missingSummary
    | .current => decideGroups groups occ allInDomain iv

/-- Evaluates the summary first and falls back to the authoritative full list on
`unknown`. -/
def evalWithFallback (st : FileListState) (freshness : SummaryFreshness)
    (groups : List (List Nat)) (occ : List Bool) (allInDomain : Bool)
    (q : FileFilterQuery) : OracleOutcome :=
  match evalSummary st.unavailableStatus freshness groups occ allInDomain q.interval with
  | .yes => .definitive true
  | .no => .definitive false
  | .unknown _ => evalFullList st q

/-!
## Tri-state soundness, fallback exactness, and completeness proofs
-/

private theorem mem_zip_map {α β : Type} (xs : List α) (f : α → β) (p : α × β) :
    p ∈ xs.zip (xs.map f) ↔ p.1 ∈ xs ∧ p.2 = f p.1 := by
  induction xs with
  | nil => simp
  | cons a rest ih =>
    simp only [List.map_cons, List.zip_cons_cons, List.mem_cons]
    constructor
    · intro h
      rcases h with rfl | hrest
      · exact ⟨Or.inl rfl, rfl⟩
      · have ⟨hm, heq⟩ := ih.mp hrest
        exact ⟨Or.inr hm, heq⟩
    · intro ⟨hm, heq⟩
      rcases hm with rfl | hrest
      · left
        cases p
        simp only at heq
        subst heq
        rfl
      · exact Or.inr (ih.mpr ⟨hrest, heq⟩)

private theorem groupOccupied_eq_true_iff (sizes g : List Nat) :
    groupOccupied sizes g = true ↔ ∃ s ∈ sizes, s ∈ g := by
  unfold groupOccupied
  simp

private theorem groupContained_eq_true_iff (iv : SizeInterval) (g : List Nat) :
    groupContained iv g = true ↔ g ≠ [] ∧ ∀ s ∈ g, iv.contains s = true := by
  unfold groupContained
  cases g with
  | nil => simp
  | cons a rest => simp [List.all_eq_true]

private theorem groupDisjoint_eq_true_iff (iv : SizeInterval) (g : List Nat) :
    groupDisjoint iv g = true ↔ ∀ s ∈ g, iv.contains s = false := by
  unfold groupDisjoint
  simp [List.all_eq_true]

/-- Soundness of `yes`: for any finite partition and any size list, if
`decideGroups` returns `yes`, then the full size scan returns `true`. -/
theorem triState_yes_sound (groups : List (List Nat)) (sizes : List Nat)
    (allInDomain : Bool) (iv : SizeInterval)
    (hyes : decideGroups groups (summaryOf groups sizes) allInDomain iv = .yes) :
    sizes.any iv.contains = true := by
  unfold decideGroups at hyes
  dsimp only at hyes
  split at hyes
  · rename_i h_any
    simp only [List.any_eq_true, Bool.and_eq_true] at h_any
    rcases h_any with ⟨p, hp_mem, hocc, hcont⟩
    have ⟨hg_mem, hp2⟩ := (mem_zip_map groups (groupOccupied sizes) p).mp hp_mem
    rw [hp2] at hocc
    rcases (groupOccupied_eq_true_iff sizes p.1).mp hocc with ⟨s, hs_in_sizes, hs_in_g⟩
    have hsub := ((groupContained_eq_true_iff iv p.1).mp hcont).2 s hs_in_g
    exact List.any_eq_true.mpr ⟨s, hs_in_sizes, hsub⟩
  · split at hyes
    · cases hyes
    · split at hyes <;> cases hyes

/-- Soundness of `no`: when all observed sizes lie in `⋃ groups` and
`decideGroups` returns `no`, the full size scan returns `false`. -/
theorem triState_no_sound (groups : List (List Nat)) (sizes : List Nat)
    (allInDomain : Bool) (iv : SizeInterval)
    (hcov : allInDomain = true → allSizesInGroups groups sizes = true)
    (hno : decideGroups groups (summaryOf groups sizes) allInDomain iv = .no) :
    sizes.any iv.contains = false := by
  unfold decideGroups at hno
  dsimp only at hno
  split at hno
  · cases hno
  · split at hno
    · rename_i h_no_cond
      simp only [Bool.and_eq_true, List.all_eq_true, Bool.or_eq_true, Bool.not_eq_true'] at h_no_cond
      rcases h_no_cond with ⟨hdom, hall⟩
      have hcovered := hcov hdom
      unfold allSizesInGroups at hcovered
      simp only [List.all_eq_true, List.any_eq_true, List.contains_iff_mem] at hcovered
      cases hres : sizes.any iv.contains with
      | false => rfl
      | true =>
        rcases List.any_eq_true.mp hres with ⟨s, hs_sizes, hs_iv⟩
        rcases hcovered s hs_sizes with ⟨g, hg_mem, hs_g⟩
        have hp_mem : (g, groupOccupied sizes g) ∈ groups.zip (summaryOf groups sizes) :=
          (mem_zip_map groups (groupOccupied sizes) (g, groupOccupied sizes g)).mpr ⟨hg_mem, rfl⟩
        have hocc : groupOccupied sizes g = true :=
          (groupOccupied_eq_true_iff sizes g).mpr ⟨s, hs_sizes, hs_g⟩
        rcases hall (g, groupOccupied sizes g) hp_mem with hfalse | hdisj
        · rw [hocc] at hfalse
          cases hfalse
        · have hfalse := (groupDisjoint_eq_true_iff iv g).mp hdisj s hs_g
          rw [hs_iv] at hfalse
          cases hfalse
    · split at hno <;> cases hno

/-- Non-complete file-list states and non-current summaries NEVER produce a
definitive `yes` or `no` decision from the summary alone. -/
theorem nonComplete_or_nonCurrent_never_definitive
    (status : Option EvidenceStatus) (freshness : SummaryFreshness)
    (groups : List (List Nat)) (occ : List Bool) (allInDomain : Bool)
    (iv : SizeInterval)
    (hguard : status.isSome = true ∨ freshness ≠ .current) :
    ∃ r, evalSummary status freshness groups occ allInDomain iv = .unknown r := by
  cases status with
  | some st =>
    exact ⟨.incompleteEvidence st, rfl⟩
  | none =>
    rcases hguard with hsome | hne
    · cases hsome
    · cases freshness with
      | current => exact absurd rfl hne
      | stale => exact ⟨.staleSummary, rfl⟩
      | absent => exact ⟨.missingSummary, rfl⟩

/-- Exact fallback equivalence: across all 6 file-list states and all summary
freshness states, evaluating an honest occupancy summary with fallback always
produces the exact same `OracleOutcome` as the independent full-list oracle. -/
theorem triState_fallback_exact (st : FileListState) (freshness : SummaryFreshness)
    (groups : List (List Nat)) (q : FileFilterQuery)
    (occ : List Bool) (allInDomain : Bool)
    (h_honest : ∀ files, st = .knownComplete files →
      occ = summaryOf groups (sizesForExtension files q.extension) ∧
      (allInDomain = true → allSizesInGroups groups (sizesForExtension files q.extension) = true)) :
    evalWithFallback st freshness groups occ allInDomain q = evalFullList st q := by
  cases st with
  | knownComplete files =>
    rcases h_honest files rfl with ⟨rfl, hcov⟩
    unfold evalWithFallback evalSummary FileListState.unavailableStatus
    cases freshness with
    | stale => rfl
    | absent => rfl
    | current =>
      dsimp only
      cases hdec : decideGroups groups (summaryOf groups (sizesForExtension files q.extension))
          allInDomain q.interval with
      | yes =>
        have htrue := triState_yes_sound groups (sizesForExtension files q.extension)
          allInDomain q.interval hdec
        dsimp only [evalFullList]
        rw [any_fileMatches_iff_sizesForExtension, htrue]
      | no =>
        have hfalse := triState_no_sound groups (sizesForExtension files q.extension)
          allInDomain q.interval hcov hdec
        dsimp only [evalFullList]
        rw [any_fileMatches_iff_sizesForExtension, hfalse]
      | unknown _ => rfl
  | absentByPolicy => rfl
  | partialList _ => rfl
  | stale _ => rfl
  | missing => rfl
  | damaged => rfl

/-- Validity of a finite partition of an admitted domain: every group is
nonempty, pairwise disjoint across distinct positions, and contained in
`domain`. -/
def ValidPartition (domain : List Nat) (groups : List (List Nat)) : Prop :=
  (∀ g ∈ groups, g ≠ [] ∧ ∀ s ∈ g, s ∈ domain) ∧
  (∀ i j (hi : i < groups.length) (hj : j < groups.length),
    i ≠ j → ∀ s, s ∈ groups[i] → s ∉ groups[j])

private theorem any_false_implies_all_false {α : Type} (xs : List α) (p : α → Bool)
    (h : xs.any p = false) : ∀ x ∈ xs, p x = false := by
  intro x hx
  cases hpx : p x with
  | false => rfl
  | true =>
    have := List.any_eq_true.mpr ⟨x, hx, hpx⟩
    rw [h] at this
    cases this

private theorem all_false_implies_exists_false {α : Type} (xs : List α) (p : α → Bool)
    (h : xs.all p = false) : ∃ x ∈ xs, p x = false := by
  induction xs with
  | nil => simp at h
  | cons a rest ih =>
    simp only [List.all_cons, Bool.and_eq_false_iff] at h
    rcases h with ha | hrest
    · exact ⟨a, List.mem_cons_self, ha⟩
    · rcases ih hrest with ⟨x, hx, hpx⟩
      exact ⟨x, List.mem_cons_of_mem _ hx, hpx⟩

private theorem mem_iff_exists_getElem {α : Type} (xs : List α) (x : α) :
    x ∈ xs ↔ ∃ (i : Nat) (hi : i < xs.length), xs[i] = x := by
  induction xs with
  | nil => simp
  | cons a rest ih =>
    constructor
    · intro h
      rcases List.mem_cons.mp h with rfl | hrest
      · exact ⟨0, Nat.zero_lt_succ _, rfl⟩
      · rcases ih.mp hrest with ⟨i, hi, rfl⟩
        exact ⟨i + 1, Nat.succ_lt_succ hi, rfl⟩
    · intro ⟨i, hi, heq⟩
      cases i with
      | zero =>
        simp only [List.getElem_cons_zero] at heq
        subst heq
        exact List.mem_cons_self
      | succ k =>
        simp only [List.getElem_cons_succ] at heq
        exact List.mem_cons_of_mem _ (ih.mpr ⟨k, Nat.lt_of_succ_lt_succ hi, heq⟩)

private theorem pick_witness_per_group
    (domain : List Nat) (groups : List (List Nat)) (hvalid : ValidPartition domain groups)
    (sizes : List Nat) (P : List Nat → Nat → Prop)
    (hpick : ∀ g ∈ groups, groupOccupied sizes g = true → ∃ x ∈ g, P g x) :
    ∃ witness : List Nat,
      (∀ x ∈ witness, x ∈ domain) ∧
      (∀ x ∈ witness, ∃ g ∈ groups, groupOccupied sizes g = true ∧ x ∈ g ∧ P g x) ∧
      summaryOf groups witness = summaryOf groups sizes := by
  -- Choose one witness from each occupied group by recursion over indices.
  have hbuild : ∀ (k : Nat) (hk : k ≤ groups.length),
      ∃ w : List Nat,
        (∀ x ∈ w, ∃ (i : Nat) (hi : i < k),
          groupOccupied sizes (groups[i]'(Nat.lt_of_lt_of_le hi hk)) = true ∧
          x ∈ groups[i]'(Nat.lt_of_lt_of_le hi hk) ∧
          P (groups[i]'(Nat.lt_of_lt_of_le hi hk)) x) ∧
        (∀ (i : Nat) (hi : i < k),
          groupOccupied sizes (groups[i]'(Nat.lt_of_lt_of_le hi hk)) = true →
          ∃ x ∈ w, x ∈ groups[i]'(Nat.lt_of_lt_of_le hi hk)) := by
    intro k
    induction k with
    | zero =>
      intro _
      exact ⟨[], (fun _ hx => by cases hx), (fun _ hi => by omega)⟩
    | succ k ih =>
      intro hk
      rcases ih (Nat.le_of_succ_le hk) with ⟨w, hw_mem, hw_cov⟩
      have hk_lt : k < groups.length := hk
      let gk := groups[k]'hk_lt
      have hgk_mem : gk ∈ groups := List.getElem_mem hk_lt
      cases hocc : groupOccupied sizes gk with
      | false =>
        refine ⟨w, ?_, ?_⟩
        · intro x hx
          rcases hw_mem x hx with ⟨i, hi, ho, hg, hp⟩
          exact ⟨i, Nat.lt_succ_of_lt hi, ho, hg, hp⟩
        · intro i hi ho
          by_cases hik : i < k
          · exact hw_cov i hik ho
          · have : i = k := by omega
            subst this
            rw [hocc] at ho
            cases ho
      | true =>
        rcases hpick gk hgk_mem hocc with ⟨xk, hxk_g, hxk_p⟩
        refine ⟨xk :: w, ?_, ?_⟩
        · intro x hx
          rcases List.mem_cons.mp hx with rfl | hx_w
          · exact ⟨k, Nat.lt_succ_self k, hocc, hxk_g, hxk_p⟩
          · rcases hw_mem x hx_w with ⟨i, hi, ho, hg, hp⟩
            exact ⟨i, Nat.lt_succ_of_lt hi, ho, hg, hp⟩
        · intro i hi ho
          by_cases hik : i < k
          · rcases hw_cov i hik ho with ⟨x, hx_w, hx_g⟩
            exact ⟨x, List.mem_cons_of_mem _ hx_w, hx_g⟩
          · have : i = k := by omega
            subst this
            exact ⟨xk, List.mem_cons_self, hxk_g⟩
  rcases hbuild groups.length (Nat.le_refl _) with ⟨w, hw_mem, hw_cov⟩
  refine ⟨w, ?_, ?_, ?_⟩
  · intro x hx
    rcases hw_mem x hx with ⟨i, hi, _, hx_g, _⟩
    exact (hvalid.1 groups[i] (List.getElem_mem hi)).2 x hx_g
  · intro x hx
    rcases hw_mem x hx with ⟨i, hi, ho, hx_g, hp⟩
    exact ⟨groups[i], List.getElem_mem hi, ho, hx_g, hp⟩
  · unfold summaryOf
    apply List.ext_getElem
    · simp
    · intro j hj1 hj2
      simp only [List.getElem_map]
      have hj : j < groups.length := by simpa using hj1
      cases hocc : groupOccupied sizes groups[j] with
      | true =>
        rcases hw_cov j hj hocc with ⟨x, hx_w, hx_g⟩
        exact (groupOccupied_eq_true_iff w groups[j]).mpr ⟨x, hx_w, hx_g⟩
      | false =>
        cases hocc_w : groupOccupied w groups[j] with
        | false => rfl
        | true =>
          rcases (groupOccupied_eq_true_iff w groups[j]).mp hocc_w with ⟨x, hx_w, hx_gj⟩
          rcases hw_mem x hx_w with ⟨i, hi, ho_i, hx_gi, _⟩
          by_cases hij : i = j
          · subst hij
            rw [hocc] at ho_i
            cases ho_i
          · exact absurd hx_gj (hvalid.2 i j hi hj hij x hx_gi)

/-- Completeness / no unnecessary fallback: for any valid finite partition of an
admitted domain, `decideGroups` returns `unknown .boundaryStraddle` if and only
if there exist two admitted size sets with the exact same occupancy summary that
disagree on `iv`. -/
theorem triState_no_unnecessary_fallback
    (domain : List Nat) (groups : List (List Nat)) (hvalid : ValidPartition domain groups)
    (sizes : List Nat) (iv : SizeInterval) :
    decideGroups groups (summaryOf groups sizes) true iv = .unknown .boundaryStraddle ↔
      ∃ sTrue sFalse : List Nat,
        (∀ x ∈ sTrue, x ∈ domain) ∧
        (∀ x ∈ sFalse, x ∈ domain) ∧
        allSizesInGroups groups sTrue = true ∧
        allSizesInGroups groups sFalse = true ∧
        summaryOf groups sTrue = summaryOf groups sizes ∧
        summaryOf groups sFalse = summaryOf groups sizes ∧
        sTrue.any iv.contains = true ∧
        sFalse.any iv.contains = false := by
  constructor
  · intro hunk
    unfold decideGroups at hunk
    cases h_yes : (groups.zip (summaryOf groups sizes)).any (fun p => p.2 && groupContained iv p.1) with
    | true =>
      simp [h_yes] at hunk
    | false =>
      cases h_no : (groups.zip (summaryOf groups sizes)).all (fun p => !p.2 || groupDisjoint iv p.1) with
      | true =>
        simp [h_yes, h_no] at hunk
      | false =>
        -- 1. Build `sFalse`: every occupied group is NOT contained in `iv`, so each has an outside element.
        have hpick_false : ∀ g ∈ groups, groupOccupied sizes g = true →
            ∃ x ∈ g, iv.contains x = false := by
          intro g hg hocc
          have hpair_mem : (g, groupOccupied sizes g) ∈ groups.zip (summaryOf groups sizes) :=
            (mem_zip_map groups (groupOccupied sizes) (g, groupOccupied sizes g)).mpr ⟨hg, rfl⟩
          have hnot := any_false_implies_all_false _ _ h_yes (g, groupOccupied sizes g) hpair_mem
          simp only [hocc, Bool.true_and] at hnot
          have hne : g ≠ [] := (hvalid.1 g hg).1
          unfold groupContained at hnot
          cases g with
          | nil => exact absurd rfl hne
          | cons a rest =>
            simp only [List.isEmpty_cons, Bool.not_false, Bool.true_and] at hnot
            exact all_false_implies_exists_false (a :: rest) iv.contains hnot
        rcases pick_witness_per_group domain groups hvalid sizes (fun _ x => iv.contains x = false)
          hpick_false with ⟨sFalse, hsF_dom, hsF_prop, hsF_sum⟩
        -- 2. Find an occupied group `gStar` that is NOT disjoint from `iv`, hence has an inside element `xStar`.
        rcases all_false_implies_exists_false _ _ h_no with ⟨pStar, hpStar_mem, hpStar_false⟩
        have ⟨hgStar_mem, hpStar2⟩ := (mem_zip_map groups (groupOccupied sizes) pStar).mp hpStar_mem
        simp only [Bool.or_eq_false_iff, Bool.not_eq_false'] at hpStar_false
        rcases hpStar_false with ⟨hocc_star, hndisj_star⟩
        rw [hpStar2] at hocc_star
        unfold groupDisjoint at hndisj_star
        rcases all_false_implies_exists_false pStar.1 (fun s => !iv.contains s) hndisj_star with
          ⟨xStar, hxStar_g, hxStar_in⟩
        simp only [Bool.not_eq_false'] at hxStar_in
        -- 3. Build `sTrue`: pick `xStar` from `pStar.1`, and any element from every other occupied group.
        have hpick_true : ∀ g ∈ groups, groupOccupied sizes g = true →
            ∃ x ∈ g, (g = pStar.1 → x = xStar) := by
          intro g hg _
          by_cases heq : g = pStar.1
          · subst heq
            exact ⟨xStar, hxStar_g, fun _ => rfl⟩
          · have hne : g ≠ [] := (hvalid.1 g hg).1
            cases g with
            | nil => exact absurd rfl hne
            | cons a rest => exact ⟨a, List.mem_cons_self, fun h => absurd h heq⟩
        rcases pick_witness_per_group domain groups hvalid sizes (fun g x => g = pStar.1 → x = xStar)
          hpick_true with ⟨sTrue, hsT_dom, hsT_prop, hsT_sum⟩
        -- Prove `sTrue` contains `xStar`, hence `sTrue.any iv.contains = true`.
        have hxStar_in_sTrue : xStar ∈ sTrue := by
          have hocc_t : groupOccupied sTrue pStar.1 = true := by
            rcases (mem_iff_exists_getElem groups pStar.1).mp hgStar_mem with ⟨idx, hidx, hget⟩
            have hEq := congrArg (fun l => l[idx]?) hsT_sum
            simp only [summaryOf, List.getElem?_map, List.getElem?_eq_getElem hidx, Option.map_some,
              Option.some.injEq, hget] at hEq
            rw [hEq, hocc_star]
          rcases (groupOccupied_eq_true_iff sTrue pStar.1).mp hocc_t with ⟨x, hx_sT, hx_gStar⟩
          rcases hsT_prop x hx_sT with ⟨gx, hgx_mem, _, hx_gx, hx_if⟩
          -- Because groups are pairwise disjoint and `x ∈ gx` and `x ∈ pStar.1`, `gx = pStar.1`.
          rcases (mem_iff_exists_getElem groups gx).mp hgx_mem with ⟨i, hi, hgi⟩
          rcases (mem_iff_exists_getElem groups pStar.1).mp hgStar_mem with ⟨j, hj, hgj⟩
          have hij : i = j := by
            by_cases hne : i = j
            · exact hne
            · have hx_gi' : x ∈ groups[i] := by rw [hgi]; exact hx_gx
              have hnot := hvalid.2 i j hi hj hne x hx_gi'
              rw [hgj] at hnot
              exact absurd hx_gStar hnot
          have hgx_eq : gx = pStar.1 := by
            subst hij
            rw [← hgi, hgj]
          have hxeq : x = xStar := hx_if hgx_eq
          rwa [← hxeq]
        have hsT_any : sTrue.any iv.contains = true :=
          List.any_eq_true.mpr ⟨xStar, hxStar_in_sTrue, hxStar_in⟩
        have hsF_any : sFalse.any iv.contains = false := by
          cases hf : sFalse.any iv.contains with
          | false => rfl
          | true =>
            rcases List.any_eq_true.mp hf with ⟨x, hx_sF, hx_iv⟩
            rcases hsF_prop x hx_sF with ⟨_, _, _, _, hfalse⟩
            rw [hx_iv] at hfalse
            cases hfalse
        have hsT_cov : allSizesInGroups groups sTrue = true := by
          unfold allSizesInGroups
          simp only [List.all_eq_true, List.any_eq_true, List.contains_iff_mem]
          intro x hx
          rcases hsT_prop x hx with ⟨g, hg, _, hxg, _⟩
          exact ⟨g, hg, hxg⟩
        have hsF_cov : allSizesInGroups groups sFalse = true := by
          unfold allSizesInGroups
          simp only [List.all_eq_true, List.any_eq_true, List.contains_iff_mem]
          intro x hx
          rcases hsF_prop x hx with ⟨g, hg, _, hxg, _⟩
          exact ⟨g, hg, hxg⟩
        exact ⟨sTrue, sFalse, hsT_dom, hsF_dom, hsT_cov, hsF_cov, hsT_sum, hsF_sum, hsT_any, hsF_any⟩
  · rintro ⟨sTrue, sFalse, _, _, hsT_cov, hsF_cov, hsT_sum, hsF_sum, hsT_any, hsF_any⟩
    cases hdec : decideGroups groups (summaryOf groups sizes) true iv with
    | yes =>
      have hdecF : decideGroups groups (summaryOf groups sFalse) true iv = .yes := by
        rw [hsF_sum, hdec]
      have htrue := triState_yes_sound groups sFalse true iv hdecF
      rw [hsF_any] at htrue
      cases htrue
    | no =>
      have hdecT : decideGroups groups (summaryOf groups sTrue) true iv = .no := by
        rw [hsT_sum, hdec]
      have hfalse := triState_no_sound groups sTrue true iv (fun _ => hsT_cov) hdecT
      rw [hsT_any] at hfalse
      cases hfalse
    | unknown r =>
      unfold decideGroups at hdec
      dsimp only at hdec
      split at hdec
      · cases hdec
      · split at hdec
        · cases hdec
        · simp only [Bool.not_true, Bool.false_eq_true, ↓reduceIte] at hdec
          exact hdec.symm

/-!
## Information-theoretic lower bounds and sufficient statistics (#797)
-/

/-- Per-extension maximum size plus an absent state (`none` for empty list). -/
def maxSummary : List Nat → Option Nat
  | [] => none
  | x :: xs =>
    match maxSummary xs with
    | none => some x
    | some m => some (Nat.max x m)

/-- Single lower-bound query `∃ s ∈ sizes, s ≥ t`. -/
def evalLowerBound (t : Nat) (sizes : List Nat) : Bool :=
  sizes.any (fun s => decide (t ≤ s))

/-- Answering a lower-bound query solely from `maxSummary`. -/
def evalLowerBoundFromMax (t : Nat) (m : Option Nat) : Bool :=
  match m with
  | none => false
  | some mx => decide (t ≤ mx)

/-- Sufficiency: per-extension maximum plus absent state (`Option Nat`) answers
every single lower-bound query `size ≥ t` exactly with zero fallback. -/
theorem lowerBound_max_sufficient (sizes : List Nat) (t : Nat) :
    evalLowerBoundFromMax t (maxSummary sizes) = evalLowerBound t sizes := by
  induction sizes with
  | nil => rfl
  | cons x xs ih =>
    unfold maxSummary evalLowerBound
    simp only [List.any_cons]
    cases hm : maxSummary xs with
    | none =>
      rw [hm] at ih
      unfold evalLowerBoundFromMax evalLowerBound at ih
      simp [evalLowerBoundFromMax, ← ih]
    | some m =>
      rw [hm] at ih
      unfold evalLowerBoundFromMax evalLowerBound at ih
      simp only [evalLowerBoundFromMax, ← ih, Nat.max_def]
      split <;> by_cases hx : t ≤ x <;> by_cases htm : t ≤ m <;> simp [hx, htm] <;> omega

/-- Minimality: any exact summary for the lower-bound query family MUST assign
distinct summaries to any two size lists with distinct attainable maxima (or one
empty and one nonempty). -/
theorem lowerBound_max_minimal {α : Type} (S : List Nat → α) (D : α → Nat → Bool)
    (hexact : ∀ sizes t, D (S sizes) t = evalLowerBound t sizes)
    (s₁ s₂ : List Nat) (hne : maxSummary s₁ ≠ maxSummary s₂) :
    S s₁ ≠ S s₂ := by
  intro heq
  have hagree : ∀ t, evalLowerBoundFromMax t (maxSummary s₁) = evalLowerBoundFromMax t (maxSummary s₂) := by
    intro t
    rw [lowerBound_max_sufficient, lowerBound_max_sufficient, ← hexact s₁ t, ← hexact s₂ t, heq]
  cases hm1 : maxSummary s₁ with
  | none =>
    cases hm2 : maxSummary s₂ with
    | none => exact hne (by rw [hm1, hm2])
    | some m2 =>
      have h := hagree m2
      rw [hm1, hm2] at h
      simp [evalLowerBoundFromMax] at h
  | some m1 =>
    cases hm2 : maxSummary s₂ with
    | none =>
      have h := hagree m1
      rw [hm1, hm2] at h
      simp [evalLowerBoundFromMax] at h
    | some m2 =>
      have hne_m : m1 ≠ m2 := by
        intro h
        exact hne (by rw [hm1, hm2, h])
      by_cases hlt : m1 < m2
      · have h := hagree m2
        rw [hm1, hm2] at h
        simp only [evalLowerBoundFromMax, Nat.le_refl, decide_true, decide_eq_true_eq] at h
        omega
      · have h := hagree m1
        rw [hm1, hm2] at h
        simp only [evalLowerBoundFromMax, Nat.le_refl, decide_true] at h
        have hle : m1 ≤ m2 := of_decide_eq_true h.symm
        omega

/-- Singleton inclusive interval `[x, x]`. -/
def singletonQuery (x : Nat) : SizeInterval := ⟨x, x⟩

theorem singletonQuery_iff_mem (sizes : List Nat) (x : Nat) :
    sizes.any (singletonQuery x).contains = true ↔ x ∈ sizes := by
  simp only [List.any_eq_true, singletonQuery, SizeInterval.contains, decide_eq_true_eq]
  constructor
  · rintro ⟨s, hs, h1, h2⟩
    have : s = x := by omega
    rwa [← this]
  · intro hx
    exact ⟨x, hx, Nat.le_refl x, Nat.le_refl x⟩

/-- Range-query exactness lower bound: for arbitrary inclusive intervals
`[lo, hi]`, any exact zero-fallback summary MUST distinguish every pair of
distinct size sets (witnessed by a singleton query `[x, x]`). Consequently, any
exact zero-fallback summary over a domain `D` requires at least `2^|D|` states
(`|D|` bits). -/
theorem range_exact_must_distinguish_subsets {α : Type}
    (S : List Nat → α) (D : α → SizeInterval → Bool)
    (hexact : ∀ sizes iv, D (S sizes) iv = sizes.any iv.contains)
    (s₁ s₂ : List Nat) (x : Nat) (hdiff : (x ∈ s₁ ∧ x ∉ s₂) ∨ (x ∈ s₂ ∧ x ∉ s₁)) :
    S s₁ ≠ S s₂ := by
  intro heq
  have hagree : s₁.any (singletonQuery x).contains = s₂.any (singletonQuery x).contains := by
    rw [← hexact s₁ (singletonQuery x), ← hexact s₂ (singletonQuery x), heq]
  rcases hdiff with ⟨h1, h2⟩ | ⟨h2, h1⟩
  · have ht := (singletonQuery_iff_mem s₁ x).mpr h1
    rw [ht] at hagree
    exact h2 ((singletonQuery_iff_mem s₂ x).mp hagree.symm)
  · have ht := (singletonQuery_iff_mem s₂ x).mpr h2
    rw [ht] at hagree
    exact h1 ((singletonQuery_iff_mem s₁ x).mp hagree)

/-!
## Concrete negative-control witness theorems (#794, #797)
-/

def listSum (xs : List Nat) : Nat :=
  xs.foldl (· + ·) 0

def minSummary : List Nat → Option Nat
  | [] => none
  | x :: xs =>
    match minSummary xs with
    | none => some x
    | some m => some (Nat.min x m)

/-- Negative control (#797): `count + total + min + max` alone cannot decide
inclusive range queries. `[1, 3, 7, 9]` and `[1, 4, 6, 9]` have identical
`(count=4, sum=20, min=1, max=9)` yet opposite answers on `[4, 6]`. -/
theorem count_sum_min_max_insufficient :
    let s₁ : List Nat := [1, 3, 7, 9]
    let s₂ : List Nat := [1, 4, 6, 9]
    let q : SizeInterval := ⟨4, 6⟩
    s₁.length = s₂.length ∧
    listSum s₁ = listSum s₂ ∧
    minSummary s₁ = minSummary s₂ ∧
    maxSummary s₁ = maxSummary s₂ ∧
    s₁.any q.contains = false ∧
    s₂.any q.contains = true := by
  decide

/-- Negative control (#794, #797): a small `.mkv` (`size=1`) plus a large
`.zip` (`size=100`) must NOT satisfy an `.mkv` query with `min_size=50`. -/
theorem cross_file_ext_size_rejected :
    let files : List FileEntry := [
      ⟨0, "sample/small.mkv", "mkv", 1⟩,
      ⟨1, "archive/big.zip", "zip", 100⟩
    ]
    evalFullList (.knownComplete files) ⟨"mkv", ⟨50, 1000⟩⟩ = .definitive false := by
  decide

end Bitmagnet.StorageOpt.FileFilter

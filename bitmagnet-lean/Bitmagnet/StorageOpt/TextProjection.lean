/-!
# Formal preservation of `torrent_contents` text projection and `ts_rank_cd`

Models the pure text-projection boundary of
`bitmagnet-rs/crates/bitmagnet-processor/src/writer_projection.rs` (L139–L184)
and `bitmagnet-rs/crates/bitmagnet-fts/src/tsvector.rs`, together with
PostgreSQL phrase matching (`<->`), prefix matching (`:*`), and cover-density
ranking (`ts_rank_cd`) versus position-blind frequency/weight ranking (`ts_rank`).

Proven guarantees (unbounded over arbitrary token lists, weights, and budgets):

1. **Exact preservation of earlier postings** (`addField_preserves_existing`,
   `addTextBounded_preserves_existing`, `addTextsBounded_preserves_existing`,
   `projectRow_preserves_base`, `projectRow_preserves_high_priority`):
   adding later fields or bounded paths never drops, reorders, or reweights
   existing `A`/`B`/`C`/`D` postings.
2. **Cross-field positional gap** (`addField_cross_field_gap`): every token
   added to a non-empty vector receives `pos ≥ maxPos tsv + 2`, preventing
   spurious phrase (`<->`) matches across distinct field boundaries.
3. **Within-field adjacency and weight preservation**
   (`addField_within_field_adjacent`, `appendTokens_all_weight`,
   `appendTokensBounded_all_weight`): consecutive valid tokens in the same field
   get consecutive positions `p`, `p + 1` with their exact assigned weight.
4. **Exact path byte budget semantics**
   (`addTextBounded_nonpositive_budget_noop`, `addTextBounded_budget_bounds`,
   `addTextsBounded_budget_bounds`, `addTextBounded_prefix_cutoff`):
   non-positive budgets are strict no-ops, accepted tokens deduct exact
   `utf8ByteSize + 12` bytes while keeping remaining budget non-negative, and
   the first valid token exceeding the remaining budget halts the scan (no
   skipping ahead to smaller tokens).
5. **Explicit negative controls (unsound layout rejections)**:
   - `strip_positions_breaks_phrase_and_rank_cd`: stripping positions
     (`strip(tsv)`) destroys both `<->` phrase matching and `ts_rank_cd`.
   - `budget_reorder_or_drop_diverges`: dropping or reordering a token that
     crosses the path byte budget diverges from exact prefix-cutoff semantics.
   - `ts_rank_not_order_equivalent_to_ts_rank_cd`: substituting position-blind
     `ts_rank` for `ts_rank_cd` collapses distinct cover-density rankings on
     documents with identical lexeme multisets and weights.
-/

namespace Bitmagnet.StorageOpt.TextProjection

/-- PostgreSQL `tsvector` lexeme weight label (`A`/`B`/`C`/`D`). -/
inductive Weight where
  | A
  | B
  | C
  | D
  deriving Repr, DecidableEq

/-- Standard PostgreSQL default weights `{0.1, 0.2, 0.4, 1.0}` scaled by 10. -/
def Weight.scale : Weight → Nat
  | .A => 10
  | .B => 4
  | .C => 2
  | .D => 1

/-- One positioned, weighted lexeme posting in a `tsvector`. -/
structure Posting where
  lexeme : String
  pos : Nat
  weight : Weight
  deriving Repr, DecidableEq

/-- Finite posting sequence representing a `tsvector`. -/
abbrev Tsvector := List Posting

/-- PostgreSQL single-lexeme byte limit (`fts.MaxLexemeBytes`). -/
def maxLexemeBytes : Nat := 2046

/-- Conservative serialized byte budget (`fts.MaxTsvectorBytes`). -/
def maxTsvectorBytes : Nat := 900000

/-- Conservative serialized cost of one lexeme (`tsvector_lexeme_cost`). -/
def lexemeCost (lex : String) : Nat := lex.utf8ByteSize + 12

/-- Highest position present in a posting list (`0` when empty). -/
def maxPos : Tsvector → Nat
  | [] => 0
  | p :: rest => Nat.max p.pos (maxPos rest)

private theorem le_maxPos_of_mem {tsv : Tsvector} {p : Posting} (h : p ∈ tsv) :
    p.pos ≤ maxPos tsv := by
  induction tsv with
  | nil => cases h
  | cons hd tl ih =>
    simp only [maxPos]
    rcases List.mem_cons.mp h with rfl | htl
    · exact Nat.le_max_left _ _
    · exact Nat.le_trans (ih htl) (Nat.le_max_right _ _)

/-- Next starting position for a new field, leaving a one-slot cross-field gap
when the vector already holds a positive position. -/
def nextFieldPos (tsv : Tsvector) : Nat :=
  if maxPos tsv ≥ 1 then maxPos tsv + 2 else 1

/-- Append unbounded tokens starting at `nextPos`, skipping overlong lexemes. -/
def appendTokens (nextPos : Nat) (w : Weight) : List String → Tsvector
  | [] => []
  | lex :: rest =>
    if lex.utf8ByteSize > maxLexemeBytes then
      appendTokens nextPos w rest
    else
      { lexeme := lex, pos := nextPos, weight := w } :: appendTokens (nextPos + 1) w rest

/-- Unbounded `Tsvector::add_text` on pre-tokenized lexemes. -/
def addField (tsv : Tsvector) (tokens : List String) (w : Weight) : Tsvector :=
  tsv ++ appendTokens (nextFieldPos tsv) w tokens

/-- Conditionally append a non-empty field with weight `w`. -/
def addOptionalField (tsv : Tsvector) (tokens : List String) (w : Weight) : Tsvector :=
  if tokens.isEmpty then tsv else addField tsv tokens w

/-- Bounded token insertion mirroring `Tsvector::add_texts_bounded`'s inner loop.
Overlong lexemes are skipped without consuming budget or stopping; the first
valid lexeme whose cost exceeds `budget` halts the scan. -/
def appendTokensBounded (nextPos : Nat) (w : Weight) (budget : Int) :
    List String → Tsvector × Int
  | [] => ([], budget)
  | lex :: rest =>
    if lex.utf8ByteSize > maxLexemeBytes then
      appendTokensBounded nextPos w budget rest
    else
      let cost : Int := (lexemeCost lex : Int)
      if cost > budget then
        ([], budget)
      else
        let (tail, rem) := appendTokensBounded (nextPos + 1) w (budget - cost) rest
        ({ lexeme := lex, pos := nextPos, weight := w } :: tail, rem)

/-- Bounded single-text insertion mirroring `Tsvector::add_text_bounded`. -/
def addTextBounded (tsv : Tsvector) (tokens : List String) (w : Weight) (budget : Int) :
    Tsvector × Int :=
  if budget ≤ 0 then
    (tsv, budget)
  else
    let (added, rem) := appendTokensBounded (nextFieldPos tsv) w budget tokens
    (tsv ++ added, rem)

/-- Bounded multi-text insertion mirroring `Tsvector::add_texts_bounded`. -/
def addTextsBounded (tsv : Tsvector) (texts : List (List String)) (w : Weight) (budget : Int) :
    Tsvector × Int :=
  match texts with
  | [] => (tsv, budget)
  | text :: rest =>
    if budget ≤ 0 then
      (tsv, budget)
    else
      let (tsv', rem) := addTextBounded tsv text w budget
      addTextsBounded tsv' rest w rem

/-- Tokenized inputs matching `writer_projection.rs::torrent_content_tsv` (L139–L184). -/
structure RowTokenFields where
  videoResolution : List String
  videoSource : List String
  videoCodec : List String
  video3d : Bool
  videoModifier : List String
  releaseGroup : List String
  infoHash : List String
  name : List String
  filePaths : List (List String)
  deriving Repr, DecidableEq

/-- High-priority unbounded prefix of `torrent_content_tsv` (weights `C` then `A`). -/
def projectHighPriority (base : Tsvector) (f : RowTokenFields) : Tsvector :=
  let t1 := addOptionalField base f.videoResolution .C
  let t2 := addOptionalField t1 f.videoSource .C
  let t3 := addOptionalField t2 f.videoCodec .C
  let t4 := if f.video3d then addField t3 ["3d"] .C else t3
  let t5 := addOptionalField t4 f.videoModifier .C
  let t6 := addOptionalField t5 f.releaseGroup .C
  let t7 := addField t6 f.infoHash .A
  addField t7 f.name .A

/-- Full projection mirroring `writer_projection.rs::torrent_content_tsv`:
unbounded high-priority fields followed by byte-budgeted `D`-weighted file paths. -/
def projectRow (base : Tsvector) (f : RowTokenFields) (serializedHighPriorityBytes : Nat) :
    Tsvector × Int :=
  let high := projectHighPriority base f
  let budget : Int := (maxTsvectorBytes : Int) - (serializedHighPriorityBytes : Int)
  addTextsBounded high f.filePaths .D budget

/-- Exact PostgreSQL phrase adjacency (`a <-> b`) on positive positions. -/
def phraseMatch (tsv : Tsvector) (a b : String) : Bool :=
  tsv.any fun p1 =>
    p1.lexeme == a && p1.pos > 0 &&
      tsv.any fun p2 => p2.lexeme == b && p2.pos == p1.pos + 1

/-- Prefix match (`pfx:*`), defined over character lists so it reduces purely in the kernel. -/
def prefixMatch (tsv : Tsvector) (pfx : String) : Bool :=
  tsv.any fun p => pfx.toList.isPrefixOf p.lexeme.toList

/-- PostgreSQL `strip(tsv)`: clears all positional information to `0`. -/
def stripPositions (tsv : Tsvector) : Tsvector :=
  tsv.map fun p => { p with pos := 0 }

/-- Inclusive cover span between two positive token positions. -/
def coverExtent (p1 p2 : Nat) : Nat :=
  if p1 ≤ p2 then p2 - p1 + 1 else p1 - p2 + 1

/-- Whether `(p1, p2)` is a minimal cover for distinct terms `a` and `b`
(no occurrence of `a` or `b` lies strictly between `p1.pos` and `p2.pos`). -/
def isMinimalCover (tsv : Tsvector) (a b : String) (p1 p2 : Posting) : Bool :=
  let lo := Nat.min p1.pos p2.pos
  let hi := Nat.max p1.pos p2.pos
  p1.pos > 0 && p2.pos > 0 &&
    !tsv.any fun q =>
      (q.lexeme == a || q.lexeme == b) && lo < q.pos && q.pos < hi

/-- Exact integer-scaled `ts_rank_cd` cover-density score for two distinct query
terms `a & b`: sums `1000 * (w(p1) + w(p2)) / (2 * coverExtent p1 p2)` over all
minimal positive-position covers. -/
def tsRankCdPair (tsv : Tsvector) (a b : String) : Nat :=
  let as := tsv.filter fun p => p.lexeme == a && p.pos > 0
  let bs := tsv.filter fun p => p.lexeme == b && p.pos > 0
  as.foldl (fun acc p1 =>
    bs.foldl (fun acc2 p2 =>
      if isMinimalCover tsv a b p1 p2 then
        acc2 + (1000 * (p1.weight.scale + p2.weight.scale)) / (2 * coverExtent p1.pos p2.pos)
      else
        acc2) acc) 0

/-- Position-blind frequency/weight rank (`ts_rank` proxy for two-term `a & b`):
depends only on whether both terms appear and their weights, ignoring distance. -/
def tsRankPair (tsv : Tsvector) (a b : String) : Nat :=
  let hasA := tsv.any fun p => p.lexeme == a
  let hasB := tsv.any fun p => p.lexeme == b
  if hasA && hasB then
    tsv.foldl (fun acc p =>
      if p.lexeme == a || p.lexeme == b then acc + p.weight.scale else acc) 0
  else
    0

/-- Total byte cost charged for a list of postings. -/
def postingsCost : Tsvector → Nat
  | [] => 0
  | p :: rest => lexemeCost p.lexeme + postingsCost rest

/-! ## Unbounded Preservation Theorems -/

private theorem appendTokens_pos_ge (nextPos : Nat) (w : Weight) (tokens : List String)
    {p : Posting} (hp : p ∈ appendTokens nextPos w tokens) :
    nextPos ≤ p.pos := by
  induction tokens generalizing nextPos with
  | nil => simp [appendTokens] at hp
  | cons lex rest ih =>
    simp only [appendTokens] at hp
    split at hp
    · exact ih nextPos hp
    · rcases List.mem_cons.mp hp with rfl | htail
      · exact Nat.le_refl _
      · exact Nat.le_trans (Nat.le_succ nextPos) (ih (nextPos + 1) htail)

theorem appendTokens_all_weight (nextPos : Nat) (w : Weight) (tokens : List String)
    {p : Posting} (hp : p ∈ appendTokens nextPos w tokens) :
    p.weight = w := by
  induction tokens generalizing nextPos with
  | nil => simp [appendTokens] at hp
  | cons lex rest ih =>
    simp only [appendTokens] at hp
    split at hp
    · exact ih nextPos hp
    · rcases List.mem_cons.mp hp with rfl | htail
      · rfl
      · exact ih (nextPos + 1) htail

theorem appendTokensBounded_all_weight (nextPos : Nat) (w : Weight) (budget : Int)
    (tokens : List String) {p : Posting}
    (hp : p ∈ (appendTokensBounded nextPos w budget tokens).1) :
    p.weight = w := by
  induction tokens generalizing nextPos budget with
  | nil => simp [appendTokensBounded] at hp
  | cons lex rest ih =>
    simp only [appendTokensBounded] at hp
    split at hp
    · exact ih nextPos budget hp
    · split at hp
      · simp at hp
      · simp only [List.mem_cons] at hp
        rcases hp with rfl | htail
        · rfl
        · exact ih (nextPos + 1) (budget - (lexemeCost lex : Int)) htail

/-- Adding a field never drops, reorders, or reweights any existing posting. -/
theorem addField_preserves_existing (tsv : Tsvector) (tokens : List String) (w : Weight)
    {p : Posting} (hp : p ∈ tsv) :
    p ∈ addField tsv tokens w := by
  exact List.mem_append_left _ hp

private theorem addOptionalField_preserves_existing (tsv : Tsvector) (tokens : List String)
    (w : Weight) {p : Posting} (hp : p ∈ tsv) :
    p ∈ addOptionalField tsv tokens w := by
  unfold addOptionalField
  split
  · exact hp
  · exact addField_preserves_existing tsv tokens w hp

/-- Adding a field to a vector with positive positions leaves at least a 1-slot gap
(`pos ≥ maxPos tsv + 2`), so no `<->` phrase match can straddle two fields. -/
theorem addField_cross_field_gap (tsv : Tsvector) (tokens : List String) (w : Weight)
    (hpos : maxPos tsv ≥ 1) {pNew : Posting}
    (hNew : pNew ∈ appendTokens (nextFieldPos tsv) w tokens) :
    ∀ pOld ∈ tsv, pOld.pos + 2 ≤ pNew.pos := by
  intro pOld hOld
  have h1 : pOld.pos ≤ maxPos tsv := le_maxPos_of_mem hOld
  have h2 : nextFieldPos tsv ≤ pNew.pos := appendTokens_pos_ge (nextFieldPos tsv) w tokens hNew
  simp only [nextFieldPos, hpos, ↓reduceIte] at h2
  omega

/-- Two consecutive valid tokens in the same field receive consecutive positions
`p` and `p + 1` with weight `w`, so `<->` phrase matching succeeds. -/
theorem addField_within_field_adjacent (tsv : Tsvector) (a b : String) (w : Weight)
    (ha : a.utf8ByteSize ≤ maxLexemeBytes) (hb : b.utf8ByteSize ≤ maxLexemeBytes) :
    phraseMatch (addField tsv [a, b] w) a b = true := by
  have ha' : ¬ a.utf8ByteSize > maxLexemeBytes := by omega
  have hb' : ¬ b.utf8ByteSize > maxLexemeBytes := by omega
  have hnext : nextFieldPos tsv > 0 := by
    unfold nextFieldPos
    split <;> omega
  simp only [addField, appendTokens, ha', hb', ↓reduceIte, phraseMatch, List.any_eq_true]
  refine ⟨{ lexeme := a, pos := nextFieldPos tsv, weight := w }, ?_, ?_⟩
  · exact List.mem_append_right _ (by simp)
  · simp only [Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq, List.any_eq_true]
    refine ⟨⟨trivial, hnext⟩, { lexeme := b, pos := nextFieldPos tsv + 1, weight := w }, ?_, ?_⟩
    · exact List.mem_append_right _ (by simp)
    · simp

/-- A non-positive budget leaves the vector and remaining budget strictly unchanged. -/
theorem addTextBounded_nonpositive_budget_noop (tsv : Tsvector) (tokens : List String)
    (w : Weight) (budget : Int) (h : budget ≤ 0) :
    addTextBounded tsv tokens w budget = (tsv, budget) := by
  simp [addTextBounded, h]

/-- Bounded path insertion preserves every existing posting untouched. -/
theorem addTextBounded_preserves_existing (tsv : Tsvector) (tokens : List String)
    (w : Weight) (budget : Int) {p : Posting} (hp : p ∈ tsv) :
    p ∈ (addTextBounded tsv tokens w budget).1 := by
  unfold addTextBounded
  split
  · exact hp
  · exact List.mem_append_left _ hp

/-- Multi-text bounded path insertion preserves every existing posting untouched. -/
theorem addTextsBounded_preserves_existing (tsv : Tsvector) (texts : List (List String))
    (w : Weight) (budget : Int) {p : Posting} (hp : p ∈ tsv) :
    p ∈ (addTextsBounded tsv texts w budget).1 := by
  induction texts generalizing tsv budget with
  | nil => exact hp
  | cons text rest ih =>
    unfold addTextsBounded
    split
    · exact hp
    · exact ih _ _ (addTextBounded_preserves_existing tsv text w budget hp)

private theorem appendTokensBounded_accounting (nextPos : Nat) (w : Weight) (budget : Int)
    (tokens : List String) (hb : 0 ≤ budget) :
    let res := appendTokensBounded nextPos w budget tokens
    0 ≤ res.2 ∧ res.2 ≤ budget ∧ (postingsCost res.1 : Int) = budget - res.2 := by
  induction tokens generalizing nextPos budget with
  | nil =>
    simp [appendTokensBounded, postingsCost, hb]
  | cons lex rest ih =>
    simp only [appendTokensBounded]
    split
    · exact ih nextPos budget hb
    · split
      · simp [postingsCost, hb]
      · rename_i hle hnotgt
        have hrem_nonneg : 0 ≤ budget - (lexemeCost lex : Int) := by omega
        have hih := ih (nextPos + 1) (budget - (lexemeCost lex : Int)) hrem_nonneg
        have hcost_pos : (0 : Int) ≤ (lexemeCost lex : Int) := Int.natCast_nonneg _
        refine ⟨hih.1, ?_, ?_⟩
        · omega
        · simp only [postingsCost]
          omega

/-- When starting from a non-negative budget, `addTextBounded` keeps remaining
budget in `[0, budget]` while charging exact `postingsCost` for accepted tokens. -/
theorem addTextBounded_budget_bounds (tsv : Tsvector) (tokens : List String) (w : Weight)
    (budget : Int) (hb : 0 ≤ budget) :
    0 ≤ (addTextBounded tsv tokens w budget).2 ∧
      (addTextBounded tsv tokens w budget).2 ≤ budget := by
  unfold addTextBounded
  split
  · exact ⟨hb, Int.le_refl _⟩
  · have h := appendTokensBounded_accounting (nextFieldPos tsv) w budget tokens hb
    exact ⟨h.1, h.2.1⟩

/-- Multi-text bounded path insertion keeps non-negative budgets monotonically
non-increasing and non-negative. -/
theorem addTextsBounded_budget_bounds (tsv : Tsvector) (texts : List (List String))
    (w : Weight) (budget : Int) (hb : 0 ≤ budget) :
    0 ≤ (addTextsBounded tsv texts w budget).2 ∧
      (addTextsBounded tsv texts w budget).2 ≤ budget := by
  induction texts generalizing tsv budget with
  | nil => exact ⟨hb, Int.le_refl _⟩
  | cons text rest ih =>
    unfold addTextsBounded
    split
    · exact ⟨hb, Int.le_refl _⟩
    · have h1 := addTextBounded_budget_bounds tsv text w budget hb
      have h2 := ih (addTextBounded tsv text w budget).1 (addTextBounded tsv text w budget).2 h1.1
      exact ⟨h2.1, Int.le_trans h2.2 h1.2⟩

/-- Exact prefix cutoff: if the head valid token exceeds `budget`, `addTextBounded`
halts immediately and does NOT admit a smaller later token from `rest`. -/
theorem addTextBounded_prefix_cutoff (tsv : Tsvector) (lex : String) (rest : List String)
    (w : Weight) (budget : Int)
    (hvalid : lex.utf8ByteSize ≤ maxLexemeBytes)
    (hover : (lexemeCost lex : Int) > budget) :
    addTextBounded tsv (lex :: rest) w budget = (tsv, budget) := by
  unfold addTextBounded
  split
  · rfl
  · have hnotover : ¬ lex.utf8ByteSize > maxLexemeBytes := by omega
    simp [appendTokensBounded, hnotover, hover]

/-- Every high-priority posting (`C` metadata, `A` info_hash and name) survives
bounded `D`-weighted path projection intact. -/
theorem projectRow_preserves_high_priority (base : Tsvector) (f : RowTokenFields)
    (serializedHighPriorityBytes : Nat) {p : Posting}
    (hp : p ∈ projectHighPriority base f) :
    p ∈ (projectRow base f serializedHighPriorityBytes).1 := by
  unfold projectRow
  exact addTextsBounded_preserves_existing _ _ _ _ hp

/-- Full `projectRow` preserves every posting from its base (`content.tsv`,
including `A`/`B`-weighted content postings). -/
theorem projectRow_preserves_base (base : Tsvector) (f : RowTokenFields)
    (serializedHighPriorityBytes : Nat) {p : Posting} (hp : p ∈ base) :
    p ∈ (projectRow base f serializedHighPriorityBytes).1 := by
  apply projectRow_preserves_high_priority
  unfold projectHighPriority
  apply addField_preserves_existing
  apply addField_preserves_existing
  apply addOptionalField_preserves_existing
  apply addOptionalField_preserves_existing
  have h4 : p ∈ (if f.video3d then addField (addOptionalField (addOptionalField
      (addOptionalField base f.videoResolution .C) f.videoSource .C) f.videoCodec .C) ["3d"] .C
      else addOptionalField (addOptionalField
      (addOptionalField base f.videoResolution .C) f.videoSource .C) f.videoCodec .C) := by
    split
    · exact addField_preserves_existing _ _ _
        (addOptionalField_preserves_existing _ _ _
          (addOptionalField_preserves_existing _ _ _
            (addOptionalField_preserves_existing _ _ _ hp)))
    · exact addOptionalField_preserves_existing _ _ _
        (addOptionalField_preserves_existing _ _ _
          (addOptionalField_preserves_existing _ _ _ hp))
  exact h4

/-! ## Explicit Negative Controls (Unsound Layout Rejections) -/

/-- Negative Control 1: Stripping positions (`strip(tsv)`) is NOT semantics-preserving.
Concrete counterexample: on `addField [] ["the", "matrix"] .A`, both phrase matching
(`"the" <-> "matrix"`) and cover-density ranking (`ts_rank_cd`) succeed before stripping
and collapse to `false` / `0` after `stripPositions`. -/
theorem strip_positions_breaks_phrase_and_rank_cd :
    ∃ v : Tsvector, ∃ a b : String,
      phraseMatch v a b = true ∧
      tsRankCdPair v a b > 0 ∧
      phraseMatch (stripPositions v) a b = false ∧
      tsRankCdPair (stripPositions v) a b = 0 := by
  refine ⟨addField [] ["the", "matrix"] .A, "the", "matrix", ?_, ?_, ?_, ?_⟩
  · decide
  · decide
  · decide
  · decide

/-- Negative Control 2: Dropping or reordering a token that crosses the path byte
budget diverges from exact `addTextBounded` prefix-cutoff semantics.
Concrete counterexample: with `budget = 16`, `"alpha"` costs `5 + 12 = 17 > 16`
while `"go"` costs `2 + 12 = 14 ≤ 16`. Exact projection stops at `"alpha"` (empty
addition); reordering to `["go", "alpha"]` or dropping `"alpha"` to `["go"]`
illegally admits `"go"` and changes both the vector and prefix/term match set. -/
theorem budget_reorder_or_drop_diverges :
    ∃ (budget : Int) (t1 t2 : String),
      let exact := (addTextBounded [] [t1, t2] .D budget).1
      let reordered := (addTextBounded [] [t2, t1] .D budget).1
      let dropped := (addTextBounded [] [t2] .D budget).1
      exact ≠ reordered ∧
      exact ≠ dropped ∧
      prefixMatch exact t2 = false ∧
      prefixMatch reordered t2 = true ∧
      prefixMatch dropped t2 = true := by
  refine ⟨16, "alpha", "go", ?_, ?_, ?_, ?_, ?_⟩
  · decide
  · decide
  · decide
  · decide
  · decide

/-- Negative Control 3: Substituting `ts_rank` for `ts_rank_cd` is NOT order-equivalent.
Concrete counterexample: two `A`-weighted documents with identical lexeme multisets
(`"matrix"`, `"reloaded"`, and filler tokens) where `dClose` places `"matrix"` and
`"reloaded"` adjacently (`1, 2`) and `dFar` separates them (`1, 6`). `ts_rank_cd`
strictly prefers `dClose` (`5000 > 1666`), while position-blind `ts_rank` ties them
(`20 = 20`). -/
theorem ts_rank_not_order_equivalent_to_ts_rank_cd :
    ∃ dClose dFar : Tsvector, ∃ a b : String,
      tsRankCdPair dClose a b > tsRankCdPair dFar a b ∧
      tsRankPair dClose a b = tsRankPair dFar a b := by
  let dClose := addField [] ["matrix", "reloaded", "x264", "1080p", "director", "cut"] .A
  let dFar := addField [] ["matrix", "x264", "1080p", "director", "cut", "reloaded"] .A
  refine ⟨dClose, dFar, "matrix", "reloaded", ?_, ?_⟩
  · decide
  · decide

end Bitmagnet.StorageOpt.TextProjection

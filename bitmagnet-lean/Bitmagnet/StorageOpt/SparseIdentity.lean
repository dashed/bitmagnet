/-!
# Sparse Torrent Identity Indexes — Snapshot Equivalence & Counterexample Proofs (#803)

Proves snapshot membership equivalence between:
1. **Full secondary indexes** (`migrations/00023_v2_infohash.sql`):
   - `torrents_info_hash_v1_idx` on `torrents (info_hash_v1)`
   - `torrents_info_hash_v2_idx` on `torrents (info_hash_v2)`
   with `OTHER_HASH_SQL`:
   - `SELECT info_hash_v1 AS hash FROM torrents WHERE info_hash_v1 = ANY($1::bytea[])`
   - `UNION`
   - `SELECT asked.hash FROM unnest($1::bytea[]) AS asked(hash) WHERE substring((SELECT info_hash_v2 FROM torrents WHERE info_hash_v2 >= asked.hash ORDER BY info_hash_v2 LIMIT 1) FROM 1 FOR 20) = asked.hash`

2. **Sparse secondary indexes** (proposed in #803):
   - Partial v1 alias index: `ON torrents (info_hash_v1) WHERE info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash`
   - Partial non-unique v2 index: `ON torrents (info_hash_v2) WHERE info_hash_v2 IS NOT NULL`
   with the three-branch secondary statement:
   - (a) Primary-key branch restricted to self-v1: `WHERE info_hash = ANY($1) AND info_hash_v1 = info_hash`
   - (b) Genuine alias branch (partial v1 index): `WHERE info_hash_v1 = ANY($1) AND info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash`
   - (c) V2 prefix range-probe branch (partial non-unique v2 index): `WHERE info_hash_v2 IS NOT NULL AND info_hash_v2 >= asked.hash ORDER BY info_hash_v2 LIMIT 1`

Also proves negative controls / counterexamples:
- Dropping branch (a) (alias-only secondary statement) is UNSOUND under a concurrent v1 insert
  between statement 1 (primary miss) and statement 2.
- Dropping `info_hash_v1 = info_hash` from branch (a) (assuming `info_hash = h` implies
  `info_hash_v1 = h`) is UNSOUND when `info_hash_v1 IS NULL`.
- Full 32-byte v2 lookup (`PgDhtTorrentV2Lookup`), 20-byte v2 prefix lookup (`OTHER_HASH_SQL`),
  and blocking/deletion semantics remain cleanly distinct, while the non-unique partial v2 index
  preserves multiple matching rows for identical 32-byte v2 hashes.
-/

namespace Bitmagnet.StorageOpt.SparseIdentity

/-- A 32-byte BEP 52 v2 info-hash modeled as its 20-byte DHT prefix and 12-byte suffix. -/
structure V2Hash where
  prefix20 : Nat
  suffix12 : Nat
deriving DecidableEq, Repr

/-- Lexicographic order on 32-byte v2 info-hashes, matching PostgreSQL `bytea` B-tree ordering. -/
def V2Hash.le (a b : V2Hash) : Bool :=
  a.prefix20 < b.prefix20 || (a.prefix20 == b.prefix20 && a.suffix12 ≤ b.suffix12)

/-- Lower bound `(h, 0)` corresponding to comparing 32-byte `info_hash_v2 >= asked.hash` (20 bytes). -/
def V2Hash.prefixBound (h : Nat) : V2Hash :=
  ⟨h, 0⟩

/-- A row in `public.torrents` with primary key and optional v1/v2 identities. -/
structure TorrentRow where
  infoHash : Nat
  infoHashV1 : Option Nat
  infoHashV2 : Option V2Hash
deriving DecidableEq, Repr

/-- Pure BitTorrent v1 torrent (`info_hash_v1 = info_hash`, `info_hash_v2 IS NULL`). -/
def TorrentRow.pureV1 (pk : Nat) : TorrentRow :=
  ⟨pk, some pk, none⟩

/-- Pure BitTorrent v2 torrent (`info_hash = v2.prefix20`, `info_hash_v1 IS NULL`). -/
def TorrentRow.pureV2 (v2 : V2Hash) : TorrentRow :=
  ⟨v2.prefix20, none, some v2⟩

/-- Hybrid torrent saved under its v1 primary key. -/
def TorrentRow.hybridUnderV1 (v1 : Nat) (v2 : V2Hash) : TorrentRow :=
  ⟨v1, some v1, some v2⟩

/-- Hybrid torrent saved under its truncated v2 primary key (`v1 ≠ v2.prefix20` is a genuine alias). -/
def TorrentRow.hybridUnderV2 (v1 : Nat) (v2 : V2Hash) : TorrentRow :=
  ⟨v2.prefix20, some v1, some v2⟩

/-- Legacy / NULL-identity row (`info_hash_v1 IS NULL`, `info_hash_v2 IS NULL`). -/
def TorrentRow.nullIdentities (pk : Nat) : TorrentRow :=
  ⟨pk, none, none⟩

/-- Predicate of the sparse partial v1 alias index:
    `info_hash_v1 IS NOT NULL AND info_hash_v1 <> info_hash`. -/
def inPartialV1AliasIndex (r : TorrentRow) : Bool :=
  match r.infoHashV1 with
  | some v1 => decide (v1 ≠ r.infoHash)
  | none => false

/-- Predicate of the sparse partial non-unique v2 index: `info_hash_v2 IS NOT NULL`. -/
def inPartialV2Index (r : TorrentRow) : Bool :=
  r.infoHashV2.isSome

/-- Whether row `r` carries 20-byte v2 prefix `h`. -/
def hasV2Prefix (r : TorrentRow) (h : Nat) : Bool :=
  match r.infoHashV2 with
  | some v2 => v2.prefix20 == h
  | none => false

/-- Whether row `r` matches hash `h` under the **full secondary indexes** (`OTHER_HASH_SQL`). -/
def fullRowMatchesHash (r : TorrentRow) (h : Nat) : Bool :=
  (r.infoHashV1 == some h) || hasV2Prefix r h

/-- Branch (a) of the sparse secondary statement: primary key probe restricted to
    `info_hash_v1 = info_hash`. -/
def sparsePrimarySelfV1Matches (r : TorrentRow) (h : Nat) : Bool :=
  (r.infoHash == h) && (r.infoHashV1 == some r.infoHash)

/-- Branch (b) of the sparse secondary statement: partial v1 alias index probe. -/
def sparseAliasV1Matches (r : TorrentRow) (h : Nat) : Bool :=
  inPartialV1AliasIndex r && (r.infoHashV1 == some h)

/-- Branch (c) of the sparse secondary statement: partial non-unique v2 index probe. -/
def sparseV2PrefixMatches (r : TorrentRow) (h : Nat) : Bool :=
  inPartialV2Index r && hasV2Prefix r h

/-- Whether row `r` matches hash `h` under the **sparse secondary indexes** (union of branches a, b, c). -/
def sparseRowMatchesHash (r : TorrentRow) (h : Nat) : Bool :=
  sparsePrimarySelfV1Matches r h || sparseAliasV1Matches r h || sparseV2PrefixMatches r h

/-- Broken variant 1: alias-only secondary statement WITHOUT branch (a) (`info_hash_v1 = info_hash`). -/
def brokenAliasOnlyRowMatchesHash (r : TorrentRow) (h : Nat) : Bool :=
  sparseAliasV1Matches r h || sparseV2PrefixMatches r h

/-- Broken variant 2: drops `info_hash_v1 = info_hash` from branch (a), assuming primary key
    `info_hash = h` implies `info_hash_v1 = h` even when `info_hash_v1 IS NULL`. -/
def brokenAssumePrimaryIsV1RowMatchesHash (r : TorrentRow) (h : Nat) : Bool :=
  (r.infoHash == h) || sparseAliasV1Matches r h || sparseV2PrefixMatches r h

/-- Matching rows in `db` for a batch under full indexes. -/
def fullMatchedRows (db : List TorrentRow) (batch : List Nat) : List TorrentRow :=
  db.filter fun r => batch.any (fullRowMatchesHash r)

/-- Matching rows in `db` for a batch under sparse indexes. -/
def sparseMatchedRows (db : List TorrentRow) (batch : List Nat) : List TorrentRow :=
  db.filter fun r => batch.any (sparseRowMatchesHash r)

/-- Minimum of two optional 32-byte v2 hashes under lexicographic `bytea` order. -/
def minOptV2 (a b : Option V2Hash) : Option V2Hash :=
  match a, b with
  | none, y => y
  | x, none => x
  | some x, some y => if V2Hash.le x y then some x else some y

/-- Exact model of PostgreSQL's
    `SELECT info_hash_v2 FROM torrents WHERE info_hash_v2 IS NOT NULL AND info_hash_v2 >= asked.hash ORDER BY info_hash_v2 LIMIT 1`. -/
def minV2AtLeast (db : List TorrentRow) (h : Nat) : Option V2Hash :=
  db.foldl
    (fun acc r =>
      match r.infoHashV2 with
      | some v2 =>
        if V2Hash.le (V2Hash.prefixBound h) v2 then
          minOptV2 acc (some v2)
        else
          acc
      | none => acc)
    none

/-- Exact model of `substring((SELECT info_hash_v2 ... ORDER BY info_hash_v2 LIMIT 1) FROM 1 FOR 20) = asked.hash`. -/
def v2RangeProbeMatches (db : List TorrentRow) (h : Nat) : Bool :=
  match minV2AtLeast db h with
  | some v2 => v2.prefix20 == h
  | none => false

/-- Insert a `Nat` into a sorted, deduplicated list. -/
def insertSortedUnique (x : Nat) : List Nat → List Nat
  | [] => [x]
  | y :: ys =>
    if x < y then x :: y :: ys
    else if x == y then y :: ys
    else y :: insertSortedUnique x ys

/-- Canonical sorted, deduplicated set of `Nat`s (modeling SQL `UNION` deduplication). -/
def canonicalSet (xs : List Nat) : List Nat :=
  xs.foldl (fun acc x => insertSortedUnique x acc) []

/-- Executable full-index secondary lookup (`OTHER_HASH_SQL`), returning canonical matched hashes. -/
def evalFull (db : List TorrentRow) (batch : List Nat) : List Nat :=
  canonicalSet (batch.filter fun h =>
    db.any (fun r => r.infoHashV1 == some h) || v2RangeProbeMatches db h)

/-- Executable sparse-index secondary lookup (branches a ∪ b ∪ c), returning canonical matched hashes. -/
def evalSparse (db : List TorrentRow) (batch : List Nat) : List Nat :=
  canonicalSet (batch.filter fun h =>
    db.any (fun r => sparsePrimarySelfV1Matches r h)
    || db.any (fun r => sparseAliasV1Matches r h)
    || v2RangeProbeMatches db h)

/-- Executable broken alias-only lookup (missing branch a). -/
def evalBrokenAliasOnly (db : List TorrentRow) (batch : List Nat) : List Nat :=
  canonicalSet (batch.filter fun h =>
    db.any (fun r => sparseAliasV1Matches r h) || v2RangeProbeMatches db h)

/-- Executable broken NULL-v1-assumption lookup (branch a without `info_hash_v1 = info_hash`). -/
def evalBrokenAssumePrimaryIsV1 (db : List TorrentRow) (batch : List Nat) : List Nat :=
  canonicalSet (batch.filter fun h =>
    db.any (fun r => r.infoHash == h)
    || db.any (fun r => sparseAliasV1Matches r h)
    || v2RangeProbeMatches db h)

/-- Full 32-byte v2 lookup (`PgDhtTorrentV2Lookup`: `WHERE info_hash_v2 = ANY($1::bytea[])`)
    on the full index, returning every matching row (non-unique). -/
def fullV2Lookup (db : List TorrentRow) (wanted : List V2Hash) : List TorrentRow :=
  db.filter fun r =>
    match r.infoHashV2 with
    | some v2 => wanted.any (· == v2)
    | none => false

/-- Full 32-byte v2 lookup on the sparse non-unique partial index (`WHERE info_hash_v2 IS NOT NULL`). -/
def sparseFullV2Lookup (db : List TorrentRow) (wanted : List V2Hash) : List TorrentRow :=
  db.filter fun r =>
    inPartialV2Index r &&
      match r.infoHashV2 with
      | some v2 => wanted.any (· == v2)
      | none => false

/-- Primary-key lookup (`LOOKUP_SQL`: `WHERE torrents.info_hash = ANY($2::bytea[])`). -/
def primaryLookupHits (db : List TorrentRow) (batch : List Nat) : List Nat :=
  canonicalSet (batch.filter fun h => db.any (fun r => r.infoHash == h))

/-- Hashes missed by statement 1 (`LOOKUP_SQL`), passed to statement 2 (`OTHER_HASH_SQL`). -/
def primaryLookupMisses (db : List TorrentRow) (batch : List Nat) : List Nat :=
  batch.filter fun h => !(db.any (fun r => r.infoHash == h))

/-- Minimal state separating `torrents` identity rows from the `blocked_torrents` filter. -/
structure StorageAndBlockState where
  torrents : List TorrentRow
  blocked : List Nat
deriving DecidableEq, Repr

/-- Deleting a torrent without blocking removes its row and does not add any block mark. -/
def deleteUnblocked (s : StorageAndBlockState) (pk : Nat) : StorageAndBlockState :=
  { torrents := s.torrents.filter (fun r => r.infoHash != pk)
    blocked := s.blocked }

/-- Deleting and blocking a hash removes its row and adds `pk` to `blocked`. -/
def deleteAndBlock (s : StorageAndBlockState) (pk : Nat) : StorageAndBlockState :=
  { torrents := s.torrents.filter (fun r => r.infoHash != pk)
    blocked := insertSortedUnique pk s.blocked }

-- ============================================================================
-- Helper lemmas
-- ============================================================================

private theorem v2Hash_le_iff (a b : V2Hash) :
    V2Hash.le a b = true ↔
      a.prefix20 < b.prefix20 ∨ (a.prefix20 = b.prefix20 ∧ a.suffix12 ≤ b.suffix12) := by
  simp [V2Hash.le]

private theorem prefixBound_le_iff (h : Nat) (v : V2Hash) :
    V2Hash.le (V2Hash.prefixBound h) v = true ↔ h ≤ v.prefix20 := by
  rw [v2Hash_le_iff]
  simp only [V2Hash.prefixBound]
  omega

private theorem v2Hash_le_trans {a b c : V2Hash}
    (hab : V2Hash.le a b = true) (hbc : V2Hash.le b c = true) :
    V2Hash.le a c = true := by
  rw [v2Hash_le_iff] at hab hbc ⊢
  omega

private theorem v2Hash_le_total (a b : V2Hash) :
    V2Hash.le a b = true ∨ V2Hash.le b a = true := by
  rw [v2Hash_le_iff, v2Hash_le_iff]
  omega

private theorem minOptV2_none_left (b : Option V2Hash) : minOptV2 none b = b := by
  cases b <;> rfl

private theorem minOptV2_none_right (a : Option V2Hash) : minOptV2 a none = a := by
  cases a <;> rfl

private theorem mem_insertSortedUnique_iff (x y : Nat) (xs : List Nat) :
    y ∈ insertSortedUnique x xs ↔ y = x ∨ y ∈ xs := by
  induction xs with
  | nil =>
    simp [insertSortedUnique]
  | cons z zs ih =>
    simp only [insertSortedUnique]
    by_cases hlt : x < z
    · simp [hlt, List.mem_cons]
    · simp only [hlt, ↓reduceIte]
      by_cases heq : x = z
      · subst heq
        simp [List.mem_cons]
      · have hbeq : (x == z) = false := beq_false_of_ne heq
        simp only [hbeq, Bool.false_eq_true, ↓reduceIte, List.mem_cons, ih]
        constructor
        · intro h1; rcases h1 with rfl | rfl | h2
          · exact Or.inr (Or.inl rfl)
          · exact Or.inl rfl
          · exact Or.inr (Or.inr h2)
        · intro h1; rcases h1 with rfl | rfl | h2
          · exact Or.inr (Or.inl rfl)
          · exact Or.inl rfl
          · exact Or.inr (Or.inr h2)

private theorem mem_foldl_insertSortedUnique_iff (acc xs : List Nat) (y : Nat) :
    y ∈ xs.foldl (fun a x => insertSortedUnique x a) acc ↔ y ∈ acc ∨ y ∈ xs := by
  induction xs generalizing acc with
  | nil => simp
  | cons x xs ih =>
    simp only [List.foldl_cons, ih, mem_insertSortedUnique_iff, List.mem_cons]
    constructor
    · intro h1; rcases h1 with (rfl | ha) | hxs
      · exact Or.inr (Or.inl rfl)
      · exact Or.inl ha
      · exact Or.inr (Or.inr hxs)
    · intro h1; rcases h1 with ha | rfl | hxs
      · exact Or.inl (Or.inr ha)
      · exact Or.inl (Or.inl rfl)
      · exact Or.inr hxs

private theorem mem_canonicalSet_iff (xs : List Nat) (y : Nat) :
    y ∈ canonicalSet xs ↔ y ∈ xs := by
  unfold canonicalSet
  rw [mem_foldl_insertSortedUnique_iff]
  simp

private theorem minOptV2_eq_some_cases {a b : Option V2Hash} {v : V2Hash}
    (h : minOptV2 a b = some v) :
    (a = some v ∨ b = some v)
    ∧ (∀ u, a = some u → V2Hash.le v u = true)
    ∧ (∀ u, b = some u → V2Hash.le v u = true) := by
  cases a with
  | none =>
    rw [minOptV2_none_left] at h
    refine ⟨Or.inr h, (fun _ hu => by cases hu), fun u hu => ?_⟩
    rw [h] at hu; cases hu; rw [v2Hash_le_iff]; omega
  | some x =>
    cases b with
    | none =>
      rw [minOptV2_none_right] at h
      refine ⟨Or.inl h, (fun u hu => ?_), (fun _ hu => by cases hu)⟩
      rw [h] at hu; cases hu; rw [v2Hash_le_iff]; omega
    | some y =>
      simp only [minOptV2] at h
      cases hxy : V2Hash.le x y
      · simp only [hxy, Bool.false_eq_true, ↓reduceIte, Option.some.injEq] at h
        subst h
        have hyx : V2Hash.le y x = true := by
          rcases v2Hash_le_total x y with h1 | h2
          · rw [hxy] at h1; cases h1
          · exact h2
        refine ⟨Or.inr rfl, fun u hu => ?_, fun u hu => ?_⟩
        · cases hu; exact hyx
        · cases hu; rw [v2Hash_le_iff]; omega
      · simp only [hxy, ↓reduceIte, Option.some.injEq] at h
        subst h
        refine ⟨Or.inl rfl, fun u hu => ?_, fun u hu => ?_⟩
        · cases hu; rw [v2Hash_le_iff]; omega
        · cases hu; exact hxy

private theorem minOptV2_eq_none_iff (a b : Option V2Hash) :
    minOptV2 a b = none ↔ a = none ∧ b = none := by
  cases a with
  | none => simp [minOptV2]
  | some x =>
    cases b with
    | none => simp [minOptV2]
    | some y =>
      simp only [minOptV2]
      cases hxy : V2Hash.le x y <;> simp

private theorem minV2AtLeast_fold_spec (db : List TorrentRow) (h : Nat) (init : Option V2Hash)
    (hinit : ∀ v, init = some v → h ≤ v.prefix20) :
    let res := db.foldl
      (fun acc r =>
        match r.infoHashV2 with
        | some v2 =>
          if V2Hash.le (V2Hash.prefixBound h) v2 then minOptV2 acc (some v2) else acc
        | none => acc)
      init
    (∀ v, res = some v →
      h ≤ v.prefix20
      ∧ (init = some v ∨ ∃ r ∈ db, r.infoHashV2 = some v)
      ∧ (∀ u, init = some u → V2Hash.le v u = true)
      ∧ (∀ r ∈ db, ∀ u, r.infoHashV2 = some u → h ≤ u.prefix20 → V2Hash.le v u = true))
    ∧ (res = none → init = none ∧ ∀ r ∈ db, ∀ u, r.infoHashV2 = some u → ¬ (h ≤ u.prefix20)) := by
  induction db generalizing init with
  | nil =>
    simp only [List.foldl_nil]
    refine ⟨?_, ?_⟩
    · intro v hv
      refine ⟨hinit v hv, Or.inl hv, ?_, ?_⟩
      · intro u hu
        rw [hv] at hu
        cases hu
        rw [v2Hash_le_iff]
        omega
      · intro r hr
        cases hr
    · intro hnone
      exact ⟨hnone, fun r hr => by cases hr⟩
  | cons r rs ih =>
    simp only [List.foldl_cons]
    let nextAcc :=
      match r.infoHashV2 with
      | some v2 =>
        if V2Hash.le (V2Hash.prefixBound h) v2 then minOptV2 init (some v2) else init
      | none => init
    have hnextInit : ∀ v, nextAcc = some v → h ≤ v.prefix20 := by
      intro v hv
      dsimp only [nextAcc] at hv
      cases hr : r.infoHashV2 with
      | none =>
        rw [hr] at hv
        exact hinit v hv
      | some v2 =>
        rw [hr] at hv
        cases hge : V2Hash.le (V2Hash.prefixBound h) v2
        · simp only [hge, Bool.false_eq_true, ↓reduceIte] at hv
          exact hinit v hv
        · simp only [hge, ↓reduceIte] at hv
          rcases (minOptV2_eq_some_cases hv).1 with h1 | h2
          · exact hinit v h1
          · injection h2 with h2eq
            rw [← h2eq]
            exact (prefixBound_le_iff h v2).mp hge
    rcases ih nextAcc hnextInit with ⟨ihSome, ihNone⟩
    refine ⟨?_, ?_⟩
    · intro v hv
      rcases ihSome v hv with ⟨hvge, hvsrc, hvleInit, hvleRs⟩
      refine ⟨hvge, ?_, ?_, ?_⟩
      · rcases hvsrc with hfromNext | ⟨r', hr', hrv⟩
        · dsimp only [nextAcc] at hfromNext
          cases hr : r.infoHashV2 with
          | none =>
            rw [hr] at hfromNext
            exact Or.inl hfromNext
          | some v2 =>
            rw [hr] at hfromNext
            cases hge : V2Hash.le (V2Hash.prefixBound h) v2
            · simp only [hge, Bool.false_eq_true, ↓reduceIte] at hfromNext
              exact Or.inl hfromNext
            · simp only [hge, ↓reduceIte] at hfromNext
              rcases (minOptV2_eq_some_cases hfromNext).1 with h1 | h2
              · exact Or.inl h1
              · injection h2 with h2eq
                rw [← h2eq]
                exact Or.inr ⟨r, List.mem_cons_self, hr⟩
        · exact Or.inr ⟨r', List.mem_cons_of_mem r hr', hrv⟩
      · intro u hu
        cases hr : r.infoHashV2 with
        | none =>
          have hna : nextAcc = some u := by simp only [nextAcc, hr, hu]
          exact hvleInit u hna
        | some v2 =>
          cases hge : V2Hash.le (V2Hash.prefixBound h) v2
          · have hna : nextAcc = some u := by
              simp only [nextAcc, hr, hge, Bool.false_eq_true, ↓reduceIte, hu]
            exact hvleInit u hna
          · cases hmin : minOptV2 init (some v2) with
            | none =>
              have := (minOptV2_eq_none_iff init (some v2)).mp hmin
              cases this.2
            | some w =>
              have hna : nextAcc = some w := by simp only [nextAcc, hr, hge, ↓reduceIte, hmin]
              have hvw := hvleInit w hna
              have hwu := (minOptV2_eq_some_cases hmin).2.1 u hu
              exact v2Hash_le_trans hvw hwu
      · intro r' hr' u hu hge
        rcases List.mem_cons.mp hr' with rfl | hmemRs
        · have hpb : V2Hash.le (V2Hash.prefixBound h) u = true :=
            (prefixBound_le_iff h u).mpr hge
          cases hmin : minOptV2 init (some u) with
          | none =>
            have := (minOptV2_eq_none_iff init (some u)).mp hmin
            cases this.2
          | some w =>
            have hna : nextAcc = some w := by simp only [nextAcc, hu, hpb, ↓reduceIte, hmin]
            have hvw := hvleInit w hna
            have hwu := (minOptV2_eq_some_cases hmin).2.2 u rfl
            exact v2Hash_le_trans hvw hwu
        · exact hvleRs r' hmemRs u hu hge
    · intro hnone
      rcases ihNone hnone with ⟨hnextNone, hRsNone⟩
      dsimp only [nextAcc] at hnextNone
      cases hr : r.infoHashV2 with
      | none =>
        rw [hr] at hnextNone
        refine ⟨hnextNone, fun r' hr' u hu => ?_⟩
        rcases List.mem_cons.mp hr' with rfl | hmemRs
        · rw [hr] at hu; cases hu
        · exact hRsNone r' hmemRs u hu
      | some v2 =>
        rw [hr] at hnextNone
        cases hge : V2Hash.le (V2Hash.prefixBound h) v2
        · simp only [hge, Bool.false_eq_true, ↓reduceIte] at hnextNone
          refine ⟨hnextNone, fun r' hr' u hu => ?_⟩
          rcases List.mem_cons.mp hr' with rfl | hmemRs
          · rw [hr] at hu
            injection hu with hueq
            subst hueq
            intro hge'
            have htrue := (prefixBound_le_iff h v2).mpr hge'
            rw [hge] at htrue
            cases htrue
          · exact hRsNone r' hmemRs u hu
        · simp only [hge, ↓reduceIte] at hnextNone
          have := (minOptV2_eq_none_iff init (some v2)).mp hnextNone
          cases this.2

-- ============================================================================
-- Core Snapshot Equivalence Theorems
-- ============================================================================

/-- Row-level decomposition: `info_hash_v1 = h` partitions cleanly into
    `(info_hash = h ∧ info_hash_v1 = info_hash)` (primary branch a) and
    `(info_hash_v1 = h ∧ info_hash_v1 ≠ info_hash)` (partial alias index branch b);
    and `hasV2Prefix r h` implies `info_hash_v2 IS NOT NULL` (partial v2 index branch c). -/
theorem sparse_row_match_eq_full (r : TorrentRow) (h : Nat) :
    sparseRowMatchesHash r h = fullRowMatchesHash r h := by
  unfold sparseRowMatchesHash fullRowMatchesHash
    sparsePrimarySelfV1Matches sparseAliasV1Matches sparseV2PrefixMatches
    inPartialV1AliasIndex inPartialV2Index hasV2Prefix
  cases hv1 : r.infoHashV1 with
  | none =>
    cases hv2 : r.infoHashV2 <;> simp
  | some v1 =>
    cases hv2 : r.infoHashV2 with
    | none =>
      apply Bool.eq_iff_iff.mpr
      simp only [Option.isSome_none, Bool.false_and, Bool.or_false, Bool.or_eq_true,
        Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq, Option.some.injEq]
      constructor
      · intro h1; rcases h1 with ⟨rfl, rfl⟩ | ⟨_, rfl⟩ <;> rfl
      · intro h1
        subst h1
        by_cases heq : r.infoHash = v1
        · exact Or.inl ⟨heq, heq.symm⟩
        · exact Or.inr ⟨Ne.symm heq, rfl⟩
    | some v2 =>
      apply Bool.eq_iff_iff.mpr
      simp only [Option.isSome_some, Bool.true_and, Bool.or_eq_true, Bool.and_eq_true,
        beq_iff_eq, decide_eq_true_eq, Option.some.injEq]
      constructor
      · intro h1
        rcases h1 with (⟨rfl, rfl⟩ | ⟨_, rfl⟩) | hv2eq
        · exact Or.inl rfl
        · exact Or.inl rfl
        · exact Or.inr hv2eq
      · intro h1
        rcases h1 with rfl | hv2eq
        · by_cases heq : r.infoHash = v1
          · exact Or.inl (Or.inl ⟨heq, heq.symm⟩)
          · exact Or.inl (Or.inr ⟨Ne.symm heq, rfl⟩)
        · exact Or.inr hv2eq

/-- At any fixed snapshot `db`, the sparse-index secondary lookup selects the EXACT same
    matching row set as the full-index lookup for any batch (including duplicates and
    multiple matching rows). -/
theorem sparse_matched_rows_eq_full (db : List TorrentRow) (batch : List Nat) :
    sparseMatchedRows db batch = fullMatchedRows db batch := by
  unfold sparseMatchedRows fullMatchedRows
  congr 1
  funext r
  congr 1
  funext h
  exact sparse_row_match_eq_full r h

/-- PostgreSQL's `ORDER BY info_hash_v2 LIMIT 1` range-probe over the non-NULL v2 index
    returns `true` if and only if some row in `db` has a v2 info-hash with 20-byte prefix `h`. -/
theorem v2_range_probe_iff_prefix_exists (db : List TorrentRow) (h : Nat) :
    v2RangeProbeMatches db h = true ↔
      ∃ r ∈ db, r.infoHashV2.map V2Hash.prefix20 = some h := by
  unfold v2RangeProbeMatches minV2AtLeast
  have hspec := minV2AtLeast_fold_spec db h none (fun _ h0 => by cases h0)
  rcases hspec with ⟨hSome, hNone⟩
  cases hmin : db.foldl
      (fun acc r =>
        match r.infoHashV2 with
        | some v2 =>
          if V2Hash.le (V2Hash.prefixBound h) v2 then minOptV2 acc (some v2) else acc
        | none => acc)
      none with
  | none =>
    simp only [Bool.false_eq_true, false_iff]
    intro ⟨r, hr, hmap⟩
    cases hv : r.infoHashV2 with
    | none => rw [hv] at hmap; cases hmap
    | some v2 =>
      rw [hv] at hmap
      simp only [Option.map_some, Option.some.injEq] at hmap
      exact (hNone hmin).2 r hr v2 hv (by omega)
  | some v =>
    simp only [beq_iff_eq]
    rcases hSome v hmin with ⟨hvge, hvsrc, _, hvleAll⟩
    constructor
    · intro hpref
      rcases hvsrc with h0 | ⟨r, hr, hrv⟩
      · cases h0
      · exact ⟨r, hr, by rw [hrv]; simp [hpref]⟩
    · intro ⟨r, hr, hmap⟩
      cases hv2 : r.infoHashV2 with
      | none => rw [hv2] at hmap; cases hmap
      | some v2 =>
        rw [hv2] at hmap
        simp only [Option.map_some, Option.some.injEq] at hmap
        have hle := hvleAll r hr v2 hv2 (by omega)
        rw [v2Hash_le_iff] at hle
        omega

/-- Main snapshot membership equivalence theorem: at any fixed snapshot `db` and any requested
    batch `batch`, the three-branch sparse-index secondary statement returns the EXACT same
    hash set as the full-index secondary statement. -/
theorem evalSparse_eq_evalFull (db : List TorrentRow) (batch : List Nat) :
    evalSparse db batch = evalFull db batch := by
  unfold evalSparse evalFull
  congr 1
  congr 1
  funext h
  have hv1 :
      (db.any (fun r => sparsePrimarySelfV1Matches r h)
        || db.any (fun r => sparseAliasV1Matches r h))
      = db.any (fun r => r.infoHashV1 == some h) := by
    induction db with
    | nil => rfl
    | cons r rs ih =>
      simp only [List.any_cons]
      have hhead :
          (sparsePrimarySelfV1Matches r h || sparseAliasV1Matches r h)
          = (r.infoHashV1 == some h) := by
        unfold sparsePrimarySelfV1Matches sparseAliasV1Matches inPartialV1AliasIndex
        cases hv1r : r.infoHashV1 with
        | none => simp
        | some v1 =>
          apply Bool.eq_iff_iff.mpr
          simp only [Bool.or_eq_true, Bool.and_eq_true, beq_iff_eq, decide_eq_true_eq,
            Option.some.injEq]
          constructor
          · intro h1; rcases h1 with ⟨rfl, rfl⟩ | ⟨_, rfl⟩ <;> rfl
          · intro h1
            subst h1
            by_cases heq : r.infoHash = v1
            · exact Or.inl ⟨heq, heq.symm⟩
            · exact Or.inr ⟨Ne.symm heq, rfl⟩
      cases ha : sparsePrimarySelfV1Matches r h <;>
        cases hb : sparseAliasV1Matches r h <;>
        cases hc : (r.infoHashV1 == some h) <;>
        simp_all
  rw [hv1]

/-- Duplicate-input invariance: membership in `evalSparse db batch` depends only on the
    set of requested hashes, never on multiplicities or ordering in `batch`. -/
theorem sparse_lookup_duplicate_input_invariant (db : List TorrentRow) (b1 b2 : List Nat)
    (heq : ∀ x, x ∈ b1 ↔ x ∈ b2) (h : Nat) :
    h ∈ evalSparse db b1 ↔ h ∈ evalSparse db b2 := by
  unfold evalSparse
  rw [mem_canonicalSet_iff, mem_canonicalSet_iff, List.mem_filter, List.mem_filter]
  constructor
  · intro ⟨hmem, hpred⟩; exact ⟨(heq h).mp hmem, hpred⟩
  · intro ⟨hmem, hpred⟩; exact ⟨(heq h).mpr hmem, hpred⟩

/-- Pure v2 rows (`info_hash_v1 IS NULL`) are found by `evalSparse` under their 20-byte prefix. -/
theorem sparse_lookup_finds_pure_v2 (v2 : V2Hash) (db : List TorrentRow) (batch : List Nat)
    (hrow : TorrentRow.pureV2 v2 ∈ db) (hask : v2.prefix20 ∈ batch) :
    v2.prefix20 ∈ evalSparse db batch := by
  rw [evalSparse_eq_evalFull]
  unfold evalFull
  rw [mem_canonicalSet_iff, List.mem_filter]
  refine ⟨hask, ?_⟩
  simp only [Bool.or_eq_true]
  right
  rw [v2_range_probe_iff_prefix_exists]
  exact ⟨TorrentRow.pureV2 v2, hrow, rfl⟩

/-- A hybrid torrent saved under EITHER name (v1 primary or truncated-v2 primary) is found by
    `evalSparse` when asked under its other name. -/
theorem sparse_lookup_finds_hybrid_under_either_name (v1 : Nat) (v2 : V2Hash)
    (db : List TorrentRow) (batch : List Nat) :
    (TorrentRow.hybridUnderV1 v1 v2 ∈ db → v2.prefix20 ∈ batch → v2.prefix20 ∈ evalSparse db batch)
    ∧ (TorrentRow.hybridUnderV2 v1 v2 ∈ db → v1 ∈ batch → v1 ∈ evalSparse db batch) := by
  constructor
  · intro hrow hask
    rw [evalSparse_eq_evalFull]
    unfold evalFull
    rw [mem_canonicalSet_iff, List.mem_filter]
    refine ⟨hask, ?_⟩
    simp only [Bool.or_eq_true]
    right
    rw [v2_range_probe_iff_prefix_exists]
    exact ⟨TorrentRow.hybridUnderV1 v1 v2, hrow, rfl⟩
  · intro hrow hask
    rw [evalSparse_eq_evalFull]
    unfold evalFull
    rw [mem_canonicalSet_iff, List.mem_filter]
    refine ⟨hask, ?_⟩
    simp only [Bool.or_eq_true]
    left
    rw [List.any_eq_true]
    exact ⟨TorrentRow.hybridUnderV2 v1 v2, hrow, by simp [TorrentRow.hybridUnderV2]⟩

/-- Full 32-byte v2 lookup (`PgDhtTorrentV2Lookup`) on the partial non-unique index
    (`WHERE info_hash_v2 IS NOT NULL`) returns the exact same list of rows as the full index,
    preserving multiple rows that share the same `info_hash_v2`. -/
theorem sparse_full_v2_lookup_eq_full (db : List TorrentRow) (wanted : List V2Hash) :
    sparseFullV2Lookup db wanted = fullV2Lookup db wanted := by
  unfold sparseFullV2Lookup fullV2Lookup inPartialV2Index
  congr 1
  funext r
  cases r.infoHashV2 <;> simp

/-- Multiple rows sharing the same 32-byte `info_hash_v2` are both returned by
    `sparseFullV2Lookup` (non-unique partial index preserves multi-row canonicalization). -/
theorem sparse_full_v2_lookup_preserves_multi_rows (pk1 pk2 : Nat) (v2 : V2Hash) :
    let r1 : TorrentRow := ⟨pk1, some pk1, some v2⟩
    let r2 : TorrentRow := ⟨pk2, none, some v2⟩
    sparseFullV2Lookup [r1, r2] [v2] = [r1, r2] := by
  simp [sparseFullV2Lookup, inPartialV2Index]

-- ============================================================================
-- Negative Controls / Counterexamples
-- ============================================================================

/-- Negative control 1: An alias-only secondary statement WITHOUT branch (a)
    (`info_hash_v1 = info_hash`) is UNSOUND under a concurrent pure-v1 insert between
    statement 1 (primary miss on `db₁`) and statement 2 (secondary lookup on `db₂`).
    Both `evalFull` and `evalSparse` find `h` in `db₂`, whereas `evalBrokenAliasOnly` misses it. -/
theorem alias_only_unsound_under_concurrent_v1_insert (h : Nat) :
    let db1 : List TorrentRow := []
    let missing := primaryLookupMisses db1 [h]
    let db2 : List TorrentRow := [TorrentRow.pureV1 h]
    missing = [h]
    ∧ h ∈ evalFull db2 missing
    ∧ h ∈ evalSparse db2 missing
    ∧ h ∉ evalBrokenAliasOnly db2 missing := by
  simp [primaryLookupMisses, evalFull, evalSparse, evalBrokenAliasOnly,
    TorrentRow.pureV1, sparsePrimarySelfV1Matches, sparseAliasV1Matches,
    inPartialV1AliasIndex, v2RangeProbeMatches, minV2AtLeast, canonicalSet, insertSortedUnique]

/-- Negative control 2: Dropping `info_hash_v1 = info_hash` from branch (a) — assuming that
    `info_hash = h` implies `info_hash_v1 = h` — is UNSOUND when `info_hash_v1 IS NULL`.
    Neither `evalFull` nor `evalSparse` matches `h`, whereas `evalBrokenAssumePrimaryIsV1`
    falsely returns `h`. -/
theorem assuming_primary_implies_v1_unsound_when_v1_null (h : Nat) :
    let db : List TorrentRow := [TorrentRow.nullIdentities h]
    h ∉ evalFull db [h]
    ∧ h ∉ evalSparse db [h]
    ∧ h ∈ evalBrokenAssumePrimaryIsV1 db [h] := by
  simp [evalFull, evalSparse, evalBrokenAssumePrimaryIsV1, TorrentRow.nullIdentities,
    sparsePrimarySelfV1Matches, sparseAliasV1Matches, inPartialV1AliasIndex,
    v2RangeProbeMatches, minV2AtLeast, canonicalSet, insertSortedUnique]

/-- Negative control 3: Full 32-byte v2 lookup (`sparseFullV2Lookup`) and 20-byte v2 prefix
    lookup (`evalSparse`) are strictly distinct: two 32-byte hashes sharing a 20-byte prefix
    match the prefix lookup while the non-matching 32-byte hash is NOT returned by full lookup. -/
theorem full_v2_lookup_distinct_from_prefix_lookup (p : Nat) :
    let v2a : V2Hash := ⟨p, 1⟩
    let v2b : V2Hash := ⟨p, 2⟩
    let db : List TorrentRow := [TorrentRow.pureV2 v2a]
    p ∈ evalSparse db [p] ∧ sparseFullV2Lookup db [v2b] = [] := by
  constructor
  · exact sparse_lookup_finds_pure_v2 ⟨p, 1⟩ [TorrentRow.pureV2 ⟨p, 1⟩] [p] List.mem_cons_self
      List.mem_cons_self
  · simp [sparseFullV2Lookup, inPartialV2Index, TorrentRow.pureV2]

/-- Negative control 4: Deletion without blocking, deletion with blocking, and identity lookup
    are cleanly distinct semantics:
    1. Deleting a row without blocking removes it from `evalSparse` and leaves `blocked` empty.
    2. Deleting and blocking removes the row from `evalSparse` while marking `pk` in `blocked`.
    3. Blocking one name of a hybrid torrent does not leave any row in `torrents` for its other
       name nor automatically add the other name to `blocked`. -/
theorem blocking_and_deletion_distinct_from_identity_lookup (v1 : Nat) (v2 : V2Hash)
    (hne : v1 ≠ v2.prefix20) :
    let s0 : StorageAndBlockState := ⟨[TorrentRow.hybridUnderV1 v1 v2], []⟩
    let sDel := deleteUnblocked s0 v1
    let sBlk := deleteAndBlock s0 v1
    (v1 ∉ evalSparse sDel.torrents [v1] ∧ v2.prefix20 ∉ evalSparse sDel.torrents [v2.prefix20]
      ∧ v1 ∉ sDel.blocked)
    ∧ (v1 ∉ evalSparse sBlk.torrents [v1] ∧ v2.prefix20 ∉ evalSparse sBlk.torrents [v2.prefix20]
      ∧ v1 ∈ sBlk.blocked ∧ v2.prefix20 ∉ sBlk.blocked) := by
  simp [deleteUnblocked, deleteAndBlock, TorrentRow.hybridUnderV1, evalSparse,
    sparsePrimarySelfV1Matches, sparseAliasV1Matches, v2RangeProbeMatches, minV2AtLeast,
    canonicalSet, insertSortedUnique, Ne.symm hne]

end Bitmagnet.StorageOpt.SparseIdentity

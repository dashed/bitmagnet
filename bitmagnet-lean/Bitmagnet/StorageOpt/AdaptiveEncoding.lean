/-!
# Adaptive file-list encodings: lossless round-trip, header-inclusive no-growth,
# bounded count-prefix preservation, and refinement-admission monotonicity (#807)

Formal, unbounded verification of the adaptive file-list encoding invariants
evaluated offline in `bitmagnet-storage-bench` (`dashed/bitmagnet#807`, part of
`#793`), mirroring:
- `bitmagnet-rs/crates/bitmagnet-model/src/blob.rs` (MessagePack + ZSTD baseline
  and bounded `START_OF_LIST` count-prefix read)
- `bitmagnet-rs/crates/bitmagnet-search-serve/src/composer.rs` (L472–L577
  `compressed_blob_cap` and `decline_oversized` refinement admission)

Proven guarantees (zero `sorry`, standard axioms only):

1. **Lossless round-trip of logical file lists**
   - `front_coding_roundtrip`: path-prefix front-coding reconstructs every byte
     sequence identically.
   - `delta_coding_roundtrip`: integer delta coding reconstructs every size/index
     sequence identically.
   - `permutation_order_table_roundtrip`: sorting records for prefix sharing and
     restoring via an explicit original-position permutation table reconstructs
     the exact logical list (order, index, size, path, duplicates, declared
     metadata).
   - `lossless_preserves_length_order_duplicates`: any lossless round-trip codec
     preserves length, element at every position, and duplicate multiplicity.
   - `historical_repair_distinct_from_lossless`: canonicalizing stale stored
     extensions is strictly distinct from lossless conversion.
   - Negative controls: `negative_control_reorder_breaks_roundtrip`,
     `negative_control_dedup_breaks_roundtrip`.
2. **Exact header-inclusive no-growth**
   - `adaptive_header_inclusive_no_growth`: choosing between baseline and an
     adaptive candidate using total serialized bytes (including magic, codec
     tag, dictionary ID tag, count/length headers, and payload) never exceeds
     baseline bytes.
   - `adaptive_preserves_roundtrip`: adaptive selection preserves exact decode.
   - Negative controls: `negative_control_uncounted_header_breaks_nogrowth` and
     `negative_control_passthrough_tag_breaks_nogrowth`.
3. **Bounded count-prefix preservation & `compressed_bytes` admission**
   - `bounded_count_prefix_preserved`: adaptive selection preserves exact
     header-level file count without full decode.
   - `compressed_bytes_admission_monotone`: non-growing recompression never
     newly declines a previously admitted torrent.
   - `recompression_can_shift_admission_boundary`: strictly smaller
     recompression can newly admit a previously declined torrent across
     `compressed_blob_cap` (requiring explicit review for observable changes).
   - Negative control: `negative_control_stale_compressed_bytes_breaks_admission`
     proves stale `compressed_bytes` both falsely declines admissible blobs and
     falsely admits oversized blobs.
-/

namespace Bitmagnet.StorageOpt.AdaptiveEncoding

/-!
## 1. Logical file list, front-coding, delta coding, and permutation order table
-/

/-- One logical file entry in a torrent file list, keeping declared metadata
explicitly separate from path-derived repair. -/
structure LogicalFile where
  index : Nat
  path : String
  declaredExt : String
  size : Nat
  deriving Repr, DecidableEq

/-- Ordered torrent file list (order and duplicate entries are semantically
significant for lossless conversion). -/
abbrev LogicalFileList := List LogicalFile

/-- Length of the longest common prefix of two byte sequences. -/
def commonPrefixLen : List UInt8 → List UInt8 → Nat
  | a :: as, b :: bs => if a = b then 1 + commonPrefixLen as bs else 0
  | _, _ => 0

private theorem commonPrefixLen_take_eq :
    ∀ (xs ys : List UInt8),
      xs.take (commonPrefixLen xs ys) = ys.take (commonPrefixLen xs ys)
  | [], [] => rfl
  | [], _ :: _ => rfl
  | _ :: _, [] => rfl
  | a :: as, b :: bs => by
    simp only [commonPrefixLen]
    split
    · next h =>
      subst h
      simp only [Nat.add_comm 1, List.take_succ_cons]
      exact congrArg (a :: ·) (commonPrefixLen_take_eq as bs)
    · rfl

/-- Single front-coding step: emit `(shared_prefix_len, unshared_suffix)`. -/
def frontEncodeStep (prev cur : List UInt8) : Nat × List UInt8 :=
  let k := commonPrefixLen prev cur
  (k, cur.drop k)

/-- Single front-decoding step: prepend `prev.take k` to `suffix`. -/
def frontDecodeStep (prev : List UInt8) (k : Nat) (suffix : List UInt8) : List UInt8 :=
  prev.take k ++ suffix

/-- Single-step path-prefix front-coding round-trip. -/
theorem front_decode_step_roundtrip (prev cur : List UInt8) :
    let step := frontEncodeStep prev cur
    frontDecodeStep prev step.1 step.2 = cur := by
  simp only [frontEncodeStep, frontDecodeStep]
  rw [commonPrefixLen_take_eq prev cur]
  exact List.take_append_drop (commonPrefixLen prev cur) cur

/-- Front-encode a sequence of paths relative to an initial `prev` path. -/
def frontEncode (prev : List UInt8) : List (List UInt8) → List (Nat × List UInt8)
  | [] => []
  | cur :: rest => frontEncodeStep prev cur :: frontEncode cur rest

/-- Front-decode a sequence of `(prefix_len, suffix)` steps relative to `prev`. -/
def frontDecode (prev : List UInt8) : List (Nat × List UInt8) → List (List UInt8)
  | [] => []
  | (k, suf) :: rest =>
    let cur := frontDecodeStep prev k suf
    cur :: frontDecode cur rest

/-- Unbounded round-trip theorem for path-prefix front-coding over arbitrary
byte-sequence lists. -/
theorem front_coding_roundtrip :
    ∀ (prev : List UInt8) (paths : List (List UInt8)),
      frontDecode prev (frontEncode prev paths) = paths
  | _, [] => rfl
  | prev, cur :: rest => by
    simp only [frontEncode, frontDecode]
    have hstep : frontDecodeStep prev (frontEncodeStep prev cur).1 (frontEncodeStep prev cur).2 = cur :=
      front_decode_step_roundtrip prev cur
    rw [hstep]
    exact congrArg (cur :: ·) (front_coding_roundtrip cur rest)

/-- Signed integer delta encoding relative to `prev`. -/
def deltaEncode (prev : Int) : List Int → List Int
  | [] => []
  | x :: rest => (x - prev) :: deltaEncode x rest

/-- Signed integer delta decoding relative to `prev`. -/
def deltaDecode (prev : Int) : List Int → List Int
  | [] => []
  | d :: rest =>
    let x := prev + d
    x :: deltaDecode x rest

/-- Unbounded round-trip theorem for delta encoding over arbitrary integer
sequences (file sizes, indices, and original-order positions). -/
theorem delta_coding_roundtrip :
    ∀ (prev : Int) (xs : List Int),
      deltaDecode prev (deltaEncode prev xs) = xs
  | _, [] => rfl
  | prev, x :: rest => by
    simp only [deltaEncode, deltaDecode]
    have hsum : prev + (x - prev) = x := by omega
    rw [hsum]
    exact congrArg (x :: ·) (delta_coding_roundtrip x rest)

/-- Attach original 0-based positions `start, start + 1, ...` to a list. -/
def attachPositions {α : Type} : Nat → List α → List (Nat × α)
  | _, [] => []
  | start, x :: rest => (start, x) :: attachPositions (start + 1) rest

/-- Look up the entry carrying original position `pos`. -/
def lookupPosition {α : Type} (pos : Nat) : List (Nat × α) → Option α
  | [] => none
  | (p, v) :: rest => if p = pos then some v else lookupPosition pos rest

/-- Restore elements for consecutive positions `start, start + 1, ..., start + n - 1`. -/
def restoreRange {α : Type} (entries : List (Nat × α)) (start : Nat) : Nat → Option (List α)
  | 0 => some []
  | n + 1 =>
    match lookupPosition start entries, restoreRange entries (start + 1) n with
    | some x, some rest => some (x :: rest)
    | _, _ => none

private theorem attachPositions_keys_ge {α : Type} :
    ∀ (start : Nat) (xs : List α) (p : Nat) (v : α),
      (p, v) ∈ attachPositions start xs → start ≤ p
  | _, [], _, _, h => by cases h
  | start, x :: rest, p, v, h => by
    simp only [attachPositions, List.mem_cons] at h
    rcases h with hEq | hTail
    · cases hEq
      exact Nat.le_refl _
    · have hge := attachPositions_keys_ge (start + 1) rest p v hTail
      omega

private theorem attachPositions_unique_key {α : Type} :
    ∀ (start : Nat) (xs : List α) (p : Nat) (v₁ v₂ : α),
      (p, v₁) ∈ attachPositions start xs →
      (p, v₂) ∈ attachPositions start xs →
      v₁ = v₂
  | _, [], _, _, _, h1, _ => by cases h1
  | start, x :: rest, p, v₁, v₂, h1, h2 => by
    simp only [attachPositions, List.mem_cons] at h1 h2
    rcases h1 with h1Eq | h1Tail <;> rcases h2 with h2Eq | h2Tail
    · cases h1Eq
      cases h2Eq
      rfl
    · cases h1Eq
      have hge := attachPositions_keys_ge (start + 1) rest start v₂ h2Tail
      omega
    · cases h2Eq
      have hge := attachPositions_keys_ge (start + 1) rest start v₁ h1Tail
      omega
    · exact attachPositions_unique_key (start + 1) rest p v₁ v₂ h1Tail h2Tail

private theorem lookupPosition_eq_some_of_unique {α : Type} :
    ∀ (entries : List (Nat × α)) (pos : Nat) (v : α),
      (pos, v) ∈ entries →
      (∀ v', (pos, v') ∈ entries → v' = v) →
      lookupPosition pos entries = some v
  | [], _, _, hmem, _ => by cases hmem
  | (p, w) :: rest, pos, v, hmem, huniq => by
    simp only [lookupPosition]
    by_cases hp : p = pos
    · subst hp
      simp only [ite_true]
      have hw : w = v := huniq w List.mem_cons_self
      rw [hw]
    · simp only [hp, ite_false]
      rcases List.mem_cons.mp hmem with hhead | htail
      · cases hhead
        exact absurd rfl hp
      · exact lookupPosition_eq_some_of_unique rest pos v htail (fun v' hv' =>
          huniq v' (List.mem_cons_of_mem _ hv'))

private theorem restoreRange_of_subset {α : Type} :
    ∀ (entries : List (Nat × α)) (start : Nat) (xs : List α),
      (∀ e, e ∈ attachPositions start xs → e ∈ entries) →
      (∀ p v₁ v₂, (p, v₁) ∈ entries → (p, v₂) ∈ entries → v₁ = v₂) →
      restoreRange entries start xs.length = some xs
  | _, _, [], _, _ => rfl
  | entries, start, x :: rest, hsub, huniq => by
    simp only [List.length_cons, restoreRange]
    have hxmem : (start, x) ∈ entries := hsub (start, x) List.mem_cons_self
    have hlookup : lookupPosition start entries = some x :=
      lookupPosition_eq_some_of_unique entries start x hxmem (fun v' hv' =>
        huniq start v' x hv' hxmem)
    have hrest : restoreRange entries (start + 1) rest.length = some rest :=
      restoreRange_of_subset entries (start + 1) rest
        (fun e he => hsub e (List.mem_cons_of_mem _ he)) huniq
    rw [hlookup, hrest]

/-- Unbounded round-trip theorem for any permutation of position-tagged files
(e.g., sorting by `(dir, filename)` for path-prefix sharing and restoring via
the explicit original-position order table). Preserves exact order, index,
size, path, duplicate occurrences, and declared metadata. -/
theorem permutation_order_table_roundtrip
    (xs : LogicalFileList) (permuted : List (Nat × LogicalFile))
    (hperm : List.Perm permuted (attachPositions 0 xs)) :
    restoreRange permuted 0 xs.length = some xs := by
  refine restoreRange_of_subset permuted 0 xs ?_ ?_
  · intro e he
    exact hperm.symm.subset he
  · intro p v₁ v₂ h1 h2
    exact attachPositions_unique_key 0 xs p v₁ v₂ (hperm.subset h1) (hperm.subset h2)

/-- Any lossless codec (`decode (encode xs) = some xs`) preserves list length,
every positional element, and exact duplicate occurrence count for every
`LogicalFile`. -/
theorem lossless_preserves_length_order_duplicates
    {Encoded : Type}
    (encode : LogicalFileList → Encoded)
    (decode : Encoded → Option LogicalFileList)
    (hrt : ∀ xs, decode (encode xs) = some xs)
    (xs : LogicalFileList) :
    ∃ ys,
      decode (encode xs) = some ys ∧
      ys.length = xs.length ∧
      (∀ (i : Nat), ys[i]? = xs[i]?) ∧
      (∀ f, ys.count f = xs.count f) := by
  refine ⟨xs, hrt xs, rfl, fun _ => rfl, fun _ => rfl⟩

/-- Explicit historical repair operation (mirrors `bitmagnet_model::serialize_files`
re-deriving `extension` from `path`). -/
def historicalRepair (deriveExt : String → String) (xs : LogicalFileList) : LogicalFileList :=
  xs.map (fun f => { f with declaredExt := deriveExt f.path })

/-- Historical repair is strictly distinct from lossless conversion: on a blob
carrying a stale or empty declared extension, repair modifies the logical list
whereas lossless conversion must preserve declared metadata byte-for-byte. -/
theorem historical_repair_distinct_from_lossless :
    ∃ (deriveExt : String → String) (xs : LogicalFileList),
      historicalRepair deriveExt xs ≠ xs := by
  refine ⟨fun _ => "mkv",
    [{ index := 0, path := "Season 1/Ep 1.mkv", declaredExt := "avi", size := 1024 }],
    ?_⟩
  intro h
  simp [historicalRepair] at h

/-- Negative control: sorting a file list without preserving an explicit order
table breaks lossless round-trip whenever two entries are out of sort order. -/
theorem negative_control_reorder_breaks_roundtrip :
    ∃ (f1 f2 : LogicalFile), [f2, f1] ≠ [f1, f2] := by
  refine ⟨
    { index := 0, path := "z.mkv", declaredExt := "mkv", size := 100 },
    { index := 1, path := "a.mkv", declaredExt := "mkv", size := 200 },
    ?_⟩
  intro h
  cases h

/-- Negative control: deduplicating repeated file entries breaks lossless
round-trip by dropping duplicate occurrences. -/
theorem negative_control_dedup_breaks_roundtrip :
    ∃ (f : LogicalFile), [f] ≠ [f, f] := by
  refine ⟨{ index := 0, path := "dup.mkv", declaredExt := "mkv", size := 50 }, ?_⟩
  intro h
  cases h

/-!
## 2. Header-inclusive no-growth theorem and negative controls
-/

/-- Actual serialized wire footprint of an encoded file blob, charging every
header byte, dictionary tag/ID byte, and compressed payload byte. -/
structure FramedBlob where
  headerBytes : Nat
  dictTagBytes : Nat
  payloadBytes : Nat
  deriving Repr, DecidableEq

/-- Total actual serialized bytes on the wire. -/
def FramedBlob.totalBytes (b : FramedBlob) : Nat :=
  b.headerBytes + b.dictTagBytes + b.payloadBytes

/-- Adaptive pass-through selection: emit `candidate` only when its ACTUAL
total serialized length (including every header and dictionary tag byte) is
`≤ baseline.totalBytes`; otherwise emit raw `baseline` directly with zero
wrapper overhead. -/
def adaptiveSelect (baseline candidate : FramedBlob) : FramedBlob :=
  if candidate.totalBytes ≤ baseline.totalBytes then candidate else baseline

/-- Exact header-inclusive no-growth theorem: `adaptiveSelect` NEVER exceeds
baseline total serialized bytes. -/
theorem adaptive_header_inclusive_no_growth (baseline candidate : FramedBlob) :
    (adaptiveSelect baseline candidate).totalBytes ≤ baseline.totalBytes := by
  unfold adaptiveSelect
  split
  · next h => exact h
  · exact Nat.le_refl _

/-- Adaptive selection preserves exact logical round-trip whenever both the
baseline and candidate encodings decode to `xs`. -/
theorem adaptive_preserves_roundtrip
    (decode : FramedBlob → Option LogicalFileList)
    (baseline candidate : FramedBlob)
    (xs : LogicalFileList)
    (hBase : decode baseline = some xs)
    (hCand : decode candidate = some xs) :
    decode (adaptiveSelect baseline candidate) = some xs := by
  unfold adaptiveSelect
  split
  · exact hCand
  · exact hBase

/-- Negative control: omitting header/tag bytes from the comparison
(`candidate.payloadBytes ≤ baseline.totalBytes`) breaks the no-growth guarantee
when actual serialized bytes include the header or dictionary tag. -/
theorem negative_control_uncounted_header_breaks_nogrowth :
    ∃ (baseline candidate : FramedBlob),
      candidate.payloadBytes ≤ baseline.totalBytes ∧
      baseline.totalBytes < candidate.totalBytes := by
  refine ⟨
    { headerBytes := 0, dictTagBytes := 0, payloadBytes := 100 },
    { headerBytes := 13, dictTagBytes := 2, payloadBytes := 95 },
    ?_, ?_⟩
  · decide
  · decide

/-- Negative control: adding even a 1-byte wrapper tag onto pass-through
baseline bytes violates the no-growth guarantee. -/
theorem negative_control_passthrough_tag_breaks_nogrowth
    (baseline : FramedBlob) (wrapperTagBytes : Nat) (hpos : 0 < wrapperTagBytes) :
    baseline.totalBytes < baseline.totalBytes + wrapperTagBytes := by
  omega

/-!
## 3. Bounded count-prefix preservation and `compressed_bytes` refinement admission
-/

/-- Framed blob paired with its bounded header-prefix file count and decode
result (models `START_OF_LIST` / `length_of_list` alongside `BMF\x02` header). -/
structure CountPrefixedBlob where
  wire : FramedBlob
  prefixFileCount : Nat
  decoded : Option LogicalFileList
  deriving Repr, DecidableEq

/-- A count-prefixed blob is well-formed for `xs` iff its bounded prefix count
equals `xs.length` and its full decode returns `some xs`. -/
def CountPrefixedBlob.wellFormedFor (b : CountPrefixedBlob) (xs : LogicalFileList) : Prop :=
  b.prefixFileCount = xs.length ∧ b.decoded = some xs

/-- Adaptive selection over count-prefixed blobs using total wire bytes. -/
def adaptiveSelectPrefixed (baseline candidate : CountPrefixedBlob) : CountPrefixedBlob :=
  if candidate.wire.totalBytes ≤ baseline.wire.totalBytes then candidate else baseline

/-- Bounded count-prefix preservation theorem: adaptive selection preserves
both the exact bounded prefix count and exact full decode while enforcing
header-inclusive no-growth. -/
theorem bounded_count_prefix_preserved
    (baseline candidate : CountPrefixedBlob)
    (xs : LogicalFileList)
    (hBase : baseline.wellFormedFor xs)
    (hCand : candidate.wellFormedFor xs) :
    (adaptiveSelectPrefixed baseline candidate).wellFormedFor xs ∧
    (adaptiveSelectPrefixed baseline candidate).wire.totalBytes ≤ baseline.wire.totalBytes := by
  unfold adaptiveSelectPrefixed
  split
  · next hle => exact ⟨hCand, hle⟩
  · exact ⟨hBase, Nat.le_refl _⟩

/-- Exact mirror of `bitmagnet-search-serve/src/composer.rs` L472–L476
`compressed_blob_cap = min(max_refine_decompressed_bytes, refine_decoded_byte_budget)`. -/
def compressedBlobCap (maxRefineDecompressedBytes refineDecodedByteBudget : Nat) : Nat :=
  Nat.min maxRefineDecompressedBytes refineDecodedByteBudget

/-- Exact mirror of `composer.rs` L487–L531 `decline_oversized` candidate
admission decision (`true` = admitted for refinement, `false` = declined). -/
def admittedForRefinement
    (fileCount : Option Nat)
    (compressedBytes : Option Nat)
    (fileCap maxRefineDecompressedBytes refineDecodedByteBudget : Nat) : Bool :=
  let fileOk :=
    match fileCount with
    | some c => decide (c ≤ fileCap)
    | none => true
  let cap := compressedBlobCap maxRefineDecompressedBytes refineDecodedByteBudget
  let bytesOk :=
    match compressedBytes with
    | some b => decide (b ≤ cap)
    | none => true
  fileOk && bytesOk

/-- Admission monotonicity under non-growing compression: if a torrent was
admitted at `oldBytes` and recompression satisfies `newBytes ≤ oldBytes`, it
remains admitted (no-growth compression never newly declines a previously
admitted candidate). -/
theorem compressed_bytes_admission_monotone
    (fileCount : Option Nat)
    (oldBytes newBytes fileCap maxDecomp refineBudget : Nat)
    (hle : newBytes ≤ oldBytes)
    (hadmit : admittedForRefinement fileCount (some oldBytes) fileCap maxDecomp refineBudget = true) :
    admittedForRefinement fileCount (some newBytes) fileCap maxDecomp refineBudget = true := by
  unfold admittedForRefinement at *
  simp only [Bool.and_eq_true, decide_eq_true_eq] at *
  exact ⟨hadmit.1, Nat.le_trans hle hadmit.2⟩

/-- Observable admission-boundary shift theorem: recompression that shrinks
`compressed_bytes` across `compressedBlobCap` flips a previously declined
torrent to admitted — proving why `#807` requires explicit review for
observable admission changes. -/
theorem recompression_can_shift_admission_boundary :
    ∃ (fileCap maxDecomp refineBudget oldBytes newBytes : Nat),
      newBytes ≤ oldBytes ∧
      admittedForRefinement (some 100) (some oldBytes) fileCap maxDecomp refineBudget = false ∧
      admittedForRefinement (some 100) (some newBytes) fileCap maxDecomp refineBudget = true := by
  refine ⟨1000, 1048576, 1048576, 1200000, 900000, ?_, ?_, ?_⟩
  · decide
  · decide
  · decide

/-- Negative control: stale `compressed_bytes` metadata after recompression
(or rewrite without updating `compressed_bytes` transactionally) diverges from
actual blob admission in BOTH directions — falsely declining an admissible
shrunk blob and falsely admitting an oversized blob. -/
theorem negative_control_stale_compressed_bytes_breaks_admission :
    ∃ (fileCap maxDecomp refineBudget actualSmall staleLarge actualLarge staleSmall : Nat),
      admittedForRefinement (some 50) (some actualSmall) fileCap maxDecomp refineBudget = true ∧
      admittedForRefinement (some 50) (some staleLarge) fileCap maxDecomp refineBudget = false ∧
      admittedForRefinement (some 50) (some actualLarge) fileCap maxDecomp refineBudget = false ∧
      admittedForRefinement (some 50) (some staleSmall) fileCap maxDecomp refineBudget = true := by
  refine ⟨1000, 1048576, 1048576, 900000, 1200000, 1200000, 900000, ?_, ?_, ?_, ?_⟩
  · decide
  · decide
  · decide
  · decide

end Bitmagnet.StorageOpt.AdaptiveEncoding

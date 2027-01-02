/-!
# Formal verification of narrower internal keys without changing public identity (`#808`)

Models the authoritative identity contract of `torrents.info_hash` (20-byte `BYTEA`)
and `torrent_contents.id` (`migrations/00001_init.sql:L188-218`):

```sql
id text primary key generated always as (
  encode(info_hash, 'hex') || ':' ||
  coalesce(content_type, '?') || ':' ||
  coalesce(content_source, '?') || ':' ||
  coalesce(content_id, '?')
) stored
```

together with:
- SQL `CHECK` constraints (`content_type IS NOT NULL OR content_id IS NULL`,
  `content_source IS NULL OR content_id IS NOT NULL`),
- Lossless compact wire encoding of `(info_hash, content_type, content_source, content_id)`,
- Monotonic surrogate-key mapping tables across insert, delete, recreate, and
  multi-classification / reclassification lifecycles,
- Keyset pagination tie-break ordering (`(score DESC, public_id ASC)`), and
- Explicit negative controls proving why lossy hash-only identity, surrogate-order
  tie-breaking, and 32-bit sequence allocation under delete/recreate churn are unsound.
-/

namespace Bitmagnet.StorageOpt.InternalKeys

/-- Fixed-byte torrent identity (`torrents.info_hash`). -/
structure InfoHash where
  bytes : List Nat
  deriving Repr, DecidableEq

/-- A valid SHA-1 / truncated v2 `info_hash` is 20 octets (`0..255`). -/
def WellFormedHash (h : InfoHash) : Prop :=
  h.bytes.length = 20 ∧ ∀ b ∈ h.bytes, b < 256

/-- Lowercase hexadecimal character for a 4-bit nibble (`0..15`). -/
def nibbleChar (n : Nat) : Char :=
  match n with
  | 0 => '0'
  | 1 => '1'
  | 2 => '2'
  | 3 => '3'
  | 4 => '4'
  | 5 => '5'
  | 6 => '6'
  | 7 => '7'
  | 8 => '8'
  | 9 => '9'
  | 10 => 'a'
  | 11 => 'b'
  | 12 => 'c'
  | 13 => 'd'
  | 14 => 'e'
  | _ => 'f'

/-- Lowercase hex encoding matching PostgreSQL `encode(info_hash, 'hex')`. -/
def encodeHexChars : List Nat → List Char
  | [] => []
  | b :: bs => nibbleChar (b / 16) :: nibbleChar (b % 16) :: encodeHexChars bs

def encodeHex (h : InfoHash) : String :=
  String.ofList (encodeHexChars h.bytes)

private theorem nibbleChar_inj_fin :
    ∀ a b : Fin 16, nibbleChar a.val = nibbleChar b.val → a = b := by
  decide

private theorem nibbleChar_inj {a b : Nat} (ha : a < 16) (hb : b < 16)
    (heq : nibbleChar a = nibbleChar b) : a = b := by
  have h := nibbleChar_inj_fin ⟨a, ha⟩ ⟨b, hb⟩ heq
  exact congrArg Fin.val h

private theorem nibbleChar_ne_colon (n : Nat) : nibbleChar n ≠ ':' := by
  unfold nibbleChar
  repeat (first | split | decide)

private theorem encodeHexChars_no_colon (bs : List Nat) : ':' ∉ encodeHexChars bs := by
  induction bs with
  | nil => simp [encodeHexChars]
  | cons b rest ih =>
    simp only [encodeHexChars, List.mem_cons, not_or]
    exact ⟨Ne.symm (nibbleChar_ne_colon _), Ne.symm (nibbleChar_ne_colon _), ih⟩

private theorem encodeHexChars_inj :
    ∀ (bs1 bs2 : List Nat),
      (∀ b ∈ bs1, b < 256) →
      (∀ b ∈ bs2, b < 256) →
      encodeHexChars bs1 = encodeHexChars bs2 →
      bs1 = bs2
  | [], [], _, _, _ => rfl
  | [], _ :: _, _, _, h => by simp [encodeHexChars] at h
  | _ :: _, [], _, _, h => by simp [encodeHexChars] at h
  | b1 :: r1, b2 :: r2, h1, h2, heq => by
    simp only [encodeHexChars, List.cons.injEq] at heq
    have hb1 : b1 < 256 := h1 b1 (List.mem_cons_self ..)
    have hb2 : b2 < 256 := h2 b2 (List.mem_cons_self ..)
    have hhi : b1 / 16 = b2 / 16 := nibbleChar_inj (by omega) (by omega) heq.1
    have hlo : b1 % 16 = b2 % 16 := nibbleChar_inj (by omega) (by omega) heq.2.1
    have hbe : b1 = b2 := by omega
    have hre : r1 = r2 :=
      encodeHexChars_inj r1 r2
        (fun b hb => h1 b (List.mem_cons_of_mem _ hb))
        (fun b hb => h2 b (List.mem_cons_of_mem _ hb))
        heq.2.2
    rw [hbe, hre]

/-- `encode(info_hash, 'hex')` is injective over all valid byte sequences. -/
theorem encodeHex_injective (h1 h2 : InfoHash)
    (hw1 : WellFormedHash h1) (hw2 : WellFormedHash h2)
    (heq : encodeHex h1 = encodeHex h2) : h1 = h2 := by
  have hlist : encodeHexChars h1.bytes = encodeHexChars h2.bytes := by
    have h := congrArg String.toList heq
    simpa [encodeHex] using h
  cases h1
  cases h2
  congr
  exact encodeHexChars_inj _ _ hw1.2 hw2.2 hlist

/-- Natural composite identity of one `torrent_contents` row (`migrations/00001_init.sql:L188-218`). -/
structure TorrentContentKey where
  infoHash : InfoHash
  contentType : Option String
  contentSource : Option String
  contentId : Option String
  deriving Repr, DecidableEq

/-- Domain condition for an optional text component to be unambiguous in the
colon-delimited generated ID (`coalesce(col, '?')`). -/
def AcceptedOptPart : Option String → Prop
  | none => True
  | some s => ':' ∉ s.toList ∧ s ≠ "?"

/-- Accepted public `torrent_contents` identity satisfying the table's `CHECK`
constraints (`00001_init.sql:L216-217`) and delimiter-free domain components. -/
def AcceptedContentKey (k : TorrentContentKey) : Prop :=
  WellFormedHash k.infoHash ∧
  (k.contentType.isSome ∨ k.contentId.isNone) ∧
  (k.contentSource.isNone ∨ k.contentId.isSome) ∧
  AcceptedOptPart k.contentType ∧
  AcceptedOptPart k.contentSource ∧
  AcceptedOptPart k.contentId

/-- Exact character-level model of PostgreSQL's generated `torrent_contents.id`. -/
def publicContentIdChars (k : TorrentContentKey) : List Char :=
  encodeHexChars k.infoHash.bytes ++ [':'] ++
  (k.contentType.getD "?").toList ++ [':'] ++
  (k.contentSource.getD "?").toList ++ [':'] ++
  (k.contentId.getD "?").toList

def publicContentId (k : TorrentContentKey) : String :=
  String.ofList (publicContentIdChars k)

private theorem append_colon_inj :
    ∀ (a1 a2 b1 b2 : List Char),
      ':' ∉ a1 → ':' ∉ a2 →
      a1 ++ ':' :: b1 = a2 ++ ':' :: b2 →
      a1 = a2 ∧ b1 = b2
  | [], [], b1, b2, _, _, h => by
    simp only [List.nil_append, List.cons.injEq] at h
    exact ⟨rfl, h.2⟩
  | [], c :: rest, b1, b2, _, ha2, h => by
    simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
    exfalso
    exact ha2 (h.1 ▸ List.mem_cons_self ..)
  | c :: rest, [], b1, b2, ha1, _, h => by
    simp only [List.nil_append, List.cons_append, List.cons.injEq] at h
    exfalso
    exact ha1 (h.1.symm ▸ List.mem_cons_self ..)
  | c1 :: r1, c2 :: r2, b1, b2, ha1, ha2, h => by
    simp only [List.cons_append, List.cons.injEq] at h
    have hr := append_colon_inj r1 r2 b1 b2
      (fun hm => ha1 (List.mem_cons_of_mem _ hm))
      (fun hm => ha2 (List.mem_cons_of_mem _ hm))
      h.2
    exact ⟨by rw [h.1, hr.1], hr.2⟩

private theorem acceptedOptPart_no_colon {o : Option String} (h : AcceptedOptPart o) :
    ':' ∉ (o.getD "?").toList := by
  cases o with
  | none => decide
  | some s => exact h.1

private theorem acceptedOptPart_inj {o1 o2 : Option String}
    (h1 : AcceptedOptPart o1) (h2 : AcceptedOptPart o2)
    (heq : (o1.getD "?").toList = (o2.getD "?").toList) : o1 = o2 := by
  have hs : o1.getD "?" = o2.getD "?" := by
    have := congrArg String.ofList heq
    simpa using this
  cases o1 <;> cases o2
  · rfl
  · exfalso; exact h2.2 hs.symm
  · exfalso; exact h1.2 hs
  · simp [Option.getD] at hs; rw [hs]

/-- Uniqueness over accepted public `torrent_contents` identities: the generated
text `id` is strictly injective across all nullable `(content_type, content_source, content_id)`
combinations satisfying the domain contract. -/
theorem publicContentId_injective (k1 k2 : TorrentContentKey)
    (h1 : AcceptedContentKey k1) (h2 : AcceptedContentKey k2)
    (heq : publicContentId k1 = publicContentId k2) : k1 = k2 := by
  have hchars : publicContentIdChars k1 = publicContentIdChars k2 := by
    have h := congrArg String.toList heq
    simpa [publicContentId] using h
  unfold publicContentIdChars at hchars
  simp only [List.append_assoc, List.singleton_append] at hchars
  have ⟨hHex, hRest1⟩ := append_colon_inj
    (encodeHexChars k1.infoHash.bytes) (encodeHexChars k2.infoHash.bytes) _ _
    (encodeHexChars_no_colon _) (encodeHexChars_no_colon _) hchars
  have ⟨hCt, hRest2⟩ := append_colon_inj
    (k1.contentType.getD "?").toList (k2.contentType.getD "?").toList _ _
    (acceptedOptPart_no_colon h1.2.2.2.1) (acceptedOptPart_no_colon h2.2.2.2.1) hRest1
  have ⟨hCs, hCid⟩ := append_colon_inj
    (k1.contentSource.getD "?").toList (k2.contentSource.getD "?").toList _ _
    (acceptedOptPart_no_colon h1.2.2.2.2.1) (acceptedOptPart_no_colon h2.2.2.2.2.1) hRest2
  have hHash : k1.infoHash = k2.infoHash := by
    have hb1 : ∀ b ∈ k1.infoHash.bytes, b < 256 := h1.1.2
    have hb2 : ∀ b ∈ k2.infoHash.bytes, b < 256 := h2.1.2
    have hbytes : k1.infoHash.bytes = k2.infoHash.bytes :=
      encodeHexChars_inj k1.infoHash.bytes k2.infoHash.bytes hb1 hb2 hHex
    cases h1h : k1.infoHash
    cases h2h : k2.infoHash
    rw [h1h, h2h] at hbytes
    exact congrArg InfoHash.mk hbytes
  have hCtEq : k1.contentType = k2.contentType :=
    acceptedOptPart_inj h1.2.2.2.1 h2.2.2.2.1 hCt
  have hCsEq : k1.contentSource = k2.contentSource :=
    acceptedOptPart_inj h1.2.2.2.2.1 h2.2.2.2.2.1 hCs
  have hCidEq : k1.contentId = k2.contentId :=
    acceptedOptPart_inj h1.2.2.2.2.2 h2.2.2.2.2.2 hCid
  cases k1
  cases k2
  simp only at hHash hCtEq hCsEq hCidEq
  subst hHash; subst hCtEq; subst hCsEq; subst hCidEq
  rfl

/-! ## Compact Lossless Content-Key Wire Encoding (Zero Ambiguity) -/

/-- Encode a raw `List Nat` with a length prefix. -/
def encodeNatList (xs : List Nat) : List Nat :=
  xs.length :: xs

/-- Decode a length-prefixed `List Nat`, returning the decoded list and remainder. -/
def decodeNatList : List Nat → Option (List Nat × List Nat)
  | [] => none
  | len :: rest =>
    if len ≤ rest.length then
      some (rest.take len, rest.drop len)
    else
      none

private theorem decodeNatList_round_trip (xs tail : List Nat) :
    decodeNatList (encodeNatList xs ++ tail) = some (xs, tail) := by
  simp only [encodeNatList, List.cons_append, decodeNatList, List.length_append]
  have hle : xs.length ≤ xs.length + tail.length := Nat.le_add_right _ _
  simp only [hle, ↓reduceIte, List.take_left, List.drop_left]

/-- Encode an `Option String` as `[0]` for `none`, or `1 :: len :: codepoints` for `some s`.
Distinguishes `none`, `some ""`, `some "?"`, and strings containing `':'` unconditionally. -/
def encodeOptString : Option String → List Nat
  | none => [0]
  | some s => 1 :: encodeNatList (s.toList.map Char.toNat)

/-- Decode a framed `Option String` and return the unread tail. -/
def decodeOptString : List Nat → Option (Option String × List Nat)
  | 0 :: rest => some (none, rest)
  | 1 :: rest =>
    match decodeNatList rest with
    | some (codes, tail) => some (some (String.ofList (codes.map Char.ofNat)), tail)
    | none => none
  | _ => none

private theorem decodeOptString_round_trip (o : Option String) (tail : List Nat) :
    decodeOptString (encodeOptString o ++ tail) = some (o, tail) := by
  cases o with
  | none =>
    simp [encodeOptString, decodeOptString]
  | some s =>
    simp only [encodeOptString, List.cons_append, decodeOptString, decodeNatList_round_trip]
    have hmap : (s.toList.map Char.toNat).map Char.ofNat = s.toList := by
      induction s.toList with
      | nil => rfl
      | cons c cs ih =>
        simp only [List.map_cons, Char.ofNat_toNat, ih]
    rw [hmap, String.ofList_toList]

/-- Compact lossless binary wire encoding of `TorrentContentKey`.
Encodes the raw 20-byte `info_hash` directly (avoiding 40-byte hex expansion)
plus framed nullable `(content_type, content_source, content_id)` tags. -/
def encodeCompactKey (k : TorrentContentKey) : List Nat :=
  encodeNatList k.infoHash.bytes ++
  encodeOptString k.contentType ++
  encodeOptString k.contentSource ++
  encodeOptString k.contentId

/-- Inverse decoder for `encodeCompactKey`. -/
def decodeCompactKey (wire : List Nat) : Option TorrentContentKey :=
  match decodeNatList wire with
  | none => none
  | some (hashBytes, r1) =>
    match decodeOptString r1 with
    | none => none
    | some (ct, r2) =>
      match decodeOptString r2 with
      | none => none
      | some (cs, r3) =>
        match decodeOptString r3 with
        | none => none
        | some (cid, r4) =>
          if r4.isEmpty then
            some {
              infoHash := ⟨hashBytes⟩,
              contentType := ct,
              contentSource := cs,
              contentId := cid,
            }
          else
            none

/-- Unconditional round-trip: `decodeCompactKey (encodeCompactKey k) = some k` for
every `TorrentContentKey` (including nullable combinations and arbitrary strings). -/
theorem compactKey_round_trip (k : TorrentContentKey) :
    decodeCompactKey (encodeCompactKey k) = some k := by
  cases k with
  | mk h ct cs cid =>
    cases h with
    | mk bytes =>
      unfold encodeCompactKey decodeCompactKey
      simp only [List.append_assoc, decodeNatList_round_trip, decodeOptString_round_trip]
      have hLast : encodeOptString cid = encodeOptString cid ++ [] := by simp
      rw [hLast, decodeOptString_round_trip]
      rfl

/-- Strict injectivity of `encodeCompactKey`: distinct content keys never collide. -/
theorem compactKey_injective (k1 k2 : TorrentContentKey)
    (heq : encodeCompactKey k1 = encodeCompactKey k2) : k1 = k2 := by
  have h1 := compactKey_round_trip k1
  have h2 := compactKey_round_trip k2
  rw [heq] at h1
  rw [h1] at h2
  exact Option.some.inj h2

/-- Round-trip through `encodeCompactKey` preserves the generated public `torrent_contents.id`. -/
theorem compactKey_preserves_public_id (k : TorrentContentKey) :
    (decodeCompactKey (encodeCompactKey k)).map publicContentId = some (publicContentId k) := by
  rw [compactKey_round_trip]
  rfl

/-- Conflict equivalence: `ON CONFLICT` uniqueness on compact keys agrees identically
with natural composite key equality. -/
theorem compactKey_preserves_conflict (k1 k2 : TorrentContentKey) :
    (encodeCompactKey k1 = encodeCompactKey k2) ↔ (k1 = k2) :=
  ⟨compactKey_injective k1 k2, fun h => h ▸ rfl⟩

/-- Multiple classifications for the same `info_hash` remain strictly distinct under
both compact keys and generated public IDs. -/
theorem compactKey_preserves_multi_classification (h : InfoHash)
    (ct1 cs1 cid1 ct2 cs2 cid2 : Option String)
    (hdiff : (ct1, cs1, cid1) ≠ (ct2, cs2, cid2)) :
    encodeCompactKey ⟨h, ct1, cs1, cid1⟩ ≠ encodeCompactKey ⟨h, ct2, cs2, cid2⟩ := by
  intro heq
  have hk := compactKey_injective _ _ heq
  injection hk with _ hct hcs hcid
  exact hdiff (by rw [hct, hcs, hcid])

/-! ## Monotonic Surrogate Key Mapping Store (Insert, Delete, Recreate, Reclassify) -/

/-- State of an internal monotonic surrogate mapping table (`info_hash <-> surrogate_id`),
tracking retired IDs to forbid post-delete reuse. -/
structure SurrogateStore where
  nextId : Nat
  live : List (InfoHash × Nat)
  retired : List Nat
  deriving Repr, DecidableEq

def SurrogateStore.empty : SurrogateStore :=
  { nextId := 1, live := [], retired := [] }

def lookupByHash (st : SurrogateStore) (h : InfoHash) : Option Nat :=
  (st.live.find? fun entry => entry.1 == h).map Prod.snd

def lookupBySurrogate (st : SurrogateStore) (sid : Nat) : Option InfoHash :=
  (st.live.find? fun entry => entry.2 == sid).map Prod.fst

/-- Structural bijection & monotonicity invariant for a surrogate mapping store. -/
def StoreValid (st : SurrogateStore) : Prop :=
  (∀ e ∈ st.live, e.2 < st.nextId ∧ e.2 ∉ st.retired) ∧
  (∀ rid ∈ st.retired, rid < st.nextId) ∧
  (st.live.map Prod.fst).Nodup ∧
  (st.live.map Prod.snd).Nodup

theorem storeValid_empty : StoreValid SurrogateStore.empty := by
  refine ⟨?_, ?_, ?_, ?_⟩
  · intro e he; cases he
  · intro r hr; cases hr
  · exact List.nodup_nil
  · exact List.nodup_nil

/-- Insert a torrent or return its existing live surrogate ID. -/
def insertOrGet (st : SurrogateStore) (h : InfoHash) : SurrogateStore × Nat :=
  match lookupByHash st h with
  | some sid => (st, sid)
  | none =>
    let sid := st.nextId
    ({
      nextId := st.nextId + 1,
      live := (h, sid) :: st.live,
      retired := st.retired,
    }, sid)

/-- Delete a torrent, removing its live mapping and retiring its surrogate ID forever. -/
def deleteHash (st : SurrogateStore) (h : InfoHash) : SurrogateStore :=
  match lookupByHash st h with
  | none => st
  | some sid =>
    {
      nextId := st.nextId,
      live := st.live.filter fun entry => entry.1 != h,
      retired := sid :: st.retired,
    }

private theorem lookupByHash_mem {st : SurrogateStore} {h : InfoHash} {sid : Nat}
    (hl : lookupByHash st h = some sid) : (h, sid) ∈ st.live := by
  unfold lookupByHash at hl
  cases hfind : st.live.find? (fun entry => entry.1 == h) with
  | none => simp [hfind] at hl
  | some e =>
    simp [hfind] at hl
    have hmem := List.mem_of_find?_eq_some hfind
    have hpred := List.find?_some hfind
    simp only [beq_iff_eq] at hpred
    cases e with
    | mk eh esid =>
      simp only at hpred hl
      subst hpred; subst hl
      exact hmem

private theorem lookupByHash_none_not_mem {st : SurrogateStore} {h : InfoHash}
    (hl : lookupByHash st h = none) : h ∉ st.live.map Prod.fst := by
  unfold lookupByHash at hl
  cases hfind : st.live.find? (fun entry => entry.1 == h) with
  | some e => simp [hfind] at hl
  | none =>
    intro hmem
    rcases List.mem_map.mp hmem with ⟨e, hem, rfl⟩
    have hno := List.find?_eq_none.mp hfind e hem
    simp at hno

private theorem lookupByHash_of_nodup {xs : List (InfoHash × Nat)} {h : InfoHash} {sid : Nat}
    (hnodup : (xs.map Prod.fst).Nodup) (hmem : (h, sid) ∈ xs) :
    (xs.find? fun entry => entry.1 == h).map Prod.snd = some sid := by
  induction xs with
  | nil => cases hmem
  | cons hd tl ih =>
    simp only [List.map_cons, List.nodup_cons] at hnodup
    rcases List.mem_cons.mp hmem with rfl | htl
    · simp [List.find?]
    · have hne : hd.1 ≠ h := by
        intro heq
        apply hnodup.1
        rw [heq]
        exact List.mem_map.mpr ⟨(h, sid), htl, rfl⟩
      have hbeq : (hd.1 == h) = false := beq_false_of_ne hne
      simp [List.find?, hbeq, ih hnodup.2 htl]

private theorem lookupBySurrogate_of_nodup {xs : List (InfoHash × Nat)} {h : InfoHash} {sid : Nat}
    (hnodup : (xs.map Prod.snd).Nodup) (hmem : (h, sid) ∈ xs) :
    (xs.find? fun entry => entry.2 == sid).map Prod.fst = some h := by
  induction xs with
  | nil => cases hmem
  | cons hd tl ih =>
    simp only [List.map_cons, List.nodup_cons] at hnodup
    rcases List.mem_cons.mp hmem with rfl | htl
    · simp [List.find?]
    · have hne : hd.2 ≠ sid := by
        intro heq
        apply hnodup.1
        rw [heq]
        exact List.mem_map.mpr ⟨(h, sid), htl, rfl⟩
      have hbeq : (hd.2 == sid) = false := beq_false_of_ne hne
      simp [List.find?, hbeq, ih hnodup.2 htl]

/-- Every valid surrogate store satisfies exact bidirectional round-trip on live entries. -/
theorem storeValid_round_trip (st : SurrogateStore) (hv : StoreValid st)
    (h : InfoHash) (sid : Nat) (hl : lookupByHash st h = some sid) :
    lookupBySurrogate st sid = some h := by
  have hmem := lookupByHash_mem hl
  exact lookupBySurrogate_of_nodup hv.2.2.2 hmem

/-- `insertOrGet` preserves `StoreValid` and establishes exact round-trip for `h`. -/
theorem insertOrGet_preserves_valid (st : SurrogateStore) (hv : StoreValid st) (h : InfoHash) :
    let res := insertOrGet st h
    StoreValid res.1 ∧
    lookupByHash res.1 h = some res.2 ∧
    lookupBySurrogate res.1 res.2 = some h := by
  unfold insertOrGet
  cases hl : lookupByHash st h with
  | some sid =>
    exact ⟨hv, hl, storeValid_round_trip st hv h sid hl⟩
  | none =>
    have hnot_hash : h ∉ st.live.map Prod.fst := lookupByHash_none_not_mem hl
    have hnot_sid : st.nextId ∉ st.live.map Prod.snd := by
      intro hmem
      rcases List.mem_map.mp hmem with ⟨e, hem, heq⟩
      have hlt := (hv.1 e hem).1
      omega
    have hnot_ret : st.nextId ∉ st.retired := by
      intro hmem
      have hlt := hv.2.1 st.nextId hmem
      omega
    have hvalid' : StoreValid { nextId := st.nextId + 1, live := (h, st.nextId) :: st.live, retired := st.retired } := by
      refine ⟨?_, ?_, ?_, ?_⟩
      · intro e he
        rcases List.mem_cons.mp he with rfl | htl
        · exact ⟨Nat.lt_succ_self _, hnot_ret⟩
        · have hev := hv.1 e htl
          exact ⟨Nat.lt_trans hev.1 (Nat.lt_succ_self _), hev.2⟩
      · intro r hr
        exact Nat.lt_trans (hv.2.1 r hr) (Nat.lt_succ_self _)
      · exact List.nodup_cons.mpr ⟨hnot_hash, hv.2.2.1⟩
      · exact List.nodup_cons.mpr ⟨hnot_sid, hv.2.2.2⟩
    refine ⟨hvalid', ?_, ?_⟩
    · simp [lookupByHash, List.find?]
    · simp [lookupBySurrogate, List.find?]

private theorem nodup_map_filter {α β : Type} (f : α → β) (p : α → Bool) (xs : List α)
    (h : (xs.map f).Nodup) : ((xs.filter p).map f).Nodup := by
  induction xs with
  | nil => exact List.nodup_nil
  | cons hd tl ih =>
    simp only [List.map_cons, List.nodup_cons] at h
    simp only [List.filter_cons]
    split
    · simp only [List.map_cons, List.nodup_cons]
      refine ⟨?_, ih h.2⟩
      intro hmem
      rcases List.mem_map.mp hmem with ⟨x, hx, hfx⟩
      have hxtl := (List.mem_filter.mp hx).1
      exact h.1 (List.mem_map.mpr ⟨x, hxtl, hfx⟩)
    · exact ih h.2

/-- `deleteHash` preserves `StoreValid`, removes `h` from live lookups, and retires its ID. -/
theorem deleteHash_preserves_valid (st : SurrogateStore) (hv : StoreValid st) (h : InfoHash) :
    let st' := deleteHash st h
    StoreValid st' ∧ lookupByHash st' h = none := by
  unfold deleteHash
  cases hl : lookupByHash st h with
  | none =>
    exact ⟨hv, hl⟩
  | some sid =>
    have hmem : (h, sid) ∈ st.live := lookupByHash_mem hl
    have hsid_lt : sid < st.nextId := (hv.1 (h, sid) hmem).1
    have hvalid' : StoreValid {
      nextId := st.nextId,
      live := st.live.filter fun entry => entry.1 != h,
      retired := sid :: st.retired,
    } := by
      refine ⟨?_, ?_, ?_, ?_⟩
      · intro e he
        have ⟨he_mem, he_ne⟩ := List.mem_filter.mp he
        have hev := hv.1 e he_mem
        refine ⟨hev.1, ?_⟩
        simp only [List.mem_cons, not_or]
        refine ⟨?_, hev.2⟩
        intro heq_sid
        have h1 := lookupBySurrogate_of_nodup hv.2.2.2 he_mem
        have h2 := lookupBySurrogate_of_nodup hv.2.2.2 hmem
        rw [heq_sid] at h1
        rw [h1] at h2
        have he1 : e.1 = h := Option.some.inj h2
        simp [he1] at he_ne
      · intro r hr
        rcases List.mem_cons.mp hr with rfl | htl
        · exact hsid_lt
        · exact hv.2.1 r htl
      · exact nodup_map_filter Prod.fst _ _ hv.2.2.1
      · exact nodup_map_filter Prod.snd _ _ hv.2.2.2
    refine ⟨hvalid', ?_⟩
    unfold lookupByHash
    have hnone : (st.live.filter (fun entry => entry.1 != h)).find? (fun entry => entry.1 == h) = none := by
      apply List.find?_eq_none.mpr
      intro e he
      have he_ne := (List.mem_filter.mp he).2
      simp only [bne_iff_ne] at he_ne
      simp [he_ne]
    simp [hnone]

/-- Deleting and recreating a torrent NEVER reuses its prior surrogate ID: the recreated
torrent receives a strictly larger fresh ID (`newSid > oldSid`), while preserving public
`InfoHash` round-trip. -/
theorem delete_recreate_fresh_surrogate_id (st : SurrogateStore) (hv : StoreValid st)
    (h : InfoHash) (oldSid : Nat) (hl : lookupByHash st h = some oldSid) :
    let stDel := deleteHash st h
    let (stRec, newSid) := insertOrGet stDel h
    StoreValid stRec ∧
    oldSid < newSid ∧
    oldSid ≠ newSid ∧
    newSid ∉ stDel.retired ∧
    lookupByHash stRec h = some newSid ∧
    lookupBySurrogate stRec newSid = some h := by
  have hmem : (h, oldSid) ∈ st.live := lookupByHash_mem hl
  have hold_lt : oldSid < st.nextId := (hv.1 (h, oldSid) hmem).1
  have hdel := deleteHash_preserves_valid st hv h
  have hrec := insertOrGet_preserves_valid (deleteHash st h) hdel.1 h
  have hdel_next : (deleteHash st h).nextId = st.nextId := by
    unfold deleteHash; rw [hl]
  have hrec_eq : insertOrGet (deleteHash st h) h =
      ({ nextId := st.nextId + 1, live := (h, st.nextId) :: (deleteHash st h).live,
         retired := (deleteHash st h).retired }, st.nextId) := by
    unfold insertOrGet
    rw [hdel.2, hdel_next]
  have hnot_ret : st.nextId ∉ (deleteHash st h).retired := by
    intro hmr
    have hlt := hdel.1.2.1 st.nextId hmr
    rw [hdel_next] at hlt
    omega
  dsimp only
  rw [hrec_eq]
  dsimp only at hrec
  rw [hrec_eq] at hrec
  exact ⟨hrec.1, hold_lt, by omega, hnot_ret, hrec.2.1, hrec.2.2⟩

/-! ## Keyset Pagination Ordering Preservation -/

/-- A searchable `torrent_contents` row carrying a relevance/order score and its natural key. -/
structure SearchRow where
  score : Nat
  key : TorrentContentKey
  deriving Repr, DecidableEq

/-- Canonical public total-order comparator (`score DESC, public_id ASC`). -/
def publicPrecedes (r1 r2 : SearchRow) : Bool :=
  if r1.score != r2.score then
    r1.score > r2.score
  else
    decide (publicContentId r1.key < publicContentId r2.key)

/-- Row evaluated via compact lossless key decoding + public ID derivation. -/
def compactPrecedes (score1 score2 : Nat) (w1 w2 : List Nat) : Option Bool :=
  match decodeCompactKey w1, decodeCompactKey w2 with
  | some k1, some k2 => some (publicPrecedes ⟨score1, k1⟩ ⟨score2, k2⟩)
  | _, _ => none

/-- Sorting via compact lossless keys preserves exact public keyset cursor & tie-break order. -/
theorem compact_preserves_public_keyset_order (r1 r2 : SearchRow) :
    compactPrecedes r1.score r2.score (encodeCompactKey r1.key) (encodeCompactKey r2.key) =
      some (publicPrecedes r1 r2) := by
  unfold compactPrecedes
  rw [compactKey_round_trip, compactKey_round_trip]

/-! ## Explicit Negative-Control Theorems (`#808`) -/

/-- Deliberately lossy hash-only identity function (ignores content_type/source/id). -/
def hashOnlyKey (k : TorrentContentKey) : InfoHash := k.infoHash

/-- Concrete 20-byte test hash `0x00..0001`. -/
def sampleHash1 : InfoHash :=
  ⟨[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]⟩

/-- Concrete 20-byte test hash `0x00..0002`. -/
def sampleHash2 : InfoHash :=
  ⟨[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2]⟩

/-- Negative Control 1: A hash-only internal identity collapses distinct accepted
`torrent_contents` rows for the same `info_hash` (multi-classification per torrent),
even though both rows are valid, have distinct `publicContentId`s, and have distinct
lossless `encodeCompactKey`s. -/
theorem hash_only_collapses_distinct_content_rows :
    ∃ k1 k2 : TorrentContentKey,
      AcceptedContentKey k1 ∧
      AcceptedContentKey k2 ∧
      k1 ≠ k2 ∧
      publicContentId k1 ≠ publicContentId k2 ∧
      encodeCompactKey k1 ≠ encodeCompactKey k2 ∧
      hashOnlyKey k1 = hashOnlyKey k2 := by
  let k1 : TorrentContentKey := {
    infoHash := sampleHash1,
    contentType := some "movie",
    contentSource := some "tmdb",
    contentId := some "603",
  }
  let k2 : TorrentContentKey := {
    infoHash := sampleHash1,
    contentType := some "tv_show",
    contentSource := some "tmdb",
    contentId := some "1399",
  }
  refine ⟨k1, k2, ?_, ?_, ?_, ?_, ?_, rfl⟩
  · refine ⟨⟨by decide, by decide⟩, Or.inl rfl, Or.inr rfl, ⟨by decide, by decide⟩, ⟨by decide, by decide⟩, ⟨by decide, by decide⟩⟩
  · refine ⟨⟨by decide, by decide⟩, Or.inl rfl, Or.inr rfl, ⟨by decide, by decide⟩, ⟨by decide, by decide⟩, ⟨by decide, by decide⟩⟩
  · decide
  · decide
  · decide

/-- Broken tie-break comparator substituting internal surrogate ID order for public identity order. -/
def surrogatePrecedes (score1 sid1 score2 sid2 : Nat) : Bool :=
  if score1 != score2 then
    score1 > score2
  else
    sid1 < sid2

/-- Negative Control 2: Substituting surrogate-ID order for public identity order breaks
keyset pagination tie-break order on equal-score rows whenever insertion order or
delete/recreate churn assigns a higher surrogate ID to the lexicographically smaller public ID. -/
theorem surrogate_order_breaks_public_tie_break :
    ∃ (r1 r2 : SearchRow),
      let (st1, sid2) := insertOrGet SurrogateStore.empty r2.key.infoHash
      let (_, sid1) := insertOrGet st1 r1.key.infoHash
      r1.score = r2.score ∧
      publicPrecedes r1 r2 = true ∧
      surrogatePrecedes r1.score sid1 r2.score sid2 = false := by
  let r1 : SearchRow := {
    score := 100,
    key := { infoHash := sampleHash1, contentType := none, contentSource := none, contentId := none },
  }
  let r2 : SearchRow := {
    score := 100,
    key := { infoHash := sampleHash2, contentType := none, contentSource := none, contentId := none },
  }
  refine ⟨r1, r2, rfl, ?_, ?_⟩
  · decide
  · decide

/-- Signed 32-bit PostgreSQL `INT4` / `SERIAL` maximum (`2^31 - 1`). -/
def i32Max : Nat := 2147483647

/-- Signed 64-bit PostgreSQL `INT8` / `BIGSERIAL` maximum (`2^63 - 1`). -/
def i64Max : Nat := 9223372036854775807

/-- Next monotonic sequence value after `burns` allocations (inserts, recreates, or
`ON CONFLICT` sequence burns in PostgreSQL). -/
def nextSeqAfterBurns (start burns : Nat) : Nat :=
  start + burns

/-- Negative Control 3: Monotonic 32-bit surrogate allocation exhausts `INT4` (`i32Max`)
under delete/recreate or `ON CONFLICT` churn, whereas `INT8` (`i64Max`) retains > 9e18 headroom. -/
theorem i32_sequence_exhausts_under_churn :
    ∃ burns : Nat,
      nextSeqAfterBurns 1 burns > i32Max ∧
      nextSeqAfterBurns 1 burns < i64Max := by
  refine ⟨i32Max, ?_, ?_⟩
  · unfold nextSeqAfterBurns i32Max; omega
  · unfold nextSeqAfterBurns i32Max i64Max; omega

end Bitmagnet.StorageOpt.InternalKeys

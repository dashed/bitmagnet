module
public import MetadataExchange.Translated
public import MetadataExchange.Proof.Pieces
/-! Sizes, counts and lengths in the translated code, and the offer that brings the size. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataExchange

namespace bitmagnet_metadata_exchange

theorem usize_max : 2 ^ 32 - 1 ≤ Usize.max := by scalar_tac
theorem max_usize : UScalar.max .Usize = Usize.max := by scalar_tac
theorem val_1 : (1#usize : Usize).val = 1 := by simp
theorem val_1024 : (1024#usize : Usize).val = 1024 := by simp

theorem PIECE_SIZE_spec : PIECE_SIZE ⦃ r => r.val = 16384 ⦄ := by
  unfold PIECE_SIZE
  exact spec_mono (UScalar.mul_spec (by scalar_tac)) fun r h => by simpa using h

theorem TOO_LARGE_spec : TOO_LARGE ⦃ r => r.val = 10485760 ⦄ := by
  unfold TOO_LARGE
  apply spec_bind (UScalar.mul_spec (by scalar_tac))
  intro i hi
  have hi : i.val = 10240 := by simpa using hi
  exact spec_mono (UScalar.mul_spec (by rw [hi]; scalar_tac)) fun r h => by rw [hi, val_1024] at h; omega

theorem count_of_spec (size : Usize) : count_of size ⦃ r => r.val = count size.val ⦄ := by
  unfold count_of
  apply spec_bind PIECE_SIZE_spec
  intro i hi
  obtain ⟨whole, eq, hw⟩ := UScalar.div_spec size (y := i) (by omega)
  rw [eq]
  simp only [bind_ok]
  rw [hi] at hw
  have top : size.val ≤ Usize.max := by scalar_tac
  have := usize_max
  apply spec_bind (UScalar.mul_spec (by rw [hw, hi, max_usize]; omega))
  intro full hf
  rw [hw, hi] at hf
  by_cases e : full = size
  · simp only [e, ite_true, spec_ok]
    rw [e] at hf
    unfold count pieceSize; omega
  · simp only [e, ite_false]
    have e : full.val ≠ size.val := fun h => e ((UScalar.eq_equiv _ _).2 h)
    apply spec_mono (UScalar.add_spec (by rw [hw, val_1, max_usize]; omega))
    intro r hr
    rw [val_1] at hr
    unfold count pieceSize; omega

theorem length_of_spec (size number : Usize) (h : number.val < count size.val) :
    length_of size number ⦃ r => r.val = lengthOf size.val number.val ⦄ := by
  have start := lt_count.1 h
  unfold pieceSize at start
  unfold length_of
  apply spec_bind PIECE_SIZE_spec
  intro i hi
  have top : size.val ≤ Usize.max := by scalar_tac
  apply spec_bind (UScalar.mul_spec (by rw [hi, max_usize]; omega))
  intro a ha
  rw [hi] at ha
  step as ⟨rest, h1, h2⟩
  unfold lengthOf pieceSize
  by_cases short : rest < i
  · simp only [short, ite_true, spec_ok]
    have : rest.val < i.val := by scalar_tac
    omega
  · simp only [short, ite_false, spec_ok]
    have : i.val ≤ rest.val := by scalar_tac
    omega

theorem offered_spec (greeted : Greeted) (size id : Option I64) :
    greeted.offered size id ⦃ r => match r with
      | .Ok (a, n) => Offers (size.map (·.val)) (id.map (·.val)) a.size.val n.val ∧ a.hash = greeted.hash ∧
          a.pieces.val = []
      | .Err _ => ¬ ∃ s n, Offers (size.map (·.val)) (id.map (·.val)) s n ⦄ := by
  unfold Greeted.offered
  cases size with
  | none => simp only [spec_ok]; rintro ⟨s, n, h⟩; simpa using h.saysSize
  | some size =>
    simp only
    by_cases low : size < 1#i64
    · simp only [low, ite_true, spec_ok]
      rintro ⟨s, n, h⟩
      have h1 := h.saysSize; have h2 := h.some
      simp only [Option.map_some, Option.some.injEq] at h1
      scalar_tac
    · simp only [low, ite_false]
      apply spec_bind TOO_LARGE_spec
      intro i hi
      apply spec_bind (UScalar.hcast_inBounds_spec .I64 i (by scalar_tac))
      intro i1 hi1
      by_cases high : size >= i1
      · simp only [high, ite_true, spec_ok]
        rintro ⟨s, n, h⟩
        have h1 := h.saysSize; have h2 := h.notTooLarge
        simp only [Option.map_some, Option.some.injEq] at h1
        unfold tooLarge at h2
        scalar_tac
      · simp only [high, ite_false]
        cases id with
        | none => simp only [spec_ok]; rintro ⟨s, n, h⟩; simpa using h.saysId
        | some id =>
          simp only
          by_cases one : 1#i64 <= id
          · simp only [one, ite_true]
            by_cases last : id <= 254#i64
            · simp only [last, ite_true]
              apply spec_bind (IScalar.hcast_inBounds_spec .U8 id (by scalar_tac))
              intro n hn
              apply spec_bind (IScalar.hcast_inBounds_spec .Usize size (by scalar_tac))
              intro s hs
              simp only [spec_ok]
              refine ⟨⟨by simp [hs], by simp [hn], by scalar_tac, by unfold tooLarge; scalar_tac, by scalar_tac,
                by scalar_tac⟩, trivial, by simp [alloc.vec.Vec.new]⟩
            · simp only [last, ite_false, spec_ok]
              rintro ⟨s, n, h⟩
              have h1 := h.saysId; have h2 := h.fits
              simp only [Option.map_some, Option.some.injEq] at h1
              scalar_tac
          · simp only [one, ite_false, spec_ok]
            rintro ⟨s, n, h⟩
            have h1 := h.saysId; have h2 := h.notZero
            simp only [Option.map_some, Option.some.injEq] at h1
            scalar_tac

/-- What a message says, as the specification has it. -/
def messageOf (header : Header) (bytes : Slice U8) : Message U8 where
  kind := header.kind.val
  piece := header.piece.val
  size := header.size.map (·.val)
  bytes := bytes.val

/-- The part of `Brings` that the header decides. -/
def Names (size : Nat) (header : Header) (n : Nat) : Prop :=
  (∀ said, header.size.map (·.val) = some said → said = (size : Int)) ∧ header.piece.val = (n : Int) ∧ n < count size

theorem number_of_spec (size : Usize) (header : Header) (small : size.val < tooLarge) :
    number_of size header ⦃ r => match r with
      | .Ok n => Names size.val header n.val
      | .Err _ => ¬ ∃ n, Names size.val header n ⦄ := by
  unfold tooLarge at small
  have few : count size.val ≤ 640 := by unfold count pieceSize; omega
  -- what follows the comparison of the sizes
  have rest : (∀ said, header.size.map (·.val) = some said → said = (size.val : Int)) →
      (do
        let count ← count_of size
        if header.piece < 0#i64
        then ok (core.result.Result.Err (Refused.NoSuchPiece header.piece count))
        else
          let i ← lift (UScalar.hcast .I64 count)
          if header.piece >= i
          then ok (core.result.Result.Err (Refused.NoSuchPiece header.piece count))
          else
            let i1 ← lift (IScalar.hcast .Usize header.piece)
            ok (core.result.Result.Ok i1)) ⦃ r => match r with
        | .Ok n => Names size.val header n.val
        | .Err _ => ¬ ∃ n, Names size.val header n ⦄ := by
    intro same
    apply spec_bind (count_of_spec size)
    intro c hc
    by_cases low : header.piece < 0#i64
    · simp only [low, ite_true, spec_ok]
      rintro ⟨n, _, h, _⟩
      scalar_tac
    · simp only [low, ite_false]
      apply spec_bind (UScalar.hcast_inBounds_spec .I64 c (by scalar_tac))
      intro i hi
      by_cases high : header.piece >= i
      · simp only [high, ite_true, spec_ok]
        rintro ⟨n, _, h, h'⟩
        have : i.val ≤ header.piece.val := by scalar_tac
        omega
      · simp only [high, ite_false]
        have : header.piece.val < i.val := by scalar_tac
        have : 0 ≤ header.piece.val := by scalar_tac
        apply spec_bind (IScalar.hcast_inBounds_spec .Usize header.piece (by scalar_tac))
        intro n hn
        simp only [spec_ok]
        exact ⟨same, by omega, by omega⟩
  unfold number_of
  cases h : header.size with
  | none => exact rest (by simp [h])
  | some said =>
    simp only
    apply spec_bind (UScalar.hcast_inBounds_spec .I64 size (by scalar_tac))
    intro i hi
    by_cases e : said = i
    · simp only [e, bne_self_eq_false, Bool.false_eq_true, ite_false]
      refine rest ?_
      rw [h, e]
      simp [hi]
    · simp only [bne_iff_ne, ne_eq, e, not_false_eq_true, ite_true, spec_ok]
      rintro ⟨n, same, _⟩
      have := same said.val (by simp [h])
      exact e (by scalar_tac)

end bitmagnet_metadata_exchange

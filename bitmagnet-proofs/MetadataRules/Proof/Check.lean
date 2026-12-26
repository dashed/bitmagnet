module
public import MetadataRules.Spec
public import MetadataRules.Translated
/-! What the code computes, step by step: first the small functions, then the decision. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataRules

namespace bitmagnet_metadata_rules

/-- The facts that the code gets, as the metadata of the specification. -/
def Facts.metadata (f : Facts) : Metadata where
  hasV1 := f.has_v1
  hasV2 := f.has_v2
  isSha1 := f.is_sha1
  isSha256 := f.is_sha256
  «name» := f.name.val
  isText := f.is_text
  size := f.size.val
  files := f.files.val

theorem canBeSaved_iff (m : Metadata) : m.CanBeSaved ↔
    (m.hasV1 ∧ m.isSha1 ∨ m.hasV2 ∧ m.isSha256) ∧ m.size < 2 ^ 63 ∧ m.files < 2 ^ 31 :=
  ⟨fun h => ⟨h.hash, h.size, h.files⟩, fun h => ⟨h.1, h.2.1, h.2.2⟩⟩

theorem isWanted_iff (m : Metadata) : m.IsWanted ↔ 8 ≤ m.name ∧ 1024 ≤ m.size ∧ m.isText :=
  ⟨fun h => ⟨h.name, h.large, h.text⟩, fun h => ⟨h.1, h.2.1, h.2.2⟩⟩

theorem is_known_eq (f : Facts) : is_known f = ok (f.has_v1 || f.has_v2) := by
  obtain ⟨v1, v2, _, _, _, _, _, _⟩ := f
  cases v1 <;> simp [is_known]

theorem is_its_hash_eq (f : Facts) :
    is_its_hash f = ok (f.has_v1 && f.is_sha1 || f.has_v2 && f.is_sha256) := by
  obtain ⟨v1, v2, s1, _, _, _, _, _⟩ := f
  cases v1 <;> cases v2 <;> cases s1 <;> simp [is_its_hash]

theorem is_odd_eq (o : Odd) : is_odd o = ok (o.hash || o.size || o.files) := by
  obtain ⟨a, b, _⟩ := o
  cases a <;> cases b <;> simp [is_odd]

theorem is_unwanted_eq (u : Unwanted) : is_unwanted u = ok (u.name || u.small || u.text) := by
  obtain ⟨a, b, _⟩ := u
  cases a <;> cases b <;> simp [is_unwanted]

theorem large_iff (size : U64) : size > LARGEST_TORRENT ↔ ¬ size.val < 2 ^ 63 := by
  unfold LARGEST_TORRENT; scalar_tac

theorem many_iff (files : Usize) : files > MOST_FILES ↔ ¬ files.val < 2 ^ 31 := by
  unfold MOST_FILES; scalar_tac

theorem short_iff (bytes : Usize) : bytes < SHORTEST_NAME ↔ ¬ 8 ≤ bytes.val := by
  unfold SHORTEST_NAME; scalar_tac

theorem small_iff (size : U64) : size < SMALLEST_TORRENT ↔ ¬ 1024 ≤ size.val := by
  unfold SMALLEST_TORRENT; scalar_tac

/-- What each answer of `check` means. A reason is named exactly if it is there. -/
def Means (m : Metadata) (size : Nat) : core.result.Result Kept Reason → Prop
  | .Ok kept => m.CanBeSaved ∧ m.IsWanted ∧ kept.size.val = size
  | .Err (.Unwanted why) => m.CanBeSaved ∧ ¬ m.IsWanted ∧
      (why.name = true ↔ ¬ 8 ≤ m.name) ∧ (why.small = true ↔ ¬ 1024 ≤ m.size) ∧ (why.text = true ↔ ¬ m.isText)
  | .Err (.Odd why) => ¬ m.CanBeSaved ∧
      (why.hash = true ↔ ¬ (m.hasV1 ∧ m.isSha1 ∨ m.hasV2 ∧ m.isSha256)) ∧
      (why.size = true ↔ ¬ m.size < 2 ^ 63) ∧ (why.files = true ↔ ¬ m.files < 2 ^ 31)
  | .Err (.Unreadable why) => why = .Version ∧ ¬ (m.hasV1 ∨ m.hasV2)
  | .Err .Peer | .Err .NoRoom | .Err .Busy => False

theorem check_spec (f : Facts) : check f ⦃ r => Means f.metadata f.size.val r ⦄ := by
  unfold check
  simp only [is_known_eq, is_its_hash_eq, is_odd_eq, is_unwanted_eq, bind_ok]
  split
  · split
    · rename_i _ odd
      simp only [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq, large_iff, many_iff] at odd
      simp only [spec_ok, Means, canBeSaved_iff, Facts.metadata, Bool.or_eq_true, Bool.and_eq_true,
        decide_eq_true_eq, large_iff, many_iff, iff_self, and_true]
      intro can
      rcases odd with (h | h) | h
      · exact h can.1
      · exact h can.2.1
      · exact h can.2.2
    · rename_i _ fits
      simp only [Bool.or_eq_true, Bool.and_eq_true, decide_eq_true_eq, large_iff, many_iff] at fits
      have can : f.metadata.CanBeSaved := by
        refine (canBeSaved_iff _).2 ⟨?_, ?_, ?_⟩ <;> by_contra h
        · exact fits (.inl (.inl h))
        · exact fits (.inl (.inr h))
        · exact fits (.inr h)
      split
      · rename_i unwanted
        simp only [Bool.or_eq_true, decide_eq_true_eq, short_iff, small_iff] at unwanted
        simp only [spec_ok, Means]
        refine ⟨can, fun want => ?_, decide_eq_true_iff.trans (short_iff _), decide_eq_true_iff.trans (small_iff _),
          decide_eq_true_iff⟩
        rcases unwanted with (h | h) | h
        · exact h want.name
        · exact h want.large
        · exact h want.text
      · rename_i wanted
        simp only [Bool.or_eq_true, decide_eq_true_eq, short_iff, small_iff, not_or, not_not] at wanted
        simp only [spec_ok, Means, and_true]
        exact ⟨can, (isWanted_iff _).2 ⟨wanted.1.1, wanted.1.2, wanted.2⟩⟩
  · rename_i unknown
    simp only [Bool.or_eq_true] at unknown
    simp only [spec_ok, Means, true_and]
    exact unknown

end bitmagnet_metadata_rules

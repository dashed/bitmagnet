module
public import Mathlib.Tactic.Common
/-!
# What becomes of a hash whose metadata we have

Written without the code. Metadata is what the rules ask about, with numbers that have no limit. That a size fits into
its column is one of the rules here, not something that is taken for granted.
-/

@[expose] public section

namespace MetadataRules

/-- What the rules ask about metadata that has the hash which was asked for. -/
structure Metadata where
  hasV1 : Prop
  hasV2 : Prop
  /-- The hash is the SHA-1 of the metadata. -/
  isSha1 : Prop
  /-- It is the first part of its SHA-256. -/
  isSha256 : Prop
  /-- The bytes of the name. -/
  name : Nat
  /-- The name and all paths are text that the database takes. -/
  isText : Prop
  /-- The bytes of all files together. -/
  size : Nat
  files : Nat

/-- It can be saved as what it is. The size is a `bigint` there, and the number of files an `integer`. -/
structure Metadata.CanBeSaved (m : Metadata) : Prop where
  /-- The hash is the one that a torrent of this version has. -/
  hash : m.hasV1 ∧ m.isSha1 ∨ m.hasV2 ∧ m.isSha256
  size : m.size < 2 ^ 63
  files : m.files < 2 ^ 31

/-- We want it. These are the three checks of the Go app that block a hash, and there is no other. -/
structure Metadata.IsWanted (m : Metadata) : Prop where
  name : 8 ≤ m.name
  large : 1024 ≤ m.size
  text : m.isText

/-- What can become of the hash. -/
inductive End where
  | saved (size : Nat)
  /-- Not saved, and not for good. -/
  | rests
  /-- Never looked for again. -/
  | blocked
  /-- Another peer is asked. -/
  | goesOn

/-- What has to become of it. Every other peer has the same metadata, so nobody else is asked. -/
def Metadata.Ends (m : Metadata) : End → Prop
  | .saved size => m.CanBeSaved ∧ m.IsWanted ∧ size = m.size
  | .rests => ¬ m.CanBeSaved
  | .blocked => m.CanBeSaved ∧ ¬ m.IsWanted
  | .goesOn => False

/-- Each metadata has an end. -/
theorem Metadata.has_an_end (m : Metadata) : ∃ e, m.Ends e := by
  by_cases can : m.CanBeSaved
  · by_cases want : m.IsWanted
    · exact ⟨.saved m.size, can, want, rfl⟩
    · exact ⟨.blocked, can, want⟩
  · exact ⟨.rests, can⟩

/-- And only one. -/
theorem Metadata.has_one_end {m : Metadata} {e e' : End} (h : m.Ends e) (h' : m.Ends e') : e = e' := by
  cases e <;> cases e' <;> simp_all [Metadata.Ends]

/-- Of each version some metadata is saved: the rules don't refuse everything. -/
theorem some_metadata_is_saved (v1 v2 : Prop) (known : v1 ∨ v2) :
    Metadata.Ends ⟨v1, v2, v1, v2, 8, True, 1024, 1⟩ (.saved 1024) :=
  ⟨⟨known.imp (fun h => ⟨h, h⟩) (fun h => ⟨h, h⟩), by simp, by simp⟩, ⟨by simp, by simp, trivial⟩, rfl⟩

end MetadataRules

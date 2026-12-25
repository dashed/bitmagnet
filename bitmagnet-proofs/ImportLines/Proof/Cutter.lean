module
public import ImportLines.Translated
public import ImportLines.Proof.Cut
/-! The code beside the text that it has seen so far. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_import_lines

/-- The bytes of the code as the numbers of the specification. -/
def numbers (bytes : List U8) : List Nat := bytes.map (·.val)

def Line.means : Line → Import.Line
  | .Whole bytes => .whole (numbers bytes.val)
  | .TooLong => .tooLong

namespace Cutter

/-- Gives the Rust code one byte after the other, and collects the lines that come out. -/
def pushAll (c : Cutter) : List U8 → Result (List Line × Cutter)
  | [] => ok ([], c)
  | byte :: bytes => do
    let (line, c) ← c.push byte
    let (lines, c) ← c.pushAll bytes
    ok (line.toList ++ lines, c)

/-- `rest` is the line that has not ended. -/
structure Holds (longest : Usize) (c : Cutter) (rest : List Nat) : Prop where
  limit : c.longest = longest
  held : numbers c.held.val = rest.take longest.val
  long : c.is_too_long = decide (longest.val < rest.length)

variable {longest : Usize} {c : Cutter} {rest : List Nat}

theorem Holds.length (h : Holds longest c rest) : c.held.val.length = min longest.val rest.length := by
  simpa [numbers] using congrArg List.length h.held

theorem new_spec (longest : Usize) : Cutter.new longest ⦃ c => Holds longest c [] ⦄ := by
  unfold Cutter.new
  exact (spec_ok _).2 ⟨rfl, by simp [numbers], by simp⟩

theorem line_spec (h : Holds longest c rest) :
    c.line ⦃ line => line.means = Import.Line.of longest.val rest ⦄ := by
  unfold Cutter.line
  by_cases long : longest.val < rest.length
  · simp [h.long, long, Line.means, Import.Line.of]
  · have short : rest.length ≤ longest.val := by omega
    simp [h.long, long, Line.means, Import.Line.of, h.held, List.take_of_length_le short, short]

theorem push_spec (h : Holds longest c rest) (byte : U8) :
    c.push byte ⦃ out => if byte.val = Import.newline
      then out.1.map Line.means = some (.of longest.val rest) ∧ Holds longest out.2 []
      else out.1 = none ∧ Holds longest out.2 (rest ++ [byte.val]) ⦄ := by
  unfold Cutter.push
  by_cases ends : byte = 10#u8
  · have ends' : byte.val = Import.newline := by rw [ends]; rfl
    simp only [ends, ite_true]
    apply spec_bind (new_spec c.longest)
    intro next empty
    simp only [core.mem.replace]
    apply spec_bind (line_spec h)
    intro line means
    refine (spec_ok _).2 ?_
    rw [← ends, ite_eq_left ends']
    exact ⟨by simp [means], h.limit ▸ empty⟩
  · have ends' : byte.val ≠ Import.newline := fun eq => ends (by
      have : byte.val = 10 := eq
      scalar_tac)
    simp only [ends, ite_false, ite_eq_right ends']
    have length := h.length
    by_cases room : alloc.vec.Vec.len c.held < c.longest
    · have room' : rest.length < longest.val := by
        have := h.limit
        subst this
        have : c.held.val.length < c.longest.val := by scalar_tac
        omega
      simp only [room, ite_true]
      apply spec_bind (alloc.vec.Vec.push_spec c.held byte (by scalar_tac))
      intro held eq
      refine (spec_ok _).2 ⟨rfl, h.limit, ?_, ?_⟩
      · have := h.held
        rw [List.take_of_length_le (by omega)] at this
        simp only [eq, numbers, List.map_append, List.map_cons, List.map_nil]
        rw [List.take_of_length_le (by simp; omega)]
        exact congrArg (· ++ [byte.val]) this
      · simp only [h.long, List.length_append, List.length_singleton]
        congr 1
        exact propext ⟨by omega, by omega⟩
    · have full : longest.val ≤ rest.length := by
        have := h.limit
        subst this
        have : ¬ c.held.val.length < c.longest.val := by scalar_tac
        omega
      simp only [room, ite_false]
      refine (spec_ok _).2 ⟨rfl, h.limit, ?_, ?_⟩
      · rw [List.take_append_of_le_length full]
        exact h.held
      · simp only [List.length_append, List.length_singleton]
        exact (decide_eq_true (by omega)).symm

theorem end_spec (h : Holds longest c rest) :
    c.end ⦃ line => line.map Line.means = Import.Line.last longest.val rest ⦄ := by
  unfold Cutter.end
  by_cases long : longest.val < rest.length
  · have more : rest ≠ [] := by rintro rfl; simp at long
    simp only [h.long, long, decide_true, ite_true]
    apply spec_bind (line_spec h)
    intro line means
    exact (spec_ok _).2 (by simp [means, Import.Line.last, more])
  · have length := h.length
    simp only [h.long, long, decide_false, Bool.false_eq_true, ite_false]
    apply spec_bind (alloc.vec.Vec.is_empty.spec c.held)
    intro isEmpty said
    by_cases empty : rest = []
    · subst empty
      have : isEmpty = true := by
        rw [said]
        show c.held.val.length = 0
        simpa using length
      simp [this, Import.Line.last]
    · have : isEmpty = false := by
        rw [← Bool.not_eq_true, said]
        have := List.length_pos_iff.2 empty
        show c.held.val.length ≠ 0
        omega
      simp only [this, Bool.false_eq_true, ite_false]
      apply spec_bind (line_spec h)
      intro line means
      exact (spec_ok _).2 (by simp [means, Import.Line.last, empty])

/-- Wherever the code is in a text, the next bytes bring out the lines that they end. -/
theorem pushAll_spec {text : List Nat} {lines : List (List Nat)} (bytes : List U8)
    (cut : Import.IsCut text lines rest) (h : Holds longest c rest) :
    c.pushAll bytes ⦃ out => ∃ more rest, Import.IsCut (text ++ numbers bytes) (lines ++ more) rest ∧
      out.1.map Line.means = more.map (.of longest.val) ∧ Holds longest out.2 rest ⦄ := by
  induction bytes generalizing c text lines rest with
  | nil => exact (spec_ok _).2 ⟨[], rest, by simpa [numbers] using cut, rfl, h⟩
  | cons byte bytes ih =>
    unfold pushAll
    apply spec_bind (push_spec h byte)
    rintro ⟨line, c'⟩ said
    have all : text ++ numbers (byte :: bytes) = text ++ [byte.val] ++ numbers bytes := by simp [numbers]
    rw [all]
    by_cases ends : byte.val = Import.newline
    · rw [ite_eq_left ends] at said
      apply spec_bind (ih (ends ▸ cut.ended) said.2)
      rintro ⟨out, c''⟩ ⟨more, rest', cut', eq, h'⟩
      refine (spec_ok _).2 ⟨rest :: more, rest', by simpa using cut', ?_, h'⟩
      obtain ⟨line, rfl, means⟩ := Option.map_eq_some_iff.1 said.1
      simpa [means] using eq
    · rw [ite_eq_right ends] at said
      apply spec_bind (ih (cut.other ends) said.2)
      rintro ⟨out, c''⟩ ⟨more, rest', cut', eq, h'⟩
      refine (spec_ok _).2 ⟨more, rest', cut', ?_, h'⟩
      simpa [show line = none from said.1] using eq

end Cutter

end bitmagnet_import_lines

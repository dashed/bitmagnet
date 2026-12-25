module
public import ImportLines.Proof.Cutter
/-!
# The code cuts a text into its lines

`bitmagnet_import_lines` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`. `numbers` and `means`
only read the bytes and the lines of the code. A text has any length, and a line too.
-/

@[expose] public section

namespace Bitmagnet.Import

/-- **There is one way to cut a text into lines.** So what follows is about the lines of the text, whatever they
are. -/
theorem every_text_has_one_cut (text : List Nat) :
    ∃! cut : List (List Nat) × List Nat, IsCut text cut.1 cut.2 := by
  obtain ⟨lines, rest, cut⟩ := exists_cut text
  refine ⟨(lines, rest), cut, ?_⟩
  rintro ⟨lines', rest'⟩ other
  obtain ⟨rfl, rfl⟩ := other.unique cut
  rfl

end Bitmagnet.Import

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_import_lines

open Cutter

private theorem regroup {α β γ δ : Type} (x : Result α) (f : α → Result β) (g : α → β → γ) (h : γ → Result δ) :
    ((x >>= fun a => f a >>= fun b => ok (g a b)) >>= h) = x >>= fun a => f a >>= fun b => h (g a b) := by
  simp only [bind_assoc_eq, bind_tc_ok]

/-- Calls the Rust code for a whole text. -/
def cutAll (longest : Usize) (bytes : List U8) : Result (List Line) := do
  let c ← Cutter.new longest
  let (lines, c) ← c.pushAll bytes
  let last ← c.end
  ok (lines ++ last.toList)

/-- **Each line of a text comes out once, in order, as it is or as one that is too long.** What comes after the last
newline is a line too, unless it is empty. -/
theorem the_lines_are_those_of_the_text (longest : Usize) (bytes : List U8) :
    cutAll longest bytes ⦃ out => ∀ lines rest, Import.IsCut (numbers bytes) lines rest →
      out.map Line.means = lines.map (.of longest.val) ++ (Import.Line.last longest.val rest).toList ⦄ := by
  unfold cutAll
  apply spec_bind (new_spec longest)
  intro c h
  apply spec_bind (pushAll_spec bytes .empty h)
  rintro ⟨out, c'⟩ ⟨more, rest', cut', eq, h'⟩
  apply spec_bind (end_spec h')
  intro last means
  refine (spec_ok _).2 fun lines rest cut => ?_
  obtain ⟨rfl, rfl⟩ := cut.unique (by simpa using cut')
  rw [List.map_append, eq, ← means]
  cases last <;> rfl

/-- **A line comes out as soon as its newline is there,** and nothing comes out before. -/
theorem a_line_comes_out_with_its_newline (longest : Usize) (bytes : List U8) :
    (do let c ← Cutter.new longest; c.pushAll bytes) ⦃ out => ∀ lines rest, Import.IsCut (numbers bytes) lines rest →
      out.1.map Line.means = lines.map (.of longest.val) ⦄ := by
  apply spec_bind (new_spec longest)
  intro c h
  refine spec_mono (pushAll_spec bytes .empty h) ?_
  rintro ⟨out, c'⟩ ⟨more, rest', cut', eq, _⟩ lines rest cut
  obtain ⟨rfl, rfl⟩ := cut.unique (by simpa using cut')
  exact eq

/-- **No more is held than the limit,** whatever has come so far. -/
theorem no_more_is_held_than_the_limit (longest : Usize) (bytes : List U8) :
    (do let c ← Cutter.new longest; c.pushAll bytes) ⦃ out => out.2.held.val.length ≤ longest.val ⦄ := by
  apply spec_bind (new_spec longest)
  intro c h
  refine spec_mono (pushAll_spec bytes .empty h) ?_
  rintro ⟨out, c'⟩ ⟨more, rest', _, _, h'⟩
  exact h'.length ▸ Nat.min_le_left ..

/-- **Where a piece of the text ends doesn't matter:** two pieces give the lines that they give together. -/
theorem where_a_piece_ends_does_not_matter (c : Cutter) (first second : List U8) :
    c.pushAll (first ++ second) = (do
      let (lines, c) ← c.pushAll first
      let (more, c) ← c.pushAll second
      ok (lines ++ more, c)) := by
  change _ = c.pushAll first >>= fun one => one.2.pushAll second >>= fun other => ok (one.1 ++ other.1, other.2)
  induction first generalizing c with
  | nil =>
    change c.pushAll second = ok (([] : List Line), c) >>= fun one => one.2.pushAll second >>= fun other =>
      ok (one.1 ++ other.1, other.2)
    rw [bind_tc_ok]
    exact (bind_pure (c.pushAll second)).symm
  | cons byte first ih =>
    refine .trans ?_ (regroup (c.push byte) (fun one => one.2.pushAll first)
      (fun one more => (one.1.toList ++ more.1, more.2)) _).symm
    change (c.push byte >>= fun one => one.2.pushAll (first ++ second) >>= fun more =>
      ok (one.1.toList ++ more.1, more.2)) = _
    simp only [ih, bind_assoc_eq, bind_tc_ok, List.append_assoc]

end bitmagnet_import_lines

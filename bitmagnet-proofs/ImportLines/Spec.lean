module
/-!
# What the lines of a text are

Written without the code. A text is a list of bytes of any length, as numbers.
-/

@[expose] public section

namespace Bitmagnet.Import

/-- The byte that ends a line. -/
def newline : Nat := 10

/-- `text` is these `lines`, each with a newline after it, and then `rest`, which has none. -/
structure IsCut (text : List Nat) (lines : List (List Nat)) (rest : List Nat) : Prop where
  whole : text = lines.flatMap (· ++ [newline]) ++ rest
  lines_have_none : ∀ line ∈ lines, newline ∉ line
  rest_has_none : newline ∉ rest

/-- What the importer gets for a line. -/
inductive Line where
  | whole (bytes : List Nat)
  | tooLong
deriving DecidableEq, Repr

/-- A line goes through as it is, or not at all. -/
def Line.of (longest : Nat) (bytes : List Nat) : Line :=
  if bytes.length ≤ longest then .whole bytes else .tooLong

/-- At the end of a text, what comes after its last newline is a line too, unless it is empty. -/
def Line.last (longest : Nat) (rest : List Nat) : Option Line :=
  if rest = [] then none else some (.of longest rest)

end Bitmagnet.Import

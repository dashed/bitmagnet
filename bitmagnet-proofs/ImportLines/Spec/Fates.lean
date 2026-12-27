module
/-!
# What has become of the lines

Written without the code. An import is the list of what has become of each line so far.
-/

@[expose] public section

namespace Bitmagnet.Import

inductive Fate where
  /-- There is nothing to save: it is empty, or the import begins after it. -/
  | nothing
  | waits
  | saved
  | refused
  | unknown
deriving DecidableEq, Repr

/-- The first `n` lines that wait get this fate. -/
def settle (fate : Fate) : Nat → List Fate → List Fate
  | 0, lines => lines
  | _, [] => []
  | n + 1, .waits :: lines => fate :: settle fate n lines
  | n + 1, line :: lines => line :: settle fate (n + 1) lines

/-- Nobody can say of these that they need not be sent again. -/
def Fate.isOpen : Fate → Bool
  | .waits | .unknown => true
  | .nothing | .saved | .refused => false

/-- The number of the first open line, or of the next one if there is none. The first line is line 1. -/
def goesOnFrom (lines : List Fate) : Nat := lines.findIdx Fate.isOpen + 1

end Bitmagnet.Import

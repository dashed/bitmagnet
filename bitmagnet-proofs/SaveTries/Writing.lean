module
public import SaveTries.Translated
public import SaveTries.Spec
/-!
# A batch while it is saved

`SavesInParts::save` in `save_in_parts.rs` of `bitmagnet-db` has the batch and the clock. It asks the translated code
after each try and does what that says. It is not translated. This is what it does with the items: `current` and
`open` are its variables of the same name, only that the next part is the first here and the last there.

**What this assumes of `SavesInParts::save`:**

- It says how the last try went, once, and asks whether the database can save something else exactly if the
  answer is `Step::Ask`.
- It cuts the current part after the `first` items that the answer names.
- It tells whoever saves how a part has ended before it tries the next one, and all items of a part end the same way.
-/

@[expose] public section

open Aeneas Aeneas.Std Result

namespace bitmagnet_save_tries

/-- The answer of the code for one of the specification. -/
def code : Bitmagnet.SaveTries.Answer → Answer
  | .saved => .Saved
  | .busy => .Busy
  | .rejected => .Rejected
  | .tooMuch => .TooMuch
  | .failed => .Failed
  | .unknown => .Unknown

/-- What an end of the code is in the specification. -/
def End.means : End → Bitmagnet.SaveTries.End
  | .Saved => .saved
  | .Rejected => .rejected
  | .TooSlow => .tooSlow
  | .Unknown => .unknown

structure Writing (α : Type) where
  /-- What has ended, in that order. -/
  ended : List (α × End) := []
  current : List α
  «open» : List (List α) := []
  /-- `none` once `SavesInParts::save` has returned. -/
  trying : Option Trying
  /-- Each try with the items that it had, the last one first. Only the theorems need it. -/
  log : List (List α × Bitmagnet.SaveTries.Try) := []

variable {α : Type}

/-- What the code says after a try. -/
def Trying.after (trying : Trying) (now : Bitmagnet.SaveTries.Try) : Result Next := do
  let step ← trying.answered (code now.answer)
  match step with
  | .Go next => ok next
  | .Ask asking => asking.answered now.canSave

/-- One try, and what follows. -/
def Writing.turn (w : Writing α) (now : Bitmagnet.SaveTries.Try) : Result (Writing α) :=
  match w.trying with
  | none => ok w
  | some trying => do
    let log := (w.current, now) :: w.log
    let next ← trying.after now
    match next with
    | .Again trying _ => ok { w with trying := some trying, log }
    | .Halve trying first => ok { w with
        current := w.current.take first.val
        «open» := w.current.drop first.val :: w.open
        trying := some trying, log }
    | .Ended how next =>
      let ended := w.ended ++ w.current.map (·, how)
      match next, w.open with
      | some trying, part :: rest => ok { ended, current := part, «open» := rest, trying := some trying, log }
      /- It returns if one of the two says that nothing is left. What the other one still has would be lost. -/
      | _, rest => ok { ended, current := [], «open» := rest, trying := none, log }

def Writing.turns (w : Writing α) : List Bitmagnet.SaveTries.Try → Result (Writing α)
  | [] => ok w
  | now :: later => do
    let w ← w.turn now
    w.turns later

/-- A batch of so many items, and how each try went. -/
def write (items : List α) (many : U64) (twice : Bool) (tries : List Bitmagnet.SaveTries.Try) :
    Result (Writing α) := do
  let trying ← Trying.new many twice
  Writing.turns { current := items, trying := some trying } tries

end bitmagnet_save_tries

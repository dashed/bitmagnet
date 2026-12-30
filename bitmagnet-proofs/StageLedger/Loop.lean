module
public import StageLedger.Proof.Office
public import StageLedger.Translated
/-!
# What can happen to a stage whose loop does what `next` says

The loop asks `turn` for `next` and the deadline guard, does what it says, and asks again. Beside it, the task of each
batch calls the books when it likes. `Office.Goes` has every order in which that can happen, and all of it is
about the translated code: each answer is one that `next` gives, and each call is made.

**What this assumes of the loop**, which is in `stage.rs` of `bitmagnet-dht-crawler` and not translated:

- It makes the call that belongs to the answer, and no other. While it waits, it makes the call for what has
  happened.
- It hears that a task has ended only after the task has given its batch back to `end`.
- It polls its deadline only on a wait with the guard set and reports it when ready.
-/

@[expose] public section

open Aeneas Aeneas.Std Result

namespace bitmagnet_stage_ledger

/-- The batch that a call is about. Its task makes the call. All others are calls of the loop. -/
def Call.batch : Call → Option Nat
  | .find b => some b
  | .handOn b _ => some b
  | .leave b _ _ => some b
  | .pass b => some b
  | .act b => some b
  | .hasActed b => some b
  | .holdBack b => some b
  | .goOn b => some b
  | .onlyHandsOn b => some b
  | .finish b _ => some b
  | _ => none

namespace Office

/-- Whether the loop can make this call after `next` has said `n`. -/
def Allows (o : Office) (n : Next) : Call → Prop
  | .start => n = .Start
  | .close => n = .Close
  /- An item comes out of the queue. -/
  | .take => ∃ w, n = .Wait w ∧ w.is_for_an_item = ok true
  /- The queue is closed and empty. -/
  | .nobodySends => ∃ w, n = .Wait w ∧ w.is_for_an_item = ok true
  /- The batch that fills up has waited long enough. -/
  | .isDue => ∃ w, n = .Wait w ∧ w.is_until_due = ok true
  /- A task ends. More tasks than batches are there exactly if the batch of one has ended. -/
  | .taskEnded _ => ∃ w, n = .Wait w ∧ w.is_for_a_task = ok true ∧ o.entries.length < o.ledger.tasks.val
  /- A wait allows the deadline when the books say to listen for it. -/
  | .timeIsUp => ∃ w, n = .Wait w ∧ o.ledger.turn = ok (n, true)
  | _ => False

/-- The calls `calls`, the last one first, can lead from `first` to `o`. -/
inductive Goes (first : Office) : List Call → Office → Prop where
  | new : Goes first [] first
  /-- The loop does what `next` says. -/
  | loop {calls o n c answer o'} : Goes first calls o → o.ledger.next = ok n → o.Allows n c →
      o.call c = ok (answer, o') → Goes first (c :: calls) o'
  /-- The task of a batch calls the books. -/
  | task {calls o b c answer o'} : Goes first calls o → c.batch = some b → o.call c = ok (answer, o') →
      Goes first (c :: calls) o'

end Office

/-! How often something has happened. -/

def Call.isOfLoop (c : Call) : Bool := c.batch.isNone

def Call.isTake : Call → Bool
  | .take => true
  | _ => false

def Call.isStart : Call → Bool
  | .start => true
  | _ => false

def Call.isJoin : Call → Bool
  | .taskEnded _ => true
  | _ => false

/-- What the loop has done. -/
def turns (calls : List Call) : Nat := calls.countP Call.isOfLoop
/-- The items that came out of the queue. -/
def items (calls : List Call) : Nat := calls.countP Call.isTake
/-- The batches that went to work, each in a task. -/
def starts (calls : List Call) : Nat := calls.countP Call.isStart
/-- The tasks of which the loop has heard that they ended. -/
def joins (calls : List Call) : Nat := calls.countP Call.isJoin

end bitmagnet_stage_ledger

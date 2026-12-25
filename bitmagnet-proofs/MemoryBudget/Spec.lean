module
public import Mathlib.Algebra.BigOperators.Group.Finset.Basic
/-!
# What the memory budget promises

Written without the code. Here every part that was ever made is there by itself, with what it has and what it waits
for. The code only has the sum, and at most two numbers of parts that wait. `Promises.lean` proves that it answers as
if it knew all of them.
-/

@[expose] public section

namespace Bitmagnet.Memory

open Finset

/-- All in the same unit, such as bytes. -/
structure Limits where
  /-- For all parts together. -/
  all : Nat
  /-- How much all may have together after a large part has grown. -/
  growing : Nat
  /-- For each of them. -/
  part : Nat
  /-- Up to here a part is not a large one. -/
  small : Nat

/-- The parts have the numbers from 1 on, in the order in which they were made. -/
structure State where
  parts : Nat := 0
  /-- How much each of them has. -/
  has : Nat → Nat := fun _ => 0
  /-- How much each of them waits for, if it has something already. -/
  waitsFor : Nat → Option Nat := fun _ => none

/-- What is called. -/
inductive Call where
  /-- A new part, with nothing in it. -/
  | part
  /-- This part is to have so much. It gives everything back with 0. -/
  | take (number size : Nat)
  /-- Whoever has this part waits no more. -/
  | stopsWaiting (number : Nat)

/-- What the caller is told. -/
inductive Reply where
  | made (number : Nat)
  | taken
  /-- There is no room now, but the part can wait for it. -/
  | waits
  /-- There is no room, and the part can't wait for it. -/
  | noRoom
  /-- No part ever gets so much. -/
  | neverFits
  | done
  deriving DecidableEq

namespace State

variable (l : Limits) (s : State)

/-- What all parts have together. -/
def sum : Nat := ∑ n ∈ range (s.parts + 1), s.has n

/-- What all others have together. -/
def others (number : Nat) : Nat := ∑ n ∈ (range (s.parts + 1)).erase number, s.has n

/-- How much all may have together if one part gets so much. -/
def limitFor (size : Nat) : Nat := if size ≤ l.small then l.all else l.growing

/-- Whether a part can have so much now. It can always have less than before. -/
def fits (number size : Nat) : Prop :=
  size ≤ s.has number ∨ size ≤ l.part ∧ s.others number + size ≤ limitFor l size

/-- Whether another part, which has something already, waits for as much: both for little, or both for much. -/
def anotherWaits (number size : Nat) : Prop :=
  ∃ n ≠ number, ∃ other, s.waitsFor n = some other ∧ (other ≤ l.small ↔ size ≤ l.small)

/-- Which replies are right. -/
def allows : Call → Reply → Prop
  | .part, r => r = .made (s.parts + 1)
  | .take number size, .taken => s.fits l number size
  | .take number size, .neverFits => s.has number < size ∧ l.part < size
  | .take number size, .waits =>
    ¬ s.fits l number size ∧ size ≤ l.part ∧ (s.has number = 0 ∨ ¬ s.anotherWaits l number size)
  | .take number size, .noRoom =>
    ¬ s.fits l number size ∧ size ≤ l.part ∧ s.has number ≠ 0 ∧ s.anotherWaits l number size
  | .take .., _ => False
  | .stopsWaiting _, r => r = .done

/-- The parts after a call that was told this. -/
def after : Call → Reply → State
  | .part, _ => { s with parts := s.parts + 1 }
  | .take number size, .taken =>
    { s with has := Function.update s.has number size, waitsFor := Function.update s.waitsFor number none }
  | .take number size, .waits =>
    if s.has number = 0 then s else { s with waitsFor := Function.update s.waitsFor number (some size) }
  | .stopsWaiting number, _ => { s with waitsFor := Function.update s.waitsFor number none }
  | _, _ => s

/-- Whether a call is about a part that was made. -/
def knows : Call → Prop
  | .part => True
  | .take number _ => 1 ≤ number ∧ number ≤ s.parts
  | .stopsWaiting number => 1 ≤ number ∧ number ≤ s.parts

/-- Whether these replies are right for these calls, one after the other. -/
def allowsAll (s : State) : List Call → List Reply → Prop
  | [], [] => True
  | c :: cs, r :: rs => s.knows c ∧ s.allows l c r ∧ allowsAll (s.after c r) cs rs
  | _, _ => False

/-- The parts after all of them. -/
def afterAll (s : State) : List Call → List Reply → State
  | c :: cs, r :: rs => afterAll (s.after c r) cs rs
  | _, _ => s

end State

end Bitmagnet.Memory

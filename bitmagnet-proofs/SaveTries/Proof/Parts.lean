module

public import SaveTries.Proof.Histories
public import SaveTries.Proof.Pending

/-!
# Finished and unfinished parts

Count the decisions that the translated retry loop made, including those
before a stop. A single unanswered write may have several parts waiting
behind it. A retry in backoff can have no write in flight.

Read the used part of the retry stack in the order that the caller will
visit it. Each part carries one flag for all of its items.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.SaveTries (Try Batch)

namespace bitmagnet_save_tries.Parts

variable {α : Type} {v u w : Writing α} {ts : List Try}

/-- The current part, if any, followed by the deferred parts in order. -/
def waiting (v : Writing α) : List (List α) :=
  match v.trying with
  | none => v.open
  | some _ => v.current :: v.open

def halves : Next → Bool
  | .Halve .. => true
  | _ => false

def finishes : Next → Bool
  | .Ended .. => true
  | _ => false

/-- Record only choices returned by the translated code. Stop counting
when the caller gets to the end, even if further replies were supplied. -/
def choices (v : Writing α) : List Try → Option (List Next)
  | [] => some []
  | a :: rest =>
    match v.trying with
    | none => choices v rest
    | some t =>
      match (t.after a).match, (v.turn a).match with
      | .ok n, .ok u => (choices u rest).map (n :: ·)
      | _, _ => none

private theorem turn_counts {a : Try} {t : Trying} {n : Next}
    (ht : v.trying = some t) (hn : t.after a = ok n) (hu : v.turn a = ok u) :
    (waiting v).length + (halves n).toNat = (waiting u).length + (finishes n).toNat := by
  simp only [Writing.turn, ht] at hu
  obtain ⟨x, hx, hu⟩ := bind_ok hu
  cases ok_inj (hn.symm.trans hx)
  cases n with
  | Again _ _ => cases ok_inj hu; simp [waiting, ht, halves, finishes]
  | Halve _ _ => cases ok_inj hu; simp [waiting, ht, halves, finishes]
  | Ended how next =>
    simp only at hu
    split at hu <;> (cases ok_inj hu; simp [waiting, ht, halves, finishes])
    rename_i heq _
    rw [heq]
    rfl

theorem balance (h : v.turns ts = ok w) :
    ∃ ns, choices v ts = some ns ∧
      (waiting v).length + ns.countP halves = (waiting w).length + ns.countP finishes ∧
      v.log.length + ns.length = w.log.length := by
  induction ts generalizing v with
  | nil =>
    cases ok_inj h
    exact ⟨[], rfl, by simp, by simp⟩
  | cons a rest ih =>
    simp only [Writing.turns] at h
    obtain ⟨u, hu, hw⟩ := bind_ok h
    obtain ⟨ns, hs, balance, logged⟩ := ih hw
    cases ht : v.trying with
    | none =>
      simp only [Writing.turn, ht] at hu
      cases ok_inj hu
      exact ⟨ns, by simp [choices, ht, hs], balance, logged⟩
    | some t =>
      have first := hu
      simp only [Writing.turn, ht] at first
      obtain ⟨n, hn, _⟩ := bind_ok first
      refine ⟨n :: ns, by simp [choices, ht, hn, hu, hs], ?_⟩
      have step := turn_counts ht hn hu
      have length := congrArg List.length (turn_log ht hu)
      simp only [List.length_map, List.length_cons] at length
      simp only [List.countP_cons, List.length_cons]
      simp only [Bool.toNat, Bool.cond_eq_ite] at step
      constructor <;> omega

theorem ordered {twice : Bool} {b : Batch α} (h : v.Shows twice b) :
    waiting v = b.parts.map (·.items) := by
  have rest := h.left
  cases ht : v.trying <;> cases hp : b.parts <;> rw [ht, hp] at rest
  · simp [waiting, ht, rest.2]
  · exact rest.elim
  · exact rest.elim
  · simp [waiting, ht, rest.1, rest.2.1]

end bitmagnet_save_tries.Parts

namespace bitmagnet_save_tries.Stack

variable {α : Type} {twice : Bool} {w : Writing α}

/-- Count only the live entries of the Rust array, with the next part first. -/
def live : Option Trying → List (Nat × Bool)
  | none => []
  | some t =>
    (t.current.part.items.val, t.current.part.maybe_saved) ::
      (t.open.val.take t.are_open.val).reverse.map (fun q => (q.items.val, q.maybe_saved))

/-- Give each item the flag stored for its part. -/
def marks (xs : List (Nat × Bool)) : List Bool :=
  xs.flatMap (fun x => List.replicate x.1 x.2)

theorem cells {b : Batch α} (s : w.Shows twice b) :
    live w.trying = b.parts.map (fun p => (p.items.length, p.maybeSaved)) := by
  have invariant := s.left
  cases ht : w.trying with
  | none =>
    rw [ht] at invariant
    cases hp : b.parts with
    | nil => rfl
    | cons p rest => rw [hp] at invariant; exact invariant.elim
  | some t =>
    rw [ht] at invariant
    cases hp : b.parts with
    | nil => rw [hp] at invariant; exact invariant.elim
    | cons p rest =>
      rw [hp] at invariant
      obtain ⟨_, _, _, state⟩ := invariant
      simp only [live, List.map_cons, state.items, state.doubt, state.count, List.map_reverse]
      rw [state.waiting]
      simp only [waits, List.reverse_reverse]

theorem represents {b : Batch α} (s : w.Shows twice b) :
    (live w.trying).map Prod.fst = b.parts.map (fun p => p.items.length) ∧
    marks (live w.trying) = Bitmagnet.SaveTries.Pending.flags b.parts := by
  rw [cells s]
  simp [marks, Bitmagnet.SaveTries.Pending.flags, List.map_map, List.flatMap_map, Function.comp_def]

end bitmagnet_save_tries.Stack

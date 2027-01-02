module
public import LockOrder.Proof.Circle
public import LockOrder.Proof.Rank
/-!
# Refinement of `LockOrder.Spec` by `bitmagnet_lock_order`

Proves that the Aeneas-translated `bitmagnet_lock_order` crate refines the independent abstract
lock-order specification (`LockOrder.Spec`) instantiated on the canonical natural-number order `(· < ·)`:

1. `absLock` maps each concrete `Lock` variant to its canonical abstract position in `0..9`.
2. `lock_order_refines_spec` proves exact functional refinement: `Lock.may_wait_for` always succeeds
   and returns `decide (absLock a < absLock b)`, and `Lock.ALL` enumerates every lock kind at its
   exact abstract index.
3. `reachable_refines_spec` proves forward simulation of the multi-program transition system: every
   reachable state under `Lock.Before` simulates a reachable state of the abstract `Nat`-ordered
   specification via `absState`, preserves `Waits` in both directions, and reflects deadlock-freedom
   (`¬InACircle`) from the abstract specification back to the translated crate.
-/

@[expose] public section

open Aeneas Aeneas.Std Result
open LockOrder (Program Reachable Step Strict Waits InACircle)

namespace bitmagnet_lock_order

/-- Canonical abstract position of each lock kind, written independently of `Lock.rank`. -/
def absLock : Lock → Nat
  | .Claim => 0
  | .SourceNames => 1
  | .Torrents => 2
  | .Hints => 3
  | .Sources => 4
  | .Films => 5
  | .Deletions => 6
  | .Filter => 7
  | .Jobs => 8
  | .Settled => 9

/-- Left inverse of `absLock`, used to transport queue orderings across the abstraction. -/
def unabsLock : Nat → Lock
  | 0 => .Claim
  | 1 => .SourceNames
  | 2 => .Torrents
  | 3 => .Hints
  | 4 => .Sources
  | 5 => .Films
  | 6 => .Deletions
  | 7 => .Filter
  | 8 => .Jobs
  | _ => .Settled

/-- Lift `absLock` to a row lock, preserving its key. -/
def absRow {Key : Type} (l : LockOrder.Lock Lock Key) : LockOrder.Lock Nat Key :=
  ⟨absLock l.kind, l.key⟩

/-- Lift `absLock` to a single program's lock state. -/
def absProgram {Key : Type} (p : Program Lock Key) : Program Nat Key :=
  { held := p.held.map absRow
    place := p.place.map absLock
    asks := p.asks.map absRow }

/-- Lift `absLock` to all programs in the system. -/
def absState {Key P : Type} (s : P → Program Lock Key) : P → Program Nat Key :=
  fun p => absProgram (s p)

/-- Transport a concrete queue ordering to abstract row locks. -/
def absQueue {Key P : Type} (queue : LockOrder.Lock Lock Key → P → Nat) :
    LockOrder.Lock Nat Key → P → Nat :=
  fun l p => queue ⟨unabsLock l.kind, l.key⟩ p

private theorem unabsLock_absLock (a : Lock) : unabsLock (absLock a) = a := by
  cases a <;> rfl

private theorem absLock_injective {a b : Lock} (h : absLock a = absLock b) : a = b := by
  have := congrArg unabsLock h
  rwa [unabsLock_absLock, unabsLock_absLock] at this

private theorem absRow_injective {Key : Type} {a b : LockOrder.Lock Lock Key}
    (h : absRow a = absRow b) : a = b := by
  cases a; cases b
  simp only [absRow, LockOrder.Lock.mk.injEq] at h
  exact congrArg₂ LockOrder.Lock.mk (absLock_injective h.1) h.2

private theorem absQueue_absRow {Key P : Type} (queue : LockOrder.Lock Lock Key → P → Nat)
    (l : LockOrder.Lock Lock Key) (p : P) :
    absQueue queue (absRow l) p = queue l p := by
  cases l
  simp [absQueue, absRow, unabsLock_absLock]

private theorem rank_val_eq (a : Lock) : ∃ i : Std.U8, a.rank = ok i ∧ i.val = absLock a + 1 := by
  cases a <;> exact ⟨_, rfl, rfl⟩

/-- **Functional refinement of `bitmagnet_lock_order` to the abstract order on `Nat`:**
`Lock.may_wait_for` always succeeds and returns `decide (absLock a < absLock b)`, and `Lock.ALL`
places every lock kind at its exact abstract index. -/
theorem lock_order_refines_spec :
    (∀ a b : Lock, a.may_wait_for b = ok (decide (absLock a < absLock b))) ∧
    Lock.ALL.val.length = 10 ∧
    (∀ a : Lock, Lock.ALL.val[absLock a]? = some a) := by
  refine ⟨fun a b => ?_, ?_, fun a => ?_⟩
  · obtain ⟨i, ha, hi⟩ := rank_val_eq a
    obtain ⟨j, hb, hj⟩ := rank_val_eq b
    rw [Lock.may_wait_for_spec ha hb, hi, hj]
    simp
  · unfold Lock.ALL
    rfl
  · unfold Lock.ALL
    cases a <;> rfl

private theorem before_iff_absLock_lt (a b : Lock) :
    a.Before b ↔ absLock a < absLock b := by
  simp [Lock.Before, lock_order_refines_spec.1 a b]

private theorem upTo_refines {Key : Type} {l : LockOrder.Lock Lock Key} {here : Lock}
    (h : l.UpTo Lock.Before here) : (absRow l).UpTo (· < ·) (absLock here) := by
  rcases h with h | h
  · exact .inl (congrArg absLock h)
  · exact .inr ((before_iff_absLock_lt l.kind here).1 h)

private theorem step_refines {Key : Type} {less : Key → Key → Prop} {p p' : Program Lock Key}
    (step : Step Lock.Before less p p') :
    Step (· < ·) less (absProgram p) (absProgram p') := by
  cases step with
  | @ask kind keys idle later sorted =>
    have hstep := Step.ask (before := (· < ·)) (less := less) (p := absProgram p)
      (kind := absLock kind) (keys := keys)
      (by simp [absProgram, idle])
      (fun here hplace => by
        simp only [absProgram, Option.map_eq_some_iff] at hplace
        obtain ⟨k, hk, rfl⟩ := hplace
        exact (before_iff_absLock_lt k kind).1 (later k hk))
      sorted
    simpa [absProgram, List.map_map, Function.comp_def, absRow] using hstep
  | @get l rest asks =>
    have hstep := Step.get (before := (· < ·)) (less := less) (p := absProgram p)
      (l := absRow l) (rest := rest.map absRow) (by simp [absProgram, asks])
    simpa [absProgram] using hstep
  | @leaveOut l rest asks =>
    have hstep := Step.leaveOut (before := (· < ·)) (less := less) (p := absProgram p)
      (l := absRow l) (rest := rest.map absRow) (by simp [absProgram, asks])
    simpa [absProgram] using hstep
  | @take l place idle forward counts =>
    have hstep := Step.take (before := (· < ·)) (less := less) (p := absProgram p)
      (l := absRow l) (place := absLock place)
      (by simp [absProgram, idle])
      (fun here hplace => by
        simp only [absProgram, Option.map_eq_some_iff] at hplace
        obtain ⟨k, hk, rfl⟩ := hplace
        rcases forward k hk with rfl | hlt
        · exact .inl rfl
        · exact .inr ((before_iff_absLock_lt k place).1 hlt))
      (upTo_refines counts)
    simpa [absProgram] using hstep
  | @giveUp held place fewer counts =>
    have hstep := Step.giveUp (before := (· < ·)) (less := less) (p := absProgram p)
      (held := held.map absRow) (place := place.map absLock)
      (fun l' hl' => by
        obtain ⟨l, hl, rfl⟩ := List.mem_map.1 hl'
        exact List.mem_map.2 ⟨l, fewer l hl, rfl⟩)
      (fun l' hl' => by
        obtain ⟨l, hl, rfl⟩ := List.mem_map.1 hl'
        obtain ⟨here, hplace, hup⟩ := counts l hl
        exact ⟨absLock here, by simp [hplace], upTo_refines hup⟩)
    simpa [absProgram] using hstep

private theorem reachable_simulates {Key P : Type} {less : Key → Key → Prop}
    {s : P → Program Lock Key} (h : Reachable Lock.Before less s) :
    Reachable (· < ·) less (absState s) := by
  induction h with
  | start => exact .start
  | step p _ one others ih =>
    exact .step p ih (step_refines one) fun q hq => by simp [absState, others q hq]

private theorem next_absProgram {Key : Type} (p : Program Lock Key) :
    (absProgram p).next = p.next.map absRow := by
  cases ha : p.asks <;> simp [absProgram, Program.next, ha]

private theorem waits_iff_absState {Key P : Type} (queue : LockOrder.Lock Lock Key → P → Nat)
    (s : P → Program Lock Key) (p q : P) :
    Waits queue s p q ↔ Waits (absQueue queue) (absState s) p q := by
  constructor
  · rintro ⟨l, hp, hq | ⟨hq, hlt⟩⟩
    · refine ⟨absRow l, by simp [absState, next_absProgram, hp], .inl ?_⟩
      exact List.mem_map.2 ⟨l, hq, rfl⟩
    · refine ⟨absRow l, by simp [absState, next_absProgram, hp], .inr ⟨?_, ?_⟩⟩
      · simp [absState, next_absProgram, hq]
      · rwa [absQueue_absRow, absQueue_absRow]
  · rintro ⟨l', hp', hq' | ⟨hq', hlt⟩⟩
    · simp only [absState, next_absProgram, Option.map_eq_some_iff] at hp'
      obtain ⟨l, hp, rfl⟩ := hp'
      obtain ⟨l₂, hl₂, heq⟩ := List.mem_map.1 hq'
      have hsame : l₂ = l := absRow_injective heq
      exact ⟨l, hp, .inl (hsame ▸ hl₂)⟩
    · simp only [absState, next_absProgram, Option.map_eq_some_iff] at hp' hq'
      obtain ⟨l, hp, rfl⟩ := hp'
      obtain ⟨l₂, hq, heq⟩ := hq'
      have hsame : l₂ = l := absRow_injective heq
      rw [absQueue_absRow, absQueue_absRow] at hlt
      exact ⟨l, hp, .inr ⟨hsame ▸ hq, hlt⟩⟩

private theorem transGen_waits_refines {Key P : Type} (queue : LockOrder.Lock Lock Key → P → Nat)
    (s : P → Program Lock Key) {p q : P} (h : Relation.TransGen (Waits queue s) p q) :
    Relation.TransGen (Waits (absQueue queue) (absState s)) p q := by
  induction h with
  | single w => exact .single ((waits_iff_absState queue s _ _).1 w)
  | tail _ w ih => exact .tail ih ((waits_iff_absState queue s _ _).1 w)

private theorem inACircle_refines {Key P : Type} (queue : LockOrder.Lock Lock Key → P → Nat)
    (s : P → Program Lock Key) {p : P} (h : InACircle queue s p) :
    InACircle (absQueue queue) (absState s) p :=
  transGen_waits_refines queue s h

private theorem nat_lt_strict : Strict (· < · : Nat → Nat → Prop) where
  irrefl := Nat.lt_irrefl
  trans := Nat.lt_trans

/-- **Transition-system refinement of `LockOrder.Spec`:**
Under the abstraction `absState`, every reachable multi-program state using the translated
`bitmagnet_lock_order` crate simulates a reachable state of the abstract `Nat`-ordered
specification, preserves the `Waits` relation in both directions, and inherits deadlock-freedom
(`¬InACircle`) from the abstract specification. -/
theorem reachable_refines_spec {Key P : Type} {less : Key → Key → Prop}
    (keys : Strict less) {s : P → Program Lock Key} (h : Reachable Lock.Before less s)
    (queue : LockOrder.Lock Lock Key → P → Nat) :
    Reachable (· < ·) less (absState s) ∧
    (∀ p q, Waits queue s p q ↔ Waits (absQueue queue) (absState s) p q) ∧
    (∀ p, ¬InACircle queue s p) := by
  have habs := reachable_simulates h
  refine ⟨habs, waits_iff_absState queue s, fun p hcircle => ?_⟩
  exact habs.no_circle nat_lt_strict keys (inACircle_refines queue s hcircle)

end bitmagnet_lock_order

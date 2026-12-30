module
public import StageLedger.Proof.Office
/-! An interval in the books of a stage, starting even while a batch is at work. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.Stage Bitmagnet.Stage.Stage

namespace bitmagnet_stage_ledger.Interval

/-- Only new arrivals can increase the length. Only items still filling or at work can move. -/
private structure Advances (s t : Stage) : Prop where
  arrival : s.items.length ≤ t.items.length
  rejected : s.queueDropped ≤ t.queueDropped
  fixed : ∀ p : Item → Bool, p .filling = false → (∀ b, p (.atWork b) = false) →
    s.items.countP p ≤ t.items.countP p

private theorem stays {p : Item → Bool} {a b : Item} {l : List Item} {n : Nat}
    (old : p a = false) (enough : n ≤ l.count a) :
    l.countP p ≤ (move a b n l).countP p := by
  have eq := countP_move (a := a) (b := b) p l n enough
  simp [old] at eq
  rw [eq]
  exact Nat.le_add_right _ _

private theorem staysAll {p : Item → Bool} {a b : Item} {l : List Item} (old : p a = false) :
    l.countP p ≤ (moveAll a b l).countP p :=
  stays old (Nat.le_refl _)

private theorem atStep (limit full : Nat) (s : Stage) (x : Step) :
    Advances s (s.step limit full x).2 := by
  constructor
  · cases x <;> simp only [step] <;> (repeat' split) <;> simp [Stage.put]
  · cases x <;> simp only [step] <;> (repeat' split) <;> simp [Stage.put]
  · intro p hf hw
    cases x <;> simp only [step] <;> (repeat' split) <;>
      first
      | exact Nat.le_refl _
      | exact staysAll hf
      | exact staysAll (hw _)
      | apply stays (hw _); omega
      | simp [hf]

private theorem advances (limit full : Nat) (s : Stage) (cs : List Step) :
    Advances s (Stage.run limit full s cs).2 := by
  induction cs generalizing s with
  | nil => exact ⟨le_rfl, le_rfl, fun _ _ _ => le_rfl⟩
  | cons c cs ih =>
    have u := atStep limit full s c
    have v := ih (s.step limit full c).2
    exact ⟨u.arrival.trans v.arrival, u.rejected.trans v.rejected,
      fun p hf hw => (u.fixed p hf hw).trans (v.fixed p hf hw)⟩

/-- The first coordinate counts attempts refused after closure, outside the count taken.
Every later coordinate records a disposition of an item taken by this stage. -/
def credits (n : Numbers) : List Nat :=
  n.queueDropped :: n.wentOn :: n.gaveUp :: n.dropped :: n.unsure :: n.failed :: n.unexplained ::
    (List.range reasons).map n.left

def busy (n : Numbers) := n.filling + n.atWork
def arrivals (n : Numbers) := n.taken + n.queueDropped

private theorem splitCounts (s : Stage) :
    arrivals s.numbers = busy s.numbers + (credits s.numbers).sum := by
  have items := (numbers_sum s).1
  have reasonsLeft := reasons_sum s
  simp only [arrivals, busy, credits, List.sum_cons]
  omega

private theorem stable {s t : Stage} (h : Advances s t) :
    List.Forall₂ (· ≤ ·) (credits s.numbers) (credits t.numbers) := by
  have one (i : Item) (hf : Item.filling ≠ i) (hw : ∀ b, Item.atWork b ≠ i) :
      s.items.count i ≤ t.items.count i := by
    simpa [List.count] using h.fixed (· == i) (by simp [hf]) (by intro b; simp [hw b])
  refine .cons h.rejected ?_
  refine .cons (one .wentOn (by simp) (by simp)) ?_
  refine .cons (one .gaveUp (by simp) (by simp)) ?_
  refine .cons (one .dropped (by simp) (by simp)) ?_
  refine .cons (one .unsure (by simp) (by simp)) ?_
  refine .cons (one .failed (by simp) (by simp)) ?_
  refine .cons (h.fixed Item.isUnexplained rfl (fun _ => rfl)) ?_
  generalize List.range reasons = rs
  induction rs with
  | nil => exact .nil
  | cons r rs ih =>
    refine .cons ?_ ih
    simp only [numbers]
    split
    · exact one (.left r) (by simp) (by simp)
    · exact le_rfl

/-- The sum of the increments, computed *after* comparing each coordinate. -/
def earned (xs ys : List Nat) := (List.zipWith (· - ·) ys xs).sum

private theorem sumDiff {xs ys : List Nat} (h : List.Forall₂ (· ≤ ·) xs ys) :
    xs.sum + earned xs ys = ys.sum := by
  unfold earned
  induction h with
  | nil => rfl
  | cons h _ ih => simp only [List.sum_cons, List.zipWith_cons_cons]; omega

/-- Counts of arrivals and ends can only grow. Items still in the books at the first reading
plus arrivals since then equal the new ends plus the items left at the second reading. -/
structure Checked (a b : Numbers) : Prop where
  admitted : a.taken ≤ b.taken
  kept : List.Forall₂ (· ≤ ·) (credits a) (credits b)
  equal : busy a + (arrivals b - arrivals a) = busy b + earned (credits a) (credits b)

private theorem account {s t : Stage} (h : Advances s t) : Checked s.numbers t.numbers := by
  have grow := stable h
  refine ⟨h.arrival, grow, ?_⟩
  have before := splitCounts s
  have after := splitCounts t
  have increase := sumDiff grow
  have increasing : arrivals s.numbers ≤ arrivals t.numbers := Nat.add_le_add h.arrival h.rejected
  omega

theorem checked (limit full : Nat) (s : Stage) (cs : List Step) :
    Checked s.numbers (Stage.run limit full s cs).2.numbers :=
  account (advances limit full s cs)

/-- Two snapshots of a single owner, taken after a prefix and after its continuation. -/
structure Window where
  limit : U64
  width : U64
  prefixCalls : List Call
  more : List Call
  fits : prefixCalls.length + more.length ≤ U64.max

abbrev Pair := Numbers × Numbers

def measure (w : Window) : Result Pair := do
  let before ← do
    let t ← Ledger.with_limit w.limit w.width
    Office.calls { ledger := t } w.prefixCalls
  let after ← before.2.calls w.more
  ok (before.2.ledger.counts.shown, after.2.ledger.counts.shown)

theorem sizeGrowth (limit full : Nat) (s : Stage) (cs : List Step) :
    (Stage.run limit full s cs).2.size ≤ s.size + cs.length := by
  induction cs generalizing s with
  | nil => exact Nat.le_refl _
  | cons c cs ih =>
    have step := size_step (limit := limit) (full := full) s c
    apply (ih (s.step limit full c).2).trans
    rw [List.length_cons]; omega

/-- The expected readings, from the item-by-item specification alone. -/
def expected (w : Window) : Pair :=
  let s := (Stage.run w.limit.val w.width.val {} (w.prefixCalls.map Call.step)).2
  (s.numbers, (Stage.run w.limit.val w.width.val s (w.more.map Call.step)).2.numbers)

def readAll : List Window → Result (List Pair)
  | [] => ok []
  | w :: ws => do
    let row ← measure w
    let rows ← readAll ws
    ok (row :: rows)

def earlier (rows : List Pair) := (rows.map fun r => busy r.1).sum
def arrived (rows : List Pair) := (rows.map fun r => arrivals r.2 - arrivals r.1).sum
def later (rows : List Pair) := (rows.map fun r => busy r.2).sum
def finished (rows : List Pair) := (rows.map fun r => earned (credits r.1) (credits r.2)).sum

end bitmagnet_stage_ledger.Interval

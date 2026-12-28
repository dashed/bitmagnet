/-!
# Forward queues between crawler stages

The rank need not be unique. Adjacent steps must agree on their shared stage.
Ways back have deadlines and are listed separately from the forward queues.
-/

namespace Bitmagnet.Crawler.Queues

variable {Stage : Type}

/-- A nonempty path, of any finite length. -/
inductive Path (queues : List (Stage × Stage)) : Stage → Stage → Prop where
  | one {a b} : (a, b) ∈ queues → Path queues a b
  | next {a b c} : Path queues a b → (b, c) ∈ queues → Path queues a c

variable (queues : List (Stage × Stage)) (rank : Stage → Nat)

def forward : Bool := queues.all fun e => decide (rank e.1 < rank e.2)

theorem rises (checked : forward queues rank = true) {a b : Stage}
    (path : Path queues a b) : rank a < rank b := by
  have step {x y : Stage} (edge : (x, y) ∈ queues) : rank x < rank y :=
    of_decide_eq_true (List.all_eq_true.mp checked (x, y) edge)
  induction path with
  | one edge => exact step edge
  | next _ edge ih => exact Nat.lt_trans ih (step edge)

theorem no_circle (checked : forward queues rank = true) (start : Stage) :
    ¬ Path queues start start :=
  fun path => Nat.lt_irrefl _ (rises queues rank checked path)

variable (returns observed : List (Stage × Stage)) [DecidableEq Stage]

/-- The active edges include a tested return on a route from a to b.
    Before that return the source is reachable by forward steps alone. -/
def ViaReturn (active : List (Stage × Stage)) (a b : Stage) : Prop :=
  ∃ x y, (x, y) ∈ active ∧ (x, y) ∈ returns ∧ (x, y) ∈ observed ∧
    (a = x ∨ Path (active.filter fun e => decide (e ∈ queues)) a x) ∧ (y = b ∨ Path active y b)

def NeedsReturn : Prop :=
  ∀ active, (∀ e, e ∈ active → e ∈ queues ++ returns) →
    ∀ a, Path active a a → ViaReturn queues returns observed active a a

/-- The timer and sender require separate checks. -/
theorem uses_return (checked : forward queues rank = true)
    (covered : returns.all (fun e => decide (e ∈ observed)) = true) :
    NeedsReturn queues returns observed := by
  intro active allowed a loop
  let up := active.filter fun e => decide (e ∈ queues)
  have checkedUp : forward up rank = true :=
    List.all_eq_true.mpr fun e h =>
      List.all_eq_true.mp checked e (of_decide_eq_true (List.mem_filter.mp h).2)
  have step {e} (member : e ∈ active) : e ∈ up ∨ e ∈ returns ∧ e ∈ observed := by
    cases List.mem_append.mp (allowed e member) with
    | inl higher => exact .inl (List.mem_filter.mpr ⟨member, decide_eq_true higher⟩)
    | inr ret => exact .inr ⟨ret, of_decide_eq_true (List.all_eq_true.mp covered e ret)⟩
  have route {b} (path : Path active a b) :
      Path up a b ∨ ViaReturn queues returns observed active a b := by
    induction path with
    | @one b edge =>
      cases step edge with
      | inl up => exact .inl (.one up)
      | inr ret => exact .inr ⟨a, b, edge, ret.1, ret.2, .inl rfl, .inl rfl⟩
    | @next b c _ edge ih =>
      cases ih with
      | inl path =>
        cases step edge with
        | inl up => exact .inl (.next path up)
        | inr ret => exact .inr ⟨b, c, edge, ret.1, ret.2, .inr path, .inl rfl⟩
      | inr via =>
        obtain ⟨x, y, member, ret, seen, reach, tail⟩ := via
        refine .inr ⟨x, y, member, ret, seen, reach, .inr ?_⟩
        cases tail with
        | inl same => rw [same]; exact .one edge
        | inr suffix => exact .next suffix edge
  exact (route loop).resolve_left (no_circle up rank checkedUp a)

/-- The count returned to Rust requires both proofs for these lists. -/
def checkedLength (_ : ∀ start, ¬ Path queues start start)
    (_ : NeedsReturn queues returns observed) : Nat := queues.length + returns.length

end Bitmagnet.Crawler.Queues

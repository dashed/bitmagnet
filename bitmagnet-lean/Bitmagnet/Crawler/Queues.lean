/-!
# Forward queues between crawler stages

The rank need not be unique. Adjacent steps must agree on their shared stage.
Ways back have deadlines instead and do not belong in this list.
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

/-- The count returned to Rust requires a proof for this very list. -/
def checkedLength (_ : ∀ start, ¬ Path queues start start) : Nat := queues.length

end Bitmagnet.Crawler.Queues

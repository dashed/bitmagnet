module
public import SaveTries.Proof.Rule

/-!
# Each position in a batch that was saved in parts

A saved part can still have omissions. Keep them on the reply that supplied
them. A confirmed position can go on to the next stage. Nothing in this
file sends it there. The caller still has to report the actual positions
and omissions of each part. Distinct positions can carry equal values.

The torrent and source writers use different retry policies after an
unanswered attempt. The proofs take the same parameter as the retry rule.
-/

@[expose] public section

namespace Bitmagnet.SaveTries.Receipts

inductive Disposition where
  | confirmed | leftOut | rejected | tooSlow | unknown
deriving DecidableEq, Repr, BEq

def original : Disposition → End
  | .confirmed | .leftOut => .saved
  | .rejected => .rejected
  | .tooSlow => .tooSlow
  | .unknown => .unknown

/-- Ordinals the writer left out of this successful part. Other attempts
leave no new saved positions, regardless of this list. -/
structure Reply where
  attempt : Try
  omitted : List Nat

def charge (omitted : List Nat) (item : Nat × End) : Nat × Disposition :=
  (item.1, match item.2 with
    | .saved => if item.1 ∈ omitted then .leftOut else .confirmed
    | .rejected => .rejected
    | .tooSlow => .tooSlow
    | .unknown => .unknown)

def forget (c : Nat × Disposition) : Nat × End := (c.1, original c.2)

variable (twice : Bool)

/-- The status of a previously ended item cannot be changed by later replies. -/
theorem append_only (b : Batch Nat) (now : Try) :
    b.ended ++ (Batch.step twice b now).ended.drop b.ended.length =
      (Batch.step twice b now).ended := by
  rcases Batch.step_cases twice b now with ⟨_, e⟩ | ⟨p, rest, _, h⟩
  · rw [e]; simp
  · rcases h with ⟨_, _, e⟩ | ⟨_, e⟩ | ⟨_, _, e⟩ <;> rw [e] <;> simp

structure Record where
  batch : Batch Nat
  charges : List (Nat × Disposition) := []

def init (items : List Nat) : Record := {batch := Batch.new items}

def newly (s : Record) (r : Reply) : List (Nat × End) :=
  (Batch.step twice s.batch r.attempt).ended.drop s.batch.ended.length

def advance (s : Record) (r : Reply) : Record where
  batch := Batch.step twice s.batch r.attempt
  charges := s.charges ++ (newly twice s r).map (charge r.omitted)

def read (items : List Nat) (rs : List Reply) : Record :=
  rs.foldl (advance twice) (init items)

private theorem restores (left : List Nat) (a : Nat × End) : forget (charge left a) = a := by
  rcases a with ⟨key, how⟩
  cases how with
  | saved => by_cases omitted : key ∈ left <;> simp [forget, charge, original, omitted]
  | _ => rfl

/-- Each new confirmation is from a successful part and not among
that reply's omissions. A later omission cannot undo a prior result. -/
theorem confirmed (s : Record) (r : Reply) (i : Nat) :
    (i, Disposition.confirmed) ∈ (advance twice s r).charges ↔
      (i, Disposition.confirmed) ∈ s.charges ∨
      (i, End.saved) ∈ newly twice s r ∧ i ∉ r.omitted := by
  simp only [advance, List.mem_append, List.mem_map]
  apply or_congr_right
  constructor
  · rintro ⟨⟨k, how⟩, mem, eq⟩
    have same := congrArg Prod.fst eq
    change k = i at same
    subst k
    cases how <;> simp [charge] at eq
    refine ⟨mem, ?_⟩
    intro skipped
    simp [skipped] at eq
  · rintro ⟨mem, ok⟩
    exact ⟨(i, End.saved), mem, by simp [charge, ok]⟩

private theorem agrees (s : Record) (rs : List Reply)
    (start : s.charges.map forget = s.batch.ended) :
    let final := rs.foldl (advance twice) s
    final.batch = (rs.map Reply.attempt).foldl (Batch.step twice) s.batch ∧
    final.charges.map forget = final.batch.ended := by
  induction rs generalizing s with
  | nil => exact ⟨rfl, start⟩
  | cons r rs ih =>
    have step : (advance twice s r).charges.map forget = (advance twice s r).batch.ended := by
      have back : forget ∘ charge r.omitted = id := funext (restores _)
      simp only [advance, List.map_append, List.map_map, back, List.map_id, start, newly]
      exact append_only twice _ _
    exact ih _ step

/-- Projecting the more specific outcomes recovers the exact ordered
terminal list of the retry specification for any finite history. -/
theorem exact_reasons (items : List Nat) (rs : List Reply) :
    let out := read twice items rs
    out.batch = Batch.run twice items (rs.map Reply.attempt) ∧
    out.charges.map forget = out.batch.ended :=
  agrees twice (init items) rs rfl

def waiting (s : Record) : List Nat := s.batch.parts.flatMap Part.items

/-- Every input has exactly one position across terminal and unfinished
items. This equality also preserves duplicates and input order. -/
theorem partition (items : List Nat) (rs : List Reply) :
    (read twice items rs).charges.map Prod.fst ++ waiting (read twice items rs) = items := by
  obtain ⟨same, ends⟩ := exact_reasons twice items rs
  have all : (read twice items rs).batch.all = items := by
    rw [same]
    exact Batch.keeps_each_item twice _ _
  unfold Batch.all at all
  rw [← ends, List.map_map] at all
  exact all

/-- With distinct identifiers a charge is final and never pending. -/
theorem separate (items : List Nat) (rs : List Reply) (unique : items.Nodup) :
    let out := read twice items rs
    (out.charges.map Prod.fst).Nodup ∧ (waiting out).Nodup ∧
      ∀ i, i ∈ out.charges.map Prod.fst → i ∉ waiting out := by
  have only : ((read twice items rs).charges.map Prod.fst ++ waiting (read twice items rs)).Nodup := by
    rw [partition]
    exact unique
  obtain ⟨one, two, disjoint⟩ := List.nodup_append.mp only
  exact ⟨one, two, fun i h p => disjoint i h i p rfl⟩

/-- The selected results are precisely the confirmations, retaining offer order. -/
def eligible (s : Record) : List Nat :=
  (s.charges.filter (fun e => decide (e.2 = .confirmed))).map Prod.fst

theorem eligible_iff (s : Record) (i : Nat) :
    i ∈ eligible s ↔ (i, Disposition.confirmed) ∈ s.charges := by
  rw [eligible, List.mem_map]
  constructor
  · rintro ⟨⟨k, how⟩, seen, same⟩
    change k = i at same
    have mem := List.mem_filter.mp seen
    have ok : how = .confirmed := of_decide_eq_true mem.2
    subst k
    subst how
    exact mem.1
  · intro yes
    exact ⟨(i, .confirmed), List.mem_filter.mpr ⟨yes, decide_eq_true rfl⟩, rfl⟩

/-- Confirmed items are a subsequence of the original batch. With
distinct positions each is eligible to be handed on at most once. -/
theorem handoff_order (items : List Nat) (rs : List Reply) :
    List.Sublist (eligible (read twice items rs)) items ∧
      (items.Nodup → (eligible (read twice items rs)).Nodup) := by
  have within : List.Sublist (eligible (read twice items rs)) ((read twice items rs).charges.map Prod.fst) :=
    List.Sublist.map Prod.fst List.filter_sublist
  have good : List.Sublist (eligible (read twice items rs)) items := by
    have sub := List.sublist_append_of_sublist_left (l₂ := waiting (read twice items rs)) within
    rw [partition] at sub
    exact sub
  exact ⟨good, fun one => List.Nodup.sublist good one⟩

/-- The size of the still-owned suffix follows from the same ordering
theorem. The charges count items and do not count attempts. -/
theorem one_charge_per_position (items : List Nat) (rs : List Reply) :
    (read twice items rs).charges.length + (waiting (read twice items rs)).length = items.length := by
  simpa only [List.length_append, List.length_map] using congrArg List.length (partition twice items rs)

/-- A position belongs to the current part of a successful reply and the
writer did not list it among the omissions of that reply. -/
def includes (s : Record) (r : Reply) (i : Nat) : Prop :=
  r.attempt.answer = .saved ∧ i ∉ r.omitted ∧
    ∃ p tail, s.batch.parts = p :: tail ∧ i ∈ p.items

private theorem current (s : Record) (r : Reply) (i : Nat) :
    (i, End.saved) ∈ newly twice s r ↔ r.attempt.answer = .saved ∧
    ∃ p tail, s.batch.parts = p :: tail ∧ i ∈ p.items := by
  cases h : s.batch.parts with
  | nil => simp [newly, Batch.step, h]
  | cons p tail =>
    let asked := {p with past := r.attempt :: p.past}
    have good := Batch.saved_is_saved twice asked r.attempt
    cases next : asked.next twice r.attempt <;> rw [next] at good
    case again | halve =>
      have no : r.attempt.answer ≠ .saved := by simpa using good.symm
      dsimp [asked] at next
      simp [newly, Batch.step, h, next, no]
    case ends how =>
      have valid : how = .saved ↔ r.attempt.answer = .saved := by simpa using good
      dsimp [asked] at next
      simp [newly, Batch.step, h, next, List.mem_map, valid, and_comm]
      constructor
      · rintro ⟨_, ⟨rfl, saved⟩, mem⟩
        exact ⟨saved, mem⟩
      · rintro ⟨saved, mem⟩
        exact ⟨i, ⟨rfl, saved⟩, mem⟩

theorem eligible_step (s : Record) (r : Reply) (i : Nat) :
    i ∈ eligible (advance twice s r) ↔ i ∈ eligible s ∨ includes s r i := by
  rw [eligible_iff, eligible_iff, confirmed, current]
  simp only [includes, and_left_comm, and_comm]

/-- Every eligible item has a particular successful reply and was present
in that reply's part. Omission lists of unrelated replies have no effect. -/
def hasReply (s : Record) (rs : List Reply) (i : Nat) : Prop :=
  ∃ before r after, rs = before ++ r :: after ∧ includes (before.foldl (advance twice) s) r i

private theorem kept (s : Record) (rs : List Reply) (i : Nat) :
    i ∈ eligible (rs.foldl (advance twice) s) ↔ i ∈ eligible s ∨ hasReply twice s rs i := by
  induction rs generalizing s with
  | nil =>
    have never : ¬hasReply twice s [] i := by
      rintro ⟨pre, r, post, h, _⟩
      cases pre <;> simp at h
    simp [never]
  | cons r rs ih =>
    rw [List.foldl_cons, ih, eligible_step, or_assoc]
    apply or_congr_right
    constructor
    · rintro (now | ⟨pre, t, post, eq, ok⟩)
      · exact ⟨[], r, rs, rfl, now⟩
      · exact ⟨r :: pre, t, post, congrArg (r :: ·) eq, ok⟩
    · rintro ⟨pre, t, post, eq, ok⟩
      cases pre with
      | nil =>
        simp only [List.nil_append, List.cons.injEq] at eq
        exact .inl (eq.1.symm ▸ ok)
      | cons t' pre =>
        simp only [List.cons_append, List.cons.injEq] at eq
        rcases eq with ⟨rfl, e⟩
        exact .inr ⟨pre, t, post, e, ok⟩

theorem exact_eligibility (items : List Nat) (rs : List Reply) (i : Nat) :
    i ∈ eligible (read twice items rs) ↔ hasReply twice (init items) rs i := by
  rw [read, kept]
  simp [eligible, init]

/-- Relate the positions classified here to a caller that follows the
retry rule and keeps its remaining positions in order. -/
theorem match_progress (items : List Nat) (rs : List Reply)
    {α : Type} (means : α → End) (ended : List (Nat × α)) (current : List Nat) (later : List (List Nat))
    (exactEnds : ended.map (fun x => (x.1, means x.2)) =
      (Batch.run twice items (rs.map Reply.attempt)).ended)
    (accounts : ended.map Prod.fst ++ current ++ later.flatten = items) :
    let out := read twice items rs
    out.charges.map forget = ended.map (fun x => (x.1, means x.2)) ∧
    waiting out = current ++ later.flatten ∧
    List.Sublist (eligible out) items ∧
    (items.Nodup → (eligible out).Nodup) ∧
    ∀ i, i ∈ eligible out ↔ hasReply twice (init items) rs i := by
  obtain ⟨step, back⟩ := exact_reasons twice items rs
  rw [step, ← exactEnds] at back
  have ids := congrArg (List.map Prod.fst) back
  rw [List.map_map, List.map_map] at ids
  change (read twice items rs).charges.map Prod.fst = ended.map Prod.fst at ids
  have all := partition twice items rs
  rw [ids] at all
  rw [List.append_assoc] at accounts
  obtain ⟨order, once⟩ := handoff_order twice items rs
  exact ⟨back, List.append_cancel_left (all.trans accounts.symm), order, once,
    exact_eligibility twice items rs⟩

end Bitmagnet.SaveTries.Receipts

module
public import SaveTries.Proof.Histories
public import SaveTries.Proof.Parts
public import SaveTries.Proof.Pending
public import SaveTries.Proof.Keys
/-!
# What the code promises about a batch that is saved

Each theorem is about `write` in `Writing.lean`: the translated code beside what its caller does with the items. It
holds for every batch of fewer than 2^64 items, whatever is said about any number of tries.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet.SaveTries (Batch Try)

namespace bitmagnet_save_tries

variable {α : Type} {items : List α} {many : U64} {twice : Bool} {tries : List Try} {w : Writing α}

private theorem known (hm : many.val = items.length) (h : write items many twice tries = ok w) :
    w.Shows twice (Batch.run twice items tries) := by
  have := write_spec items many hm twice tries
  rw [h] at this; exact (spec_ok w).1 this

/-- **Nothing panics.** No sum overflows, and no part is written past the end of the array. -/
theorem nothing_panics (items : List α) (many : U64) (hm : many.val = items.length) (twice : Bool)
    (tries : List Try) : ∃ w, write items many twice tries = ok w :=
  let ⟨w, e, _⟩ := comes_back (write_spec items many hm twice tries); ⟨w, e⟩

/-- Count a split as replacing one part by two, a completion as consuming one,
and a retry as keeping the same part. The count includes parts still waiting,
even when the reply stream ends before the first write. -/
theorem the_parts_balance (hm : many.val = items.length) (h : write items many twice tries = ok w) :
    Parts.waiting w = (Batch.run twice items tries).parts.map (·.items) ∧
    ∃ (t : Trying) (ns : List Next), Trying.new many twice = ok t ∧
      Parts.choices { current := items, trying := some t } tries = some ns ∧
      ns.length = w.log.length ∧
      1 + ns.countP Parts.halves = (Parts.waiting w).length + ns.countP Parts.finishes := by
  refine ⟨Parts.ordered (known hm h), ?_⟩
  unfold write at h
  obtain ⟨t, ht, h⟩ := bind_ok h
  obtain ⟨ns, hs, bal, len⟩ := Parts.balance h
  exact ⟨t, ns, ht, hs, by simpa using len, by simpa [Parts.waiting] using bal⟩

/-- **The code does what the rule says.** The rule is in `Spec.lean`, with every item and every try by itself. -/
theorem it_follows_the_rule (hm : many.val = items.length) (h : write items many twice tries = ok w) :
    let b := Batch.run twice items tries
    w.ended.map (fun x => (x.1, x.2.means)) = b.ended ∧ (w.trying = none ↔ b.parts = []) := by
  have s := known hm h
  refine ⟨s.ended, ?_⟩
  have := s.left
  cases ht : w.trying <;> cases hp : (Batch.run twice items tries).parts <;> simp_all

/-- **Each item is there once, in its place.** It has ended, or it is in the current part or in one that waits. Once
the caller returns, all have ended. So the code and the caller's list of parts never disagree about whether
something is left: then the caller would return, and the rest would be lost. -/
theorem each_item_is_there_once (hm : many.val = items.length) (h : write items many twice tries = ok w) :
    w.ended.map (·.1) ++ w.current ++ w.open.flatten = items ∧
      (w.trying = none → w.ended.map (·.1) = items) := by
  have s := known hm h
  have keeps := Batch.keeps_each_item (α := α) twice items tries
  simp only at keeps
  have he : w.ended.map (·.1) = (Batch.run twice items tries).ended.map (·.1) := by
    rw [← s.ended, List.map_map]; rfl
  have left := s.left
  cases ht : w.trying with
  | none =>
    cases hp : (Batch.run twice items tries).parts with
    | nil =>
      rw [ht, hp] at left
      rw [hp] at keeps
      have : w.ended.map (·.1) = items := by rw [he]; simpa using keeps
      exact ⟨by rw [left.1, left.2, this]; simp, fun _ => this⟩
    | cons p rest => rw [ht, hp] at left; exact left.elim
  | some t =>
    refine ⟨?_, fun e => by cases e⟩
    cases hp : (Batch.run twice items tries).parts with
    | nil => rw [ht, hp] at left; exact left.elim
    | cons p rest =>
      rw [ht, hp] at left
      rw [hp] at keeps
      rw [he, left.1, left.2.1]
      simpa [List.flatMap] using keeps

open Bitmagnet.SaveTries in
/-- For any prefix of replies, projecting finished positions back to part
outcomes recovers what the translated decision and its caller report.
Unfinished positions remain in order. A position is eligible exactly
when a successful reply for its own part does not omit it. Eligible
positions occur in input order, at most once for distinct positions.
This assumes truthful omission lists and the caller in `Writing.lean`.
It does not show which rows actually committed. -/
theorem only_confirmed_items {items : List Nat} (replies : List Receipts.Reply)
    {w : Writing Nat} (hm : many.val = items.length)
    (h : write items many twice (replies.map Receipts.Reply.attempt) = ok w) :
    let out := Receipts.read twice items replies
    out.charges.map Receipts.forget = w.ended.map (fun x => (x.1, x.2.means)) ∧
    Receipts.waiting out = w.current ++ w.open.flatten ∧
    List.Sublist (Receipts.eligible out) items ∧
    (items.Nodup → (Receipts.eligible out).Nodup) ∧
    ∀ i, i ∈ Receipts.eligible out ↔ Receipts.hasReply twice (Receipts.init items) replies i :=
  Receipts.match_progress twice items replies bitmagnet_save_tries.End.means w.ended w.current w.open
    (it_follows_the_rule hm h).1 (each_item_is_there_once hm h).1

open Bitmagnet.SaveTries in
/-- The same retry history with real keys on the writer's replies.
For distinct submitted keys the ordered confirmations contain each key
at most once and exactly when it remains after the removals for its
own successful part. The difference in counts gives the number of
omitted positions. No assumption on the omission order, multiplicity
or membership. Assumes faithful keys, set operations and writer replies. -/
theorem the_keys_each_reply_confirms {α : Type} [DecidableEq α] (key : Nat → α)
    {items : List Nat} (rs : List (Keys.Reply α)) {w : Writing Nat}
    (hm : many.val = items.length) (distinct : (items.map key).Nodup)
    (h : write items many twice (rs.map Keys.Reply.attempt) = ok w) :
    let out := Receipts.read twice items (rs.map (Keys.positions key items))
    let released := (Receipts.eligible out).map key
    out.charges.map Receipts.forget = w.ended.map (fun x => (x.1, x.2.means)) ∧
    Receipts.waiting out = w.current ++ w.open.flatten ∧
    Keys.accounted twice key items ∧
    released.Sublist (items.map key) ∧ released.Nodup ∧
    ∀ k, k ∈ released ↔ Keys.released twice key items rs k := by
  obtain ⟨ended, waiting, ordered, _, eligible⟩ :=
    only_confirmed_items (rs.map (Keys.positions key items)) hm (twice := twice) (w := w)
      (by rw [List.map_map]; exact h)
  have order := ordered.map key
  refine ⟨ended, waiting, Keys.balance twice key items distinct, order,
    List.Nodup.sublist order distinct, fun k => ?_⟩
  rw [List.mem_map, ← Keys.same_keys]
  simp only [eligible]

private theorem waiting_items (hm : many.val = items.length) (h : write items many twice tries = ok w) :
    w.current ++ w.open.flatten = (Batch.run twice items tries).parts.flatMap (·.items) := by
  have s := known hm h
  have eq := (each_item_is_there_once hm h).1
  have kept := Batch.keeps_each_item (α := α) twice items tries
  simp only at kept
  rw [← s.ended, List.map_map] at kept
  rw [List.append_assoc] at eq
  exact List.append_cancel_left (eq.trans kept.symm)

/-- Each position still waiting in the current part or a deferred sibling
lies below the pending width exactly when a try containing its item lost
its reply. The width counts items still held, and the log is the caller's.
This does not establish whether an unanswered attempt committed. -/
theorem the_pending_prefix_is_exact (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many twice tries = ok w) :
    let k := Bitmagnet.SaveTries.Pending.width twice (Batch.new items) 0 tries
    let pending := w.current ++ w.open.flatten
    k ≤ pending.length ∧ ∀ i x, pending[i]? = some x →
      (i < k ↔ ∃ e ∈ w.log, x ∈ e.1 ∧ e.2.answer = .unknown) := by
  have s := known hm h
  rw [waiting_items hm h]
  exact Bitmagnet.SaveTries.Pending.positions (ts := tries) (twice := twice) once s.told

/-- Reading the live Rust cells gives the length and flag of each waiting
part, even an empty one. Expand these to one flag per waiting item. For any input the true flags form exactly the pending
prefix. With distinct inputs the caller's log also identifies the tries
that put each of these items in doubt. -/
theorem the_retry_stack_marks_each_position (hm : many.val = items.length)
    (h : write items many twice tries = ok w) :
    let remaining := w.current ++ w.open.flatten
    let flags := Stack.marks (Stack.live w.trying)
    let k := Bitmagnet.SaveTries.Pending.width twice (Batch.new items) 0 tries
    Stack.live w.trying = (Batch.run twice items tries).parts.map (fun p => (p.items.length, p.maybeSaved)) ∧
    (Stack.live w.trying).map Prod.fst = (Parts.waiting w).map List.length ∧
    flags.length = remaining.length ∧
    (∀ i : Nat, flags[i]? = some true ↔ i < k) ∧
    (items.Nodup → ∀ (i : Nat) (x : α), remaining[i]? = some x →
      (flags[i]? = some true ↔ ∃ e ∈ w.log, x ∈ e.1 ∧ e.2.answer = .unknown)) := by
  have s := known hm h
  obtain ⟨sizes, bits⟩ := Stack.represents s
  have fit (i : Nat) := Bitmagnet.SaveTries.Pending.agrees twice items tries i
  refine ⟨Stack.cells s, by rw [Parts.ordered s, List.map_map]; exact sizes, ?_, ?_, ?_⟩
  · rw [bits, waiting_items hm h]
    exact Bitmagnet.SaveTries.Pending.length_flags _
  · intro i
    rw [bits]
    exact fit i
  · intro once i x atItem
    rw [bits]
    exact (fit i).trans ((the_pending_prefix_is_exact hm once h).2 i x atItem)

private theorem on_reply {β γ : Type} {m : Result β} {f : β → Result γ} {x : β} {y : γ}
    (first : m = ok x) (second : f x = ok y) : (m >>= f) = ok y := by
  rw [first]
  exact (bind_tc_ok x f).trans second

private theorem append_turn {v u : Writing α} {now : Try}
    (steps : v.turns tries = ok w) (step : w.turn now = ok u) :
    v.turns (tries ++ [now]) = ok u := by
  induction tries generalizing v with
  | nil =>
    cases ok_inj (show (ok v : Result _) = ok w from steps)
    rw [List.nil_append, Writing.turns]
    exact on_reply step rfl
  | cons first later ih =>
    rw [Writing.turns] at steps
    obtain ⟨mid, ran, rest⟩ := bind_ok steps
    rw [List.cons_append, Writing.turns]
    exact on_reply ran (ih rest)

open Bitmagnet.SaveTries in
private theorem append_width (twice : Bool) (ts : List Try) (last : Try) (b : Batch α) (k : Nat) :
    Pending.width twice b k (ts ++ [last]) =
      Pending.advance twice (ts.foldl (Batch.step twice) b) (Pending.width twice b k ts) last := by
  induction ts generalizing b k with
  | nil => rfl
  | cons t ts ih => exact ih _ _

open Bitmagnet.SaveTries in
private theorem held_width {b : Batch α} (now : Try) {xs : List α} {more : List (List α)}
    (prior : xs :: more = b.parts.map (·.items))
    (still : xs :: more = (Batch.step twice b now).parts.map (·.items)) (k : Nat) :
    Pending.advance twice b k now = Pending.widen k xs.length now := by
  cases b with
  | mk ended parts =>
    cases parts with
    | nil => contradiction
    | cons p ps =>
      change xs :: more = p.items :: ps.map (·.items) at prior
      obtain ⟨eq, rest⟩ := List.cons.inj prior
      rw [eq]
      simp only [Pending.advance]
      cases h : (Pending.tried p now).next twice now with
      | again _ | halve => rfl
      | ends _ =>
        unfold Pending.tried at h
        have len := congrArg List.length still
        simp [Batch.step, h, rest] at len

/-- A write has answered. The database has yet to say whether it can save something else.
The translated decision already knows which outstanding items went without a reply, including
the ones in this attempt. A check in progress cannot settle a part. -/
theorem while_checking_availability (hm : many.val = items.length)
    (h : write items many twice tries = ok w) {t : Trying} (active : w.trying = some t)
    {answer : Bitmagnet.SaveTries.Answer} {a : Asking} (asks : t.answered (code answer) = ok (.Ask a)) :
    let remaining := w.current ++ w.open.flatten
    let flags := Stack.marks (Stack.live (some a.trying))
    (Stack.live (some a.trying)).map Prod.fst = (w.current :: w.open).map List.length ∧
    flags.length = remaining.length ∧
    (∀ i : Nat, flags[i]? = some true ↔ (Stack.marks (Stack.live w.trying))[i]? = some true ∨
      i < w.current.length ∧ answer = .unknown) ∧
    (items.Nodup → ∀ (i : Nat) (x : α), remaining[i]? = some x →
      (flags[i]? = some true ↔ (x ∈ w.current ∧ answer = .unknown) ∨
        ∃ e ∈ w.log, x ∈ e.1 ∧ e.2.answer = .unknown)) := by
  -- The negative availability answer leaves the stack in the state already stored in the question.
  let now : Try := ⟨answer, false⟩
  let same := { w with trying := some a.trying, log := (w.current, now) :: w.log }
  have check : t.after now = ok (.Again a.trying true) := by
    unfold Trying.after
    exact on_reply asks rfl
  have step : w.turn now = ok same := by
    simp only [Writing.turn, active]
    exact on_reply check rfl
  have ran : write items many twice (tries ++ [now]) = ok same := by
    unfold write at h ⊢
    obtain ⟨initial, started, steps⟩ := bind_ok h
    exact on_reply started (append_turn steps step)
  have prior := (the_parts_balance hm h).1
  simp only [Parts.waiting, active, Batch.run] at prior
  have still := (the_parts_balance hm ran).1
  simp only [Parts.waiting, same, Batch.run, List.foldl_append, List.foldl_cons, List.foldl_nil] at still
  obtain ⟨_, sizes, length, positions, members⟩ := the_retry_stack_marks_each_position hm ran
  obtain ⟨_, _, _, earlier, _⟩ := the_retry_stack_marks_each_position hm h
  refine ⟨sizes, length, ?_, ?_⟩
  · intro i
    rw [positions i, earlier i, append_width, held_width now prior still]
    by_cases lost : answer = .unknown
    · simp [Bitmagnet.SaveTries.Pending.widen, now, lost]
    · simp [Bitmagnet.SaveTries.Pending.widen, now, lost]
  intro once i x atItem
  exact (members once i x atItem).trans (by
    constructor
    · rintro ⟨e, inLog, contains, lost⟩
      rcases List.mem_cons.mp inLog with rfl | earlier
      · exact .inl ⟨contains, lost⟩
      · exact .inr ⟨e, earlier, contains, lost⟩
    · rintro (⟨contains, lost⟩ | ⟨e, earlier, contains, lost⟩)
      · exact ⟨(w.current, now), List.mem_cons_self, contains, lost⟩
      · exact ⟨e, List.mem_cons_of_mem _ earlier, contains, lost⟩)

/-- A nonzero pending prefix means exactly that some unfinished item was in a try with a lost reply.
The width is the caller's arithmetic in Lean. The log and the ended items come from the translated decisions. -/
theorem a_pending_item_was_in_an_unheard_try (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many twice tries = ok w) :
    0 < Bitmagnet.SaveTries.Pending.width twice (Batch.new items) 0 tries ↔
      ∃ x ∈ items, x ∉ w.ended.map Prod.fst ∧ ∃ e ∈ w.log, x ∈ e.1 ∧ e.2.answer = .unknown := by
  have s := known hm h
  have told := Bitmagnet.SaveTries.Pending.logged (ts := tries) (twice := twice) once s.told
  rw [← s.ended, List.map_map] at told
  exact told

/-- **What is said of an item agrees with the answers to all tries that had it.** No two items are the same.

- It ends as saved exactly if one of its tries has saved it.
- It ends as unknown only if one of them may have.
- It ends as refused or too slow only if none of them may have saved it, neither with others nor alone. -/
theorem what_it_says_agrees_with_the_answers (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many twice tries = ok w) {x : α} {how : End} (hx : (x, how) ∈ w.ended) :
    (how = .Saved ↔ ∃ e ∈ w.log, x ∈ e.1 ∧ e.2.answer = .saved) ∧
    (how = .Unknown → ∃ e ∈ w.log, x ∈ e.1 ∧ e.2.answer = .unknown) ∧
    (how = .Rejected ∨ how = .TooSlow → ∀ e ∈ w.log, x ∈ e.1 → e.2.answer ≠ .saved ∧ e.2.answer ≠ .unknown) := by
  have s := known hm h
  have all : (Batch.run twice items tries).all = items := Batch.keeps_each_item (α := α) twice items tries
  have tells := s.told (by rw [all]; exact once)
  have hx : (x, how.means) ∈ (Batch.run twice items tries).ended := by
    rw [← s.ended]; exact List.mem_map.2 ⟨_, hx, rfl⟩
  have t := tells.ended x how.means hx
  have saved : how = .Saved ↔ ∃ e ∈ w.log, x ∈ e.1 ∧ e.2.answer = .saved := by
    rw [← t.saved]; cases how <;> simp [End.means]
  refine ⟨saved, fun e => t.unknown (by rw [e]; rfl), fun e => ?_⟩
  have g := t.given_up (e.imp (fun e => by rw [e]; rfl) (fun e => by rw [e]; rfl))
  refine fun f hf hxf => ⟨fun a => ?_, g f hf hxf⟩
  have := saved.2 ⟨f, hf, hxf, a⟩
  rw [this] at e; simp at e

/-- **An item that is not saved was tried alone, and the database had a fair chance:** it has refused this item, or
could save something else right after. So no item is given up because of another one, or because the database could
not save anything. That holds after a lost reply as well. The exception is an item that may be saved and must not be
saved twice: it ends at once, with all others of its part. -/
theorem who_is_not_saved_was_tried_alone (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many twice tries = ok w) {x : α} {how : End} (hx : (x, how) ∈ w.ended) (no : how ≠ .Saved)
    (fine : how ≠ .Unknown ∨ twice = true) :
    ∃ e ∈ w.log, e.1 = [x] ∧ (e.2.answer = .rejected ∨ e.2.canSave = true) := by
  have s := known hm h
  have all : (Batch.run twice items tries).all = items := Batch.keeps_each_item (α := α) twice items tries
  have tells := s.told (by rw [all]; exact once)
  have hx : (x, how.means) ∈ (Batch.run twice items tries).ended := by
    rw [← s.ended]; exact List.mem_map.2 ⟨_, hx, rfl⟩
  exact (tells.ended x how.means hx).alone (by cases how <;> simp_all [End.means])
    (fine.imp (fun n => by cases how <;> simp_all [End.means]) id)

/-- **Nobody tries an item again after a try that has saved it**, and if it makes a difference whether an item is
saved twice, not even after one that may have. In the log the last try is the first, so `later` comes before
`earlier`. -/
theorem it_is_not_tried_again (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many twice tries = ok w) :
    w.log.Pairwise fun later earlier =>
      earlier.2.answer = .saved ∨ earlier.2.answer = .unknown ∧ twice = false → ∀ x ∈ later.1, x ∉ earlier.1 := by
  have s := known hm h
  have all : (Batch.run twice items tries).all = items := Batch.keeps_each_item (α := α) twice items tries
  exact (s.told (by rw [all]; exact once)).apart

/-- `did` records whether a try carried out the writer's operation on the part. For the crawler that operation
saves the eligible items and accounts for those left out. It can succeed with every item left out. The predicate
applies to the whole part and cannot say which rows were written. The writer accounts for those separately.
These assumptions about the answers of the writer are checked outside this proof. See `commit-outcome`,
`crawler-save` and `deleted-while-saved` in the assurance matrix. -/
structure Honest (did : List α × Try → Prop) (log : List (List α × Try)) : Prop where
  /-- A successful answer requires the operation to have taken effect. -/
  saved : ∀ e ∈ log, e.2.answer = .saved → did e
  /-- If the operation took effect, the writer can report success or uncertainty. -/
  told : ∀ e ∈ log, did e → e.2.answer = .saved ∨ e.2.answer = .unknown

/-- **The loop accounts for each item in a successful part.** An item that ends as saved belongs to a part
on which the operation took effect. Each item in such a part ends as saved or as unknown. -/
theorem what_it_says_is_true (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many twice tries = ok w) {did : List α × Try → Prop} (honest : Honest did w.log)
    {x : α} {how : End} (hx : (x, how) ∈ w.ended) :
    (how = .Saved → ∃ e ∈ w.log, x ∈ e.1 ∧ did e) ∧
    ((∃ e ∈ w.log, x ∈ e.1 ∧ did e) → how = .Saved ∨ how = .Unknown) := by
  obtain ⟨saved, _, given_up⟩ := what_it_says_agrees_with_the_answers hm once h hx
  constructor
  · intro e
    obtain ⟨f, hf, hxf, a⟩ := saved.1 e
    exact ⟨f, hf, hxf, honest.saved f hf a⟩
  · rintro ⟨f, hf, hxf, d⟩
    have a := honest.told f hf d
    have no : ¬(how = .Rejected ∨ how = .TooSlow) := fun g =>
      a.elim (given_up g f hf hxf).1 (given_up g f hf hxf).2
    cases how
    · exact .inl rfl
    · exact absurd (.inl rfl) no
    · exact absurd (.inr rfl) no
    · exact .inr rfl

/-- **When a repeated save matters**, any two tries that took effect have disjoint items,
provided the writer's answers satisfy `Honest`. -/
theorem nothing_is_saved_twice (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many false tries = ok w) {did : List α × Try → Prop} (honest : Honest did w.log) :
    w.log.Pairwise fun later earlier => did later → did earlier → ∀ x ∈ later.1, x ∉ earlier.1 :=
  (it_is_not_tried_again hm once h).imp_of_mem fun _ he apart _ d =>
    apart ((honest.told _ he d).imp id fun a => ⟨a, rfl⟩)

/-- **It ends.** After so many tries that were not busy, and after which the database could save something else, no
part is left. A database that is busy, or can't save anything, for ever holds the batch for ever. That is meant so. -/
theorem it_ends (hm : many.val = items.length) (h : write items many twice tries = ok w)
    (enough : 3 * (2 * max 1 items.length - 1) ≤ tries.countP fun t => t.answer ≠ .busy ∧ t.canSave) :
    w.trying = none :=
  (it_follows_the_rule hm h).2.2 (Batch.ends (α := α) twice items tries enough)

/-- **The log has every try** that the caller made, in order, so the theorem above leaves none out. It makes none
after the batch has ended. -/
theorem the_log_has_every_try (_hm : many.val = items.length) (h : write items many twice tries = ok w) :
    ∃ made later, tries = made ++ later ∧ w.log.map (·.2) = made.reverse ∧ (later ≠ [] → w.trying = none) := by
  have go : ∀ (ts : List Try) (v : Writing α), v.turns ts = ok w → ∃ made later, ts = made ++ later ∧
      w.log.map (·.2) = made.reverse ++ v.log.map (·.2) ∧ (later ≠ [] → w.trying = none) := by
    intro ts
    induction ts with
    | nil =>
      intro v e
      cases (ok_inj e)
      exact ⟨[], [], rfl, rfl, fun h => absurd rfl h⟩
    | cons now ts ih =>
      intro v e
      cases ht : v.trying with
      | none =>
        have same : ∀ ts, v.turns ts = ok v := by
          intro ts
          induction ts with
          | nil => rfl
          | cons now ts ih =>
            have stays : v.turn now = ok v := by simp only [Writing.turn, ht]
            have : v.turns (now :: ts) ⦃ z => z = v ⦄ :=
              spec_bind (Pₘ := fun z => z = v) (by rw [stays]; exact (spec_ok v).2 rfl) fun z hz => by
                rw [hz, ih]; exact (spec_ok v).2 rfl
            obtain ⟨z, e, hz⟩ := comes_back this
            rw [e, hz]
        rw [same] at e
        cases (ok_inj e)
        exact ⟨[], now :: ts, rfl, rfl, fun _ => ht⟩
      | some t =>
        simp only [Writing.turns] at e
        obtain ⟨v', e1, e2⟩ := bind_ok e
        obtain ⟨made, later, h1, h2, h3⟩ := ih v' e2
        have log : v'.log.map (·.2) = now :: v.log.map (·.2) := turn_log ht e1
        exact ⟨now :: made, later, by rw [h1]; rfl, by rw [h2, log]; simp, h3⟩
  unfold write at h
  obtain ⟨t, _, h⟩ := bind_ok h
  obtain ⟨made, later, h1, h2, h3⟩ := go _ _ h
  exact ⟨made, later, h1, by simpa using h2, h3⟩

/-- **What can't be saved is given up**, and nothing holds the batch for ever because of it. If no try has saved an
item, or may have, it ends as refused or as too slow once the batch has ended. By `it_ends` that comes. -/
theorem what_no_try_saves_is_given_up (hm : many.val = items.length) (once : items.Nodup)
    (h : write items many twice tries = ok w) (ended : w.trying = none) {x : α} (hx : x ∈ items)
    (never : ∀ e ∈ w.log, x ∈ e.1 → e.2.answer ≠ .saved ∧ e.2.answer ≠ .unknown) :
    (x, .Rejected) ∈ w.ended ∨ (x, .TooSlow) ∈ w.ended := by
  have all := (each_item_is_there_once hm h).2 ended
  rw [← all] at hx
  obtain ⟨⟨y, how⟩, hy, rfl⟩ := List.mem_map.1 hx
  obtain ⟨saved, unknown, _⟩ := what_it_says_agrees_with_the_answers hm once h hy
  cases how
  · obtain ⟨e, he, hxe, a⟩ := saved.1 rfl
    exact absurd a (never e he hxe).1
  · exact .inl hy
  · exact .inr hy
  · obtain ⟨e, he, hxe, a⟩ := unknown rfl
    exact absurd a (never e he hxe).2

/-- So it goes after a lost reply, if it makes no difference whether an item is saved twice: nobody knows whether the
three are saved, so they are tried again. The database refuses `a`, first with the others and then alone. Nobody
knows how it is with `a`, and the others are saved. If it does make a difference, all three end at once. -/
theorem a_lost_reply_costs_no_other (a b c : α) (many : U64) (hm : many.val = 3) :
    (∃ w, write [a, b, c] many true [⟨.unknown, true⟩, ⟨.rejected, true⟩, ⟨.rejected, true⟩, ⟨.saved, true⟩] = ok w ∧
      w.ended.map (fun x => (x.1, x.2.means)) = [(a, .unknown), (b, .saved), (c, .saved)] ∧ w.trying = none) ∧
    ∃ w, write [a, b, c] many false [⟨.unknown, true⟩] = ok w ∧
      w.ended.map (fun x => (x.1, x.2.means)) = [(a, .unknown), (b, .unknown), (c, .unknown)] ∧ w.trying = none := by
  constructor
  · obtain ⟨w, h⟩ := nothing_panics [a, b, c] many hm true
      [⟨.unknown, true⟩, ⟨.rejected, true⟩, ⟨.rejected, true⟩, ⟨.saved, true⟩]
    have rule := it_follows_the_rule hm h
    refine ⟨w, h, rule.1.trans ?_, rule.2.2 ?_⟩ <;>
      simp [Batch.run, Batch.new, Batch.step, Bitmagnet.SaveTries.Part.next, Bitmagnet.SaveTries.Part.blamed,
        Bitmagnet.SaveTries.Part.halves, Bitmagnet.SaveTries.Part.givenUp, Bitmagnet.SaveTries.Part.failures,
        Bitmagnet.SaveTries.Part.maybeSaved, Bitmagnet.SaveTries.tries]
  · obtain ⟨w, h⟩ := nothing_panics [a, b, c] many hm false [⟨.unknown, true⟩]
    have rule := it_follows_the_rule hm h
    refine ⟨w, h, rule.1.trans ?_, rule.2.2 ?_⟩ <;>
      simp [Batch.run, Batch.new, Batch.step, Bitmagnet.SaveTries.Part.next, Bitmagnet.SaveTries.Part.maybeSaved]

/-- So it goes for one of three: the database refuses `a`, first with the others and then alone. It is given up, and
the others are saved. Meanwhile the database is busy once, which costs nothing. -/
theorem one_refused_item_costs_no_other (a b c : α) (many : U64) (hm : many.val = 3) :
    ∃ w, write [a, b, c] many twice [⟨.rejected, true⟩, ⟨.rejected, true⟩, ⟨.busy, false⟩, ⟨.saved, true⟩] = ok w ∧
      w.ended.map (fun x => (x.1, x.2.means)) = [(a, .rejected), (b, .saved), (c, .saved)] ∧ w.trying = none := by
  obtain ⟨w, h⟩ := nothing_panics [a, b, c] many hm twice
    [⟨.rejected, true⟩, ⟨.rejected, true⟩, ⟨.busy, false⟩, ⟨.saved, true⟩]
  have rule := it_follows_the_rule hm h
  refine ⟨w, h, rule.1.trans ?_, rule.2.2 ?_⟩ <;> cases twice <;>
    simp [Batch.run, Batch.new, Batch.step, Bitmagnet.SaveTries.Part.next, Bitmagnet.SaveTries.Part.blamed,
      Bitmagnet.SaveTries.Part.halves, Bitmagnet.SaveTries.Part.givenUp, Bitmagnet.SaveTries.Part.maybeSaved]

end bitmagnet_save_tries

module
public import SaveTries.Spec
/-! The promises of `Spec.lean`, about the rule there. Nothing here is about the code. -/

@[expose] public section

namespace Bitmagnet.SaveTries

theorem from_the_end {α : Type} {P : List α → Prop} (nil : P []) (add : ∀ l x, P l → P (l ++ [x])) (l : List α) :
    P l := by
  have h : ∀ r : List α, P r.reverse := by
    intro r
    induction r with
    | nil => exact nil
    | cons x r ih => rw [List.reverse_cons]; exact add _ _ ih
  rw [← l.reverse_reverse]; exact h _

/-- Whether the try counts against the part. -/
def Try.counts (t : Try) : Bool := t.answer ≠ .busy ∧ t.canSave

namespace Part

variable {α : Type} {p : Part α} {twice : Bool} {now : Try}

theorem failures_eq (p : Part α) : p.failures = p.past.countP Try.counts := by unfold failures; congr

theorem count_one (now : Try) (past : List Try) :
    (now :: past).countP Try.counts = past.countP Try.counts + now.counts.toNat := by
  rw [List.countP_cons]; cases now.counts <;> simp

theorem failures_after (p : Part α) (now : Try) :
    { p with past := now :: p.past }.failures = p.failures + now.counts.toNat := by
  rw [failures_eq, failures_eq]; exact count_one _ _

/-- How an item ends that is given up. -/
theorem given_up_cases (p : Part α) (why : End) :
    p.maybeSaved = true ∧ p.givenUp why = .ends .unknown ∨ p.maybeSaved = false ∧ p.givenUp why = .ends why := by
  unfold givenUp
  cases p.maybeSaved <;> simp

/-- Which line of the rule applies, and when. -/
inductive Line (p : Part α) (twice : Bool) (now : Try) : Next → Prop
  | saved (a : now.answer = .saved) : Line p twice now (.ends .saved)
  | once (a : now.answer ≠ .saved) (d : p.maybeSaved = true) (t : twice = false) : Line p twice now (.ends .unknown)
  | busy (a : now.answer = .busy) : Line p twice now (.again true)
  | refused (a : now.answer = .rejected) : Line p twice now p.blamed
  | tooMuch (a : now.answer = .tooMuch) (n : 1 < p.items.length) : Line p twice now .halve
  | cannot (a : now.answer ≠ .saved) (b : now.answer ≠ .busy) (c : now.canSave = false) : Line p twice now (.again true)
  | tooSlow (a : now.answer = .tooMuch) (n : p.items.length ≤ 1) (c : now.canSave = true) :
      Line p twice now (p.givenUp .tooSlow)
  | more (a : now.answer ≠ .saved) (c : now.canSave = true) (f : p.failures < tries) : Line p twice now (.again false)
  | enough (a : now.answer ≠ .saved) (c : now.canSave = true) : Line p twice now p.blamed

theorem line (p : Part α) (twice : Bool) (now : Try) : Line p twice now (p.next twice now) := by
  unfold next
  by_cases a : now.answer = .saved
  · rw [ite_eq_left a]; exact .saved a
  rw [ite_eq_right a]
  by_cases b : p.maybeSaved = true ∧ ¬twice = true
  · rw [ite_eq_left b]; exact .once a b.1 (Bool.eq_false_iff.2 b.2)
  rw [ite_eq_right b]
  by_cases c : now.answer = .busy
  · rw [ite_eq_left c]; exact .busy c
  rw [ite_eq_right c]
  by_cases d : now.answer = .rejected
  · rw [ite_eq_left d]; exact .refused d
  rw [ite_eq_right d]
  by_cases e : now.answer = .tooMuch ∧ 1 < p.items.length
  · rw [ite_eq_left e]; exact .tooMuch e.1 e.2
  rw [ite_eq_right e]
  by_cases f : ¬now.canSave = true
  · rw [ite_eq_left f]; exact .cannot a c (Bool.eq_false_iff.2 f)
  rw [ite_eq_right f]
  have f : now.canSave = true := by cases h : now.canSave with
    | true => rfl
    | false => exact absurd (by rw [h]; exact Bool.false_ne_true) f
  by_cases g : now.answer = .tooMuch
  · rw [ite_eq_left g]; exact .tooSlow g (Nat.le_of_not_lt fun n => e ⟨g, n⟩) f
  rw [ite_eq_right g]
  by_cases l : p.failures < tries
  · rw [ite_eq_left l]; exact .more a f l
  · rw [ite_eq_right l]; exact .enough a f

/-- The two ends of a part that is to blame. -/
theorem blamed_cases (p : Part α) :
    p.items.length ≤ 1 ∧ p.blamed = p.givenUp .rejected ∨ 1 < p.items.length ∧ p.blamed = .halve := by
  unfold blamed
  by_cases n : p.items.length ≤ 1
  · rw [ite_eq_left n]; exact .inl ⟨n, rfl⟩
  · rw [ite_eq_right n]; exact .inr ⟨Nat.lt_of_not_le n, rfl⟩

/-- What the rule says is one of these. -/
theorem what_follows (p : Part α) (twice : Bool) (now : Try) :
    (∃ b, p.next twice now = .again b ∧ (now.counts = false ∨ p.failures < tries)) ∨
    (p.next twice now = .halve ∧ 1 < p.items.length) ∨
    (p.next twice now = .ends .saved ∧ now.answer = .saved) ∨
    (p.next twice now = .ends .unknown ∧ p.maybeSaved = true ∧ twice = false ∧ now.answer ≠ .saved) ∨
    (∃ why, p.next twice now = p.givenUp why ∧ (why = .rejected ∨ why = .tooSlow) ∧ now.answer ≠ .saved ∧
      p.items.length ≤ 1 ∧ (now.answer = .rejected ∨ now.canSave = true)) := by
  have l := line p twice now
  generalize p.next twice now = n at l
  have fault (a : now.answer ≠ .saved) (c : now.answer = .rejected ∨ now.canSave = true) :
      (p.blamed = .halve ∧ 1 < p.items.length) ∨ ∃ why, p.blamed = p.givenUp why ∧ (why = .rejected ∨ why = .tooSlow) ∧
        now.answer ≠ .saved ∧ p.items.length ≤ 1 ∧ (now.answer = .rejected ∨ now.canSave = true) := by
    rcases blamed_cases p with ⟨n, h⟩ | ⟨n, h⟩
    · exact .inr ⟨.rejected, h, .inl rfl, a, n, c⟩
    · exact .inl ⟨h, n⟩
  cases l with
  | saved a => exact .inr (.inr (.inl ⟨rfl, a⟩))
  | once a d t => exact .inr (.inr (.inr (.inl ⟨rfl, d, t, a⟩)))
  | busy a => exact .inl ⟨true, rfl, .inl (by simp [Try.counts, a])⟩
  | cannot _ _ c => exact .inl ⟨true, rfl, .inl (by simp [Try.counts, c])⟩
  | more _ _ f => exact .inl ⟨false, rfl, .inr f⟩
  | tooMuch _ n => exact .inr (.inl ⟨rfl, n⟩)
  | tooSlow a n c => exact .inr (.inr (.inr (.inr ⟨.tooSlow, rfl, .inr rfl, (by rw [a]; intro e; cases e), n, .inr c⟩)))
  | refused a =>
    exact (fault (by rw [a]; intro e; cases e) (.inl a)).elim (fun h => .inr (.inl h)) fun h => .inr (.inr (.inr (.inr h)))
  | enough a c => exact (fault a (.inr c)).elim (fun h => .inr (.inl h)) fun h => .inr (.inr (.inr (.inr h)))

/-- If the part is tried again, the last try didn't count, or it may fail once more. -/
theorem again_open {b : Bool} (h : p.next twice now = .again b) : now.counts = false ∨ p.failures < tries := by
  rcases what_follows p twice now with ⟨_, _, o⟩ | ⟨e, _⟩ | ⟨e, _⟩ | ⟨e, _⟩ | ⟨why, e, _⟩
  · exact o
  · rw [h] at e; cases e
  · rw [h] at e; cases e
  · rw [h] at e; cases e
  · rw [h] at e; rcases given_up_cases p why with ⟨_, g⟩ | ⟨_, g⟩ <;> (rw [g] at e; cases e)

theorem again_left {b : Bool} (h : { p with past := now :: p.past }.next twice now = .again b)
    (o : p.failures < tries) : { p with past := now :: p.past }.failures < tries := by
  rcases again_open h with e | e
  · rw [failures_after, e]; exact o
  · exact e

theorem halve_len (h : p.next twice now = .halve) : 1 < p.items.length := by
  rcases what_follows p twice now with ⟨_, e, _⟩ | ⟨_, n⟩ | ⟨e, _⟩ | ⟨e, _⟩ | ⟨why, e, _⟩
  · rw [h] at e; cases e
  · exact n
  · rw [h] at e; cases e
  · rw [h] at e; cases e
  · rw [h] at e; rcases given_up_cases p why with ⟨_, g⟩ | ⟨_, g⟩ <;> (rw [g] at e; cases e)

/-- The three ways to end: saved; unknown, because it must not be saved twice; or given up. Then it is at most one
item, and the database has refused it, or could save something else. -/
theorem ends_cases {how : End} (h : p.next twice now = .ends how) :
    (how = .saved ∧ now.answer = .saved) ∨ now.answer ≠ .saved ∧
      ((how = .unknown ∧ p.maybeSaved = true) ∨ (p.maybeSaved = false ∧ (how = .rejected ∨ how = .tooSlow))) ∧
      ((how = .unknown ∧ twice = false) ∨
        (p.items.length ≤ 1 ∧ (now.answer = .rejected ∨ now.canSave = true))) := by
  rcases what_follows p twice now with ⟨_, e, _⟩ | ⟨e, _⟩ | ⟨e, a⟩ | ⟨e, d, t, a⟩ | ⟨why, e, w, a, n, c⟩ <;> rw [h] at e
  · cases e
  · cases e
  · cases e; exact .inl ⟨rfl, a⟩
  · cases e; exact .inr ⟨a, .inl ⟨rfl, d⟩, .inl ⟨rfl, t⟩⟩
  · rcases given_up_cases p why with ⟨d, g⟩ | ⟨d, g⟩ <;> (rw [g] at e; cases e)
    · exact .inr ⟨a, .inl ⟨rfl, d⟩, .inr ⟨n, c⟩⟩
    · exact .inr ⟨a, .inr ⟨d, w⟩, .inr ⟨n, c⟩⟩

end Part

namespace Batch

variable {α : Type}

theorem run_append (twice : Bool) (items : List α) (ts : List Try) (now : Try) :
    run twice items (ts ++ [now]) = step twice (run twice items ts) now := by
  simp [run, List.foldl_append]

/-- What one more try does. -/
theorem step_cases (twice : Bool) (b : Batch α) (now : Try) :
    (b.parts = [] ∧ step twice b now = b) ∨ ∃ p rest, b.parts = p :: rest ∧
      let p' : Part α := { p with past := now :: p.past }
      (∃ busy, p'.next twice now = .again busy ∧ step twice b now = { b with parts := p' :: rest }) ∨
      (p'.next twice now = .halve ∧ step twice b now = { b with parts := p'.halves ++ rest }) ∨
      (∃ how, p'.next twice now = .ends how ∧
        step twice b now = { ended := b.ended ++ p.items.map (·, how), parts := rest }) := by
  cases hp : b.parts with
  | nil => exact .inl ⟨rfl, by simp [step, hp]⟩
  | cons p rest =>
    refine .inr ⟨p, rest, rfl, ?_⟩
    simp only [step, hp]
    cases hn : Part.next { p with past := now :: p.past } twice now with
    | again busy => exact .inl ⟨busy, rfl, rfl⟩
    | halve => exact .inr (.inl ⟨rfl, rfl⟩)
    | ends how => exact .inr (.inr ⟨how, rfl, rfl⟩)

/-- All items of a batch, those that have ended first. -/
def all (b : Batch α) : List α := b.ended.map (·.1) ++ b.parts.flatMap (·.items)

theorem all_step (twice : Bool) (b : Batch α) (now : Try) : (step twice b now).all = b.all := by
  rcases step_cases twice b now with ⟨_, e⟩ | ⟨p, rest, hp, h⟩
  · rw [e]
  · simp only [all, hp]
    rcases h with ⟨_, _, e⟩ | ⟨_, e⟩ | ⟨how, _, e⟩ <;> rw [e]
    · simp only [List.flatMap_cons]
    · simp only [Part.halves, List.cons_append, List.nil_append, List.flatMap_cons]
      rw [← List.append_assoc (List.take _ _), List.take_append_drop]
    · simp only [List.flatMap_cons, List.map_append, List.map_map, List.append_assoc]
      rw [show p.items.map ((fun x : α × End => x.1) ∘ fun x => (x, how)) = p.items from List.map_id _]

theorem keeps_each_item : KeepsEachItem (α := α) := by
  intro twice items ts
  show (run twice items ts).all = items
  induction ts using from_the_end with
  | nil => simp [run, new, all]
  | add ts now ih => rw [run_append, all_step]; exact ih

theorem saved_is_saved : SavedIsSaved (α := α) := by
  intro twice p now
  constructor
  · intro h
    rcases Part.ends_cases h with ⟨_, a⟩ | ⟨_, ⟨e, _⟩ | ⟨_, e | e⟩, _⟩
    · exact a
    all_goals cases e
  · intro a
    unfold Part.next
    rw [ite_eq_left a]

theorem doubt_stays : DoubtStays (α := α) := by
  intro twice p now h
  constructor <;> intro e <;> rcases Part.ends_cases e with ⟨e, _⟩ | ⟨_, ⟨e, _⟩ | ⟨d, _⟩, _⟩
  all_goals first | cases e | (rw [h] at d; cases d)

theorem doubt_has_a_reason : DoubtHasAReason (α := α) := by
  intro twice p now h
  rcases Part.ends_cases h with ⟨e, _⟩ | ⟨_, ⟨_, d⟩ | ⟨_, e | e⟩, _⟩
  · cases e
  · exact d
  all_goals cases e

theorem doubt_ends_it : DoubtEndsIt (α := α) := by
  intro p now h
  unfold Part.next
  by_cases a : now.answer = .saved
  · rw [ite_eq_left a]; exact .inl rfl
  · rw [ite_eq_right a, ite_eq_left ⟨h, Bool.false_ne_true⟩]; exact .inr rfl

theorem only_one_is_given_up : OnlyOneIsGivenUp (α := α) := by
  intro twice p now how h
  rcases Part.ends_cases h with ⟨e, _⟩ | ⟨_, _, ⟨e, t⟩ | ⟨n, _⟩⟩
  · exact .inl e
  · exact .inr (.inl ⟨e, by rw [t]; exact Bool.false_ne_true⟩)
  · exact .inr (.inr n)

theorem nobody_is_blamed_for_the_database : NobodyIsBlamedForTheDatabase (α := α) := by
  intro twice p now how h
  rcases Part.ends_cases h with ⟨e, _⟩ | ⟨_, _, ⟨e, t⟩ | ⟨_, c⟩⟩
  · exact .inl e
  · exact .inr (.inl ⟨e, by rw [t]; exact Bool.false_ne_true⟩)
  · exact .inr (.inr c)

theorem busy_only_waits : BusyOnlyWaits (α := α) := by
  intro twice p now h hm
  unfold Part.next
  rw [ite_eq_right (by rw [h]; intro e; cases e), ite_eq_right (fun b => b.2 (hm b.1)), ite_eq_left h]

/-! ## It ends -/

/-- How many tries may count for so many items, and all that they are halved into. -/
def share (items : Nat) : Nat := tries * (2 * max 1 items - 1)

theorem share_pos (n : Nat) : 3 ≤ share n := by simp only [share, tries]; omega

theorem share_halved {n : Nat} (h : 1 < n) : share (n / 2) + share (n - n / 2) + 3 = share n := by
  have h1 : max 1 n = n := by omega
  have h2 : max 1 (n / 2) = n / 2 := by omega
  have h3 : max 1 (n - n / 2) = n - n / 2 := by omega
  simp only [share, tries, h1, h2, h3]
  omega

/-- How many of them are left. -/
def Part.left (p : Part α) : Nat := share p.items.length - p.failures

def left (b : Batch α) : Nat := (b.parts.map Part.left).sum

/-- Each part that is still there may fail once more. -/
def Open (b : Batch α) : Prop := ∀ p ∈ b.parts, p.failures < tries

theorem step_left (twice : Bool) (b : Batch α) (now : Try) (h : Open b) :
    Open (step twice b now) ∧ ((step twice b now).parts = [] ∨ left (step twice b now) + now.counts.toNat ≤ left b) := by
  rcases step_cases twice b now with ⟨e, e'⟩ | ⟨p, rest, hp, hn⟩
  · rw [e']; exact ⟨h, .inl e⟩
  · have hp' : p.failures < tries := h p (by rw [hp]; exact List.mem_cons_self)
    have hr : ∀ q ∈ rest, q.failures < tries := fun q hq => h q (by rw [hp]; exact List.mem_cons_of_mem _ hq)
    have hc := Bool.toNat_le now.counts
    have hl : left b = Part.left p + (rest.map Part.left).sum := by simp only [left, hp, List.map_cons, List.sum_cons]
    have pos := share_pos p.items.length
    have hp3 : p.failures < 3 := hp'
    rcases hn with ⟨_, hn, e⟩ | ⟨hn, e⟩ | ⟨how, hn, e⟩ <;> rw [e]
    · have f := Part.failures_after p now
      have o : p.failures + now.counts.toNat < 3 := by
        rcases Part.again_open hn with o | o
        · rw [o]; exact hp3
        · rw [← f]; exact o
      refine ⟨fun q hq => ?_, .inr ?_⟩
      · rcases List.mem_cons.1 hq with rfl | hq
        · rw [f]; exact o
        · exact hr q hq
      · rw [hl]
        simp only [left, List.map_cons, List.sum_cons, Part.left, f]
        omega
    · have n := Part.halve_len hn
      simp only at n
      have halves := share_halved n
      refine ⟨fun q hq => ?_, .inr ?_⟩
      · rcases List.mem_cons.1 hq with rfl | hq
        · exact Nat.zero_lt_succ _
        · rcases List.mem_cons.1 hq with rfl | hq
          · exact Nat.zero_lt_succ _
          · exact hr q hq
      · rw [hl]
        have l1 : (p.items.take (p.items.length / 2)).length = p.items.length / 2 := by
          rw [List.length_take]; omega
        have z : ∀ (items : List α) (before : List Try), ({ items, before } : Part α).failures = 0 := fun _ _ => rfl
        simp only [left, Part.halves, List.cons_append, List.nil_append, List.map_cons, List.sum_cons, Part.left, l1,
          List.length_drop, z]
        omega
    · refine ⟨hr, .inr ?_⟩
      rw [hl]
      simp only [left, Part.left]
      omega

theorem ends : Ends (α := α) := by
  intro twice items ts h
  have key : Open (run twice items ts) ∧ ((run twice items ts).parts = [] ∨
      left (run twice items ts) + ts.countP Try.counts ≤ share items.length) := by
    clear h
    induction ts using from_the_end with
    | nil =>
      refine ⟨fun q hq => ?_, .inr ?_⟩
      · cases List.mem_singleton.1 hq; exact Nat.zero_lt_succ _
      · have z : ({ items } : Part α).failures = 0 := rfl
        simp [run, new, left, Part.left, z]
    | add ts now ih =>
      rw [run_append]
      have hs := step_left twice (run twice items ts) now ih.1
      refine ⟨hs.1, ?_⟩
      rcases ih.2 with e | l
      · left
        rcases step_cases twice (run twice items ts) now with ⟨_, e'⟩ | ⟨p, rest, hp, _⟩
        · rw [e']; exact e
        · rw [e] at hp; cases hp
      · refine hs.2.imp id fun l' => ?_
        rw [List.countP_append]
        have : [now].countP Try.counts = now.counts.toNat := by
          rw [List.countP_singleton]; cases now.counts <;> rfl
        omega
  rcases key.2 with e | l
  · exact e
  · cases hp : (run twice items ts).parts with
    | nil => rfl
    | cons p rest =>
      have o := key.1 p (by rw [hp]; exact List.mem_cons_self)
      have e : ts.countP (fun t => t.answer ≠ .busy ∧ t.canSave) = ts.countP Try.counts := rfl
      rw [e] at h
      have h : share items.length ≤ ts.countP Try.counts := h
      have o : p.failures < 3 := o
      have pos := share_pos p.items.length
      simp only [left, hp, List.map_cons, List.sum_cons, Part.left] at l
      omega

/-! ## Few are open -/

/-- Each part that waits has at most half as many items as the one behind it may have. -/
def Small : List (Part α) → Prop
  | [] => True
  | p :: rest => p.items.length ≤ 2 ^ (63 - rest.length) ∧ Small rest

def Few : List (Part α) → Prop
  | [] => True
  | p :: rest => p.items.length < 2 ^ (64 - rest.length) ∧ rest.length ≤ 63 ∧ Small rest

theorem few_halve {p : Part α} {rest : List (Part α)} (h : Few (p :: rest)) (n : 1 < p.items.length) :
    Few (p.halves ++ rest) := by
  obtain ⟨h1, h2, h3⟩ := h
  have j : rest.length ≤ 62 := by
    rcases Nat.lt_or_ge 62 rest.length with j | j
    · have : rest.length = 63 := by omega
      rw [this] at h1; omega
    · exact j
  have two : 2 ^ (64 - rest.length) = 2 * 2 ^ (63 - rest.length) := by
    rw [show 64 - rest.length = (63 - rest.length) + 1 by omega, Nat.pow_succ, Nat.mul_comm]
  rw [two] at h1
  simp only [Part.halves, List.cons_append, List.nil_append]
  refine ⟨?_, by simp only [List.length_cons]; omega, ?_, h3⟩
  · simp only [List.length_take, List.length_cons]
    rw [show 64 - (rest.length + 1) = 63 - rest.length by omega]
    omega
  · simp only [List.length_drop]; omega

theorem few_next {p : Part α} : {rest : List (Part α)} → Few (p :: rest) → Few rest
  | [], _ => trivial
  | r :: rs, ⟨_, h2, h3⟩ => by
    simp only [List.length_cons] at h2
    exact ⟨Nat.lt_of_le_of_lt h3.1 (Nat.pow_lt_pow_right (by omega) (by omega)), by omega, h3.2⟩

theorem few_step (twice : Bool) (b : Batch α) (now : Try) (h : Few b.parts) : Few (step twice b now).parts := by
  rcases step_cases twice b now with ⟨_, e⟩ | ⟨p, rest, hp, hn⟩
  · rw [e]; exact h
  · rw [hp] at h
    rcases hn with ⟨_, _, e⟩ | ⟨hn, e⟩ | ⟨how, _, e⟩ <;> rw [e]
    · exact ⟨h.1, h.2.1, h.2.2⟩
    · exact few_halve (p := { p with past := now :: p.past }) ⟨h.1, h.2.1, h.2.2⟩ (Part.halve_len hn)
    · exact few_next h

theorem few_are_open : FewAreOpen (α := α) := by
  intro twice items ts h
  have : Few (run twice items ts).parts := by
    induction ts using from_the_end with
    | nil => exact ⟨h, by simp, trivial⟩
    | add ts now ih => rw [run_append]; exact few_step twice _ now ih
  cases hp : (run twice items ts).parts with
  | nil => simp
  | cons p rest => rw [hp] at this; have := this.2.1; simp only [List.length_cons]; omega

end Batch

end Bitmagnet.SaveTries

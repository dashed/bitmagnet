module
public import RoutingTree.Proof.Table
/-!
# The routing tree does what the abstract table does

`bitmagnet_routing_tree` is the Rust crate, translated by Aeneas. `f x ⦃ r => P r ⦄` says that the call `f x`
ends, without a panic and without an overflow, and that its result has the property `P`.
-/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open Bitmagnet

namespace bitmagnet_routing_tree

private theorem idOf_surjective (x : Dht.Id) : ∃ a, idOf a = x := by
  let byte : Fin 20 → U8 := fun k => ⟨x.extractLsb' (8 * (19 - k.val)) 8⟩
  have hl : (List.ofFn byte).length = (20#usize).val := by rw [List.length_ofFn]; rfl
  refine ⟨Std.Array.from _ hl, BitVec.eq_of_getMsbD_eq fun i hi => ?_⟩
  have e : ∀ h, ((Std.Array.from _ hl).val[i / 8]'h).bv = x.extractLsb' (8 * (19 - i / 8)) 8 := by
    simp only [Std.Array.from_val, List.getElem_ofFn]
    intro _; rfl
  rw [msb_idOf _ hi, e, BitVec.getMsbD_eq_getLsbD, BitVec.getMsbD_eq_getLsbD,
    BitVec.getLsbD_extractLsb']
  have h1 : i % 8 < 8 := by omega
  have h2 : 8 * (19 - i / 8) + (8 - 1 - i % 8) = 160 - 1 - i := by omega
  have h3 : 8 - 1 - i % 8 < 8 := by omega
  rw [h2]
  simp [h1, hi, h3]

/-- The 20 bytes of the code and the IDs of the specification are the same thing: each ID is spelled by
exactly one array. So what holds for every array here holds for every ID, and the other way round. -/
theorem each_id_has_its_bytes : Function.Bijective idOf :=
  ⟨fun _ _ => idOf_injective, idOf_surjective⟩

variable {V : Type}

/-- A call that changes a tree. -/
inductive Call (V : Type) where
  | put (a : RawId) (v : V)
  /-- To write another value to the place that `get_mut` gives. -/
  | change (a : RawId) (v : V)
  | drop (a : RawId)

namespace Call

def step : Call V → Dht.Step V
  | .put a v => .put (idOf a) v
  | .change a v => .change (idOf a) v
  | .drop a => .drop (idOf a)

/-- Calls the Rust code. -/
def run (t : RoutingTree V) : Call V → Result (Dht.Reply V × RoutingTree V)
  | .put a v => do
    let (x, t) ← t.put a v
    ok (.put (RoutingTree.answerOf x), t)
  | .change a v => do
    let (x, back) ← t.get_mut a
    ok (.change x, back (x.map fun _ => v))
  | .drop a => do
    let (x, t) ← t.drop a
    ok (.drop x, t)

def runAll (t : RoutingTree V) : List (Call V) → Result (List (Dht.Reply V) × RoutingTree V)
  | [] => ok ([], t)
  | c :: rest => do
    let (x, t) ← c.run t
    let (xs, t) ← runAll t rest
    ok (x :: xs, t)

end Call

open RoutingTree

private theorem call_spec {r : Dht.Rules} {t : RoutingTree V} {M} (h : Stands r t M) (c : Call V)
    (hc : M.ids.card < Usize.max) :
    c.run t ⦃ x => x.1 = (r.step M c.step).1 ∧ Stands r x.2 (r.step M c.step).2 ⦄ := by
  cases c with
  | put a v =>
    simp only [Call.run]
    apply spec_bind (put_spec h a v hc)
    rintro ⟨x, t'⟩ ⟨h1, h2, _⟩
    refine (spec_ok _).2 ?_
    exact ⟨by simp only [Dht.Rules.step, Call.step]; rw [← h1], h2⟩
  | change a v =>
    simp only [Call.run]
    apply spec_bind (get_mut_spec h a)
    rintro ⟨x, back⟩ ⟨h1, h2, h3⟩
    simp only at h1 h2 h3
    refine (spec_ok _).2 ⟨by simp only [Dht.Rules.step, Call.step]; rw [← h1], ?_⟩
    simp only [Dht.Rules.step, Call.step]
    by_cases hin : idOf a ∈ M.ids
    · have hx := (M.each_has_one _).1 hin
      rw [← h1] at hx
      obtain ⟨w, rfl⟩ := Option.isSome_iff_exists.1 hx
      simp only [hin, ite_true, Option.map_some]
      exact h3 v hin
    · have hx : x = none := by
        rw [h1]; rw [M.each_has_one] at hin; simpa using hin
      subst hx
      simp only [hin, ite_false, Option.map_none, h2 rfl]
      exact h
  | drop a =>
    simp only [Call.run]
    apply spec_bind (drop_spec h a hc.le)
    rintro ⟨x, t'⟩ ⟨h1, h2⟩
    refine (spec_ok _).2 ?_
    exact ⟨by simp only [Dht.Rules.step, Call.step]; rw [← h1], h2⟩

private theorem calls_spec {r : Dht.Rules} : ∀ (cs : List (Call V)) {t : RoutingTree V} {M}, Stands r t M →
    M.ids.card + cs.length ≤ Usize.max →
    Call.runAll t cs ⦃ x => x.1 = (r.run M (cs.map Call.step)).1 ∧
      Stands r x.2 (r.run M (cs.map Call.step)).2 ⦄
  | [], t, M, h, _ => by simp only [Call.runAll, spec_ok]; exact ⟨rfl, h⟩
  | c :: cs, t, M, h, hc => by
    rw [List.length_cons] at hc
    simp only [Call.runAll]
    apply spec_bind (call_spec h c (by omega))
    rintro ⟨x, t'⟩ ⟨h1, h2⟩
    have := r.card_step M c.step
    apply spec_bind (calls_spec cs h2 (by omega))
    rintro ⟨xs, t''⟩ ⟨h3, h4⟩
    refine (spec_ok _).2 ?_
    exact ⟨by simp only [List.map_cons, Dht.Rules.run]; rw [← h1, ← h3], h4⟩

/-- **Every history.** A new tree, and any calls of `put`, `get_mut` and `drop` after that, at most as many as a
`usize` can count: none panics, each gets the answer that the abstract table gives, and the tree that is left
stands for the abstract members with their values. The theorems about `Stands` say what that means for the next call. -/
theorem every_history (origin : RawId) (capacity : Usize) (splitting : Bool) (cs : List (Call V))
    (h : cs.length ≤ Usize.max) :
    (do let t ← RoutingTree.new V origin capacity splitting; Call.runAll t cs) ⦃ x =>
      let r : Dht.Rules := ⟨idOf origin, capacity.val, splitting⟩
      x.1 = (r.run .empty (cs.map Call.step)).1 ∧ Stands r x.2 (r.run .empty (cs.map Call.step)).2 ⦄ := by
  apply spec_bind (new_spec origin capacity splitting)
  intro t ht
  exact calls_spec cs ht (by simpa [Dht.Members.empty] using h)

/-! ## What that means for a tree that stands for some members -/

variable {r : Dht.Rules} {t : RoutingTree V} {M : Dht.Members V}

/-- 1. `contains` is membership. -/
theorem contains_is_membership (h : Stands r t M) (a : RawId) :
    t.contains a ⦃ b => b = true ↔ idOf a ∈ M.ids ⦄ :=
  spec_mono (contains_spec h a) (by rintro _ rfl; simp)

/-- 1. `get` gives the value of this ID, and nothing if the ID is no member. -/
theorem get_is_the_value (h : Stands r t M) (a : RawId) : t.get a ⦃ v => v = M.value (idOf a) ⦄ :=
  get_spec h a

/-- 1. `put` that answers `Accepted` adds exactly this ID with this value, and any other answer leaves the tree as it is. -/
theorem put_adds_or_changes_nothing (h : Stands r t M) (a : RawId) (v : V) (hc : M.ids.card < Usize.max) :
    t.put a v ⦃ x =>
      (x.1 = .Accepted → idOf a ∉ M.ids ∧ Stands r x.2 (M.put (idOf a) v)) ∧
      (x.1 = .AlreadyExists ↔ idOf a ∈ M.ids) ∧ (x.1 ≠ .Accepted → x.2 = t) ⦄ := by
  apply spec_mono (put_spec h a v hc)
  rintro ⟨x, t'⟩ ⟨h1, h2, h3⟩
  simp only at h1 h2 h3 ⊢
  unfold Dht.Rules.put at h1 h2
  have clean := h.clean
  by_cases ho : idOf a = r.origin
  · simp only [ho, ite_true] at h1 h2
    cases x <;> simp_all [answerOf]
  by_cases hin : idOf a ∈ M.ids
  · simp only [ho, hin, ite_true, ite_false] at h1 h2
    cases x <;> simp_all [answerOf]
  by_cases hr : r.HasRoom M.ids (idOf a)
  · simp only [ho, hin, hr, ite_true, ite_false] at h1 h2
    cases x <;> simp_all [answerOf]
  · simp only [ho, hin, hr, ite_false] at h1 h2
    cases x <;> simp_all [answerOf]

/-- 1. A value that is written to the place that `get_mut` gives is the value of this member from then on, and
nothing else changes. For an ID that is no member there is no such place. -/
theorem get_mut_changes_one_value (h : Stands r t M) (a : RawId) :
    t.get_mut a ⦃ x => x.1 = M.value (idOf a) ∧ (x.1 = none → x.2 none = t) ∧
      ∀ v, idOf a ∈ M.ids → Stands r (x.2 (some v)) (M.put (idOf a) v) ⦄ := get_mut_spec h a

/-- 1. `drop` removes exactly this ID, and gives back its value if it was there. -/
theorem drop_removes_exactly (h : Stands r t M) (a : RawId) (hc : M.ids.card ≤ Usize.max) :
    t.drop a ⦃ x => (x.1.isSome = true ↔ idOf a ∈ M.ids) ∧ x.1 = M.value (idOf a) ∧
      Stands r x.2 (M.drop (idOf a)) ⦄ :=
  spec_mono (drop_spec h a hc) (by
    rintro ⟨x, t'⟩ ⟨h1, h2⟩; simp only at h1; subst h1; exact ⟨(M.each_has_one _).symm, rfl, h2⟩)

/-- 2. `count` is the number of members. -/
theorem count_is_true (h : Stands r t M) (hc : M.ids.card ≤ Usize.max) :
    t.count ⦃ n => n.val = M.ids.card ⦄ := count_spec h hc

/-- 2. `bucket_counts` is how the members are spread: by how many first bits they share with the origin. -/
theorem bucket_counts_are_true (h : Stands r t M) (b : Usize) (hb : b.val < 160) :
    Array.index_usize t.bucket_counts b
      ⦃ n => n.val = (M.ids.filter fun x => Dht.shared x r.origin = b.val).card ⦄ :=
  spec_mono (Array.index_usize_spec _ b (by simpa using hb)) (by
    rintro n rfl; exact h.buckets b.val hb (by simpa using hb))

/-- 4. `closest` gives distinct members, each with its own value, exactly as many as are asked for or as there
are. -/
theorem closest_is_distinct_members (h : Stands r t M) (a : RawId) (n : Usize) :
    t.closest a n ⦃ v => (∀ x ∈ v.val, idOf x.1 ∈ M.ids ∧ M.value (idOf x.1) = some x.2) ∧
      (v.val.map Prod.fst).Nodup ∧ v.val.length = min n.val M.ids.card ⦄ := by
  apply spec_mono (closest_spec h a n)
  rintro v ⟨hv, hval⟩
  refine ⟨fun x hx => ?_, ?_, ?_⟩
  · have := hval (idOf x.1, x.2) (List.mem_map.2 ⟨x, hx, rfl⟩)
    exact ⟨by rw [M.each_has_one, this]; rfl, this⟩
  · have := hv.distinct
    simp only [TrieNode.ids, TrieNode.out, List.map_map] at this
    exact List.Nodup.of_map idOf (by simpa [Function.comp_def] using this)
  · have := hv.length; simpa [TrieNode.ids, TrieNode.out] using this

/-- 4. And these are the first ones in the order of `Rules.Before`. -/
theorem closest_is_the_first (h : Stands r t M) (a : RawId) (n : Usize) :
    t.closest a n ⦃ v => r.IsClosest M.ids (idOf a) n.val (v.val.map fun x => idOf x.1) ⦄ :=
  spec_mono (closest_spec h a n) fun v hv => by
    have := hv.1
    simpa [TrieNode.ids, TrieNode.out, Function.comp_def] using this

/-- 4. `all` gives every member once, with its value. -/
theorem all_is_every_member (h : Stands r t M) (hc : M.ids.card ≤ Usize.max) :
    t.all ⦃ v => (∀ x w, (∃ a, idOf a = x ∧ (a, w) ∈ v.val) ↔ M.value x = some w) ∧
      (v.val.map Prod.fst).Nodup ⦄ := by
  apply spec_mono (all_spec h hc)
  rintro v ⟨h1, h2⟩
  refine ⟨fun x w => ?_, ?_⟩
  · rw [← h1]
    constructor
    · rintro ⟨a, rfl, ha⟩; exact List.mem_map.2 ⟨_, ha, rfl⟩
    · intro hx
      obtain ⟨⟨a, u⟩, ha, he⟩ := List.mem_map.1 hx
      cases he
      exact ⟨a, rfl, ha⟩
  · simp only [TrieNode.ids, TrieNode.out, List.map_map] at h2
    exact List.Nodup.of_map idOf (by simpa [Function.comp_def] using h2)

/-- 5. The admission rule: `put` answers `Accepted` exactly if the ID is not the origin, is not a member, and
has room by `Rules.HasRoom`. -/
theorem admission_rule (h : Stands r t M) (a : RawId) (v : V) (hc : M.ids.card < Usize.max) :
    t.put a v ⦃ x => x.1 = .Accepted ↔ idOf a ≠ r.origin ∧ idOf a ∉ M.ids ∧ r.HasRoom M.ids (idOf a) ⦄ := by
  apply spec_mono (put_spec h a v hc)
  rintro ⟨x, t'⟩ ⟨h1, _, _⟩
  simp only at h1 ⊢
  unfold Dht.Rules.put at h1
  by_cases ho : idOf a = r.origin
  · simp only [ho, ite_true] at h1; cases x <;> simp_all [answerOf]
  by_cases hin : idOf a ∈ M.ids
  · simp only [ho, hin, ite_true, ite_false] at h1; cases x <;> simp_all [answerOf]
  by_cases hr : r.HasRoom M.ids (idOf a)
  · simp only [ho, hin, hr, ite_true, ite_false] at h1; cases x <;> simp_all [answerOf]
  · simp only [ho, hin, hr, ite_false] at h1; cases x <;> simp_all [answerOf]

/-- 5. The origin never gets in: it is refused, and is in no tree that stands for a set. -/
theorem origin_never_gets_in (h : Stands r t M) (v : V) (hc : M.ids.card < Usize.max) :
    t.put t.origin v ⦃ x => x.1 = .Rejected ∧ x.2 = t ⦄ ∧ t.contains t.origin ⦃ b => b = false ⦄ := by
  constructor
  · apply spec_mono (put_spec h t.origin v hc)
    rintro ⟨x, t'⟩ ⟨h1, _, h3⟩
    simp only at h1 h3 ⊢
    simp only [Dht.Rules.put, h.origin, ite_true] at h1
    cases x <;> simp_all [answerOf]
  · apply spec_mono (contains_spec h t.origin)
    rintro _ rfl
    simp [h.origin, h.clean]

/-- 5. An ID that is neither the origin nor a member gets in while its bucket has room. So a tree that refuses
everything could not have these theorems. -/
theorem gets_in_while_there_is_room (h : Stands r t M) (a : RawId) (v : V) (hc : M.ids.card < Usize.max)
    (ho : idOf a ≠ r.origin) (hin : idOf a ∉ M.ids) (hr : r.inBucket M.ids (r.bucket (idOf a)) < r.capacity) :
    t.put a v ⦃ x => x.1 = .Accepted ⦄ :=
  spec_mono (admission_rule h a v hc) fun _ h' => h'.2 ⟨ho, hin, .inl hr⟩

/-! ## Inside the tree -/

/-- Each branch has the true number of members in each of its two halves. `Under n l` says that the leaves
below the node `n` are `l`. -/
inductive Under : TrieNode V → List RawId → Prop
  | empty : Under .Empty []
  | leaf (a v) : Under (.Leaf a v) [a]
  | branch {z o k zs os} : Under z zs → Under o os → Under (.Branch (pair z o) k) (zs ++ os)

inductive CountsTrue : TrieNode V → Prop
  | empty : CountsTrue .Empty
  | leaf (a v) : CountsTrue (.Leaf a v)
  | branch {z o kz ko zs os} : Under z zs → Under o os → kz.val = zs.length → ko.val = os.length →
      CountsTrue z → CountsTrue o → CountsTrue (.Branch (pair z o) (pair kz ko))

/-- At most `n` branches lie on the way from the node to any leaf. -/
inductive Within : TrieNode V → Nat → Prop
  | empty (n) : Within .Empty n
  | leaf (a v n) : Within (.Leaf a v) n
  | branch {z o k n} : Within z n → Within o n → Within (.Branch (pair z o) k) (n + 1)

private theorem inside {n : TrieNode V} {d l} (h : TrieNode.Holds n d l) :
    CountsTrue n ∧ (∃ m, Under n m ∧ m.map idOf = TrieNode.ids l) ∧ Within n (160 - d) := by
  induction h with
  | empty => exact ⟨.empty, ⟨[], .empty, rfl⟩, .empty _⟩
  | leaf a v => exact ⟨.leaf a v, ⟨[a], .leaf a v, rfl⟩, .leaf a v _⟩
  | branch room _ _ _ _ _ cl cr ihl ihr =>
    rename_i d zs os _ _ _ _ _
    obtain ⟨c1, ⟨m1, u1, e1⟩, w1⟩ := ihl
    obtain ⟨c2, ⟨m2, u2, e2⟩, w2⟩ := ihr
    have l1 := congrArg List.length e1
    have l2 := congrArg List.length e2
    rw [List.length_map, List.length_map] at l1 l2
    refine ⟨.branch u1 u2 (cl.trans l1.symm) (cr.trans l2.symm) c1 c2,
      ⟨m1 ++ m2, .branch u1 u2, by simp [e1, e2, TrieNode.ids]⟩, ?_⟩
    have : 160 - d = 160 - (d + 1) + 1 := by omega
    rw [this]; exact .branch w1 w2

/-- 2. In every branch the two cached counts are those of its two children. -/
theorem branch_counts_are_true (h : Stands r t M) : CountsTrue t.root := by
  obtain ⟨l, hl, _⟩ := h.tree; exact (inside hl).1

/-- 3. No leaf is deeper than 160 branches, so no recursion that goes one branch down at a time is. -/
theorem at_most_160_levels (h : Stands r t M) : Within t.root 160 := by
  obtain ⟨l, hl, _⟩ := h.tree; exact (inside hl).2.2

end bitmagnet_routing_tree

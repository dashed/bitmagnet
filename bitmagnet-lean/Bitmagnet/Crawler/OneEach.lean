/-!
# One question at a time per IP address across DHT crawler lanes

Unbounded formalization of `bitmagnet-rs/crates/bitmagnet-dht/src/one_each.rs`,
`node_lanes.rs`, and `ktable.rs` (`leave_out`).

All theorems hold for arbitrary `Lane` and `Addr` types (with decidable equality),
arbitrary per-lane queue and worker capacities, and every finite sequence of operations:

1. `per_lane_mutex`: At most one item with a given address exists across queued, asking,
   and waiting offers in any lane (`countInLane s l a ≤ 1`).
2. `permit_bijection`: An address holds a permit in lane `l` if and only if it is
   currently queued, being asked, or waiting for room in lane `l`.
3. `clean_stop`: Once a lane is stopped, its queue is empty, no waiting offer targets it,
   and every remaining permit in that lane belongs to an in-flight asking worker.
4. `except_excludes_occupied`: Filtering table candidates by `!permits` excludes every
   address currently queued, being asked, or waiting in that lane.
-/

namespace Bitmagnet.Crawler.OneEach

section Model

variable {Lane Addr : Type} [DecidableEq Lane] [DecidableEq Addr]

/-- A pending offer awaiting queue room in one or more lanes. -/
structure WaitingOffer (Lane Addr : Type) where
  addr : Addr
  lanes : List Lane
  deriving DecidableEq, Repr

/-- Abstract state of `OneEach` + `NodeLanes` for arbitrary `Lane` and `Addr`. -/
structure State (Lane Addr : Type) where
  permits : Lane → List Addr
  queued : Lane → List Addr
  asking : Lane → List Addr
  waiting : List (WaitingOffer Lane Addr)
  stopped : Lane → Bool

/-- Initial empty state: no permits, empty queues, idle workers, no waiting offers, all lanes open. -/
def State.init : State Lane Addr where
  permits := fun _ => []
  queued := fun _ => []
  asking := fun _ => []
  waiting := []
  stopped := fun _ => false

/-- Number of waiting offers that target lane `l` with address `a`. -/
def countWaiting (ws : List (WaitingOffer Lane Addr)) (l : Lane) (a : Addr) : Nat :=
  (ws.filter fun w => decide (w.addr = a ∧ l ∈ w.lanes)).length

/-- Total occurrences of address `a` in lane `l` across queued, asking, and waiting offers. -/
def countInLane (s : State Lane Addr) (l : Lane) (a : Addr) : Nat :=
  (s.queued l).count a + (s.asking l).count a + countWaiting s.waiting l a

/-- Whether address `a` is currently occupied in lane `l` (queued, asking, or waiting). -/
def OccupiedInLane (s : State Lane Addr) (l : Lane) (a : Addr) : Prop :=
  a ∈ s.queued l ∨ a ∈ s.asking l ∨ ∃ w ∈ s.waiting, w.addr = a ∧ l ∈ w.lanes

/-- Decidable check for whether address `a` is occupied in lane `l`. -/
def occupiedInLaneBool (s : State Lane Addr) (l : Lane) (a : Addr) : Bool :=
  decide (a ∈ s.queued l) || decide (a ∈ s.asking l) ||
    s.waiting.any fun w => decide (w.addr = a ∧ l ∈ w.lanes)

/-- Remove the first occurrence of `x` from `xs`. -/
def removeFirst {α : Type} [DecidableEq α] (x : α) : List α → List α
  | [] => []
  | y :: ys => if y = x then ys else y :: removeFirst x ys

/-- Update a lane-indexed map at a single lane `l`. -/
def updateLane {V : Type} (f : Lane → V) (l : Lane) (v : V) : Lane → V :=
  fun k => if k = l then v else f k

/-- Add `a` to the permit set of every lane in `ls`. -/
def addPermits (p : Lane → List Addr) (ls : List Lane) (a : Addr) : Lane → List Addr :=
  fun k => if k ∈ ls then a :: p k else p k

/-- Remove `a` from the permit set of every lane in `ls`. -/
def releasePermits (p : Lane → List Addr) (ls : List Lane) (a : Addr) : Lane → List Addr :=
  fun k => if k ∈ ls then removeFirst a (p k) else p k

/-- Remove a lane `l` from every waiting offer, dropping offers whose lane list becomes empty. -/
def stripLaneFromWaiting (ws : List (WaitingOffer Lane Addr)) (l : Lane) :
    List (WaitingOffer Lane Addr) :=
  ws.filterMap fun w =>
    let rest := w.lanes.filter fun k => decide (k ≠ l)
    if rest.isEmpty then none else some ⟨w.addr, rest⟩

/-- Single atomic transition of `OneEach` / `NodeLanes`. -/
inductive Step (room workers : Lane → Nat) : State Lane Addr → State Lane Addr → Prop where
  /-- Direct offer to lane `l` when queue has room. -/
  | offerQueued {s : State Lane Addr} {l : Lane} {a : Addr}
      (hOpen : s.stopped l = false)
      (hFree : a ∉ s.permits l)
      (hRoom : (s.queued l).length < room l) :
      Step room workers s
        { s with
          permits := updateLane s.permits l (a :: s.permits l)
          queued := updateLane s.queued l (s.queued l ++ [a]) }
  /-- Direct offer to lane `l` when queue is full: waits for room while holding `l`'s permit. -/
  | offerWaiting {s : State Lane Addr} {l : Lane} {a : Addr}
      (hOpen : s.stopped l = false)
      (hFree : a ∉ s.permits l) :
      Step room workers s
        { s with
          permits := updateLane s.permits l (a :: s.permits l)
          waiting := s.waiting ++ [⟨a, [l]⟩] }
  /-- Multi-lane `offer_to_any`: enters lane `l ∈ ls` immediately when `l` has room,
      keeping only `l`'s permit (`permit.keep_only`). -/
  | offerToAnyQueued {s : State Lane Addr} {ls : List Lane} {l : Lane} {a : Addr}
      (hIn : l ∈ ls)
      (hOpen : ∀ k ∈ ls, s.stopped k = false)
      (hFree : ∀ k ∈ ls, a ∉ s.permits k)
      (hRoom : (s.queued l).length < room l) :
      Step room workers s
        { s with
          permits := updateLane s.permits l (a :: s.permits l)
          queued := updateLane s.queued l (s.queued l ++ [a]) }
  /-- Multi-lane `offer_to_any`: waits on all open target lanes `ls` (deduplicated, nonempty),
      holding a permit in each of them. -/
  | offerToAnyWaiting {s : State Lane Addr} {ls : List Lane} {a : Addr}
      (hNodup : ls.Nodup)
      (hNonempty : ls ≠ [])
      (hOpen : ∀ k ∈ ls, s.stopped k = false)
      (hFree : ∀ k ∈ ls, a ∉ s.permits k) :
      Step room workers s
        { s with
          permits := addPermits s.permits ls a
          waiting := s.waiting ++ [⟨a, ls⟩] }
  /-- A waiting offer enters an open lane `l` in its lane list and releases all other lanes' permits. -/
  | enterFromWaiting {s : State Lane Addr} {before after : List (WaitingOffer Lane Addr)}
      {w : WaitingOffer Lane Addr} {l : Lane}
      (hSplit : s.waiting = before ++ w :: after)
      (hIn : l ∈ w.lanes)
      (hOpen : s.stopped l = false)
      (hRoom : (s.queued l).length < room l) :
      Step room workers s
        { s with
          permits := releasePermits s.permits (w.lanes.filter fun k => decide (k ≠ l)) w.addr
          queued := updateLane s.queued l (s.queued l ++ [w.addr])
          waiting := before ++ after }
  /-- A waiting offer cancels (`GiveUp`), releasing permits for all its lanes. -/
  | giveUp {s : State Lane Addr} {before after : List (WaitingOffer Lane Addr)}
      {w : WaitingOffer Lane Addr}
      (hSplit : s.waiting = before ++ w :: after) :
      Step room workers s
        { s with
          permits := releasePermits s.permits w.lanes w.addr
          waiting := before ++ after }
  /-- A worker pops the head of `queued l` and starts asking (permit stays held). -/
  | startWork {s : State Lane Addr} {l : Lane} {a : Addr} {rest : List Addr}
      (hQueue : s.queued l = a :: rest)
      (hCap : (s.asking l).length < workers l) :
      Step room workers s
        { s with
          queued := updateLane s.queued l rest
          asking := updateLane s.asking l (s.asking l ++ [a]) }
  /-- A worker pops a gone node from `queued l`, skips querying, and drops its permit. -/
  | dropGone {s : State Lane Addr} {l : Lane} {a : Addr} {rest : List Addr}
      (hQueue : s.queued l = a :: rest)
      (hCap : (s.asking l).length < workers l) :
      Step room workers s
        { s with
          permits := updateLane s.permits l (removeFirst a (s.permits l))
          queued := updateLane s.queued l rest }
  /-- A worker finishes (reply, timeout, panic, or abort), dropping its `HeldNode` permit. -/
  | finishWork {s : State Lane Addr} {l : Lane} {before after : List Addr} {a : Addr}
      (hAsk : s.asking l = before ++ a :: after) :
      Step room workers s
        { s with
          permits := updateLane s.permits l (removeFirst a (s.permits l))
          asking := updateLane s.asking l (before ++ after) }
  /-- A lane closes and drains its queue and waiting offers, retaining permits only for in-flight work. -/
  | stop {s : State Lane Addr} {l : Lane}
      (hOpen : s.stopped l = false) :
      Step room workers s
        { s with
          permits := updateLane s.permits l (s.asking l)
          queued := updateLane s.queued l []
          waiting := stripLaneFromWaiting s.waiting l
          stopped := updateLane s.stopped l true }

/-- Multi-step reachability from `State.init`. -/
inductive Reachable (room workers : Lane → Nat) : State Lane Addr → Prop where
  | init : Reachable room workers State.init
  | step {s s' : State Lane Addr} :
      Reachable room workers s → Step room workers s s' → Reachable room workers s'

/-- Inductive invariant bundling exact permit-occupancy correspondence, per-lane uniqueness,
    and clean shutdown properties. -/
structure Safe (s : State Lane Addr) : Prop where
  permitsNodup : ∀ l, (s.permits l).Nodup
  queuedNodup : ∀ l, (s.queued l).Nodup
  askingNodup : ∀ l, (s.asking l).Nodup
  waitingLanesNodup : ∀ w ∈ s.waiting, w.lanes.Nodup ∧ w.lanes ≠ []
  disjointQA : ∀ l a, ¬ (a ∈ s.queued l ∧ a ∈ s.asking l)
  disjointQW : ∀ l a, a ∈ s.queued l → ∀ w ∈ s.waiting, w.addr = a → l ∉ w.lanes
  disjointAW : ∀ l a, a ∈ s.asking l → ∀ w ∈ s.waiting, w.addr = a → l ∉ w.lanes
  waitingUnique : ∀ l a, countWaiting s.waiting l a ≤ 1
  bijection : ∀ l a, a ∈ s.permits l ↔ OccupiedInLane s l a
  stoppedClean : ∀ l, s.stopped l = true →
    s.queued l = [] ∧ (∀ w ∈ s.waiting, l ∉ w.lanes)

/-! ## Helper lemmas -/

private theorem mem_removeFirst_iff {α : Type} [DecidableEq α] {x y : α} {xs : List α}
    (hNodup : xs.Nodup) : y ∈ removeFirst x xs ↔ y ∈ xs ∧ y ≠ x := by
  induction xs with
  | nil => simp [removeFirst]
  | cons z zs ih =>
    rw [List.nodup_cons] at hNodup
    obtain ⟨hNotMem, hZs⟩ := hNodup
    simp only [removeFirst]
    by_cases hzx : z = x
    · subst hzx
      simp only [↓reduceIte, List.mem_cons]
      constructor
      · intro hy
        exact ⟨Or.inr hy, fun h => hNotMem (h ▸ hy)⟩
      · rintro ⟨rfl | hy, hne⟩
        · exact absurd rfl hne
        · exact hy
    · simp only [hzx, ↓reduceIte, List.mem_cons, ih hZs]
      constructor
      · rintro (rfl | ⟨hy, hne⟩)
        · exact ⟨Or.inl rfl, hzx⟩
        · exact ⟨Or.inr hy, hne⟩
      · rintro ⟨rfl | hy, hne⟩
        · exact Or.inl rfl
        · exact Or.inr ⟨hy, hne⟩

private theorem nodup_removeFirst {α : Type} [DecidableEq α] {x : α} {xs : List α}
    (hNodup : xs.Nodup) : (removeFirst x xs).Nodup := by
  induction xs with
  | nil => simp [removeFirst]
  | cons z zs ih =>
    rw [List.nodup_cons] at hNodup
    obtain ⟨hNotMem, hZs⟩ := hNodup
    simp only [removeFirst]
    split
    · exact hZs
    · rw [List.nodup_cons]
      exact ⟨fun h => hNotMem ((mem_removeFirst_iff hZs).mp h).1, ih hZs⟩

private theorem nodup_singleton {α : Type} (x : α) : ([x] : List α).Nodup :=
  List.nodup_cons.mpr ⟨List.not_mem_nil, List.nodup_nil⟩

private theorem count_le_one_of_nodup {α : Type} [DecidableEq α] {xs : List α} {a : α}
    (h : xs.Nodup) : xs.count a ≤ 1 := by
  induction xs with
  | nil => simp
  | cons x xs ih =>
    rw [List.nodup_cons] at h
    obtain ⟨hNotMem, hXs⟩ := h
    rw [List.count_cons]
    by_cases hxa : x = a
    · subst hxa
      have h0 : xs.count x = 0 := List.count_eq_zero.mpr hNotMem
      simp [h0]
    · simp [beq_eq_false_iff_ne.mpr hxa, ih hXs]

private theorem count_eq_zero_of_not_mem {α : Type} [DecidableEq α] {xs : List α} {a : α}
    (h : a ∉ xs) : xs.count a = 0 :=
  List.count_eq_zero.mpr h

private theorem countWaiting_eq_zero_iff (ws : List (WaitingOffer Lane Addr)) (l : Lane) (a : Addr) :
    countWaiting ws l a = 0 ↔ ∀ w ∈ ws, w.addr = a → l ∉ w.lanes := by
  unfold countWaiting
  rw [List.length_eq_zero_iff, List.filter_eq_nil_iff]
  simp only [decide_eq_true_eq, not_and]

private theorem countWaiting_append (xs ys : List (WaitingOffer Lane Addr)) (l : Lane) (a : Addr) :
    countWaiting (xs ++ ys) l a = countWaiting xs l a + countWaiting ys l a := by
  unfold countWaiting
  rw [List.filter_append, List.length_append]

private theorem countWaiting_cons (w : WaitingOffer Lane Addr) (ws : List (WaitingOffer Lane Addr))
    (l : Lane) (a : Addr) :
    countWaiting (w :: ws) l a =
      (if w.addr = a ∧ l ∈ w.lanes then 1 else 0) + countWaiting ws l a := by
  unfold countWaiting
  rw [List.filter_cons]
  by_cases h : w.addr = a ∧ l ∈ w.lanes
  · simp [h, Nat.add_comm]
  · simp [h]

omit [DecidableEq Addr] in
private theorem mem_stripLaneFromWaiting {ws : List (WaitingOffer Lane Addr)} {l : Lane}
    {w : WaitingOffer Lane Addr} :
    w ∈ stripLaneFromWaiting ws l →
      ∃ u ∈ ws, u.addr = w.addr ∧ w.lanes = u.lanes.filter (fun k => decide (k ≠ l)) ∧
        w.lanes ≠ [] := by
  intro h
  unfold stripLaneFromWaiting at h
  rw [List.mem_filterMap] at h
  obtain ⟨u, hu, hEq⟩ := h
  dsimp only at hEq
  split at hEq
  · contradiction
  · rename_i hNotEmpty
    injection hEq with hEq
    refine ⟨u, hu, ?_, ?_, ?_⟩
    · rw [← hEq]
    · rw [← hEq]
    · rw [← hEq]
      intro hNil
      dsimp only at hNil
      rw [hNil] at hNotEmpty
      exact hNotEmpty rfl

private theorem countWaiting_stripLane_other (ws : List (WaitingOffer Lane Addr))
    {l k : Lane} (hkl : k ≠ l) (a : Addr) :
    countWaiting (stripLaneFromWaiting ws l) k a = countWaiting ws k a := by
  induction ws with
  | nil => simp [stripLaneFromWaiting, countWaiting]
  | cons u us ih =>
    let rest := u.lanes.filter fun j => decide (j ≠ l)
    have hRestMem : k ∈ rest ↔ k ∈ u.lanes := by
      simp [rest, hkl]
    by_cases hEmpty : rest.isEmpty = true
    · have hNotInU : k ∉ u.lanes := by
        intro hk
        have hkRest : k ∈ rest := hRestMem.mpr hk
        cases hR : rest with
        | nil => rw [hR] at hkRest; exact nomatch hkRest
        | cons _ _ => rw [hR] at hEmpty; simp at hEmpty
      have hStep : stripLaneFromWaiting (u :: us) l = stripLaneFromWaiting us l := by
        simp only [stripLaneFromWaiting, List.filterMap_cons]
        have hEq : (u.lanes.filter fun k => decide (k ≠ l)).isEmpty = true := hEmpty
        simp only [hEq, ↓reduceIte]
      rw [hStep, countWaiting_cons]
      simp [hNotInU, ih]
    · have hStep : stripLaneFromWaiting (u :: us) l =
          WaitingOffer.mk u.addr rest :: stripLaneFromWaiting us l := by
        simp only [stripLaneFromWaiting, List.filterMap_cons]
        have hEq : (u.lanes.filter fun k => decide (k ≠ l)).isEmpty = false := by
          cases hB : (u.lanes.filter fun k => decide (k ≠ l)).isEmpty
          · rfl
          · exact absurd hB hEmpty
        simp only [hEq, Bool.false_eq_true, ↓reduceIte]
        rfl
      rw [hStep, countWaiting_cons, countWaiting_cons]
      have hCond : (u.addr = a ∧ k ∈ rest) ↔ (u.addr = a ∧ k ∈ u.lanes) := by
        simp [hRestMem]
      by_cases hc : u.addr = a ∧ k ∈ u.lanes
      · have hc' : u.addr = a ∧ k ∈ rest := hCond.mpr hc
        simp [hc, hc', ih]
      · have hc' : ¬ (u.addr = a ∧ k ∈ rest) := fun h => hc (hCond.mp h)
        simp [hc, hc', ih]

private theorem countWaiting_stripLane_self (ws : List (WaitingOffer Lane Addr))
    (l : Lane) (a : Addr) :
    countWaiting (stripLaneFromWaiting ws l) l a = 0 := by
  rw [countWaiting_eq_zero_iff]
  intro w hw _
  obtain ⟨u, _, _, hLanes, _⟩ := mem_stripLaneFromWaiting hw
  rw [hLanes]
  simp

private theorem safe_not_occupied_of_not_permit {s : State Lane Addr} (hSafe : Safe s)
    {l : Lane} {a : Addr} (hFree : a ∉ s.permits l) :
    a ∉ s.queued l ∧ a ∉ s.asking l ∧ ∀ w ∈ s.waiting, w.addr = a → l ∉ w.lanes := by
  have hNotOcc : ¬ OccupiedInLane s l a := mt (hSafe.bijection l a).mpr hFree
  refine ⟨fun h => hNotOcc (Or.inl h), fun h => hNotOcc (Or.inr (Or.inl h)), ?_⟩
  intro w hw hAddr hIn
  exact hNotOcc (Or.inr (Or.inr ⟨w, hw, hAddr, hIn⟩))

/-! ## Main Inductive Proof -/

/-- The initial empty state satisfies every invariant. -/
theorem init_safe : Safe (State.init : State Lane Addr) where
  permitsNodup _ := List.nodup_nil
  queuedNodup _ := List.nodup_nil
  askingNodup _ := List.nodup_nil
  waitingLanesNodup _ h := nomatch h
  disjointQA _ _ h := nomatch h.1
  disjointQW _ _ h := nomatch h
  disjointAW _ _ h := nomatch h
  waitingUnique _ _ := by simp [State.init, countWaiting]
  bijection _ _ := by simp [State.init, OccupiedInLane]
  stoppedClean _ h := by simp [State.init] at h

private theorem offerQueued_preserves {s : State Lane Addr} {l : Lane} {a : Addr}
    (hSafe : Safe s) (hOpen : s.stopped l = false) (hFree : a ∉ s.permits l) :
    Safe { s with
      permits := updateLane s.permits l (a :: s.permits l)
      queued := updateLane s.queued l (s.queued l ++ [a]) } := by
  obtain ⟨hNotQ, hNotA, hNotW⟩ := safe_not_occupied_of_not_permit hSafe hFree
  refine
    { permitsNodup := fun k => by
        dsimp only [updateLane]; split
        · subst_vars; exact List.nodup_cons.mpr ⟨hFree, hSafe.permitsNodup k⟩
        · exact hSafe.permitsNodup k
      queuedNodup := fun k => by
        dsimp only [updateLane]; split
        · subst_vars
          exact List.nodup_append.mpr ⟨hSafe.queuedNodup k, nodup_singleton _,
            fun x hx y hy hxy => by simp at hy; subst hy; subst hxy; exact hNotQ hx⟩
        · exact hSafe.queuedNodup k
      askingNodup := hSafe.askingNodup
      waitingLanesNodup := hSafe.waitingLanesNodup
      disjointQA := fun k b => by
        dsimp only [updateLane]; split
        · subst_vars
          rintro ⟨hbQ, hbA⟩
          rw [List.mem_append, List.mem_singleton] at hbQ
          cases hbQ with
          | inl h => exact hSafe.disjointQA k b ⟨h, hbA⟩
          | inr h => subst h; exact hNotA hbA
        · exact hSafe.disjointQA k b
      disjointQW := fun k b hbQ w hw hAddr => by
        dsimp only [updateLane] at hbQ; split at hbQ
        · rename_i hkl; subst hkl
          rw [List.mem_append, List.mem_singleton] at hbQ
          cases hbQ with
          | inl h => exact hSafe.disjointQW k b h w hw hAddr
          | inr h => subst h; exact hNotW w hw hAddr
        · exact hSafe.disjointQW k b hbQ w hw hAddr
      disjointAW := hSafe.disjointAW
      waitingUnique := hSafe.waitingUnique
      bijection := fun k b => by
        dsimp only [updateLane, OccupiedInLane]
        by_cases hkl : k = l
        · subst hkl
          simp only [↓reduceIte, List.mem_cons, List.mem_append, List.not_mem_nil, or_false]
          rw [hSafe.bijection k b]
          unfold OccupiedInLane
          constructor
          · rintro (rfl | hQ | hA | hW)
            · exact Or.inl (Or.inr rfl)
            · exact Or.inl (Or.inl hQ)
            · exact Or.inr (Or.inl hA)
            · exact Or.inr (Or.inr hW)
          · rintro ((hQ | rfl) | hA | hW)
            · exact Or.inr (Or.inl hQ)
            · exact Or.inl rfl
            · exact Or.inr (Or.inr (Or.inl hA))
            · exact Or.inr (Or.inr (Or.inr hW))
        · simp only [hkl, ↓reduceIte]
          exact hSafe.bijection k b
      stoppedClean := fun k hk => by
        have hkl : k ≠ l := fun h => by subst h; simp [hOpen] at hk
        obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
        exact ⟨by simp [updateLane, hkl, hQ], hW⟩ }

/-- Every `Step` preserves `Safe` for arbitrary lanes, addresses, and capacities. -/
theorem step_preserves {room workers : Lane → Nat} {s s' : State Lane Addr}
    (hSafe : Safe s) (hStep : Step room workers s s') : Safe s' := by
  cases hStep with
  | @offerQueued l a hOpen hFree _ =>
    exact offerQueued_preserves hSafe hOpen hFree
  | @offerWaiting l a hOpen hFree =>
    obtain ⟨hNotQ, hNotA, hNotW⟩ := safe_not_occupied_of_not_permit hSafe hFree
    refine
      { permitsNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars; exact List.nodup_cons.mpr ⟨hFree, hSafe.permitsNodup k⟩
          · exact hSafe.permitsNodup k
        queuedNodup := hSafe.queuedNodup
        askingNodup := hSafe.askingNodup
        waitingLanesNodup := fun w hw => by
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hSafe.waitingLanesNodup w h
          | inr h => subst h; exact ⟨nodup_singleton _, by simp⟩
        disjointQA := hSafe.disjointQA
        disjointQW := fun k b hbQ w hw hAddr => by
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hSafe.disjointQW k b hbQ w h hAddr
          | inr h =>
            subst h; simp only [List.mem_singleton]
            intro hkl; subst hkl; subst hAddr; exact hNotQ hbQ
        disjointAW := fun k b hbA w hw hAddr => by
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hSafe.disjointAW k b hbA w h hAddr
          | inr h =>
            subst h; simp only [List.mem_singleton]
            intro hkl; subst hkl; subst hAddr; exact hNotA hbA
        waitingUnique := fun k b => by
          rw [countWaiting_append, countWaiting_cons]
          simp only [countWaiting, List.filter_nil, List.length_nil, Nat.add_zero]
          by_cases hCond : a = b ∧ k ∈ [l]
          · obtain ⟨rfl, hk⟩ := hCond
            simp only [List.mem_singleton] at hk; subst hk
            have h0 : countWaiting s.waiting k a = 0 :=
              (countWaiting_eq_zero_iff s.waiting k a).mpr hNotW
            unfold countWaiting at h0
            simp only [List.mem_singleton, and_self, ↓reduceIte]
            omega
          · simp only [hCond, ↓reduceIte, Nat.add_zero]
            exact hSafe.waitingUnique k b
        bijection := fun k b => by
          dsimp only [updateLane, OccupiedInLane]
          by_cases hkl : k = l
          · subst hkl
            simp only [↓reduceIte, List.mem_cons, List.mem_append, List.not_mem_nil, or_false]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro (rfl | h)
              · exact Or.inr (Or.inr ⟨⟨b, [k]⟩, Or.inr rfl, rfl, by simp⟩)
              · rcases h with hQ | hA | ⟨w, hw, hAddr, hIn⟩
                · exact Or.inl hQ
                · exact Or.inr (Or.inl hA)
                · exact Or.inr (Or.inr ⟨w, Or.inl hw, hAddr, hIn⟩)
            · rintro (hQ | hA | ⟨w, hw | hEq, hAddr, hIn⟩)
              · exact Or.inr (Or.inl hQ)
              · exact Or.inr (Or.inr (Or.inl hA))
              · exact Or.inr (Or.inr (Or.inr ⟨w, hw, hAddr, hIn⟩))
              · subst hEq; exact Or.inl hAddr.symm
          · simp only [hkl, ↓reduceIte]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro (hQ | hA | ⟨w, hw, hAddr, hIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · exact Or.inr (Or.inr ⟨w, List.mem_append_left _ hw, hAddr, hIn⟩)
            · rintro (hQ | hA | ⟨w, hw, hAddr, hIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · rw [List.mem_append, List.mem_singleton] at hw
                cases hw with
                | inl h => exact Or.inr (Or.inr ⟨w, h, hAddr, hIn⟩)
                | inr h => subst h; simp [hkl] at hIn
        stoppedClean := fun k hk => by
          have hkl : k ≠ l := fun h => by subst h; simp [hOpen] at hk
          obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
          refine ⟨hQ, fun w hw => ?_⟩
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hW w h
          | inr h => subst h; simp [hkl] }
  | @offerToAnyQueued ls l a hIn hOpen hFree _ =>
    exact offerQueued_preserves hSafe (hOpen l hIn) (hFree l hIn)
  | @offerToAnyWaiting ls a hNodup hNonempty hOpen hFree =>
    refine
      { permitsNodup := fun k => by
          dsimp only [addPermits]; split
          · rename_i hk
            exact List.nodup_cons.mpr ⟨hFree k hk, hSafe.permitsNodup k⟩
          · exact hSafe.permitsNodup k
        queuedNodup := hSafe.queuedNodup
        askingNodup := hSafe.askingNodup
        waitingLanesNodup := fun w hw => by
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hSafe.waitingLanesNodup w h
          | inr h => subst h; exact ⟨hNodup, hNonempty⟩
        disjointQA := hSafe.disjointQA
        disjointQW := fun k b hbQ w hw hAddr => by
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hSafe.disjointQW k b hbQ w h hAddr
          | inr h =>
            subst h; intro hk
            have ⟨hNotQ, _, _⟩ := safe_not_occupied_of_not_permit hSafe (hFree k hk)
            dsimp only at hAddr; subst hAddr; exact hNotQ hbQ
        disjointAW := fun k b hbA w hw hAddr => by
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hSafe.disjointAW k b hbA w h hAddr
          | inr h =>
            subst h; intro hk
            have ⟨_, hNotA, _⟩ := safe_not_occupied_of_not_permit hSafe (hFree k hk)
            dsimp only at hAddr; subst hAddr; exact hNotA hbA
        waitingUnique := fun k b => by
          rw [countWaiting_append, countWaiting_cons]
          simp only [countWaiting, List.filter_nil, List.length_nil, Nat.add_zero]
          by_cases hCond : a = b ∧ k ∈ ls
          · obtain ⟨rfl, hk⟩ := hCond
            have ⟨_, _, hNotW⟩ := safe_not_occupied_of_not_permit hSafe (hFree k hk)
            have h0 : countWaiting s.waiting k a = 0 :=
              (countWaiting_eq_zero_iff s.waiting k a).mpr hNotW
            unfold countWaiting at h0
            simp only [hk, and_self, ↓reduceIte]
            omega
          · simp only [hCond, ↓reduceIte, Nat.add_zero]
            exact hSafe.waitingUnique k b
        bijection := fun k b => by
          dsimp only [addPermits, OccupiedInLane]
          by_cases hk : k ∈ ls
          · simp only [hk, ↓reduceIte, List.mem_cons]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro (rfl | h)
              · exact Or.inr (Or.inr ⟨⟨b, ls⟩, by simp, rfl, hk⟩)
              · rcases h with hQ | hA | ⟨w, hw, hAddr, hIn⟩
                · exact Or.inl hQ
                · exact Or.inr (Or.inl hA)
                · exact Or.inr (Or.inr ⟨w, List.mem_append_left _ hw, hAddr, hIn⟩)
            · rintro (hQ | hA | ⟨w, hw, hAddr, hIn⟩)
              · exact Or.inr (Or.inl hQ)
              · exact Or.inr (Or.inr (Or.inl hA))
              · rw [List.mem_append, List.mem_singleton] at hw
                cases hw with
                | inl h => exact Or.inr (Or.inr (Or.inr ⟨w, h, hAddr, hIn⟩))
                | inr h => subst h; exact Or.inl hAddr.symm
          · simp only [hk, ↓reduceIte]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro (hQ | hA | ⟨w, hw, hAddr, hIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · exact Or.inr (Or.inr ⟨w, List.mem_append_left _ hw, hAddr, hIn⟩)
            · rintro (hQ | hA | ⟨w, hw, hAddr, hIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · rw [List.mem_append, List.mem_singleton] at hw
                cases hw with
                | inl h => exact Or.inr (Or.inr ⟨w, h, hAddr, hIn⟩)
                | inr h => subst h; exact absurd hIn hk
        stoppedClean := fun k hk => by
          obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
          refine ⟨hQ, fun w hw => ?_⟩
          rw [List.mem_append, List.mem_singleton] at hw
          cases hw with
          | inl h => exact hW w h
          | inr h =>
            subst h; intro hkIn
            have hO := hOpen k hkIn
            rw [hk] at hO; exact nomatch hO }
  | @enterFromWaiting before after w l hSplit hIn hOpen _ =>
    have hwIn : w ∈ s.waiting := by rw [hSplit]; simp
    have hUniqueL : ∀ u ∈ before ++ after, u.addr = w.addr → l ∉ u.lanes := by
      have hCnt := hSafe.waitingUnique l w.addr
      rw [hSplit, countWaiting_append, countWaiting_cons] at hCnt
      simp only [hIn, and_self, ↓reduceIte] at hCnt
      have hSum : countWaiting before l w.addr + countWaiting after l w.addr = 0 := by omega
      have h0 : countWaiting (before ++ after) l w.addr = 0 := by
        rw [countWaiting_append]; exact hSum
      exact (countWaiting_eq_zero_iff (before ++ after) l w.addr).mp h0
    have hUniqueOther : ∀ k ∈ w.lanes, ∀ u ∈ before ++ after, u.addr = w.addr → k ∉ u.lanes := by
      intro k hk
      have hCnt := hSafe.waitingUnique k w.addr
      rw [hSplit, countWaiting_append, countWaiting_cons] at hCnt
      simp only [hk, and_self, ↓reduceIte] at hCnt
      have hSum : countWaiting before k w.addr + countWaiting after k w.addr = 0 := by omega
      have h0 : countWaiting (before ++ after) k w.addr = 0 := by
        rw [countWaiting_append]; exact hSum
      exact (countWaiting_eq_zero_iff (before ++ after) k w.addr).mp h0
    have hNotQ : ∀ k ∈ w.lanes, w.addr ∉ s.queued k :=
      fun k hk hQ => hSafe.disjointQW k w.addr hQ w hwIn rfl hk
    have hNotA : ∀ k ∈ w.lanes, w.addr ∉ s.asking k :=
      fun k hk hA => hSafe.disjointAW k w.addr hA w hwIn rfl hk
    refine
      { permitsNodup := fun k => by
          dsimp only [releasePermits]; split
          · exact nodup_removeFirst (hSafe.permitsNodup k)
          · exact hSafe.permitsNodup k
        queuedNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars
            exact List.nodup_append.mpr ⟨hSafe.queuedNodup k, nodup_singleton _,
              fun x hx y hy hxy => by
                simp at hy; subst hy; subst hxy; exact hNotQ k hIn hx⟩
          · exact hSafe.queuedNodup k
        askingNodup := hSafe.askingNodup
        waitingLanesNodup := fun u hu => by
          apply hSafe.waitingLanesNodup u
          rw [hSplit]
          rw [List.mem_append] at hu ⊢
          cases hu with
          | inl h => exact Or.inl h
          | inr h => exact Or.inr (List.mem_cons_of_mem _ h)
        disjointQA := fun k b => by
          dsimp only [updateLane]; split
          · subst_vars
            rintro ⟨hbQ, hbA⟩
            rw [List.mem_append, List.mem_singleton] at hbQ
            cases hbQ with
            | inl h => exact hSafe.disjointQA k b ⟨h, hbA⟩
            | inr h => subst h; exact hNotA k hIn hbA
          · exact hSafe.disjointQA k b
        disjointQW := fun k b hbQ u hu hAddr => by
          have huS : u ∈ s.waiting := by
            rw [hSplit]; rw [List.mem_append] at hu ⊢
            exact hu.imp id (List.mem_cons_of_mem _)
          dsimp only [updateLane] at hbQ; split at hbQ
          · rename_i hkl; subst hkl
            rw [List.mem_append, List.mem_singleton] at hbQ
            cases hbQ with
            | inl h => exact hSafe.disjointQW k b h u huS hAddr
            | inr h => subst h; exact hUniqueL u hu hAddr
          · exact hSafe.disjointQW k b hbQ u huS hAddr
        disjointAW := fun k b hbA u hu hAddr => by
          have huS : u ∈ s.waiting := by
            rw [hSplit]; rw [List.mem_append] at hu ⊢
            exact hu.imp id (List.mem_cons_of_mem _)
          exact hSafe.disjointAW k b hbA u huS hAddr
        waitingUnique := fun k b => by
          have hCnt := hSafe.waitingUnique k b
          rw [hSplit, countWaiting_append, countWaiting_cons] at hCnt
          rw [countWaiting_append]
          omega
        bijection := fun k b => by
          dsimp only [releasePermits, updateLane, OccupiedInLane]
          have hMemBeforeAfter : ∀ u, u ∈ s.waiting ↔ u = w ∨ u ∈ before ++ after := by
            intro u; rw [hSplit]; simp [or_left_comm]
          by_cases hkl : k = l
          · subst hkl
            have hNotFilt : k ∉ w.lanes.filter fun j => decide (j ≠ k) := by simp
            simp only [hNotFilt, ↓reduceIte]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
              · exact Or.inl (List.mem_append_left _ hQ)
              · exact Or.inr (Or.inl hA)
              · rw [hMemBeforeAfter] at hu
                cases hu with
                | inl hEq => subst hEq; exact Or.inl (List.mem_append_right _ (List.mem_singleton.mpr hAddr.symm))
                | inr hRem => exact Or.inr (Or.inr ⟨u, hRem, hAddr, hUIn⟩)
            · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
              · rw [List.mem_append, List.mem_singleton] at hQ
                cases hQ with
                | inl h => exact Or.inl h
                | inr h => subst h; exact Or.inr (Or.inr ⟨w, hwIn, rfl, hIn⟩)
              · exact Or.inr (Or.inl hA)
              · exact Or.inr (Or.inr ⟨u, (hMemBeforeAfter u).mpr (Or.inr hu), hAddr, hUIn⟩)
          · by_cases hkIn : k ∈ w.lanes
            · have hFilt : k ∈ w.lanes.filter fun j => decide (j ≠ l) := by simp [hkIn, hkl]
              simp only [hFilt, hkl, ↓reduceIte, mem_removeFirst_iff (hSafe.permitsNodup k)]
              rw [hSafe.bijection k b]
              unfold OccupiedInLane
              constructor
              · rintro ⟨hQ | hA | ⟨u, hu, hAddr, hUIn⟩, hne⟩
                · exact Or.inl hQ
                · exact Or.inr (Or.inl hA)
                · rw [hMemBeforeAfter] at hu
                  cases hu with
                  | inl hEq => subst hEq; exact absurd hAddr.symm hne
                  | inr hRem => exact Or.inr (Or.inr ⟨u, hRem, hAddr, hUIn⟩)
              · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
                · refine ⟨Or.inl hQ, fun hEq => hNotQ k hkIn (hEq ▸ hQ)⟩
                · refine ⟨Or.inr (Or.inl hA), fun hEq => hNotA k hkIn (hEq ▸ hA)⟩
                · refine ⟨Or.inr (Or.inr ⟨u, (hMemBeforeAfter u).mpr (Or.inr hu), hAddr, hUIn⟩), ?_⟩
                  intro hEq; exact hUniqueOther k hkIn u hu (hAddr.trans hEq) hUIn
            · have hNotFilt : k ∉ w.lanes.filter fun j => decide (j ≠ l) := by simp [hkIn]
              simp only [hNotFilt, hkl, ↓reduceIte]
              rw [hSafe.bijection k b]
              unfold OccupiedInLane
              constructor
              · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
                · exact Or.inl hQ
                · exact Or.inr (Or.inl hA)
                · rw [hMemBeforeAfter] at hu
                  cases hu with
                  | inl hEq => subst hEq; exact absurd hUIn hkIn
                  | inr hRem => exact Or.inr (Or.inr ⟨u, hRem, hAddr, hUIn⟩)
              · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
                · exact Or.inl hQ
                · exact Or.inr (Or.inl hA)
                · exact Or.inr (Or.inr ⟨u, (hMemBeforeAfter u).mpr (Or.inr hu), hAddr, hUIn⟩)
        stoppedClean := fun k hk => by
          have hkl : k ≠ l := fun h => by subst h; simp [hOpen] at hk
          obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
          refine ⟨by simp [updateLane, hkl, hQ], fun u hu => hW u ?_⟩
          rw [hSplit]; rw [List.mem_append] at hu ⊢
          exact hu.imp id (List.mem_cons_of_mem _) }
  | @giveUp before after w hSplit =>
    have hwIn : w ∈ s.waiting := by rw [hSplit]; simp
    have hUnique : ∀ k ∈ w.lanes, ∀ u ∈ before ++ after, u.addr = w.addr → k ∉ u.lanes := by
      intro k hk
      have hCnt := hSafe.waitingUnique k w.addr
      rw [hSplit, countWaiting_append, countWaiting_cons] at hCnt
      simp only [hk, and_self, ↓reduceIte] at hCnt
      have hSum : countWaiting before k w.addr + countWaiting after k w.addr = 0 := by omega
      have h0 : countWaiting (before ++ after) k w.addr = 0 := by
        rw [countWaiting_append]; exact hSum
      exact (countWaiting_eq_zero_iff (before ++ after) k w.addr).mp h0
    have hNotQ : ∀ k ∈ w.lanes, w.addr ∉ s.queued k :=
      fun k hk hQ => hSafe.disjointQW k w.addr hQ w hwIn rfl hk
    have hNotA : ∀ k ∈ w.lanes, w.addr ∉ s.asking k :=
      fun k hk hA => hSafe.disjointAW k w.addr hA w hwIn rfl hk
    refine
      { permitsNodup := fun k => by
          dsimp only [releasePermits]; split
          · exact nodup_removeFirst (hSafe.permitsNodup k)
          · exact hSafe.permitsNodup k
        queuedNodup := hSafe.queuedNodup
        askingNodup := hSafe.askingNodup
        waitingLanesNodup := fun u hu => by
          apply hSafe.waitingLanesNodup u
          rw [hSplit]; rw [List.mem_append] at hu ⊢
          exact hu.imp id (List.mem_cons_of_mem _)
        disjointQA := hSafe.disjointQA
        disjointQW := fun k b hbQ u hu hAddr => by
          have huS : u ∈ s.waiting := by
            rw [hSplit]; rw [List.mem_append] at hu ⊢
            exact hu.imp id (List.mem_cons_of_mem _)
          exact hSafe.disjointQW k b hbQ u huS hAddr
        disjointAW := fun k b hbA u hu hAddr => by
          have huS : u ∈ s.waiting := by
            rw [hSplit]; rw [List.mem_append] at hu ⊢
            exact hu.imp id (List.mem_cons_of_mem _)
          exact hSafe.disjointAW k b hbA u huS hAddr
        waitingUnique := fun k b => by
          have hCnt := hSafe.waitingUnique k b
          rw [hSplit, countWaiting_append, countWaiting_cons] at hCnt
          rw [countWaiting_append]
          omega
        bijection := fun k b => by
          dsimp only [releasePermits, OccupiedInLane]
          have hMemBeforeAfter : ∀ u, u ∈ s.waiting ↔ u = w ∨ u ∈ before ++ after := by
            intro u; rw [hSplit]; simp [or_left_comm]
          by_cases hkIn : k ∈ w.lanes
          · simp only [hkIn, ↓reduceIte, mem_removeFirst_iff (hSafe.permitsNodup k)]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro ⟨hQ | hA | ⟨u, hu, hAddr, hUIn⟩, hne⟩
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · rw [hMemBeforeAfter] at hu
                cases hu with
                | inl hEq => subst hEq; exact absurd hAddr.symm hne
                | inr hRem => exact Or.inr (Or.inr ⟨u, hRem, hAddr, hUIn⟩)
            · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
              · exact ⟨Or.inl hQ, fun hEq => hNotQ k hkIn (hEq ▸ hQ)⟩
              · exact ⟨Or.inr (Or.inl hA), fun hEq => hNotA k hkIn (hEq ▸ hA)⟩
              · refine ⟨Or.inr (Or.inr ⟨u, (hMemBeforeAfter u).mpr (Or.inr hu), hAddr, hUIn⟩), ?_⟩
                intro hEq; exact hUnique k hkIn u hu (hAddr.trans hEq) hUIn
          · simp only [hkIn, ↓reduceIte]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · rw [hMemBeforeAfter] at hu
                cases hu with
                | inl hEq => subst hEq; exact absurd hUIn hkIn
                | inr hRem => exact Or.inr (Or.inr ⟨u, hRem, hAddr, hUIn⟩)
            · rintro (hQ | hA | ⟨u, hu, hAddr, hUIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · exact Or.inr (Or.inr ⟨u, (hMemBeforeAfter u).mpr (Or.inr hu), hAddr, hUIn⟩)
        stoppedClean := fun k hk => by
          obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
          refine ⟨hQ, fun u hu => hW u ?_⟩
          rw [hSplit]; rw [List.mem_append] at hu ⊢
          exact hu.imp id (List.mem_cons_of_mem _) }
  | @startWork l a rest hQueue _ =>
    have hQNd := hSafe.queuedNodup l
    rw [hQueue, List.nodup_cons] at hQNd
    obtain ⟨hNotInRest, hRestNd⟩ := hQNd
    have hAInQ : a ∈ s.queued l := by rw [hQueue]; simp
    have hNotInAsk : a ∉ s.asking l := fun h => hSafe.disjointQA l a ⟨hAInQ, h⟩
    refine
      { permitsNodup := hSafe.permitsNodup
        queuedNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars; exact hRestNd
          · exact hSafe.queuedNodup k
        askingNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars
            exact List.nodup_append.mpr ⟨hSafe.askingNodup k, nodup_singleton _,
              fun x hx y hy hxy => by simp at hy; subst hy; subst hxy; exact hNotInAsk hx⟩
          · exact hSafe.askingNodup k
        waitingLanesNodup := hSafe.waitingLanesNodup
        disjointQA := fun k b => by
          dsimp only [updateLane]; split
          · subst_vars
            rintro ⟨hbR, hbA⟩
            rw [List.mem_append, List.mem_singleton] at hbA
            cases hbA with
            | inl h => exact hSafe.disjointQA k b ⟨by rw [hQueue]; exact List.mem_cons_of_mem _ hbR, h⟩
            | inr h => subst h; exact hNotInRest hbR
          · exact hSafe.disjointQA k b
        disjointQW := fun k b hbQ w hw hAddr => by
          dsimp only [updateLane] at hbQ; split at hbQ
          · rename_i hkl; subst hkl
            exact hSafe.disjointQW k b (by rw [hQueue]; exact List.mem_cons_of_mem _ hbQ) w hw hAddr
          · exact hSafe.disjointQW k b hbQ w hw hAddr
        disjointAW := fun k b hbA w hw hAddr => by
          dsimp only [updateLane] at hbA; split at hbA
          · rename_i hkl; subst hkl
            rw [List.mem_append, List.mem_singleton] at hbA
            cases hbA with
            | inl h => exact hSafe.disjointAW k b h w hw hAddr
            | inr h => subst h; exact hSafe.disjointQW k b hAInQ w hw hAddr
          · exact hSafe.disjointAW k b hbA w hw hAddr
        waitingUnique := hSafe.waitingUnique
        bijection := fun k b => by
          dsimp only [updateLane, OccupiedInLane]
          by_cases hkl : k = l
          · subst hkl
            simp only [↓reduceIte, List.mem_append, List.mem_singleton]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            rw [hQueue, List.mem_cons]
            constructor
            · rintro ((rfl | hR) | hA | hW)
              · exact Or.inr (Or.inl (Or.inr rfl))
              · exact Or.inl hR
              · exact Or.inr (Or.inl (Or.inl hA))
              · exact Or.inr (Or.inr hW)
            · rintro (hR | (hA | rfl) | hW)
              · exact Or.inl (Or.inr hR)
              · exact Or.inr (Or.inl hA)
              · exact Or.inl (Or.inl rfl)
              · exact Or.inr (Or.inr hW)
          · simp only [hkl, ↓reduceIte]
            exact hSafe.bijection k b
        stoppedClean := fun k hk => by
          have hkl : k ≠ l := by
            intro h; subst h
            obtain ⟨hNil, _⟩ := hSafe.stoppedClean k hk
            rw [hQueue] at hNil; contradiction
          obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
          exact ⟨by simp [updateLane, hkl, hQ], hW⟩ }
  | @dropGone l a rest hQueue _ =>
    have hQNd := hSafe.queuedNodup l
    rw [hQueue, List.nodup_cons] at hQNd
    obtain ⟨hNotInRest, hRestNd⟩ := hQNd
    have hAInQ : a ∈ s.queued l := by rw [hQueue]; simp
    have hNotInAsk : a ∉ s.asking l := fun h => hSafe.disjointQA l a ⟨hAInQ, h⟩
    have hNotInW : ∀ w ∈ s.waiting, w.addr = a → l ∉ w.lanes :=
      fun w hw hAddr => hSafe.disjointQW l a hAInQ w hw hAddr
    refine
      { permitsNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars; exact nodup_removeFirst (hSafe.permitsNodup k)
          · exact hSafe.permitsNodup k
        queuedNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars; exact hRestNd
          · exact hSafe.queuedNodup k
        askingNodup := hSafe.askingNodup
        waitingLanesNodup := hSafe.waitingLanesNodup
        disjointQA := fun k b => by
          dsimp only [updateLane]; split
          · subst_vars
            rintro ⟨hbR, hbA⟩
            exact hSafe.disjointQA k b ⟨by rw [hQueue]; exact List.mem_cons_of_mem _ hbR, hbA⟩
          · exact hSafe.disjointQA k b
        disjointQW := fun k b hbQ w hw hAddr => by
          dsimp only [updateLane] at hbQ; split at hbQ
          · rename_i hkl; subst hkl
            exact hSafe.disjointQW k b (by rw [hQueue]; exact List.mem_cons_of_mem _ hbQ) w hw hAddr
          · exact hSafe.disjointQW k b hbQ w hw hAddr
        disjointAW := hSafe.disjointAW
        waitingUnique := hSafe.waitingUnique
        bijection := fun k b => by
          dsimp only [updateLane, OccupiedInLane]
          by_cases hkl : k = l
          · subst hkl
            simp only [↓reduceIte, mem_removeFirst_iff (hSafe.permitsNodup k)]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            rw [hQueue, List.mem_cons]
            constructor
            · rintro ⟨(rfl | hR) | hA | hW, hne⟩
              · exact absurd rfl hne
              · exact Or.inl hR
              · exact Or.inr (Or.inl hA)
              · exact Or.inr (Or.inr hW)
            · rintro (hR | hA | ⟨w, hw, hAddr, hIn⟩)
              · exact ⟨Or.inl (Or.inr hR), fun hEq => hNotInRest (hEq ▸ hR)⟩
              · exact ⟨Or.inr (Or.inl hA), fun hEq => hNotInAsk (hEq ▸ hA)⟩
              · exact ⟨Or.inr (Or.inr ⟨w, hw, hAddr, hIn⟩), fun hEq =>
                  hNotInW w hw (hAddr.trans hEq) hIn⟩
          · simp only [hkl, ↓reduceIte]
            exact hSafe.bijection k b
        stoppedClean := fun k hk => by
          have hkl : k ≠ l := by
            intro h; subst h
            obtain ⟨hNil, _⟩ := hSafe.stoppedClean k hk
            rw [hQueue] at hNil; contradiction
          obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
          exact ⟨by simp [updateLane, hkl, hQ], hW⟩ }
  | @finishWork l before after a hAsk =>
    have hANd := hSafe.askingNodup l
    rw [hAsk] at hANd
    have hSplitNd := List.nodup_append.mp hANd
    obtain ⟨hBefNd, hConsNd, hDisj⟩ := hSplitNd
    rw [List.nodup_cons] at hConsNd
    obtain ⟨hNotInAft, hAftNd⟩ := hConsNd
    have hNotInBef : a ∉ before := fun h => hDisj a h a (List.mem_cons_self ..) rfl
    have hRemNd : (before ++ after).Nodup :=
      List.nodup_append.mpr ⟨hBefNd, hAftNd, fun x hx y hy => hDisj x hx y (List.mem_cons_of_mem _ hy)⟩
    have hAInAsk : a ∈ s.asking l := by rw [hAsk]; simp
    have hNotInQ : a ∉ s.queued l := fun h => hSafe.disjointQA l a ⟨h, hAInAsk⟩
    have hNotInW : ∀ w ∈ s.waiting, w.addr = a → l ∉ w.lanes :=
      fun w hw hAddr => hSafe.disjointAW l a hAInAsk w hw hAddr
    refine
      { permitsNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars; exact nodup_removeFirst (hSafe.permitsNodup k)
          · exact hSafe.permitsNodup k
        queuedNodup := hSafe.queuedNodup
        askingNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars; exact hRemNd
          · exact hSafe.askingNodup k
        waitingLanesNodup := hSafe.waitingLanesNodup
        disjointQA := fun k b => by
          dsimp only [updateLane]; split
          · subst_vars
            rintro ⟨hbQ, hbA⟩
            have hbIn : b ∈ s.asking k := by
              rw [hAsk]; rw [List.mem_append] at hbA ⊢
              exact hbA.imp id (List.mem_cons_of_mem _)
            exact hSafe.disjointQA k b ⟨hbQ, hbIn⟩
          · exact hSafe.disjointQA k b
        disjointQW := hSafe.disjointQW
        disjointAW := fun k b hbA w hw hAddr => by
          dsimp only [updateLane] at hbA; split at hbA
          · rename_i hkl; subst hkl
            have hbIn : b ∈ s.asking k := by
              rw [hAsk]; rw [List.mem_append] at hbA ⊢
              exact hbA.imp id (List.mem_cons_of_mem _)
            exact hSafe.disjointAW k b hbIn w hw hAddr
          · exact hSafe.disjointAW k b hbA w hw hAddr
        waitingUnique := hSafe.waitingUnique
        bijection := fun k b => by
          dsimp only [updateLane, OccupiedInLane]
          by_cases hkl : k = l
          · subst hkl
            simp only [↓reduceIte, mem_removeFirst_iff (hSafe.permitsNodup k)]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            have hAskMem : b ∈ s.asking k ↔ b = a ∨ b ∈ before ++ after := by
              rw [hAsk]; simp [or_left_comm]
            rw [hAskMem]
            constructor
            · rintro ⟨hQ | (rfl | hRem) | hW, hne⟩
              · exact Or.inl hQ
              · exact absurd rfl hne
              · exact Or.inr (Or.inl hRem)
              · exact Or.inr (Or.inr hW)
            · rintro (hQ | hRem | ⟨w, hw, hAddr, hIn⟩)
              · exact ⟨Or.inl hQ, fun hEq => hNotInQ (hEq ▸ hQ)⟩
              · refine ⟨Or.inr (Or.inl (Or.inr hRem)), fun hEq => ?_⟩
                rw [hEq, List.mem_append] at hRem
                exact hRem.elim hNotInBef hNotInAft
              · exact ⟨Or.inr (Or.inr ⟨w, hw, hAddr, hIn⟩), fun hEq =>
                  hNotInW w hw (hAddr.trans hEq) hIn⟩
          · simp only [hkl, ↓reduceIte]
            exact hSafe.bijection k b
        stoppedClean := hSafe.stoppedClean }
  | @stop l _ =>
    refine
      { permitsNodup := fun k => by
          dsimp only [updateLane]; split
          · subst_vars; exact hSafe.askingNodup k
          · exact hSafe.permitsNodup k
        queuedNodup := fun k => by
          dsimp only [updateLane]; split
          · exact List.nodup_nil
          · exact hSafe.queuedNodup k
        askingNodup := hSafe.askingNodup
        waitingLanesNodup := fun w hw => by
          obtain ⟨u, hu, _, hLanes, hNe⟩ := mem_stripLaneFromWaiting hw
          have hUNd := (hSafe.waitingLanesNodup u hu).1
          exact ⟨hLanes ▸ hUNd.filter _, hNe⟩
        disjointQA := fun k b => by
          dsimp only [updateLane]; split
          · rintro ⟨h, _⟩; exact nomatch h
          · exact hSafe.disjointQA k b
        disjointQW := fun k b hbQ w hw hAddr => by
          dsimp only [updateLane] at hbQ; split at hbQ
          · exact nomatch hbQ
          · rename_i hkl
            obtain ⟨u, hu, hUAddr, hLanes, _⟩ := mem_stripLaneFromWaiting hw
            rw [hLanes]
            intro hkIn
            rw [List.mem_filter] at hkIn
            exact hSafe.disjointQW k b hbQ u hu (hUAddr.trans hAddr) hkIn.1
        disjointAW := fun k b hbA w hw hAddr => by
          obtain ⟨u, hu, hUAddr, hLanes, _⟩ := mem_stripLaneFromWaiting hw
          rw [hLanes]
          intro hkIn
          rw [List.mem_filter] at hkIn
          exact hSafe.disjointAW k b hbA u hu (hUAddr.trans hAddr) hkIn.1
        waitingUnique := fun k b => by
          by_cases hkl : k = l
          · subst hkl; rw [countWaiting_stripLane_self]; omega
          · rw [countWaiting_stripLane_other s.waiting hkl]; exact hSafe.waitingUnique k b
        bijection := fun k b => by
          dsimp only [updateLane, OccupiedInLane]
          by_cases hkl : k = l
          · subst hkl
            simp only [↓reduceIte, List.not_mem_nil, false_or]
            constructor
            · intro hA; exact Or.inl hA
            · rintro (hA | ⟨w, hw, _, hkIn⟩)
              · exact hA
              · obtain ⟨_, _, _, hLanes, _⟩ := mem_stripLaneFromWaiting hw
                rw [hLanes, List.mem_filter] at hkIn
                simp at hkIn
          · simp only [hkl, ↓reduceIte]
            rw [hSafe.bijection k b]
            unfold OccupiedInLane
            constructor
            · rintro (hQ | hA | ⟨u, hu, hAddr, hkIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · refine Or.inr (Or.inr ?_)
                let rest := u.lanes.filter fun j => decide (j ≠ l)
                have hkRest : k ∈ rest := List.mem_filter.mpr ⟨hkIn, decide_eq_true hkl⟩
                have hNotEmpty : rest.isEmpty = false := by
                  cases hR : rest with
                  | nil => simp [hR] at hkRest
                  | cons _ _ => rfl
                refine ⟨⟨u.addr, rest⟩, ?_, hAddr, hkRest⟩
                unfold stripLaneFromWaiting
                rw [List.mem_filterMap]
                refine ⟨u, hu, ?_⟩
                dsimp only
                have hIf : (if rest.isEmpty = true then none
                    else some (WaitingOffer.mk u.addr rest)) = some (WaitingOffer.mk u.addr rest) := by
                  simp [hNotEmpty]
                exact hIf
            · rintro (hQ | hA | ⟨w, hw, hAddr, hkIn⟩)
              · exact Or.inl hQ
              · exact Or.inr (Or.inl hA)
              · obtain ⟨u, hu, hUAddr, hLanes, _⟩ := mem_stripLaneFromWaiting hw
                rw [hLanes, List.mem_filter] at hkIn
                exact Or.inr (Or.inr ⟨u, hu, hUAddr.trans hAddr, hkIn.1⟩)
        stoppedClean := fun k hk => by
          dsimp only [updateLane] at hk ⊢
          by_cases hkl : k = l
          · subst hkl
            simp only [↓reduceIte]
            refine ⟨trivial, fun w hw => ?_⟩
            obtain ⟨_, _, _, hLanes, _⟩ := mem_stripLaneFromWaiting hw
            rw [hLanes]; simp
          · simp only [hkl, ↓reduceIte] at hk ⊢
            obtain ⟨hQ, hW⟩ := hSafe.stoppedClean k hk
            refine ⟨hQ, fun w hw => ?_⟩
            obtain ⟨u, hu, _, hLanes, _⟩ := mem_stripLaneFromWaiting hw
            rw [hLanes, List.mem_filter]
            intro h; exact hW u hu h.1 }

/-- Every reachable state satisfies `Safe`. -/
theorem reachable_safe {room workers : Lane → Nat} {s : State Lane Addr}
    (hReach : Reachable room workers s) : Safe s := by
  induction hReach with
  | init => exact init_safe
  | step _ hStep ih => exact step_preserves ih hStep

/-! ## Public Unbounded Safety Theorems -/

/-- Per-lane address mutual exclusion: in every reachable state, across arbitrary lanes,
    addresses, and capacities, no address appears more than once in any lane. -/
theorem per_lane_mutex {room workers : Lane → Nat} {s : State Lane Addr}
    (hReach : Reachable room workers s) (l : Lane) (a : Addr) :
    countInLane s l a ≤ 1 := by
  have hSafe := reachable_safe hReach
  unfold countInLane
  have hQLe := count_le_one_of_nodup (a := a) (hSafe.queuedNodup l)
  have hALe := count_le_one_of_nodup (a := a) (hSafe.askingNodup l)
  have hWLe := hSafe.waitingUnique l a
  by_cases hQ : a ∈ s.queued l
  · have hA0 : (s.asking l).count a = 0 :=
      count_eq_zero_of_not_mem fun hA => hSafe.disjointQA l a ⟨hQ, hA⟩
    have hW0 : countWaiting s.waiting l a = 0 :=
      (countWaiting_eq_zero_iff s.waiting l a).mpr (hSafe.disjointQW l a hQ)
    omega
  · have hQ0 : (s.queued l).count a = 0 := count_eq_zero_of_not_mem hQ
    by_cases hA : a ∈ s.asking l
    · have hW0 : countWaiting s.waiting l a = 0 :=
        (countWaiting_eq_zero_iff s.waiting l a).mpr (hSafe.disjointAW l a hA)
      omega
    · have hA0 : (s.asking l).count a = 0 := count_eq_zero_of_not_mem hA
      omega

/-- Permit-occupancy bijection: in every reachable state, an address holds a permit in lane `l`
    if and only if it is queued, being asked, or waiting for room in lane `l`. -/
theorem permit_bijection {room workers : Lane → Nat} {s : State Lane Addr}
    (hReach : Reachable room workers s) (l : Lane) (a : Addr) :
    a ∈ s.permits l ↔ OccupiedInLane s l a :=
  (reachable_safe hReach).bijection l a

/-- Clean stop/release: in every reachable state, if lane `l` is stopped, then its queue is empty,
    no waiting offer targets `l`, and every permit still held in `l` belongs to an in-flight
    asking worker. -/
theorem clean_stop {room workers : Lane → Nat} {s : State Lane Addr}
    (hReach : Reachable room workers s) (l : Lane) (hStopped : s.stopped l = true) :
    s.queued l = [] ∧ (∀ w ∈ s.waiting, l ∉ w.lanes) ∧
      (∀ a ∈ s.permits l, a ∈ s.asking l) := by
  have hSafe := reachable_safe hReach
  obtain ⟨hQ, hW⟩ := hSafe.stoppedClean l hStopped
  refine ⟨hQ, hW, fun a hPerm => ?_⟩
  rcases (hSafe.bijection l a).mp hPerm with hInQ | hInA | ⟨w, hw, _, hInW⟩
  · rw [hQ] at hInQ; exact nomatch hInQ
  · exact hInA
  · exact absurd hInW (hW w hw)

/-- Producer `except` / `leave_out` exclusion: filtering table candidates by `!permits` guarantees
    no returned candidate is already queued, being asked, or waiting in lane `l`. -/
def producerExcept (s : State Lane Addr) (l : Lane) (candidates : List Addr) : List Addr :=
  candidates.filter fun a => decide (a ∉ s.permits l)

theorem except_excludes_occupied {room workers : Lane → Nat} {s : State Lane Addr}
    (hReach : Reachable room workers s) (l : Lane) (candidates : List Addr)
    (a : Addr) (hMem : a ∈ producerExcept s l candidates) :
    ¬ OccupiedInLane s l a := by
  unfold producerExcept at hMem
  rw [List.mem_filter] at hMem
  have hNotPerm : a ∉ s.permits l := of_decide_eq_true hMem.2
  exact mt (permit_bijection hReach l a).mpr hNotPerm

end Model

end Bitmagnet.Crawler.OneEach

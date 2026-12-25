module
public import MetadataExchange.Proof.Pieces
/-! What holds after every history of messages. This is about `Spec.lean` alone. -/

@[expose] public section

namespace MetadataExchange

variable {α : Type} {size : Nat} {arrived : Arrived α} {m : Message α}

/-! ## One message -/

theorem Brings.toNat {i : Nat} (h : Brings size arrived m i) : m.piece.toNat = i := by
  have := h.number; omega

theorem after_rejection (h : m.IsRejection) : arrived.after size m = none := by
  unfold Arrived.after; rw [ite_eq_left h]

theorem after_other (h : ¬ m.IsRejection) (h' : ¬ m.IsPiece) : arrived.after size m = some arrived := by
  unfold Arrived.after; rw [ite_eq_right h, ite_eq_left h']

theorem not_both (h : m.IsPiece) : ¬ m.IsRejection := by
  unfold Message.IsPiece Message.IsRejection at *; omega

theorem after_piece {i : Nat} (h : Brings size arrived m i) :
    arrived.after size m = some (arrived.add i m.bytes) := by
  unfold Arrived.after
  rw [ite_eq_right (not_both h.isPiece), ite_eq_right (fun n => n h.isPiece), h.toNat, ite_eq_left h]

theorem after_refused (h : m.IsPiece) (h' : ¬ ∃ i, Brings size arrived m i) : arrived.after size m = none := by
  unfold Arrived.after
  rw [ite_eq_right (not_both h), ite_eq_right (fun n => n h), ite_eq_right fun b => h' ⟨_, b⟩]

/-- What a message that isn't refused does. -/
theorem after_some {next : Arrived α} (h : arrived.after size m = some next) :
    (¬ m.IsPiece ∧ ¬ m.IsRejection ∧ next = arrived) ∨
      ∃ i, Brings size arrived m i ∧ next = arrived.add i m.bytes := by
  by_cases r : m.IsRejection
  · rw [after_rejection r] at h; cases h
  by_cases p : m.IsPiece
  · by_cases b : ∃ i, Brings size arrived m i
    · obtain ⟨i, b⟩ := b
      rw [after_piece b] at h
      exact .inr ⟨i, b, (Option.some.inj h).symm⟩
    · rw [after_refused p b] at h; cases h
  · rw [after_other r p] at h
    exact .inl ⟨p, r, (Option.some.inj h).symm⟩

/-! ## All messages -/

/-- Everything that has arrived is a piece of this metadata, with its length. -/
def Fits (size : Nat) (arrived : Arrived α) : Prop :=
  ∀ i b, arrived i = some b → i < count size ∧ b.length = lengthOf size i

theorem fits_after {next : Arrived α} (f : Fits size arrived) (h : arrived.after size m = some next) :
    Fits size next := by
  rcases after_some h with ⟨_, _, rfl⟩ | ⟨i, b, rfl⟩
  · exact f
  · intro j c hc
    unfold Arrived.add at hc
    by_cases e : j = i
    · rw [ite_eq_left e] at hc
      cases hc
      exact e ▸ ⟨b.exists_, b.whole⟩
    · rw [ite_eq_right e] at hc; exact f j c hc

/-- Complete metadata has every piece, and each is what a message has brought for it. -/
theorem complete_from : ∀ {ms : List (Message α)} {arrived : Arrived α}, Fits size arrived → ∀ {last},
    arrived.history size ms = .complete last → last.All size ∧ Fits size last ∧
      ∀ i b, last i = some b → arrived i = some b ∨ ∃ m ∈ ms, m.IsPiece ∧ m.piece = i ∧ m.bytes = b
  | [], _, _, _, h => by simp [Arrived.history] at h
  | m :: ms, arrived, f, last, h => by
    unfold Arrived.history at h
    cases a : arrived.after size m with
    | none => rw [a] at h; cases h
    | some next =>
      rw [a] at h
      simp only at h
      have f' := fits_after f a
      -- what the first message brought
      have first : ∀ i b, next i = some b → arrived i = some b ∨ (m.IsPiece ∧ m.piece = i ∧ m.bytes = b) := by
        intro i b hb
        rcases after_some a with ⟨_, _, rfl⟩ | ⟨j, br, rfl⟩
        · exact .inl hb
        · unfold Arrived.add at hb
          by_cases e : i = j
          · rw [ite_eq_left e] at hb
            exact .inr ⟨br.isPiece, e ▸ br.number, Option.some.inj hb⟩
          · rw [ite_eq_right e] at hb; exact .inl hb
      by_cases all : next.All size
      · rw [ite_eq_left all] at h
        cases h
        refine ⟨all, f', fun i b hb => ?_⟩
        rcases first i b hb with old | new
        · exact .inl old
        · exact .inr ⟨m, List.mem_cons_self, new⟩
      · rw [ite_eq_right all] at h
        obtain ⟨h1, h2, h3⟩ := complete_from f' h
        refine ⟨h1, h2, fun i b hb => ?_⟩
        rcases h3 i b hb with old | ⟨n, hn, new⟩
        · rcases first i b old with old | new
          · exact .inl old
          · exact .inr ⟨m, List.mem_cons_self, new⟩
        · exact .inr ⟨n, List.mem_cons_of_mem _ hn, new⟩

theorem Arrived.join_length {last : Arrived α} (all : last.All size) (f : Fits size last) :
    (last.join size).length = size := by
  refine MetadataExchange.join_length fun i hi => ?_
  obtain ⟨b, hb⟩ := Option.isSome_iff_exists.1 (all i hi)
  rw [hb]; exact (f i b hb).2

theorem Arrived.cut_join {last : Arrived α} (all : last.All size) (f : Fits size last) {i : Nat} {b : List α}
    (h : last i = some b) : cut (last.join size) i = b := by
  unfold Arrived.join
  rw [MetadataExchange.cut_join (f := fun i => (last i).getD []) _ (f i b h).1, h]; rfl
  intro j hj
  obtain ⟨c, hc⟩ := Option.isSome_iff_exists.1 (all j hj)
  rw [hc]; exact (f j c hc).2

/-! ## The end -/

/-- How many pieces are there. -/
def Arrived.number (size : Nat) (arrived : Arrived α) : Nat :=
  (List.range (count size)).countP fun i => (arrived i).isSome

theorem countP_add {p : Nat → Bool} {i : Nat} (hi : p i = false) : ∀ {l : List Nat}, l.Nodup →
    l.countP (fun j => j == i || p j) = l.countP p + if i ∈ l then 1 else 0
  | [], _ => rfl
  | j :: l, h => by
    rw [List.nodup_cons] at h
    rw [List.countP_cons, List.countP_cons, countP_add hi h.2]
    by_cases e : j = i
    · subst e
      simp [h.1, hi]
    · have e' : i ≠ j := fun x => e x.symm
      simp only [List.mem_cons, e', false_or, show (j == i) = false by simpa using e, Bool.false_or]
      omega

theorem number_add {i : Nat} {b : List α} (missing : arrived i = none) (some : i < count size) :
    (arrived.add i b).number size = arrived.number size + 1 := by
  unfold Arrived.number
  have := countP_add (p := fun i => (arrived i).isSome) (i := i) (by simp [missing]) (List.nodup_range (n := count size))
  rw [ite_eq_left (List.mem_range.2 some)] at this
  rw [← this]
  congr 1
  funext j
  unfold Arrived.add
  by_cases e : j = i <;> simp [e]

theorem number_lt (h : ¬ arrived.All size) : arrived.number size < count size := by
  refine Nat.lt_of_le_of_ne ?_ fun e => h ?_
  · exact Nat.le_trans List.countP_le_length (by simp)
  · have : (List.range (count size)).countP (fun i => (arrived i).isSome) = (List.range (count size)).length := by
      rw [List.length_range]; exact e
    exact fun i hi => List.countP_eq_length.1 this i (List.mem_range.2 hi)

/-- Each piece that is taken is one that was missing. -/
theorem waiting_number : ∀ {ms : List (Message α)} {arrived last : Arrived α}, ¬ arrived.All size →
    arrived.history size ms = .waiting last →
      last.number size = arrived.number size + (ms.filter fun m => decide m.IsPiece).length ∧ ¬ last.All size
  | [], _, _, no, h => by simp only [Arrived.history, State.waiting.injEq] at h; subst h; exact ⟨by simp, no⟩
  | m :: ms, arrived, last, no, h => by
    unfold Arrived.history at h
    cases a : arrived.after size m with
    | none => rw [a] at h; cases h
    | some next =>
      rw [a] at h
      simp only at h
      by_cases all : next.All size
      · rw [ite_eq_left all] at h; cases h
      · rw [ite_eq_right all] at h
        obtain ⟨h1, h2⟩ := waiting_number all h
        refine ⟨?_, h2⟩
        rcases after_some a with ⟨p, _, rfl⟩ | ⟨i, b, rfl⟩
        · rw [h1, List.filter_cons_of_neg (by simpa using p)]
        · rw [h1, List.filter_cons_of_pos (by simpa using b.isPiece), number_add b.missing b.exists_]
          simp only [List.length_cons]; omega

/-! ## A peer that has the metadata -/

/-- The message brings a piece of this metadata, and says nothing that is wrong. -/
structure Sends (whole : List α) (m : Message α) (i : Nat) : Prop where
  sameSize : ∀ said, m.size = some said → said = whole.length
  number : m.piece = i
  exists_ : i < count whole.length
  bytes : m.bytes = cut whole i

/-- The peer sends every piece of this metadata once, in any order. Messages of other kinds may be between them. -/
structure Honest (whole : List α) (ms : List (Message α)) : Prop where
  noRejection : ∀ m ∈ ms, ¬ m.IsRejection
  right : ∀ m ∈ ms, m.IsPiece → ∃ i, Sends whole m i
  once : ((ms.filter fun m => decide m.IsPiece).map (·.piece)).Nodup
  all : ∀ i < count whole.length, ∃ m ∈ ms, m.IsPiece ∧ m.piece = (i : Int)

theorem honest_from {whole : List α} : ∀ {ms : List (Message α)} {arrived : Arrived α},
    (∀ i b, arrived i = some b → b = cut whole i) →
    (∀ m ∈ ms, ¬ m.IsRejection) → (∀ m ∈ ms, m.IsPiece → ∃ i, Sends whole m i) →
    ((ms.filter fun m => decide m.IsPiece).map (·.piece)).Nodup →
    (∀ m ∈ ms, m.IsPiece → arrived m.piece.toNat = none) →
    (∀ i < count whole.length, (arrived i).isSome ∨ ∃ m ∈ ms, m.IsPiece ∧ m.piece = (i : Int)) →
    ¬ arrived.All whole.length →
    ∃ last, arrived.history whole.length ms = .complete last ∧ last.All whole.length ∧
      ∀ i b, last i = some b → b = cut whole i
  | [], arrived, _, _, _, _, _, all, notAll => by
    refine absurd (fun i hi => ?_) notAll
    rcases all i hi with h | ⟨m, hm, _⟩
    · exact h
    · cases hm
  | m :: ms, arrived, right, noRej, sends, once, new, all, notAll => by
    unfold Arrived.history
    by_cases p : m.IsPiece
    · obtain ⟨i, s⟩ := sends m List.mem_cons_self p
      have num : m.piece.toNat = i := by have := s.number; omega
      have b : Brings whole.length arrived m i :=
        ⟨p, s.sameSize, s.number, s.exists_, num ▸ new m List.mem_cons_self p, by rw [s.bytes, cut_length]⟩
      rw [after_piece b]
      simp only
      have right' : ∀ j c, arrived.add i m.bytes j = some c → c = cut whole j := by
        intro j c hc
        unfold Arrived.add at hc
        by_cases e : j = i
        · rw [ite_eq_left e] at hc; cases hc; rw [e]; exact s.bytes
        · rw [ite_eq_right e] at hc; exact right j c hc
      by_cases done : (arrived.add i m.bytes).All whole.length
      · rw [ite_eq_left done]; exact ⟨_, rfl, done, right'⟩
      · rw [ite_eq_right done]
        rw [List.filter_cons_of_pos (by simpa using p), List.map_cons, List.nodup_cons] at once
        refine honest_from right' (fun n hn => noRej n (List.mem_cons_of_mem _ hn))
          (fun n hn => sends n (List.mem_cons_of_mem _ hn)) once.2 (fun n hn hp => ?_) (fun j hj => ?_) done
        · -- no later message has the same number
          obtain ⟨j, t⟩ := sends n (List.mem_cons_of_mem _ hn) hp
          have other : n.piece ≠ m.piece := fun e => once.1 (e ▸ List.mem_map_of_mem
            (List.mem_filter.2 ⟨hn, by simpa using hp⟩))
          have : n.piece.toNat ≠ i := by have := t.number; have := s.number; omega
          unfold Arrived.add
          rw [ite_eq_right this]
          exact new n (List.mem_cons_of_mem _ hn) hp
        · unfold Arrived.add
          by_cases e : j = i
          · rw [ite_eq_left e]; exact .inl rfl
          · rw [ite_eq_right e]
            rcases all j hj with h | ⟨n, hn, hp, eq⟩
            · exact .inl h
            · rcases List.mem_cons.1 hn with rfl | hn
              · have := s.number; omega
              · exact .inr ⟨n, hn, hp, eq⟩
    · rw [after_other (noRej m List.mem_cons_self) p]
      simp only
      rw [ite_eq_right notAll]
      rw [List.filter_cons_of_neg (by simpa using p)] at once
      refine honest_from right (fun n hn => noRej n (List.mem_cons_of_mem _ hn))
        (fun n hn => sends n (List.mem_cons_of_mem _ hn)) once (fun n hn => new n (List.mem_cons_of_mem _ hn))
        (fun j hj => ?_) notAll
      rcases all j hj with h | ⟨n, hn, hp, eq⟩
      · exact .inl h
      · rcases List.mem_cons.1 hn with rfl | hn
        · exact absurd hp p
        · exact .inr ⟨n, hn, hp, eq⟩

theorem honest_complete {whole : List α} {ms : List (Message α)} (some : whole ≠ []) (h : Honest whole ms) :
    ∃ last, Arrived.nothing.history whole.length ms = .complete last ∧ last.join whole.length = whole := by
  have one : 0 < count whole.length := lt_count.2 (by simpa using List.length_pos_iff.2 some)
  obtain ⟨last, h1, h2, h3⟩ := honest_from (arrived := Arrived.nothing) (fun _ _ e => by cases e) h.noRejection
    h.right h.once (fun _ _ _ => rfl) (fun i hi => .inr (h.all i hi)) (fun all => by simpa [Arrived.nothing] using all 0 one)
  refine ⟨last, h1, ?_⟩
  conv => rhs; rw [← cuts_join whole]
  unfold Arrived.join
  rw [List.flatMap_def, List.flatMap_def]
  congr 1
  apply List.map_congr_left
  intro i hi
  obtain ⟨b, hb⟩ := Option.isSome_iff_exists.1 (h2 i (List.mem_range.1 hi))
  rw [hb]; exact h3 i b hb

end MetadataExchange

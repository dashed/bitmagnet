module
public import MetadataExchange.Translated
public import MetadataExchange.Spec
/-! The greeting and the offer: the translated code against `Spec.lean`. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataExchange

namespace bitmagnet_metadata_exchange

/-- Bytes as numbers. -/
def numbers (l : List U8) : List Nat := l.map (·.val)

theorem numbers_inj {a b : List U8} : numbers a = numbers b ↔ a = b :=
  (List.map_injective_iff.2 fun x y h => by scalar_tac).eq_iff

theorem extensions_at : EXTENSIONS_AT.val = 25 := by simp [EXTENSIONS_AT]
theorem hash_at : HASH_AT.val = 28 := by simp [HASH_AT]
theorem peer_at : PEER_AT.val = 48 := by simp [PEER_AT]

theorem protocol_eq : numbers PROTOCOL.val = protocol := by
  unfold PROTOCOL; rfl

/-- One more byte of `id` in its place. -/
theorem splice {α : Type} {l id : List α} {a i : Nat} (hl : a + i < l.length) (hi : i < id.length) :
    (l.take a ++ id.take i ++ l.drop (a + i)).set (a + i) id[i] =
      l.take a ++ id.take (i + 1) ++ l.drop (a + (i + 1)) := by
  have len : (l.take a ++ id.take i).length = a + i := by simp <;> omega
  rw [List.set_append_right _ _ (Nat.le_of_eq len), len, Nat.sub_self, List.drop_eq_getElem_cons hl,
    List.set_cons_zero, List.take_succ_eq_append_getElem hi, Nat.add_assoc]
  simp only [List.append_assoc, List.cons_append, List.nil_append]

theorem put_spec (said : Array U8 68#usize) («at» : Usize) (id : Array U8 20#usize) (fits : «at».val + 20 ≤ 68) :
    put said «at» id ⦃ r => r.val = said.val.take «at».val ++ id.val ++ said.val.drop («at».val + 20) ⦄ := by
  have l68 : said.val.length = 68 := by simp
  have l20 : id.val.length = 20 := by simp
  unfold put put_loop
  apply loop.spec_decr_nat (fun s => 20 - s.2.val) (fun s => s.2.val ≤ 20 ∧
    s.1.val = said.val.take «at».val ++ id.val.take s.2.val ++ said.val.drop («at».val + s.2.val))
  · rintro ⟨now, i⟩ ⟨top, done⟩
    simp only at top done ⊢
    unfold put_loop.body
    by_cases more : i < 20#usize
    · have lt : i.val < 20 := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Array.index_usize_spec id i (by simp; omega))
      intro x hx
      step as ⟨j, hj⟩
      apply spec_bind (Array.update_spec now j x (by simp; omega))
      intro next hnext
      step as ⟨k, hk⟩
      refine ⟨by omega, ?_, by omega⟩
      rw [hnext, hk]
      simp only [Array.set_val_eq, done, hj, hx]
      exact splice (by omega) (by omega)
    · have all : i.val = 20 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      rw [done, all, show id.val.take 20 = id.val from List.take_of_length_le (by omega)]
  · simp

theorem has_spec (said : Array U8 68#usize) («at» : Usize) (id : Array U8 20#usize) (fits : «at».val + 20 ≤ 68) :
    has said «at» id ⦃ r => r = true ↔ (said.val.drop «at».val).take 20 = id.val ⦄ := by
  have l68 : said.val.length = 68 := by simp
  have l20 : id.val.length = 20 := by simp
  have same : (said.val.drop «at».val).take 20 = id.val ↔
      ∀ j, (h : j < 20) → said.val[«at».val + j]'(by omega) = id.val[j]'(by omega) := by
    constructor
    · intro eq j h
      have := List.getElem_of_eq eq.symm (i := j) (by omega)
      rw [this, List.getElem_take, List.getElem_drop]
    · intro all
      apply List.ext_getElem (by simp [l68]; omega)
      intro j h1 h2
      rw [List.getElem_take, List.getElem_drop]
      exact all j (by omega)
  unfold has has_loop
  apply loop.spec_decr_nat (fun s => 20 - s.val) (fun s => s.val ≤ 20 ∧
    ∀ j, (h : j < s.val) → (h' : j < 20) → said.val[«at».val + j]'(by omega) = id.val[j]'(by omega))
  · rintro i ⟨top, done⟩
    unfold has_loop.body
    by_cases more : i < 20#usize
    · have lt : i.val < 20 := by scalar_tac
      simp only [more, ite_true]
      step as ⟨j, hj⟩
      apply spec_bind (Array.index_usize_spec said j (by simp; omega))
      intro x hx
      apply spec_bind (Array.index_usize_spec id i (by simp; omega))
      intro y hy
      simp only [hj] at hx
      by_cases eq : x = y
      · simp only [eq, bne_self_eq_false, Bool.false_eq_true, ite_false]
        step as ⟨k, hk⟩
        refine ⟨by omega, ?_, by omega⟩
        intro n h h'
        rcases Nat.lt_succ_iff_lt_or_eq.1 (by omega : n < i.val + 1) with old | rfl
        · exact done n old h'
        · rw [← hx, ← hy, eq]
      · simp only [bne_iff_ne, ne_eq, eq, not_false_eq_true, ite_true, spec_ok]
        rw [same]
        simp only [Bool.false_eq_true, false_iff]
        intro all
        exact eq (by rw [hx, hy]; exact all i.val lt)
    · have all : i.val = 20 := by scalar_tac
      simp only [more, ite_false, spec_ok, true_iff]
      rw [same]
      exact fun j h => done j (by omega) h
  · exact ⟨by simp, fun j h => absurd h (by simp)⟩

theorem hello_spec (asked : Asked) (us : Array U8 20#usize) :
    asked.hello us ⦃ r => numbers r.val = hello (numbers asked.hash.val) (numbers us.val) ⦄ := by
  have l20 : asked.hash.val.length = 20 := by simp
  have u20 : us.val.length = 20 := by simp
  unfold Asked.hello
  simp only
  apply spec_bind (put_spec _ 0#usize PROTOCOL (by simp))
  intro h1 e1
  apply spec_bind (Array.update_spec h1 EXTENSIONS_AT EXTENSIONS (by simp [EXTENSIONS_AT]))
  intro h2 e2
  apply spec_bind (Array.update_spec h2 DHT_AT DHT (by simp [DHT_AT]))
  intro h3 e3
  apply spec_bind (put_spec h3 HASH_AT asked.hash (by simp [HASH_AT]))
  intro h4 e4
  apply spec_mono (put_spec h4 PEER_AT us (by simp [PEER_AT]))
  intro r e5
  have first : h3.val.take 28 = PROTOCOL.val ++ [0#u8, 0#u8, 0#u8, 0#u8, 0#u8, 16#u8, 0#u8, 1#u8] := by
    rw [e3, e2]
    simp only [Array.set_val_eq, e1]
    unfold PROTOCOL EXTENSIONS_AT EXTENSIONS DHT_AT DHT
    rfl
  have l68 : h4.val.length = 68 := by simp
  have start : h4.val.take 48 = PROTOCOL.val ++ [0#u8, 0#u8, 0#u8, 0#u8, 0#u8, 16#u8, 0#u8, 1#u8] ++ asked.hash.val := by
    rw [e4, hash_at, first]
    exact List.take_left' (by simp [l20])
  have rest : h4.val.drop (48 + 20) = [] := List.drop_of_length_le (by omega)
  rw [e5, peer_at, start, rest, List.append_nil]
  unfold hello
  rw [← protocol_eq]
  simp [numbers]

theorem answered_spec (asked : Asked) (said : Array U8 68#usize) :
    asked.answered said ⦃ r => match r with
      | .Ok greeted => Answers (numbers asked.hash.val) (numbers said.val) ∧ greeted.hash = asked.hash
      | .Err _ => ¬ Answers (numbers asked.hash.val) (numbers said.val) ⦄ := by
  have l68 : said.val.length = 68 := by simp
  have iff : Answers (numbers asked.hash.val) (numbers said.val) ↔ (said.val.drop 0).take 20 = PROTOCOL.val ∧
      ¬ (said.val[25]'(by omega) &&& EXTENSIONS) = 0#u8 ∧ (said.val.drop 28).take 20 = asked.hash.val := by
    have bit : (numbers said.val).getD 25 0 = (said.val[25]'(by omega)).val := by
      simp [numbers, List.getD_eq_getElem?_getD, l68]
    have one : ((said.val[25]'(by omega)).val.testBit 4 = true) ↔ ¬ (said.val[25]'(by omega) &&& EXTENSIONS) = 0#u8 := by
      generalize said.val[25]'(by omega) = b
      have and : (b &&& EXTENSIONS).val = b.val &&& 16 := by simp [EXTENSIONS]
      have zero : (b &&& EXTENSIONS) = 0#u8 ↔ b.val &&& 16 = 0 := by rw [← and]; scalar_tac
      rw [zero]
      rw [show 16 = 2 ^ 4 from rfl, Nat.and_two_pow]
      cases b.val.testBit 4 <;> simp
    constructor
    · rintro ⟨p, e, h⟩
      rw [bit] at e
      refine ⟨?_, one.1 e, ?_⟩
      · rw [← protocol_eq] at p; apply numbers_inj.1; rw [← p]; simp [numbers]
      · apply numbers_inj.1; rw [← h]; simp [numbers]
    · rintro ⟨p, e, h⟩
      refine ⟨?_, by rw [bit]; exact one.2 e, ?_⟩
      · rw [← protocol_eq, ← p]; simp [numbers]
      · rw [← h]; simp [numbers]
  rw [iff]
  unfold Asked.answered
  apply spec_bind (has_spec said 0#usize PROTOCOL (by simp))
  intro p hp
  cases p with
  | false => simp at hp ⊢; intro h; exact absurd h hp
  | true =>
    simp only [ite_true]
    apply spec_bind (Array.index_usize_spec said EXTENSIONS_AT (by simp [EXTENSIONS_AT]))
    intro b hb
    simp only [extensions_at] at hb
    simp only [lift, bind_ok]
    by_cases e : (b &&& EXTENSIONS) = 0#u8
    · simp only [e, ite_true, spec_ok]
      rintro ⟨_, no, _⟩
      exact no (hb ▸ e)
    · simp only [e, ite_false]
      apply spec_bind (has_spec said HASH_AT asked.hash (by simp [HASH_AT]))
      intro h hh
      simp only [hash_at] at hh
      cases h with
      | false => simp at hh ⊢; intro _ _ h; exact absurd h hh
      | true =>
        simp only [ite_true, spec_ok]
        exact ⟨⟨by simpa using hp, hb ▸ e, hh.1 rfl⟩, trivial⟩

end bitmagnet_metadata_exchange

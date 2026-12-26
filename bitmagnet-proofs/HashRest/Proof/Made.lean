module
public import HashRest.Proof.Ends
/-! Whatever minutes a bucket was told, also if the clock went back or after many years. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open HashRest

namespace bitmagnet_hash_rest

variable {bucket : Slice Entry}

/-- All entries of the bucket are of the kind that the code makes. -/
def AllSound (l : List Entry) : Prop := ∀ e ∈ l, Sound e

theorem AllSound.set {l : List Entry} (h : AllSound l) {e : Entry} (he : Sound e) (i : Nat) : AllSound (l.set i e) := by
  intro f hf
  rcases List.mem_or_eq_of_mem_set hf with h' | rfl
  · exact h f h'
  · exact he

theorem AllSound.used (h : AllSound bucket.val) {p i : Nat} (lt : i < bucket.val.length)
    (here : isOf p bucket.val[i]) : 1 ≤ bucket.val[i].bits.val % 8 ∧ bucket.val[i].bits.val % 8 ≤ 5 := by
  rcases h _ (List.getElem_mem lt) with h | h
  · exact absurd h here.1
  · exact h

/-- What the code says of a hash is one of the small numbers of failures. Whether it rests depends on an entry that
stays the same in all minutes. -/
theorem known_made (made : AllSound bucket.val) (key : Key) (hash : Nat) (same : hash = key.mark.val / 8388608) :
    (∀ now : U64, known bucket key now ⦃ r => r.failures.val = 0 ∧ r.rests = false ⦄) ∨
      ∃ i, ∃ lt : i < bucket.val.length, isOf hash bucket.val[i] ∧ ∀ now : U64, known bucket key now ⦃ r =>
        r.failures.val = bucket.val[i].bits.val % 8 - 1 ∧ (r.rests = true ↔ mayRest key.group = true ∧ 1048215 <
          (bucket.val[i].bits.val / 8 % 1048576 + 1048576 - now.val % 1048576 + 1048215) % 1048576) ⦄ := by
  have found (print : U64) (hp : print.val = hash) : ∃ at1 : Usize, place_of bucket print = ok at1 ∧
      ((bucket.val.length ≤ at1.val) ∨ ∃ lt : at1.val < bucket.val.length, isOf hash bucket.val[at1.val]) := by
    obtain ⟨at1, eq, top, _, here⟩ := value_of (place_of_spec bucket print)
    refine ⟨at1, eq, ?_⟩
    by_cases lt : at1.val < bucket.val.length
    · exact .inr ⟨lt, hp ▸ here lt⟩
    · exact .inl (by omega)
  obtain ⟨rest, hrest, hr⟩ := value_of REST_OF_MARK_spec
  obtain ⟨print, hprint, hp⟩ := UScalar.div_spec key.mark (y := rest) (by omega)
  rw [hr] at hp
  obtain ⟨at1, eq, h⟩ := found print (by rw [hp, same])
  rcases h with out | ⟨lt, here⟩
  · refine .inl fun now => ?_
    unfold known
    simp only [hrest, hprint, eq, bind_ok]
    have more : ¬ at1 < Slice.len bucket := by scalar_tac
    simp [more]
  · refine .inr ⟨at1.val, lt, here, fun now => ?_⟩
    unfold known
    simp only [hrest, hprint, eq, bind_ok]
    have less : at1 < Slice.len bucket := by scalar_tac
    simp only [less, ite_true]
    apply spec_bind (Slice.index_usize_spec bucket at1 lt)
    intro e he
    apply spec_bind (failures_spec e (he ▸ (made.used lt here).1))
    intro n hn
    rw [may_rest_eq]
    simp only [bind_ok]
    cases mayRest key.group with
    | false => simp [hn, he]
    | true =>
      simp only [ite_true]
      apply spec_bind (ends_spec e now)
      intro m hm
      apply spec_bind OVER_spec
      intro o ho
      simp only [spec_ok, decide_eq_true_eq, true_and]
      refine ⟨by rw [hn, he], ?_⟩
      rw [← he, ← hm]
      constructor <;> intro h <;> scalar_tac

theorem change_made (before : Known) (few : before.failures.val ≤ 4) (ended : End) :
    change before ended ⦃ c => ∀ m f, c = .Rest m f → m.val ≤ 360 ∧ f.val ≤ 4 ⦄ := by
  unfold change LONGEST MOST_FAILURES AFTER_BUSY
  cases ended with
  | Found => simp
  | NoAnswer => simp
  | NoRoom => simp
  | Failed =>
    cases before.rests with
    | true => simp
    | false =>
      simp only [Bool.false_eq_true, ite_false]
      apply spec_mono (after_failures_spec before.failures)
      rintro _ ⟨m, f, rfl, hm, hf⟩ m' f' same
      cases same
      exact ⟨by rw [hm]; exact restAfter_le _, by omega⟩
  | Unreadable =>
    cases before.rests with
    | true => simp
    | false =>
      simp only [Bool.false_eq_true, ite_false, spec_ok]
      intro m f same; cases same; simp
  | Busy =>
    cases before.rests with
    | true => simp
    | false =>
      simp only [Bool.false_eq_true, ite_false, spec_ok]
      intro m f same; cases same; simpa using few

theorem leaves_before_made (one other : Entry) (now : U64) : leaves_before one other now ⦃ _ => True ⦄ := by
  unfold leaves_before
  apply spec_bind (is_free_spec other)
  intro f _
  cases f with
  | true => simp
  | false =>
    simp only [Bool.false_eq_true, ite_false]
    apply spec_bind (is_free_spec one)
    intro g _
    cases g with
    | true => simp
    | false =>
      simp only [Bool.false_eq_true, ite_false]
      apply spec_bind (ends_spec one now); intro _ _
      apply spec_bind (ends_spec other now); intro _ _
      simp

theorem room_made (bucket : Slice Entry) (now : U64) : room bucket now ⦃ _ => True ⦄ := by
  unfold room room_loop
  apply loop.spec_decr_nat (fun s => bucket.val.length - s.2.val)
    (fun s => s.1.val < s.2.val)
  · rintro ⟨best, at1⟩ lt
    simp only at lt
    unfold room_loop.body
    simp only
    by_cases more : at1 < Slice.len bucket
    · have lt' : at1.val < bucket.val.length := by scalar_tac
      simp only [more, ite_true]
      apply spec_bind (Slice.index_usize_spec bucket at1 lt'); intro e _
      apply spec_bind (Slice.index_usize_spec bucket best (Nat.lt_trans lt lt')); intro f _
      apply spec_bind (leaves_before_made e f now); intro sooner _
      cases sooner with
      | true =>
        simp only [ite_true, bind_ok]
        step as ⟨t, ht⟩
        exact ⟨by omega, by omega⟩
      | false =>
        simp only [Bool.false_eq_true, ite_false, bind_ok]
        step as ⟨t, ht⟩
        exact ⟨by omega, by omega⟩
    · simp [more]
  · simp

/-- The end of a lookup is always taken, and leaves a bucket of the same kind and size. -/
theorem ended_made (made : AllSound bucket.val) (key : Key) (now : U64) (end1 : End) :
    ended bucket key now end1 ⦃ r => AllSound r.val ∧ r.val.length = bucket.val.length ⦄ := by
  have small : key.mark.val / 8388608 < 2199023255552 := by scalar_tac
  unfold ended
  apply spec_bind REST_OF_MARK_spec
  intro i hi
  step as ⟨print, hprint⟩
  rw [hi] at hprint
  apply spec_bind (place_of_spec bucket print)
  intro at1 _
  have few : known bucket key now ⦃ r => r.failures.val ≤ 4 ⦄ := by
    rcases known_made made key _ rfl with h | ⟨i, lt, here, h⟩
    · exact spec_mono (h now) fun r h => by omega
    · have := (made.used lt here).2
      exact spec_mono (h now) fun r h => by omega
  apply spec_bind few
  intro k hk
  apply spec_bind (change_made k hk end1)
  intro c hc
  match c, hc with
  | .Nothing, _ =>
    simp only [spec_ok]
    exact ⟨made, trivial⟩
  | .Forget, _ =>
    apply spec_mono (put_spec bucket at1 Entry.FREE)
    intro r hr
    rw [hr]
    exact ⟨made.set (.inl (by simp [Entry.FREE])) _, by simp⟩
  | .Rest m n, hc =>
    obtain ⟨hm, hn⟩ := hc m n rfl
    simp only
    have place : (if at1 < Slice.len bucket then ok at1 else room bucket now) ⦃ _ => True ⦄ := by
      split
      · simp
      · exact room_made bucket now
    apply spec_bind place
    intro at2 _
    apply spec_bind (new_spec print now m n (by omega) hn hm)
    intro e he
    apply spec_mono (put_spec bucket at2 e)
    intro r hr
    rw [hr]
    refine ⟨made.set (.inr ?_) _, by simp⟩
    rw [he]
    simp only [number]
    omega

end bitmagnet_hash_rest

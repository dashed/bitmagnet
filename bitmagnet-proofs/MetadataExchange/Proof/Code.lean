module
public import MetadataExchange.Proof.Numbers
public import MetadataExchange.Proof.Rows
public import MetadataExchange.Proof.Histories
/-! What the translated code does with one message, and with the last piece. -/

@[expose] public section

open Aeneas Aeneas.Std Result WP
open MetadataExchange

namespace bitmagnet_metadata_exchange

/-- The pieces of the code, as numbers with bytes. -/
def rowsOf (pieces : List Piece) : List (Nat × List U8) := pieces.map fun p => (p.number.val, p.bytes.val)

theorem rows_up {pieces : List Piece} : ((rowsOf pieces).map (·.1)).Pairwise (· < ·) ↔
    pieces.Pairwise fun a b => a.number.val < b.number.val := by
  unfold rowsOf
  rw [List.map_map, List.pairwise_map]; rfl

theorem place_for_spec (pieces : Slice Piece) (number : Usize)
    (up : pieces.val.Pairwise fun a b => a.number.val < b.number.val) :
    place_for pieces number ⦃ r => match r with
      | none => ∃ p ∈ pieces.val, p.number = number
      | some place => place.val ≤ pieces.val.length ∧
          (∀ p ∈ pieces.val.take place.val, p.number.val < number.val) ∧
          ∀ p ∈ pieces.val.drop place.val, number.val < p.number.val ⦄ := by
  unfold place_for place_for_loop
  simp only
  apply loop.spec_decr_nat (fun s => s.val)
    (fun s => s.val ≤ pieces.val.length ∧ ∀ p ∈ pieces.val.drop s.val, number.val < p.number.val)
  · rintro place ⟨top, after⟩
    unfold place_for_loop.body
    by_cases more : place > 0#usize
    · have pos : 0 < place.val := by scalar_tac
      simp only [more, ite_true]
      step as ⟨i, hi⟩
      have lt : i.val < pieces.val.length := by omega
      apply spec_bind (Slice.index_usize_spec pieces i lt)
      intro p hp
      have mem : p ∈ pieces.val := hp ▸ List.getElem_mem lt
      by_cases here : p.number = number
      · simp only [here, ite_true, spec_ok]
        exact ⟨p, mem, here⟩
      · simp only [here, ite_false]
        by_cases less : p.number < number
        · simp only [less, ite_true, spec_ok]
          have less : p.number.val < number.val := by scalar_tac
          refine ⟨top, ?_, after⟩
          intro q hq
          have split : pieces.val.take place.val = pieces.val.take i.val ++ [p] := by
            rw [show place.val = i.val + 1 by omega, List.take_add_one, List.getElem?_eq_getElem lt, ← hp]; rfl
          rw [split] at hq
          rcases List.mem_append.1 hq with hq | hq
          · obtain ⟨j, hj, eq⟩ := List.mem_take_iff_getElem.1 hq
            have := List.pairwise_iff_getElem.1 up j i.val (by omega) lt (by omega)
            rw [eq, ← hp] at this
            omega
          · rw [List.mem_singleton.1 hq]; exact less
        · simp only [less, ite_false, spec_ok]
          have more : number.val < p.number.val := by
            have : p.number.val ≠ number.val := fun e => here (by scalar_tac)
            scalar_tac
          refine ⟨by omega, ?_, by omega⟩
          intro q hq
          rw [List.drop_eq_getElem_cons lt, ← hp, show i.val + 1 = place.val by omega] at hq
          rcases List.mem_cons.1 hq with rfl | hq
          · exact more
          · exact after q hq
    · have : place.val = 0 := by scalar_tac
      simp only [more, ite_false, spec_ok]
      exact ⟨by simp, by simp, by simpa [this] using after⟩
  · exact ⟨by simp, by simp⟩

theorem insertIdx_eq {α : Type} (x : α) : ∀ (l : List α) (i : Nat), i ≤ l.length →
    l.insertIdx i x = l.take i ++ x :: l.drop i
  | _, 0, _ => by simp
  | [], _ + 1, h => by simp at h
  | a :: l, i + 1, h => by
    rw [List.insertIdx_succ_cons, insertIdx_eq x l i (by simpa using h)]; simp

theorem deref_val {α : Type} (v : alloc.vec.Vec α) : (alloc.vec.Vec.deref v).val = v.val := by
  simp [alloc.vec.Vec.deref]

theorem insert_spec (pieces : alloc.vec.Vec Piece) (place : Usize) (piece : Piece)
    (le : place.val ≤ pieces.val.length) (room : pieces.val.length < Usize.max) :
    insert pieces place piece ⦃ r =>
      r.val = pieces.val.take place.val ++ piece :: pieces.val.drop place.val ⦄ := by
  unfold insert
  simp only
  by_cases more : place < alloc.vec.Vec.len pieces
  · simp only [more, ite_true]
    apply spec_mono (alloc.vec.Vec.insert_spec pieces place piece (by scalar_tac) room)
    intro r hr
    rw [hr]; exact insertIdx_eq _ _ _ le
  · simp only [more, ite_false]
    have : place.val = pieces.val.length := by scalar_tac
    apply spec_mono (alloc.vec.Vec.push_spec pieces piece room)
    intro r hr
    rw [hr, this]; simp

/-- Holds for every assembly that a peer has not finished yet. -/
structure Stands (a : Assembly) : Prop where
  some : 0 < a.size.val
  small : a.size.val < tooLarge
  good : Good a.size.val (rowsOf a.pieces.val)
  few : a.pieces.val.length < count a.size.val

structure Whole (c : Complete) : Prop where
  small : c.size.val < tooLarge
  good : Good c.size.val (rowsOf c.pieces.val)
  all : count c.size.val ≤ c.pieces.val.length

def Assembly.arrived (a : Assembly) : Arrived U8 := arrivedIn (rowsOf a.pieces.val)
def Complete.arrived (c : Complete) : Arrived U8 := arrivedIn (rowsOf c.pieces.val)

theorem clone_u8 (l : List U8) : ∀ x ∈ l, core.clone.CloneU8.clone x = ok x := fun _ _ => rfl

theorem take_spec {a : Assembly} (h : Stands a) (header : Header) (bytes : Slice U8) :
    a.take header bytes ⦃ r => match r with
      | .Err _ => a.arrived.after a.size.val (messageOf header bytes) = none
      | .Ok (.More b) => b.hash = a.hash ∧ b.size = a.size ∧ Stands b ∧
          a.arrived.after a.size.val (messageOf header bytes) = some b.arrived
      | .Ok (.Complete c) => c.hash = a.hash ∧ c.size = a.size ∧ Whole c ∧
          a.arrived.after a.size.val (messageOf header bytes) = some c.arrived ⦄ := by
  have few : a.pieces.val.length < 640 := by
    have := h.few; have := h.small
    unfold count pieceSize tooLarge at *; omega
  have max := usize_max
  unfold Assembly.take
  by_cases rej : header.kind = REJECTED
  · rw [ite_eq_left rej]
    simp only [spec_ok]
    refine after_rejection ?_
    show header.kind.val = 2
    rw [rej]; simp [REJECTED]
  rw [ite_eq_right rej]
  have notRej : ¬ (messageOf header bytes).IsRejection := by
    intro e
    have e : header.kind.val = 2 := e
    exact rej (by simp only [REJECTED]; scalar_tac)
  by_cases piece : header.kind = PIECE
  · rw [ite_eq_right (by simp [piece])]
    have isPiece : (messageOf header bytes).IsPiece := by
      show header.kind.val = 1
      rw [piece]; simp [PIECE]
    have names {i : Nat} (b : Brings a.size.val a.arrived (messageOf header bytes) i) : Names a.size.val header i :=
      ⟨b.sameSize, b.number, b.exists_⟩
    apply spec_bind (number_of_spec a.size header h.small)
    intro r hr
    cases r with
    | Err e =>
      simp only [core.result.Result.Insts.CoreOpsTry.branch, bind_ok]
      apply spec_mono (core.result.Result.Insts.CoreOpsTry_traitFromResidualResult.from_residual_Err.spec
        Next (core.convert.FromSame Refused) e e (by simp [core.convert.FromSame.from]))
      rintro _ rfl
      exact after_refused isPiece fun ⟨i, b⟩ => hr ⟨i, names b⟩
    | Ok n =>
      simp only [core.result.Result.Insts.CoreOpsTry.branch, bind_ok] at hr ⊢
      have same {i : Nat} (b : Brings a.size.val a.arrived (messageOf header bytes) i) : i = n.val := by
        have h1 := (names b).2.1; have h2 := hr.2.1; omega
      apply spec_bind (place_for_spec (alloc.vec.Vec.deref a.pieces) n (by rw [deref_val]; exact rows_up.1 h.good.up))
      intro o ho
      simp only [deref_val] at ho
      cases o with
      | none =>
        simp only [spec_ok]
        refine after_refused isPiece fun ⟨i, b⟩ => ?_
        obtain ⟨p, hp, eq⟩ := ho
        have := lookup_mem h.good.up (r := (p.number.val, p.bytes.val)) (List.mem_map_of_mem hp)
        have gone := b.missing
        rw [same b, ← eq] at gone
        unfold Assembly.arrived arrivedIn at gone
        rw [this] at gone; cases gone
      | some place =>
        obtain ⟨top, before, after⟩ := ho
        simp only
        apply spec_bind (length_of_spec a.size n hr.2.2)
        intro e he
        by_cases len : Slice.len bytes = e
        · rw [ite_eq_right (by simp [len])]
          have len : bytes.val.length = lengthOf a.size.val n.val := by rw [← he, ← len]; simp
          apply spec_bind (alloc.slice.Slice.to_vec_spec core.clone.CloneU8 bytes (clone_u8 _))
          intro v hv
          apply spec_bind (insert_spec a.pieces place { number := n, bytes := v } top (by omega))
          intro pieces hp
          apply spec_bind (count_of_spec a.size)
          intro c hc
          have hv : v.val = bytes.val := by rw [hv]; rfl
          have rows : rowsOf pieces.val = rowsOf (a.pieces.val.take place.val) ++
              (n.val, bytes.val) :: rowsOf (a.pieces.val.drop place.val) := by
            rw [hp]; simp [rowsOf, hv]
          have old : rowsOf (a.pieces.val.take place.val) ++ rowsOf (a.pieces.val.drop place.val)
              = rowsOf a.pieces.val := by
            unfold rowsOf; rw [← List.map_append, List.take_append_drop]
          have hb : ∀ r ∈ rowsOf (a.pieces.val.take place.val), r.1 < n.val := by
            intro r hr; obtain ⟨p, hp, rfl⟩ := List.mem_map.1 hr; exact before p hp
          have ha : ∀ r ∈ rowsOf (a.pieces.val.drop place.val), n.val < r.1 := by
            intro r hr; obtain ⟨p, hp, rfl⟩ := List.mem_map.1 hr; exact after p hp
          have good : Good a.size.val (rowsOf pieces.val) := by
            rw [rows]; exact good_insert (old.symm ▸ h.good) hb ha hr.2.2 len
          have missing : a.arrived n.val = none := by
            unfold Assembly.arrived arrivedIn
            rw [← old]
            refine lookup_none.2 fun r hr => ?_
            rcases List.mem_append.1 hr with hr | hr
            · exact Nat.ne_of_lt (hb r hr)
            · exact Nat.ne_of_gt (ha r hr)
          have next : a.arrived.after a.size.val (messageOf header bytes) = some (arrivedIn (rowsOf pieces.val)) := by
            rw [after_piece (i := n.val) ⟨isPiece, hr.1, hr.2.1, hr.2.2, missing, len⟩, rows, arrivedIn_insert hb, old]
            rfl
          by_cases more : alloc.vec.Vec.len pieces < c
          · rw [ite_eq_left more]
            simp only [spec_ok]
            refine ⟨trivial, trivial, ⟨h.some, h.small, good, ?_⟩, next⟩
            show pieces.val.length < count a.size.val
            scalar_tac
          · rw [ite_eq_right more]
            simp only [spec_ok]
            refine ⟨trivial, trivial, ⟨h.small, good, ?_⟩, next⟩
            show count a.size.val ≤ pieces.val.length
            scalar_tac
        · rw [ite_eq_left (by simp [len])]
          simp only [spec_ok]
          refine after_refused isPiece fun ⟨i, b⟩ => len ?_
          have := b.whole
          rw [same b, ← he] at this
          have : (Slice.len bytes).val = e.val := by rw [← this]; simp [messageOf]
          scalar_tac
  · rw [ite_eq_left (by simp [piece])]
    simp only [spec_ok]
    refine ⟨trivial, trivial, h, after_other notRej ?_⟩
    intro e
    have e : header.kind.val = 1 := e
    exact piece (by simp only [PIECE]; scalar_tac)

theorem extend_spec (v : alloc.vec.Vec U8) (s : Slice U8) (h : v.val.length + s.val.length ≤ Usize.max) :
    alloc.vec.Vec.extend_from_slice core.clone.CloneU8 v s ⦃ r => r.val = v.val ++ s.val ⦄ := by
  unfold alloc.vec.Vec.extend_from_slice
  rw [dite_eq_left (by simpa using h)]
  apply spec_bind (List.clone_spec (clone_u8 _))
  intro l hl
  simp [hl.1]

theorem flatMap_rows (rows : List (Nat × List U8)) : (rows.flatMap (·.2)).length = (rows.map (·.2.length)).sum := by
  rw [List.length_flatMap]

/-- The bytes of the pieces one after the other, and with them the hash that was asked for. -/
theorem join_spec {c : Complete} (h : Whole c) :
    c.join ⦃ m => m.hash = c.hash ∧ m.bytes.val = c.arrived.join c.size.val ⦄ := by
  have max := usize_max
  have small := h.small
  have held := good_held h.good
  rw [← flatMap_rows] at held
  unfold tooLarge at small
  unfold Complete.join
  simp only
  have loops : Complete.join_loop c.pieces (alloc.vec.Vec.with_capacity U8 c.size) 0#usize ⦃ r =>
      r.val = (rowsOf c.pieces.val).flatMap (·.2) ⦄ := by
    unfold Complete.join_loop
    apply loop.spec_decr_nat (fun s => c.pieces.val.length - s.2.val)
      (fun s => s.2.val ≤ c.pieces.val.length ∧ s.1.val = (rowsOf (c.pieces.val.take s.2.val)).flatMap (·.2))
    · rintro ⟨bytes, i⟩ ⟨top, done⟩
      simp only at top done ⊢
      unfold Complete.join_loop.body
      simp only
      by_cases more : i < alloc.vec.Vec.len c.pieces
      · have lt : i.val < c.pieces.val.length := by scalar_tac
        simp only [more, ite_true, alloc.vec.Vec.index_slice_index]
        apply spec_bind (alloc.vec.Vec.index_usize_spec c.pieces i lt)
        intro p hp
        have split : c.pieces.val.take (i.val + 1) = c.pieces.val.take i.val ++ [p] := by
          rw [List.take_add_one, List.getElem?_eq_getElem lt, hp]; rfl
        have next : (rowsOf (c.pieces.val.take (i.val + 1))).flatMap (·.2) = bytes.val ++ p.bytes.val := by
          rw [split, done]; simp [rowsOf]
        have fits : bytes.val.length + p.bytes.val.length ≤ c.size.val := by
          rw [← List.length_append, ← next]
          refine Nat.le_trans ?_ held
          conv => rhs; rw [← List.take_append_drop (i.val + 1) c.pieces.val]
          unfold rowsOf
          rw [List.map_append, List.flatMap_append, List.length_append]
          exact Nat.le_add_right _ _
        apply spec_bind (extend_spec bytes (alloc.vec.Vec.deref p.bytes) (by rw [deref_val]; omega))
        intro bytes' hb
        step as ⟨k, hk⟩
        refine ⟨by omega, ?_, by omega⟩
        rw [hb, hk, next, deref_val]
      · have all : i.val = c.pieces.val.length := by scalar_tac
        simp only [more, ite_false, spec_ok]
        rw [done, all, List.take_length]
    · exact ⟨by simp, by simp [rowsOf, alloc.vec.Vec.with_capacity, alloc.vec.Vec.new]⟩
  apply spec_bind loops
  intro bytes hb
  simp only [spec_ok]
  refine ⟨trivial, ?_⟩
  rw [hb]
  exact (good_all h.good (by unfold rowsOf; rw [List.length_map]; exact h.all)).2

end bitmagnet_metadata_exchange

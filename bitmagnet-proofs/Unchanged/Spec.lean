module
/-!
# Which torrents are still what was read

Written without the Rust code. `verdict` says it of one torrent, and `after` says what a transaction does with its
locks then. `Promises.lean` proves that the Rust code does the same, and what follows from it.

`verdict` is the comparison of `bitmagnet-lean/Bitmagnet/Blocking/Versions.lean`, where it is proven that a torrent
which it calls unchanged stays as it was read for as long as the locks are held, whatever others do.
-/

@[expose] public section

namespace Bitmagnet.Unchanged

variable {Hash Text : Type} [DecidableEq Hash] [DecidableEq Text]

/-- The versions of the rows that a torrent was classified from. -/
structure Version (Text : Type) where
  torrent : Text
  hint : Text
  contents : Text
deriving DecidableEq, Repr

inductive Hold where
  /-- To write the contents. The hint is not locked. -/
  | save
  /-- To delete the torrent. -/
  | delete
deriving DecidableEq, Repr

inductive Found where
  | unchanged | changed | gone
deriving DecidableEq, Repr

/-- The version of a torrent in a list, if it is there. -/
def version (all : List (Hash × Version Text)) (h : Hash) : Option (Version Text) :=
  (all.find? fun x => x.1 = h).map Prod.snd

/-- What is locked is all that has to be, and it is what is there now. -/
def Hold.Covers (hold : Hold) (locked now : Version Text) : Prop :=
  locked.torrent = now.torrent ∧ locked.contents = now.contents ∧ (hold = .delete → locked.hint = now.hint)

instance (hold : Hold) (locked now : Version Text) : Decidable (hold.Covers locked now) := by
  unfold Hold.Covers; infer_instance

/-- What is true of a torrent, which was `read` like this: `now` is what is there, and `locked` what is locked. -/
def verdict (hold : Hold) (read : Version Text) (locked now : Option (Version Text)) : Found :=
  match now with
  | none => .gone
  | some now => match locked with
    | none => .changed
    | some locked => if now = read ∧ hold.Covers locked now then .unchanged else .changed

/-- Those about which nothing is decided yet, and what is known of the others. -/
structure Rounds (Hash Text : Type) where
  left : List (Hash × Version Text)
  changed : List Hash
  gone : List Hash
deriving DecidableEq, Repr

inductive Next (Hash Text : Type) where
  /-- The transaction keeps its locks. It holds the first list. -/
  | keep (unchanged changed gone : List Hash)
  /-- It gives all locks back, and asks again. -/
  | giveBack (rounds : Rounds Hash Text)
deriving DecidableEq, Repr

/-- After it has `locked` what it could, and read what is there `now`. -/
def after (hold : Hold) (r : Rounds Hash Text) (locked now : List (Hash × Version Text)) : Next Hash Text :=
  let those what := r.left.filter fun x => verdict hold x.2 (version locked x.1) (version now x.1) = what
  let gone := r.gone ++ (those .gone).map Prod.fst
  if those .changed = [] then .keep ((those .unchanged).map Prod.fst) r.changed gone
  else .giveBack ⟨those .unchanged, r.changed ++ (those .changed).map Prod.fst, gone⟩

/-- Each torrent once, with the version that is named first. -/
def once : List (Hash × Version Text) → List (Hash × Version Text)
  | [] => []
  | x :: more => x :: (once more).filter fun y => y.1 ≠ x.1

/-- How it begins: nothing is decided. -/
def begin (all : List (Hash × Version Text)) : Rounds Hash Text := ⟨once all, [], []⟩

end Bitmagnet.Unchanged

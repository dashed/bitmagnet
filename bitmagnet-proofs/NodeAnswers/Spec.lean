module
/-!
# What the crawler does after it has asked a node about a hash

Written without the code, as the list of all that is done, in order. IDs, addresses, nodes and what a node knows are
any types.
-/

@[expose] public section

namespace NodeAnswers

variable {Id Address Node Knows : Type}

/-- Which node was asked about which hash. -/
structure Question (Id Address : Type) where
  hash : Id
  node : Address

/-- What became of a question. -/
inductive Asked (Id Node Knows : Type) where
  | answer (id : Id) (nodes : List Node) (knows : Knows)
  | noAnswer
  /-- It was not this question's turn soon enough. -/
  | notSent
  /-- The crawler stops. -/
  | stopped

/-- Why a hash leaves. -/
inductive Why where
  /-- The node was silent. -/
  | noAnswer
  /-- The node was not asked. -/
  | notSent
  /-- The node knows nobody who has the torrent. -/
  | noPeers

/-- One thing that is done. -/
inductive Action (Id Address Node Knows : Type) where
  /-- The routing table hears that a node of this name answers at this address. -/
  | answers (id : Id) (node : Address)
  /-- The routing table hears that nobody answers at this address. -/
  | isSilent (node : Address)
  /-- The maintenance gets a node that the answer has named. -/
  | sendBack (node : Node)
  /-- The next stage gets what the node knows about this hash. -/
  | goesOn (hash : Id) (node : Address) (knows : Knows)
  /-- The hash leaves for a reason. -/
  | leaves (why : Why)
  /-- The stop has ended the work on the hash. -/
  | isGivenUp

/-- After any question. `follows` says what follows for the hash from what the node knows. -/
def actions (question : Question Id Address) (follows : Knows → Action Id Address Node Knows) :
    Asked Id Node Knows → List (Action Id Address Node Knows)
  | .answer id nodes knows => .answers id question.node :: nodes.map .sendBack ++ [follows knows]
  | .noAnswer => [.isSilent question.node, .leaves .noAnswer]
  | .notSent => [.leaves .notSent]
  | .stopped => [.isGivenUp]

/-- What follows for the hash after the question who has the torrent. -/
def whoHasIt (question : Question Id Address) : List Address → Action Id Address Node (List Address)
  | [] => .leaves .noPeers
  | peers => .goesOn question.hash question.node peers

/-- What follows for the hash after the question how many have the torrent. -/
def howManyHaveIt (question : Question Id Address) (counts : Knows) : Action Id Address Node Knows :=
  .goesOn question.hash question.node counts

/-! What a reader may want to know about such a list. -/

/-- It names no other hash and no other address than those of the question. -/
def Action.IsAbout (question : Question Id Address) : Action Id Address Node Knows → Prop
  | .answers _ node | .isSilent node => node = question.node
  | .goesOn hash node _ => hash = question.hash ∧ node = question.node
  | .sendBack _ | .leaves _ | .isGivenUp => True

/-- The hash is done with in this stage. -/
def Action.isAnEnd : Action Id Address Node Knows → Bool
  | .goesOn .. | .leaves _ | .isGivenUp => true
  | .answers .. | .isSilent _ | .sendBack _ => false

/-- The node that goes back to the maintenance, if this is that. -/
def Action.sentBack : Action Id Address Node Knows → Option Node
  | .sendBack node => some node
  | _ => none

/-- The nodes that the answer names. -/
def Asked.nodes : Asked Id Node Knows → List Node
  | .answer _ nodes _ => nodes
  | .noAnswer | .notSent | .stopped => []

end NodeAnswers

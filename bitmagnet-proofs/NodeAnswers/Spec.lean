module
/-!
# What the crawler does after it has asked a node about a hash

Written without the code, as the list of all that is done, in order. Hashes, names of nodes, addresses, nodes and what a
node knows are any types.
-/

@[expose] public section

namespace NodeAnswers

variable {Hash Name Address Node Knows : Type}

/-- Which node was asked about which hash. -/
structure Question (Hash Address : Type) where
  hash : Hash
  node : Address

/-- What became of a question. -/
inductive Asked (Name Node Knows : Type) where
  | answer (name : Name) (nodes : List Node) (knows : Knows)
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
inductive Action (Hash Name Address Node Knows : Type) where
  /-- The routing table hears that a node of this name answers at this address. -/
  | answers (name : Name) (node : Address)
  /-- The routing table hears that nobody answers at this address. -/
  | isSilent (node : Address)
  /-- The maintenance gets a node that the answer has named. -/
  | sendBack (node : Node)
  /-- The next stage gets what the node knows about this hash. -/
  | goesOn (hash : Hash) (node : Address) (knows : Knows)
  /-- The hash leaves for a reason. -/
  | leaves (why : Why)
  /-- The stop has ended the work on the hash. -/
  | isGivenUp

/-- After any question. `follows` says what follows for the hash from what the node knows. -/
def actions (question : Question Hash Address) (follows : Knows → Action Hash Name Address Node Knows) :
    Asked Name Node Knows → List (Action Hash Name Address Node Knows)
  | .answer name nodes knows => .answers name question.node :: nodes.map .sendBack ++ [follows knows]
  | .noAnswer => [.isSilent question.node, .leaves .noAnswer]
  | .notSent => [.leaves .notSent]
  | .stopped => [.isGivenUp]

/-- What follows for the hash after the question who has the torrent. -/
def whoHasIt (question : Question Hash Address) : List Address → Action Hash Name Address Node (List Address)
  | [] => .leaves .noPeers
  | peers => .goesOn question.hash question.node peers

/-- What follows for the hash after the question how many have the torrent. -/
def howManyHaveIt (question : Question Hash Address) (counts : Knows) : Action Hash Name Address Node Knows :=
  .goesOn question.hash question.node counts

/-! What a reader may want to know about such a list. -/

/-- It names no other hash and no other address than those of the question. -/
def Action.IsAbout (question : Question Hash Address) : Action Hash Name Address Node Knows → Prop
  | .answers _ node | .isSilent node => node = question.node
  | .goesOn hash node _ => hash = question.hash ∧ node = question.node
  | .sendBack _ | .leaves _ | .isGivenUp => True

/-- The hash is done with in this stage. -/
def Action.isAnEnd : Action Hash Name Address Node Knows → Bool
  | .goesOn .. | .leaves _ | .isGivenUp => true
  | .answers .. | .isSilent _ | .sendBack _ => false

/-- The node that goes back to the maintenance, if this is that. -/
def Action.sentBack : Action Hash Name Address Node Knows → Option Node
  | .sendBack node => some node
  | _ => none

/-- The nodes that the answer names. -/
def Asked.nodes : Asked Name Node Knows → List Node
  | .answer _ nodes _ => nodes
  | .noAnswer | .notSent | .stopped => []

end NodeAnswers

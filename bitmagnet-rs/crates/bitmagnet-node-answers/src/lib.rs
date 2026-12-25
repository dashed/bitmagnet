//! What the crawler does after it has asked a node about a hash.
//!
//! These are all decisions of the two stages that ask nodes, and nothing else is here: no queue, no routing
//! table, no clock. `node_query.rs` in `bitmagnet-dht-crawler` asks, and does what this says. The crate has no
//! dependency and is written plainly, so that it can be translated for a proof.
//!
//! [`learns`] is about each question by itself. [`after_get_peers`] and [`after_scrape`] say how the hash ends.
//!
//! An address, a node and what a scrape brings are any types here, so nothing can be decided by looking into
//! them.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

#[cfg(test)]
mod tests;

use alloc::vec::Vec;

/// The ID of a node, or the info hash of a torrent.
pub type Id = [u8; 20];

/// Which node was asked about which hash.
#[derive(Clone, Copy)]
pub struct Question<A> {
    pub hash: Id,
    pub node: A,
}

/// What became of a question.
pub enum Asked<T> {
    Answer(T),
    /// The node didn't answer, or nobody can be at its address.
    NoAnswer,
    /// It was not this question's turn soon enough. That says nothing about the node.
    NotSent,
    /// The crawler stops, and the question was not asked or not heard out. That says nothing about the node.
    Stopped,
}

/// What a node has answered.
pub struct Answer<N, T> {
    /// How the node calls itself.
    pub id: Id,
    /// Other nodes that it names.
    pub nodes: Vec<N>,
    /// What it knows about the hash.
    pub knows: T,
}

/// How the work on a hash ends, in the order in which that is done.
#[must_use]
pub struct Ends<A, N, T, W> {
    /// They go back to the crawler's maintenance, which finds more hashes there.
    pub nodes: Vec<N>,
    pub becomes: Becomes<A, T, W>,
}

/// What the routing table learns about the node that was asked.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum Learns<A> {
    /// A node of this name answers at this address.
    Answers {
        id: Id,
        node: A,
    },
    /// Nobody answers at this address.
    IsSilent {
        node: A,
    },
    Nothing,
}

/// What becomes of the hash.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum Becomes<A, T, W> {
    /// The next stage gets this.
    GoesOn(Found<A, T>),
    /// It leaves the crawler for this reason.
    Leaves(W),
    /// The stop has ended the work on it.
    IsGivenUp,
}

/// What a node knew about the hash that it was asked for.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub struct Found<A, T> {
    pub hash: Id,
    /// The node that was asked.
    pub node: A,
    pub knows: T,
}

/// Why a hash leaves without a peer.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum NoPeer {
    NoAnswer,
    NotSent,
    /// The node has answered, and knows nobody who has the torrent.
    NoPeers,
}

/// Why a hash leaves without its counts.
#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
pub enum NoCounts {
    NoAnswer,
    NotSent,
}

/// What the routing table learns from what became of a question to this node.
pub const fn learns<A: Copy, N, T>(node: A, asked: &Asked<Answer<N, T>>) -> Learns<A> {
    match asked {
        Asked::Answer(answer) => Learns::Answers {
            id: answer.id,
            node,
        },
        Asked::NoAnswer => Learns::IsSilent { node },
        Asked::NotSent | Asked::Stopped => Learns::Nothing,
    }
}

/// After the question who has a torrent. If somebody has it, the peers go on.
pub fn after_get_peers<A, N>(
    question: Question<A>,
    asked: Asked<Answer<N, Vec<A>>>,
) -> Ends<A, N, Vec<A>, NoPeer> {
    match asked {
        Asked::Answer(answer) => {
            let becomes = if answer.knows.len() == 0 {
                Becomes::Leaves(NoPeer::NoPeers)
            } else {
                Becomes::GoesOn(found(question, answer.knows))
            };
            Ends {
                nodes: answer.nodes,
                becomes,
            }
        }
        Asked::NoAnswer => without_nodes(Becomes::Leaves(NoPeer::NoAnswer)),
        Asked::NotSent => without_nodes(Becomes::Leaves(NoPeer::NotSent)),
        Asked::Stopped => without_nodes(Becomes::IsGivenUp),
    }
}

/// After the question how many have a torrent. The answer can name peers as well. They are not used, so they
/// don't get here.
pub fn after_scrape<A, N, T>(
    question: Question<A>,
    asked: Asked<Answer<N, T>>,
) -> Ends<A, N, T, NoCounts> {
    match asked {
        Asked::Answer(answer) => Ends {
            nodes: answer.nodes,
            becomes: Becomes::GoesOn(found(question, answer.knows)),
        },
        Asked::NoAnswer => without_nodes(Becomes::Leaves(NoCounts::NoAnswer)),
        Asked::NotSent => without_nodes(Becomes::Leaves(NoCounts::NotSent)),
        Asked::Stopped => without_nodes(Becomes::IsGivenUp),
    }
}

fn found<A, T>(question: Question<A>, knows: T) -> Found<A, T> {
    Found {
        hash: question.hash,
        node: question.node,
        knows,
    }
}

const fn without_nodes<A, N, T, W>(becomes: Becomes<A, T, W>) -> Ends<A, N, T, W> {
    Ends {
        nodes: Vec::new(),
        becomes,
    }
}

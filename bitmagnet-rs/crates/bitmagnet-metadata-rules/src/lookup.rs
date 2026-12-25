//! Whom to ask for the metadata of a hash, and when to stop asking.
//!
//! The peers of a hash are asked one after another, in the order in which they are given and each of them once. That
//! ends with the first one that settles what becomes of the hash, or when nobody is left, or when the time is up.
//!
//! ```
//! use bitmagnet_metadata_rules::{begin, Next, Reason};
//!
//! let Next::Ask(first) = begin(2) else { panic!("there are two") };
//! assert_eq!(first.peer(), 0);
//! let Next::Ask(second) = first.failed(Reason::Peer) else { panic!("there is another one") };
//! assert_eq!(second.failed(Reason::Peer), Next::Over(Reason::Peer));
//! ```

use crate::{then, Reason, Then};

/// What comes next.
#[derive(Debug, PartialEq, Eq)]
pub enum Next {
    Ask(Asked),
    /// It is over, and nothing is saved. The hash may be looked for again some day.
    ///
    /// Without any metadata the reason is [`Reason::NoRoom`] if that was in the way at least once, or else
    /// [`Reason::Peer`].
    Over(Reason),
    /// It is over, nothing is saved, and the hash is blocked.
    Block(Reason),
}

/// The peer whose turn it is. It gives one answer: whoever says that it failed, or that it is too late, gives this away.
#[derive(Debug, PartialEq, Eq)]
pub struct Asked {
    peer: usize,
    peers: usize,
    lacked_room: bool,
}

/// Starts to ask this many peers.
#[must_use]
pub const fn begin(peers: usize) -> Next {
    ask(0, peers, false)
}

const fn ask(peer: usize, peers: usize, lacked_room: bool) -> Next {
    if peer < peers {
        Next::Ask(Asked {
            peer,
            peers,
            lacked_room,
        })
    } else {
        Next::Over(without_metadata(lacked_room))
    }
}

const fn without_metadata(lacked_room: bool) -> Reason {
    if lacked_room {
        Reason::NoRoom
    } else {
        Reason::Peer
    }
}

impl Asked {
    /// Its place among the peers, from 0 on.
    #[must_use]
    pub const fn peer(&self) -> usize {
        self.peer
    }

    /// There is nothing to save from this peer.
    #[must_use]
    pub const fn failed(self, reason: Reason) -> Next {
        match then(reason) {
            Then::AskAnother => {
                let lacked_room = self.lacked_room || matches!(reason, Reason::NoRoom);
                ask(self.peer + 1, self.peers, lacked_room)
            }
            Then::Rest => Next::Over(reason),
            Then::Block => Next::Block(reason),
        }
    }

    /// The time for this hash is up, and neither this peer nor another one is asked. It is over, for the same reason
    /// as if there were no other peer.
    #[must_use]
    pub const fn too_late(self) -> Reason {
        without_metadata(self.lacked_room)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Odd, Unreadable, Unwanted};

    const ODD: Reason = Reason::Odd(Odd {
        hash: true,
        size: false,
        files: false,
    });
    const UNREADABLE: Reason = Reason::Unreadable(Unreadable::Bencode);
    const UNWANTED: Reason = Reason::Unwanted(Unwanted {
        name: true,
        small: false,
        text: false,
    });

    /// Which peers are asked if they answer like this, and how it ends.
    fn asks(answers: &[Reason]) -> (Vec<usize>, Next) {
        asks_until(answers.len(), answers)
    }

    /// The same if there is only time for this many.
    fn asks_until(in_time: usize, answers: &[Reason]) -> (Vec<usize>, Next) {
        let mut asked = Vec::new();
        let mut next = begin(answers.len());
        while let Next::Ask(peer) = next {
            if peer.peer() == in_time {
                return (asked, Next::Over(peer.too_late()));
            }
            assert!(asked.len() < answers.len(), "{asked:?} and still not over");
            asked.push(peer.peer());
            let answer = answers[peer.peer()];
            next = peer.failed(answer);
        }
        (asked, next)
    }

    #[test]
    fn without_peers_it_is_over_at_once() {
        assert_eq!(begin(0), Next::Over(Reason::Peer));
    }

    #[test]
    fn each_peer_is_asked_once_and_in_order() {
        let (asked, end) = asks(&[Reason::Peer; 3]);
        assert_eq!(asked, [0, 1, 2]);
        assert_eq!(end, Next::Over(Reason::Peer));
    }

    #[test]
    fn it_says_if_there_was_no_room_for_any_of_them() {
        for answers in [
            [Reason::NoRoom, Reason::Peer],
            [Reason::Peer, Reason::NoRoom],
            [Reason::NoRoom, Reason::NoRoom],
        ] {
            let (asked, end) = asks(&answers);
            assert_eq!(asked, [0, 1]);
            assert_eq!(end, Next::Over(Reason::NoRoom));
        }
    }

    #[test]
    fn nobody_is_asked_after_the_metadata_has_come() {
        for (answer, end) in [
            (ODD, Next::Over(ODD)),
            (UNREADABLE, Next::Over(UNREADABLE)),
            (UNWANTED, Next::Block(UNWANTED)),
        ] {
            let answers = [Reason::NoRoom, answer, Reason::Peer];
            assert_eq!(asks(&answers), (vec![0, 1], end));
        }
    }

    #[test]
    fn nobody_is_asked_once_it_is_too_late() {
        for (answers, asked, end) in [
            ([Reason::Peer; 3], vec![0], Reason::Peer),
            ([Reason::NoRoom; 3], vec![0, 1], Reason::NoRoom),
            // What the others would have sent makes no difference.
            ([Reason::Peer, Reason::NoRoom, ODD], vec![0], Reason::Peer),
            ([Reason::NoRoom; 3], vec![], Reason::Peer),
        ] {
            let end = Next::Over(end);
            assert_eq!(asks_until(asked.len(), &answers), (asked, end));
        }
    }

    #[test]
    fn the_last_of_as_many_peers_as_there_can_be_has_no_next() {
        let last = Asked {
            peer: usize::MAX - 1,
            peers: usize::MAX,
            lacked_room: false,
        };
        assert_eq!(last.failed(Reason::Peer), Next::Over(Reason::Peer));
    }
}

//! Conversations that Ephyra picks and shrinks, between the real requester and a peer on 127.0.0.1.
//!
//! The model in `metadata_exchange.spock` knows no bytes. Here a message is cut anywhere, torrents have any size, the
//! peer falls silent in the middle of a word, and somebody gives up the request. What has to come out is worked out
//! below from the conversation alone: the first thing that is wrong ends it.

use std::collections::BTreeSet;
use std::time::Duration;

use bitmagnet_campaign::prelude::*;
use bitmagnet_campaign::{assert_seen, Refusal};
use bitmagnet_metadata_exchange::PIECE_SIZE;
use sha1::{Digest as _, Sha1};

use super::drive::{about_metadata, greeting, message, metadata, request, Peer, PeerEnd};

const LIMIT: usize = 10 * 1024 * 1024;

#[derive(Clone, Debug, PartialEq)]
enum Says {
    Piece {
        number: i64,
        /// More or fewer bytes than the piece has.
        off: i64,
        /// Compared with the real size. Not every peer says it.
        size: Option<i64>,
        is_true: bool,
    },
    Rejection,
    /// Something that is no answer to us.
    Else(u8),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum End {
    /// The peer closes its side after everything.
    Closes,
    /// It stops somewhere, and the connection stays. The number says where, from 0 to 99.
    FallsSilent(usize),
    /// Whoever wanted the metadata leaves while the peer is silent.
    IsGivenUp(usize),
}

#[derive(Clone, Debug)]
struct Conversation {
    size: usize,
    /// How the hello and the offer of the peer are.
    hello: &'static str,
    offered: i64,
    number: i64,
    says: Vec<Says>,
    /// Where the bytes are cut, as parts of a thousand.
    cuts: BTreeSet<usize>,
    end: End,
}

fn conversation(g: &mut Source) -> Conversation {
    let pieces = g.int(1..=4usize);
    let last = *g.pick(&[1, 2, 1_000, PIECE_SIZE - 1, PIECE_SIZE]);
    // The shortest metadata that is some.
    let size = ((pieces - 1) * PIECE_SIZE + last).max(200);
    let pieces = size.div_ceil(PIECE_SIZE);
    let mut left: Vec<usize> = (0..pieces).collect();
    let mut says = Vec::new();
    while !left.is_empty() {
        if g.bool_with(0.2) {
            says.push(Says::Else(g.int(0..=4u8)));
        }
        let at = if g.bool_with(0.6) {
            0
        } else {
            g.index(left.len())
        };
        says.push(Says::Piece {
            number: i64::try_from(left.remove(at)).unwrap(),
            off: 0,
            size: g.bool().then_some(0),
            is_true: true,
        });
    }
    // Half of the peers do something wrong, at any time.
    if g.bool() {
        let at = g.int(0..=says.len());
        let number = i64::try_from(g.int(0..=pieces)).unwrap() - i64::from(g.bool_with(0.2));
        let wrong = match g.int(0..=4u8) {
            0 => Says::Rejection,
            // One that there isn't, or one that comes twice.
            1 => Says::Piece {
                number,
                off: 0,
                size: None,
                is_true: true,
            },
            2 => Says::Piece {
                number,
                off: *g.pick(&[-1, 1]),
                size: None,
                is_true: true,
            },
            3 => Says::Piece {
                number,
                off: 0,
                size: Some(*g.pick(&[-1, 1])),
                is_true: true,
            },
            _ => Says::Piece {
                number,
                off: 0,
                size: None,
                is_true: false,
            },
        };
        // Mostly in place of the right one.
        let same = |other: &Says| matches!(other, Says::Piece { number: n, .. } if *n == number);
        match says.iter().position(same) {
            Some(at) if g.bool_with(0.7) => says[at] = wrong,
            _ => says.insert(at, wrong),
        }
    }
    if g.bool_with(0.1) {
        says.pop();
    }
    let real = i64::try_from(size).unwrap();
    let limit = i64::try_from(LIMIT).unwrap();
    Conversation {
        size,
        hello: g.weighted(&[
            (20, "AsAsked"),
            (1, "OfAnotherProtocol"),
            (1, "WithoutExtensions"),
            (1, "AboutAnotherTorrent"),
        ]),
        offered: *g.weighted(&[(20, real), (1, 0), (1, -1), (1, limit), (1, limit - 1)]),
        number: *g.weighted(&[
            (9, 3),
            (9, 1),
            (9, 254),
            (1, 0),
            (1, 255),
            (1, 256),
            (1, -1),
        ]),
        says,
        cuts: (0..g.int(0..=12usize))
            .map(|_| g.int(1..=999usize))
            .collect(),
        end: match g.int(0..=9u8) {
            0 => End::FallsSilent(g.int(0..=99usize)),
            1 => End::IsGivenUp(g.int(0..=99usize)),
            _ => End::Closes,
        },
    }
}

impl Conversation {
    /// What comes out if the requester hears everything.
    fn outcome(&self) -> &'static str {
        match self.hello {
            "OfAnotherProtocol" => return "Protocol",
            "WithoutExtensions" => return "Extensions",
            "AboutAnotherTorrent" => return "Torrent",
            _ => {}
        }
        let limit = i64::try_from(LIMIT).unwrap();
        if self.offered < 1 || self.offered >= limit {
            return "ItsSize";
        }
        if self.number < 1 || self.number > 254 {
            return "ItsNumber";
        }
        let real = i64::try_from(self.size).unwrap();
        let pieces =
            i64::try_from(usize::try_from(self.offered).unwrap().div_ceil(PIECE_SIZE)).unwrap();
        let mut here = BTreeSet::new();
        let mut all_true = true;
        for says in &self.says {
            let Says::Piece {
                number,
                off,
                size,
                is_true,
            } = says
            else {
                if *says == Says::Rejection {
                    return "Rejected";
                }
                continue;
            };
            if size.is_some_and(|size| real + size != self.offered) {
                return "OtherSize";
            }
            if !(0..pieces).contains(number) {
                return "NoSuchPiece";
            }
            if !here.insert(number) {
                return "Twice";
            }
            let bytes = i64::try_from(self.bytes_of(*number).len()).unwrap() + off;
            let start = number * i64::try_from(PIECE_SIZE).unwrap();
            if bytes != (self.offered - start).min(i64::try_from(PIECE_SIZE).unwrap()) {
                return "ItsLength";
            }
            all_true &= is_true;
            if here.len() == usize::try_from(pieces).unwrap() {
                return if all_true { "Got" } else { "WrongHash" };
            }
        }
        "Waits"
    }

    fn metadata(&self) -> Vec<u8> {
        metadata(self.size)
    }

    /// The bytes of the piece, or of the last one if there is none with this number.
    fn bytes_of(&self, number: i64) -> Vec<u8> {
        let metadata = self.metadata();
        let start = usize::try_from(number).unwrap_or(0) * PIECE_SIZE;
        let start = start.min((metadata.len() - 1) / PIECE_SIZE * PIECE_SIZE);
        metadata[start..metadata.len().min(start + PIECE_SIZE)].to_vec()
    }

    fn hash(&self) -> [u8; 20] {
        Sha1::digest(self.metadata()).into()
    }

    /// Everything that the peer sends.
    fn bytes(&self) -> Vec<u8> {
        let mut all = greeting(self.hello, self.hash());
        let offer = format!(
            "\x14\0d1:md11:ut_metadatai{}ee13:metadata_sizei{}ee",
            self.number, self.offered
        );
        all.extend(message(offer.as_bytes()));
        for says in &self.says {
            all.extend(match says {
                Says::Piece {
                    number,
                    off,
                    size,
                    is_true,
                } => {
                    let mut bytes = self.bytes_of(*number);
                    match off {
                        -1 => drop(bytes.pop()),
                        1 => bytes.push(b'e'),
                        _ => {}
                    }
                    if let (false, Some(first)) = (is_true, bytes.first_mut()) {
                        *first ^= 1;
                    }
                    let size = size.map_or(String::new(), |size| {
                        let size = i64::try_from(self.size).unwrap() + size;
                        format!("10:total_sizei{size}e")
                    });
                    about_metadata(&format!("d8:msg_typei1e5:piecei{number}e{size}e"), &bytes)
                }
                Says::Rejection => about_metadata("d8:msg_typei2e5:piecei0ee", b""),
                Says::Else(0) => message(b""),
                Says::Else(1) => message(b"\x05\xff\xff"),
                Says::Else(2) => message(b"\x14\x02d8:msg_typei2e5:piecei0ee"),
                Says::Else(3) => about_metadata("d8:msg_typei0e5:piecei0ee", b""),
                Says::Else(_) => about_metadata("d8:msg_typei9e5:piecei0ee", b"more"),
            });
        }
        all
    }

    /// Lets the conversation take place. Says what came out, or what is wrong with that.
    fn play(&self) -> Result<&'static str, Refusal> {
        self.play_with(Peer::start)
    }

    fn play_with<F: std::future::Future<Output = Peer>>(
        &self,
        start: impl FnOnce(Vec<Vec<u8>>, PeerEnd) -> F,
    ) -> Result<&'static str, Refusal> {
        let outcome = self.outcome();
        let mut bytes = self.bytes();
        let (silent, end) = match self.end {
            End::Closes => (false, PeerEnd::Closes),
            End::FallsSilent(at) | End::IsGivenUp(at) => {
                bytes.truncate(bytes.len() * at / 100);
                (true, PeerEnd::FallsSilent)
            }
        };
        let mut parts = Vec::new();
        let mut from = 0;
        for cut in &self.cuts {
            let to = (bytes.len() * cut / 1_000).max(from);
            parts.push(bytes[from..to].to_vec());
            from = to;
        }
        parts.push(bytes[from..].to_vec());

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // Only a peer that falls silent makes the requester wait.
        let patience = Duration::from_secs(60);
        let request_timeout = match self.end {
            End::FallsSilent(_) => Duration::from_millis(60),
            _ => patience,
        };
        let (found, heard) = runtime.block_on(async {
            let mut peer = start(parts, end).await;
            let request = request(&mut peer, self.hash(), request_timeout);
            let found = match self.end {
                End::IsGivenUp(_) => tokio::time::timeout(Duration::from_millis(10), request)
                    .await
                    .unwrap_or("given up"),
                _ => request.await,
            };
            // The connection ends with the request, whatever has ended that.
            let heard = tokio::time::timeout(patience, peer.talk).await;
            (found, heard.map(Result::unwrap))
        });
        let Ok(heard) = heard else {
            let reason = "the connection is still there after the end";
            return Err(Refusal::new(reason, found));
        };
        // Of a peer that falls silent, it may not have heard what would have ended it.
        let is_right = found == outcome && (!silent || outcome != "Waits");
        if !is_right && !(silent && matches!(found, "TimeIsUp" | "given up")) {
            return Err(Refusal::new(format!("{found}, and not {outcome}"), ""));
        }
        // It asks for each piece once, in their order, and only after a good offer.
        let requests = heard.requests(!silent);
        let has_offer = !matches!(
            outcome,
            "Protocol" | "Extensions" | "Torrent" | "ItsSize" | "ItsNumber"
        );
        let pieces = if has_offer {
            usize::try_from(self.offered).unwrap().div_ceil(PIECE_SIZE)
        } else {
            0
        };
        let number = u8::try_from(self.number).unwrap_or(0);
        let all: Vec<_> = (0..pieces).map(|piece| (number, piece)).collect();
        // A silent peer may not have come to its offer.
        if !(requests == all || (silent && all.starts_with(&requests))) {
            let shown = format!("{requests:?}, and there are {pieces}");
            return Err(Refusal::new("it asked for other pieces", shown));
        }
        Ok(found)
    }
}

/// Each of these has to come up. Otherwise the conversations say less than they seem to.
const WANTED: [&str; 15] = [
    "Got",
    "WrongHash",
    "Waits",
    "TimeIsUp",
    "given up",
    "Protocol",
    "Extensions",
    "Torrent",
    "ItsSize",
    "ItsNumber",
    "Rejected",
    "OtherSize",
    "NoSuchPiece",
    "Twice",
    "ItsLength",
];

#[test]
fn every_conversation_ends_as_it_should() {
    let report = bitmagnet_campaign::run(
        &Config::default()
            .name("metadata_exchange")
            .seed(20_261_225)
            .tests(1_000)
            // It takes seconds, but many on a machine that is busy with something else.
            .timeout(Duration::from_secs(1_200))
            .no_regressions(),
        conversation,
        |conversation: Conversation| {
            conversation
                .play()
                .map(|outcome| [outcome].into_iter().collect())
        },
    );
    assert_seen(&report, WANTED.map(|wanted| (wanted, 1)));
}

// The peer offers 640 pieces, then sends a short second piece. With a small
// receive buffer some requests can still be queued when the requester returns.
#[test]
fn the_peer_hears_all_requests_even_when_the_answer_ends_the_exchange() {
    let conversation = Conversation {
        size: PIECE_SIZE + 2,
        hello: "AsAsked",
        offered: 10_485_759,
        number: 1,
        says: [0, 1]
            .into_iter()
            .map(|number| Says::Piece {
                number,
                off: 0,
                size: None,
                is_true: true,
            })
            .collect(),
        cuts: BTreeSet::from([843]),
        end: End::Closes,
    };
    assert_eq!(conversation.outcome(), "ItsLength");
    let result = conversation.play_with(|parts, end| async move {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(4096).unwrap();
        socket
            .bind((std::net::Ipv4Addr::LOCALHOST, 0).into())
            .unwrap();
        Peer::listen(socket.listen(1).unwrap(), parts, end)
    });
    assert_eq!(result, Ok("ItsLength"));
}

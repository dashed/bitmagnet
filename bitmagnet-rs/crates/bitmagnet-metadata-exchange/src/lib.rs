//! What a peer says about a torrent's metadata, and what we make of it.
//!
//! A peer has the metadata in pieces of 16 KiB. We say hello with the hash of the torrent, hear how
//! large the metadata is, and put the pieces together. All decisions on the way are here: whether
//! the answer is about our torrent, which sizes we take, which piece belongs where, and when we have
//! them all. Sockets, time limits and bencode are not here.
//!
//! Each step takes the one before it: [`Asked`], [`Greeted`], [`Assembly`], [`Complete`],
//! [`Metadata`]. So after a refusal there is nothing left to go on with, no two peers can share an
//! assembly, and the hash that we asked for stays with the bytes until somebody compares them.
//!
//! The crate has no dependency and is written plainly, with loops over an index, so that it can be
//! translated for a proof.

#![cfg_attr(not(test), no_std)]
#![forbid(unsafe_code)]

extern crate alloc;

use alloc::vec::Vec;

/// The hash of a torrent, or the ID of a peer.
pub type Id = [u8; 20];

/// How many bytes both sides say hello with.
pub const HELLO_SIZE: usize = 68;

/// What a hello begins with, on both sides.
const PROTOCOL: Id = [
    19, b'B', b'i', b't', b'T', b'o', b'r', b'r', b'e', b'n', b't', b' ', b'p', b'r', b'o', b't',
    b'o', b'c', b'o', b'l',
];

/// Where a hello says that the peer speaks the extension protocol, and with which bit.
const EXTENSIONS_AT: usize = 25;
const EXTENSIONS: u8 = 0x10;

/// The same for the DHT. We say it, and don't ask for it.
const DHT_AT: usize = 27;
const DHT: u8 = 0x01;

/// Where a hello has the hash of the torrent, and where the ID of the peer.
const HASH_AT: usize = 28;
const PEER_AT: usize = 48;

/// The size of each piece but the last one, which has the rest.
pub const PIECE_SIZE: usize = 16 * 1024;

/// Metadata of this size is too large.
pub const TOO_LARGE: usize = 10 * 1024 * 1024;

/// The kinds of messages about metadata. The third one, 0, asks us for a piece.
const PIECE: i64 = 1;
const REJECTED: i64 = 2;

/// Why nothing comes of asking this peer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    /// The peer speaks something else.
    OtherProtocol,
    /// It can't send metadata, because it doesn't know the extension protocol.
    NoExtensions,
    /// It answered about another torrent.
    OtherHash,
    /// It doesn't say how large the metadata is.
    NoSize,
    /// Nothing, less than nothing, or too large.
    Size(i64),
    /// It doesn't say how it wants to be asked for metadata.
    NoId,
    /// No other message can have this number.
    Id(i64),
    /// It doesn't want to send this piece.
    Rejected(i64),
    /// Now it says another size than before.
    OtherSize { said: i64, before: usize },
    /// There are only `count` pieces.
    NoSuchPiece { piece: i64, count: usize },
    /// It has sent this piece already.
    Twice(usize),
    /// The piece is too short or too long.
    Length {
        piece: usize,
        actual: usize,
        expected: usize,
    },
}

/// The torrent that a peer is asked for.
pub struct Asked {
    hash: Id,
}

/// A peer that answered about this torrent, and that can send metadata.
pub struct Greeted {
    hash: Id,
}

/// The pieces that have arrived so far.
pub struct Assembly {
    hash: Id,
    size: usize,
    /// In their order, each number once. Nothing is kept for the pieces that are missing.
    pieces: Vec<Piece>,
}

struct Piece {
    number: usize,
    bytes: Vec<u8>,
}

/// What a message about metadata says before the bytes of the piece.
#[derive(Clone, Copy)]
pub struct Header {
    pub kind: i64,
    pub piece: i64,
    /// How large all of the metadata is. Not every peer says it again.
    pub size: Option<i64>,
}

pub enum Next {
    More(Assembly),
    Complete(Complete),
}

/// All pieces.
pub struct Complete {
    hash: Id,
    size: usize,
    pieces: Vec<Piece>,
}

/// The bytes that a peer sent for the hash that it was asked for. Nobody has compared them with it.
pub struct Metadata {
    hash: Id,
    bytes: Vec<u8>,
}

impl Asked {
    #[must_use]
    pub const fn new(hash: Id) -> Self {
        Self { hash }
    }

    /// What we send first.
    #[must_use]
    pub fn hello(&self, peer_id: &Id) -> [u8; HELLO_SIZE] {
        let mut hello = [0; HELLO_SIZE];
        put(&mut hello, 0, &PROTOCOL);
        hello[EXTENSIONS_AT] = EXTENSIONS;
        hello[DHT_AT] = DHT;
        put(&mut hello, HASH_AT, &self.hash);
        put(&mut hello, PEER_AT, peer_id);
        hello
    }

    /// Takes the hello of the peer.
    ///
    /// # Errors
    /// If it is no answer to ours.
    pub fn answered(self, hello: &[u8; HELLO_SIZE]) -> Result<Greeted, Refused> {
        if !has(hello, 0, &PROTOCOL) {
            return Err(Refused::OtherProtocol);
        }
        if hello[EXTENSIONS_AT] & EXTENSIONS == 0 {
            return Err(Refused::NoExtensions);
        }
        if !has(hello, HASH_AT, &self.hash) {
            return Err(Refused::OtherHash);
        }
        Ok(Greeted { hash: self.hash })
    }
}

impl Greeted {
    /// Takes the size of the metadata, and the number that the peer gives to messages about it. We
    /// have to use that number when we ask for a piece.
    ///
    /// # Errors
    /// If one of them is missing or makes no sense.
    pub fn offered(self, size: Option<i64>, id: Option<i64>) -> Result<(Assembly, u8), Refused> {
        let Some(size) = size else {
            return Err(Refused::NoSize);
        };
        if size < 1 || size >= TOO_LARGE as i64 {
            return Err(Refused::Size(size));
        }
        let id = match id {
            None => return Err(Refused::NoId),
            Some(id @ 1..=254) => id as u8,
            Some(id) => return Err(Refused::Id(id)),
        };
        let assembly = Assembly {
            hash: self.hash,
            size: size as usize,
            pieces: Vec::new(),
        };
        Ok((assembly, id))
    }
}

impl Assembly {
    #[must_use]
    pub const fn size(&self) -> usize {
        self.size
    }

    /// How many pieces the metadata has.
    #[must_use]
    pub const fn count(&self) -> usize {
        count_of(self.size)
    }

    /// Takes one message about metadata: what it says, and the bytes behind that. A message that
    /// brings no piece and rejects none changes nothing.
    ///
    /// # Errors
    /// If the peer won't send a piece, or has sent something that is not the one it says.
    pub fn take(self, header: Header, bytes: &[u8]) -> Result<Next, Refused> {
        if header.kind == REJECTED {
            return Err(Refused::Rejected(header.piece));
        }
        if header.kind != PIECE {
            return Ok(Next::More(self));
        }
        let number = number_of(self.size, header)?;
        let Some(place) = place_for(&self.pieces, number) else {
            return Err(Refused::Twice(number));
        };
        let expected = length_of(self.size, number);
        if bytes.len() != expected {
            return Err(Refused::Length {
                piece: number,
                actual: bytes.len(),
                expected,
            });
        }
        let piece = Piece {
            number,
            bytes: bytes.to_vec(),
        };
        let pieces = insert(self.pieces, place, piece);
        if pieces.len() < count_of(self.size) {
            return Ok(Next::More(Self {
                hash: self.hash,
                size: self.size,
                pieces,
            }));
        }
        Ok(Next::Complete(Complete {
            hash: self.hash,
            size: self.size,
            pieces,
        }))
    }
}

impl Complete {
    /// Puts the pieces together. Until this ends there is room for the metadata twice.
    #[must_use]
    pub fn join(self) -> Metadata {
        let mut bytes = Vec::with_capacity(self.size);
        let mut index = 0;
        while index < self.pieces.len() {
            bytes.extend_from_slice(&self.pieces[index].bytes);
            index += 1;
        }
        Metadata {
            hash: self.hash,
            bytes,
        }
    }
}

impl Metadata {
    /// The hash that the peer was asked for.
    #[must_use]
    pub const fn hash(&self) -> Id {
        self.hash
    }

    #[must_use]
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

/// How many pieces metadata of this size has.
const fn count_of(size: usize) -> usize {
    let whole = size / PIECE_SIZE;
    if whole * PIECE_SIZE == size {
        whole
    } else {
        whole + 1
    }
}

/// The number of the piece that this message says it brings.
fn number_of(size: usize, header: Header) -> Result<usize, Refused> {
    if let Some(said) = header.size {
        if said != size as i64 {
            return Err(Refused::OtherSize { said, before: size });
        }
    }
    let count = count_of(size);
    if header.piece < 0 || header.piece >= count as i64 {
        return Err(Refused::NoSuchPiece {
            piece: header.piece,
            count,
        });
    }
    Ok(header.piece as usize)
}

/// How long this piece is. There has to be one with this number.
const fn length_of(size: usize, number: usize) -> usize {
    let rest = size - number * PIECE_SIZE;
    if rest < PIECE_SIZE {
        rest
    } else {
        PIECE_SIZE
    }
}

/// How many of the pieces come before the one with this number. Nothing if it is there already.
/// They usually arrive in order, so it begins at the end.
fn place_for(pieces: &[Piece], number: usize) -> Option<usize> {
    let mut place = pieces.len();
    while place > 0 {
        let before = pieces[place - 1].number;
        if before == number {
            return None;
        }
        if before < number {
            return Some(place);
        }
        place -= 1;
    }
    Some(0)
}

fn insert(mut pieces: Vec<Piece>, place: usize, piece: Piece) -> Vec<Piece> {
    if place < pieces.len() {
        pieces.insert(place, piece);
    } else {
        pieces.push(piece);
    }
    pieces
}

fn put(hello: &mut [u8; HELLO_SIZE], at: usize, id: &Id) {
    let mut index = 0;
    while index < 20 {
        hello[at + index] = id[index];
        index += 1;
    }
}

fn has(hello: &[u8; HELLO_SIZE], at: usize, id: &Id) -> bool {
    let mut index = 0;
    while index < 20 {
        if hello[at + index] != id[index] {
            return false;
        }
        index += 1;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    const HASH: Id = [7; 20];

    /// A hello as the protocol has it, written out by hand.
    fn hello(hash: Id) -> [u8; HELLO_SIZE] {
        let mut hello =
            *b"\x13BitTorrent protocol\0\0\0\0\0\x10\0\x01hhhhhhhhhhhhhhhhhhhh-XX0001-abcdefghijkl";
        hello[28..48].copy_from_slice(&hash);
        hello
    }

    fn greeted() -> Greeted {
        match Asked::new(HASH).answered(&hello(HASH)) {
            Ok(greeted) => greeted,
            Err(refused) => panic!("{refused:?}"),
        }
    }

    fn assembly(size: i64) -> Assembly {
        match greeted().offered(Some(size), Some(3)) {
            Ok((assembly, 3)) => assembly,
            Ok((_, id)) => panic!("{id}"),
            Err(refused) => panic!("{refused:?}"),
        }
    }

    fn piece(piece: i64) -> Header {
        Header {
            kind: 1,
            piece,
            size: None,
        }
    }

    fn refused<T>(result: Result<T, Refused>) -> Option<Refused> {
        result.err()
    }

    #[test]
    fn a_hello_is_about_one_torrent() {
        assert_eq!(Asked::new(HASH).hello(b"-XX0001-abcdefghijkl"), hello(HASH));
        let answer = |change: fn(&mut [u8; HELLO_SIZE])| {
            let mut hello = hello(HASH);
            change(&mut hello);
            refused(Asked::new(HASH).answered(&hello))
        };
        assert_eq!(answer(|_| {}), None);
        assert_eq!(
            answer(|hello| hello[20..28].copy_from_slice(&[0xff; 8])),
            None
        );
        assert_eq!(answer(|hello| hello[48..].fill(0)), None);
        assert_eq!(answer(|hello| hello[0] = 18), Some(Refused::OtherProtocol));
        assert_eq!(answer(|hello| hello[19] = 0), Some(Refused::OtherProtocol));
        assert_eq!(
            answer(|hello| hello[25] = 0xef),
            Some(Refused::NoExtensions)
        );
        assert_eq!(answer(|hello| hello[28] = 0), Some(Refused::OtherHash));
        assert_eq!(answer(|hello| hello[47] = 0), Some(Refused::OtherHash));
    }

    #[test]
    fn an_offer_has_a_size_and_a_number() {
        let answer = |size, id| refused(greeted().offered(size, id));
        for size in [1, 10_485_759] {
            for id in [1, 254] {
                assert_eq!(answer(Some(size), Some(id)), None);
            }
        }
        for size in [i64::MIN, -1, 0, 10_485_760, i64::MAX] {
            assert_eq!(answer(Some(size), Some(0)), Some(Refused::Size(size)));
        }
        for id in [i64::MIN, -1, 0, 255, 257, i64::MAX] {
            assert_eq!(answer(Some(1), Some(id)), Some(Refused::Id(id)));
        }
        assert_eq!(answer(None, None), Some(Refused::NoSize));
        assert_eq!(answer(Some(1), None), Some(Refused::NoId));
    }

    #[test]
    fn pieces_in_any_order_become_the_metadata() {
        for size in [1, 16_383, 16_384, 16_385, 32_768, 50_000] {
            let whole: Vec<u8> = (0..size).map(|at| (at % 251) as u8).collect();
            let pieces: Vec<&[u8]> = whole.chunks(16_384).collect();
            let count = pieces.len();
            for first in 0..count {
                for backwards in [false, true] {
                    let mut next = Next::More(assembly(size));
                    for step in 0..count {
                        let step = if backwards { count - 1 - step } else { step };
                        let number = (first + step) % count;
                        let Next::More(assembly) = next else {
                            panic!("complete without piece {number}");
                        };
                        assert_eq!(assembly.count(), count);
                        next = match assembly.take(piece(number as i64), pieces[number]) {
                            Ok(next) => next,
                            Err(refused) => panic!("{refused:?}"),
                        };
                    }
                    let Next::Complete(complete) = next else {
                        panic!("{count} pieces are not all");
                    };
                    let metadata = complete.join();
                    assert_eq!(metadata.hash(), HASH);
                    assert!(
                        metadata.bytes() == whole,
                        "{size} bytes from piece {first} on"
                    );
                }
            }
        }
    }

    #[test]
    fn what_is_not_the_piece_it_says_ends_the_request() {
        let whole = [1; 16_384];
        let second = |header: Header, bytes: &[u8]| {
            let Ok(Next::More(assembly)) = assembly(40_000).take(piece(1), &whole) else {
                panic!("the first piece is in order");
            };
            refused(assembly.take(header, bytes))
        };
        let of_kind = |kind| Header { kind, ..piece(1) };
        assert_eq!(second(of_kind(2), &[]), Some(Refused::Rejected(1)));
        for kind in [i64::MIN, -1, 0, 3, i64::MAX] {
            assert_eq!(second(of_kind(kind), &[]), None);
        }
        let of_size = |size| Header {
            size: Some(size),
            ..piece(0)
        };
        assert_eq!(second(of_size(40_000), &whole), None);
        let other = |said| {
            Some(Refused::OtherSize {
                said,
                before: 40_000,
            })
        };
        assert_eq!(second(of_size(39_999), &whole), other(39_999));
        assert_eq!(second(of_size(-1), &whole), other(-1));
        for number in [i64::MIN, -1, 3, i64::MAX] {
            assert_eq!(
                second(piece(number), &whole),
                Some(Refused::NoSuchPiece {
                    piece: number,
                    count: 3
                })
            );
        }
        assert_eq!(second(piece(1), &whole), Some(Refused::Twice(1)));
        for (number, actual, expected) in
            [(0, 16_383, 16_384), (2, 7_231, 7_232), (2, 7_233, 7_232)]
        {
            assert_eq!(
                second(piece(number as i64), &whole[..actual]),
                Some(Refused::Length {
                    piece: number,
                    actual,
                    expected
                })
            );
        }
        assert_eq!(second(piece(0), &whole), None);
        assert_eq!(second(piece(2), &whole[..7_232]), None);
    }
}

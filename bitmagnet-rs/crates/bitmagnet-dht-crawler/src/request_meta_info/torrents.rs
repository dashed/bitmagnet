//! Torrents for tests of the whole way of metadata, from a peer to the save or the block.

use bitmagnet_metadata_exchange::PIECE_SIZE;
use sha1::{Digest as _, Sha1};
use sha2::Sha256;

use crate::peer_wire_meta_info_requester::drive::{about_metadata, greeting, message};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Form {
    /// Version 1, with one file.
    File,
    /// Version 1, with a list of two.
    List,
    /// Version 2, with one file.
    Tree,
    /// No version that we know. It has no file either, so its size is 0.
    Unknown,
}

/// What makes metadata unreadable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Broken {
    NoDictionary,
    NegativeSize,
    /// Two files that are too large together.
    TooMuch,
    SomethingFollows,
}

#[derive(Clone, Debug)]
pub(super) struct Torrent {
    pub(super) form: Form,
    pub(super) name: Vec<u8>,
    /// Of the first file, if the form has paths.
    pub(super) path: Vec<u8>,
    pub(super) size: u64,
    pub(super) broken: Option<Broken>,
    /// It is looked for by the digest that the other version has.
    pub(super) by_the_other_hash: bool,
    /// Torrents with different numbers have different hashes.
    pub(super) number: usize,
}

fn text(bytes: &[u8]) -> Vec<u8> {
    [format!("{}:", bytes.len()).as_bytes(), bytes].concat()
}

impl Torrent {
    /// It has two pieces, so that a peer can send a part of it.
    pub(super) fn metadata(&self) -> Vec<u8> {
        let padding = text(format!("{:0>1$}", self.number, PIECE_SIZE + 1_000).as_bytes());
        if self.broken == Some(Broken::NoDictionary) {
            return padding;
        }
        let size = match self.broken {
            Some(Broken::NegativeSize) => "-1".to_owned(),
            Some(Broken::TooMuch) => i64::MAX.to_string(),
            _ => self.size.to_string(),
        };
        let (name, path) = (text(&self.name), text(&self.path));
        let files = match self.form {
            Form::File => format!("6:lengthi{size}e").into_bytes(),
            Form::List => {
                let second = i32::from(self.broken == Some(Broken::TooMuch));
                [
                    format!("5:filesld6:lengthi{size}e4:pathl").as_bytes(),
                    &path,
                    format!("eed6:lengthi{second}e4:pathl6:secondeee").as_bytes(),
                ]
                .concat()
            }
            Form::Tree => [
                b"9:file treed",
                &path[..],
                format!("d0:d6:lengthi{size}e11:pieces root32:").as_bytes(),
                &[b'r'; 32],
                b"eee12:meta versioni2e",
            ]
            .concat(),
            Form::Unknown => b"12:meta versioni3e".to_vec(),
        };
        let pieces: &[u8] = match self.form {
            Form::File | Form::List => b"6:pieces20:aaaaaaaaaaaaaaaaaaaa",
            Form::Tree | Form::Unknown => b"",
        };
        let mut metadata = [
            b"d",
            &files[..],
            b"4:name",
            &name,
            b"12:piece lengthi16384e",
            pieces,
            b"2:zz",
            &padding,
            b"e",
        ]
        .concat();
        if self.broken == Some(Broken::SomethingFollows) {
            metadata.extend(b"i1e");
        }
        metadata
    }

    /// The hash under which it is looked for.
    pub(super) fn hash(&self) -> [u8; 20] {
        let metadata = self.metadata();
        if (self.form == Form::Tree) == self.by_the_other_hash {
            Sha1::digest(&metadata).into()
        } else {
            let hash: [u8; 32] = Sha256::digest(&metadata).into();
            *hash.first_chunk().unwrap()
        }
    }

    /// All that a peer sends which has this torrent.
    pub(super) fn conversation(&self) -> Vec<Vec<u8>> {
        conversation(self.hash(), &self.metadata())
    }
}

/// What a peer sends that was asked for this hash and has this metadata: its hello, its offer, and the pieces.
pub(super) fn conversation(hash: [u8; 20], metadata: &[u8]) -> Vec<Vec<u8>> {
    let size = metadata.len();
    let offer = format!("\x14\0d1:md11:ut_metadatai3ee13:metadata_sizei{size}ee");
    let mut parts = vec![greeting("AsAsked", hash), message(offer.as_bytes())];
    parts.extend(metadata.chunks(PIECE_SIZE).enumerate().map(|(at, piece)| {
        let header = format!("d8:msg_typei1e5:piecei{at}ee");
        about_metadata(&header, piece)
    }));
    parts
}

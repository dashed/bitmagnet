//! A peer that gives the metadata of its torrent (BEP 9 and 10), or does something else.

use std::io;

use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};

use crate::{PeerDoes, Torrent, Value};

const PROTOCOL: &[u8; 20] = b"\x13BitTorrent protocol";
/// The bit that says that a peer speaks BEP 10, in the sixth of its eight bytes.
const EXTENDED: u8 = 0x10;
const EXTENDED_MESSAGE: u8 = 20;
const HANDSHAKE: u8 = 0;
/// What the peer calls messages about metadata.
const METADATA: u8 = 3;
const PART: usize = 16 * 1024;
/// More than a crawler ever sends.
const LONGEST_MESSAGE: usize = 1024;
/// The first size that a crawler doesn't take.
const TOO_LARGE: usize = 10 * 1024 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Served {
    /// The crawler was sent all of the metadata.
    All,
    Less,
    /// What the crawler has sent, and no crawler may send.
    Strange(&'static str),
}

/// Does what this peer of the torrent does, on its side of a stream, until the crawler has gone.
///
/// # Errors
///
/// If the crawler goes in the middle of something, which it may do whenever it likes.
///
/// # Panics
///
/// If the torrent has no such peer.
pub async fn serve(
    torrent: &Torrent,
    number: usize,
    mut stream: impl AsyncRead + AsyncWrite + Unpin,
) -> io::Result<Served> {
    let does = torrent.peers[number];
    if does == PeerDoes::Closes {
        return Ok(Served::Less);
    }
    let mut hello = [0; 68];
    stream.read_exact(&mut hello).await?;
    if hello[..20] != *PROTOCOL || hello[25] & EXTENDED == 0 {
        return Ok(Served::Strange("no handshake"));
    }
    let hash = &hello[28..48];
    if !torrent.info.hashes().iter().any(|known| known == hash) {
        return Ok(Served::Strange("it asks for another torrent"));
    }
    if does == PeerDoes::Silent {
        return until_it_goes(stream).await;
    }
    let mut answer = PROTOCOL.to_vec();
    answer.extend([0, 0, 0, 0, 0, EXTENDED, 0, 0]);
    answer.extend(hash);
    answer.extend(b"-XX0000-a-made-peer.");
    if does == PeerDoes::HasAnother {
        answer[28] ^= 1;
    }
    let mut metadata = torrent.info.encode();
    if does == PeerDoes::Lies {
        let middle = metadata.len() / 2;
        metadata[middle] ^= 1;
    }
    let size = if does == PeerDoes::Exaggerates {
        TOO_LARGE
    } else {
        metadata.len()
    };
    // As others do, it first says other things: that it is still there, and which pieces it has.
    answer.extend([0, 0, 0, 0]);
    answer.extend([0, 0, 0, 2, 5, 0xff]);
    let names = Value::dictionary([("ut_metadata", Value::Number(METADATA.into()))]);
    let extensions = Value::dictionary([("m", names), ("metadata_size", number_of(size))]);
    answer.extend(message(HANDSHAKE, &extensions, &[]));
    stream.write_all(&answer).await?;

    let parts = metadata.len().div_ceil(PART);
    let (mut its_metadata, mut given) = (None, vec![false; parts]);
    loop {
        let length = stream.read_u32().await? as usize;
        if length > LONGEST_MESSAGE {
            return Ok(Served::Strange("a long message"));
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await?;
        let [EXTENDED_MESSAGE, kind, text @ ..] = &body[..] else {
            continue;
        };
        let Some((said, [])) = Value::read(text) else {
            return Ok(Served::Strange("no bencode"));
        };
        if *kind == HANDSHAKE {
            let name = said.get("m").and_then(|m| m.get("ut_metadata"));
            its_metadata = name.and_then(Value::as_number);
            continue;
        }
        let part = said.get("piece").and_then(Value::as_number);
        let part = part.and_then(|part| usize::try_from(part).ok());
        let (METADATA, Some(0), Some(part)) =
            (*kind, said.get("msg_type").and_then(Value::as_number), part)
        else {
            return Ok(Served::Strange("no question for metadata"));
        };
        let Some(its_metadata) = its_metadata.and_then(|id| u8::try_from(id).ok()) else {
            return Ok(Served::Strange("a question before its handshake"));
        };
        if part >= parts {
            return Ok(Served::Strange("a part that isn't there"));
        }
        if does == PeerDoes::Rejects {
            let no =
                Value::dictionary([("msg_type", Value::Number(2)), ("piece", number_of(part))]);
            stream.write_all(&message(its_metadata, &no, &[])).await?;
            return until_it_goes(stream).await;
        }
        let bytes = &metadata[part * PART..metadata.len().min((part + 1) * PART)];
        let header = Value::dictionary([
            ("msg_type", Value::Number(1)),
            ("piece", number_of(part)),
            ("total_size", number_of(metadata.len())),
        ]);
        let answer = message(its_metadata, &header, bytes);
        if does == PeerDoes::Breaks {
            stream.write_all(&answer[..answer.len() / 2]).await?;
            return Ok(Served::Less);
        }
        stream.write_all(&answer).await?;
        if std::mem::replace(&mut given[part], true) {
            return Ok(Served::Strange("the same part twice"));
        }
        if given.iter().all(|given| *given) {
            until_it_goes(stream).await?;
            return Ok(if does == PeerDoes::Gives {
                Served::All
            } else {
                Served::Less
            });
        }
    }
}

/// A crawler ends its connections hard, so an error is an end too.
async fn until_it_goes(mut stream: impl AsyncRead + Unpin) -> io::Result<Served> {
    let mut rest = [0; 1024];
    while stream.read(&mut rest).await.is_ok_and(|read| read > 0) {}
    Ok(Served::Less)
}

fn number_of(size: usize) -> Value {
    Value::Number(i64::try_from(size).expect("a size"))
}

fn message(kind: u8, header: &Value, bytes: &[u8]) -> Vec<u8> {
    let header = header.encode();
    let length = u32::try_from(2 + header.len() + bytes.len()).expect("a short message");
    let mut message = length.to_be_bytes().to_vec();
    message.extend([EXTENDED_MESSAGE, kind]);
    message.extend(header);
    message.extend(bytes);
    message
}

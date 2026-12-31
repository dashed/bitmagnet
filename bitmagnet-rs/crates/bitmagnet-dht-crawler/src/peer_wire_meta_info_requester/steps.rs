//! Each step of a request by itself, for the tests and the comparison with Go. In a request each
//! step needs the one before it, so these make that one first.

use std::net::SocketAddrV4;

use bitmagnet_dht::{InfoHash, NodeId};
pub(super) use bitmagnet_metadata_exchange::PIECE_SIZE as DHT_PEER_WIRE_METADATA_PIECE_SIZE;
use bitmagnet_metadata_exchange::{Asked, Assembly, Greeted};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::Instant;

use super::DhtPeerWireMetaInfoRequesterError as Error;
use crate::budget::Share;

pub(in super::super) const ADVERTISED_EXTENSION_BITS: [u8; 8] = [0, 0, 0, 0, 0, 0x10, 0, 0x01];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) struct ExtensionHandshake {
    pub(in super::super) metadata_size: usize,
    pub(in super::super) remote_ut_metadata_id: u8,
}

pub(in super::super) fn handshake_request(
    info_hash: InfoHash,
    peer_id: NodeId,
) -> [u8; super::HANDSHAKE_SIZE] {
    Asked::new(*info_hash.as_bytes()).hello(peer_id.as_bytes())
}

pub(in super::super) async fn perform_bit_torrent_handshake<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    info_hash: InfoHash,
    peer_id: NodeId,
) -> Result<[u8; 20], Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let asked = Asked::new(*info_hash.as_bytes());
    let (_, id) = super::say_hello(stream, peer, asked, peer_id).await?;
    Ok(id)
}

pub(in super::super) async fn perform_extension_handshake<S>(
    stream: &mut S,
    peer: SocketAddrV4,
) -> Result<ExtensionHandshake, Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    super::hear_offer(stream, peer, greeted())
        .await
        .map(numbers)
}

pub(in super::super) fn decode_extension_handshake(
    payload: &[u8],
) -> Result<ExtensionHandshake, Error> {
    let (size, id) = super::decode_offer(payload)?;
    Ok(numbers(greeted().offered(size, id)?))
}

pub(in super::super) async fn request_all_pieces<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    metadata_size: usize,
    remote_ut_metadata_id: u8,
) -> Result<(), Error>
where
    S: AsyncWrite + Unpin,
{
    let count = assembly(metadata_size)?.count();
    super::ask_for_pieces(stream, peer, count, remote_ut_metadata_id).await
}

pub(in super::super) async fn read_all_pieces<S>(
    stream: &mut S,
    peer: SocketAddrV4,
    metadata_size: usize,
    share: &mut Share,
    until: Instant,
) -> Result<Vec<u8>, Error>
where
    S: AsyncRead + Unpin,
{
    let assembly = assembly(metadata_size)?;
    let complete = super::read_pieces(stream, peer, assembly, share, 0, until).await?;
    Ok(complete.join().bytes().to_vec())
}

fn greeted() -> Greeted {
    let asked = Asked::new([0; 20]);
    let hello = asked.hello(&[0; 20]);
    asked.answered(&hello).expect("it is its own answer")
}

fn assembly(metadata_size: usize) -> Result<Assembly, Error> {
    let size = i64::try_from(metadata_size).expect("a size of a test");
    let (assembly, _) = greeted().offered(Some(size), Some(1))?;
    Ok(assembly)
}

fn numbers((assembly, remote_ut_metadata_id): (Assembly, u8)) -> ExtensionHandshake {
    ExtensionHandshake {
        metadata_size: assembly.size(),
        remote_ut_metadata_id,
    }
}

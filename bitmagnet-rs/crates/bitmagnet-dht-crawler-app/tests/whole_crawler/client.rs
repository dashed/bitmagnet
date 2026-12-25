//! Somebody who asks as a crawler does, but only one thing at a time. With this the network can be
//! tested where no crawler may run.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

use bitmagnet_crawler_network::{Hash, Value};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpStream, UdpSocket};
use tokio::time::timeout;

const PATIENCE: Duration = Duration::from_secs(2);

/// What a node says, or nothing.
pub(crate) async fn ask(
    node: SocketAddrV4,
    question: &str,
    args: &[(&str, Value)],
) -> Option<Value> {
    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let args = args.iter().cloned().chain([("id", Value::bytes([1; 20]))]);
    let question = Value::Dictionary(
        [
            (
                "a",
                Value::Dictionary(args.map(|(key, value)| (key.into(), value)).collect()),
            ),
            ("q", Value::bytes(question)),
            ("t", Value::bytes("ab")),
            ("y", Value::bytes("q")),
        ]
        .map(|(key, value)| (key.into(), value))
        .into(),
    );
    socket.send_to(&question.encode(), node).await.unwrap();
    let mut answer = vec![0; 65_536];
    let (length, from) = timeout(PATIENCE, socket.recv_from(&mut answer))
        .await
        .ok()?
        .unwrap();
    assert_eq!(from, SocketAddr::V4(node));
    let (answer, rest) = Value::read(&answer[..length])?;
    assert!(rest.is_empty());
    assert_eq!(answer.get("t").and_then(Value::as_bytes), Some(&b"ab"[..]));
    Some(answer)
}

pub(crate) fn addresses(compact: &[u8]) -> Vec<SocketAddrV4> {
    let (addresses, []) = compact.as_chunks() else {
        panic!("a part of an address: {compact:?}");
    };
    let address = |[a, b, c, d, high, low]: &[u8; 6]| {
        SocketAddrV4::new(
            Ipv4Addr::new(*a, *b, *c, *d),
            u16::from_be_bytes([*high, *low]),
        )
    };
    addresses.iter().map(address).collect()
}

/// The metadata that a peer sends, whether it's right or not.
pub(crate) async fn metadata(peer: SocketAddrV4, hash: &Hash) -> io::Result<Vec<u8>> {
    match timeout(PATIENCE, all_parts(peer, hash)).await {
        Ok(metadata) => metadata,
        Err(_) => Err(io::ErrorKind::TimedOut.into()),
    }
}

async fn all_parts(peer: SocketAddrV4, hash: &Hash) -> io::Result<Vec<u8>> {
    let mut stream = TcpStream::connect(peer).await?;
    let mut hello = b"\x13BitTorrent protocol\0\0\0\0\0\x10\0\0".to_vec();
    hello.extend(hash);
    hello.extend([1; 20]);
    stream.write_all(&hello).await?;
    let mut its_hello = [0; 68];
    stream.read_exact(&mut its_hello).await?;
    if its_hello[28..48] != *hash {
        return Err(io::ErrorKind::InvalidData.into());
    }
    send(&mut stream, 0, b"d1:md11:ut_metadatai7eee").await?;
    let (kind, extensions, _) = receive(&mut stream).await?;
    assert_eq!(kind, 0);
    let number = |value: Option<&Value>| value.and_then(Value::as_number).unwrap();
    let name = u8::try_from(number(extensions.get("m").unwrap().get("ut_metadata"))).unwrap();
    let size = usize::try_from(number(extensions.get("metadata_size"))).unwrap();
    let mut metadata = Vec::new();
    // It asks for everything first, as a crawler does.
    let parts = size.div_ceil(16 * 1024);
    for part in 0..parts {
        let question = format!("d8:msg_typei0e5:piecei{part}ee");
        send(&mut stream, name, question.as_bytes()).await?;
    }
    for part in 0..parts {
        let (kind, header, bytes) = receive(&mut stream).await?;
        assert_eq!(kind, 7);
        if number(header.get("msg_type")) != 1 {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        assert_eq!(number(header.get("piece")), i64::try_from(part).unwrap());
        metadata.extend(bytes);
    }
    assert_eq!(metadata.len(), size);
    Ok(metadata)
}

async fn send(stream: &mut TcpStream, kind: u8, text: &[u8]) -> io::Result<()> {
    let length = u32::try_from(2 + text.len()).unwrap().to_be_bytes();
    let message = [&length[..], &[20, kind], text].concat();
    stream.write_all(&message).await
}

/// The next message of an extension.
async fn receive(stream: &mut TcpStream) -> io::Result<(u8, Value, Vec<u8>)> {
    loop {
        let length = stream.read_u32().await?;
        let mut body = vec![0; length as usize];
        stream.read_exact(&mut body).await?;
        if let [20, kind, text @ ..] = &body[..] {
            let (header, rest) = Value::read(text).unwrap();
            return Ok((*kind, header, rest.to_vec()));
        }
    }
}

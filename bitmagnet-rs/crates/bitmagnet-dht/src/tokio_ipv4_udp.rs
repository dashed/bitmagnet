use std::fmt;
use std::future::Future;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::pin::Pin;
use std::sync::{Arc, Weak};

use tokio::net::UdpSocket;

use crate::{DatagramReceiver, DatagramSender, ReceivedDatagram, MAX_INBOUND_DATAGRAM_BYTES};

/// Errors at the bounded real IPv4 UDP transport boundary.
#[derive(Debug, thiserror::Error)]
pub enum TokioIpv4UdpError {
    #[error("could not bind IPv4 UDP socket: {0}")]
    Bind(#[source] io::Error),
    #[error("could not read local IPv4 UDP address: {0}")]
    LocalAddr(#[source] io::Error),
    #[error("bound UDP socket unexpectedly reported non-IPv4 address {0}")]
    UnexpectedLocalFamily(SocketAddr),
    #[error("IPv4 UDP receiver requires at least {minimum} bytes, got {actual}")]
    ReceiveBufferTooSmall { actual: usize, minimum: usize },
    #[error("IPv4 UDP receive failed: {0}")]
    ReceiveIo(#[source] io::Error),
    #[error("IPv4 UDP socket unexpectedly received from non-IPv4 address {0}")]
    UnexpectedSourceFamily(SocketAddr),
    #[error("IPv4 UDP transport cannot send to {0}")]
    UnsupportedDestinationFamily(SocketAddr),
    #[error("UDP datagram is {actual} bytes, exceeding the {maximum}-byte protocol ceiling")]
    DatagramTooLarge { actual: usize, maximum: usize },
    #[error("IPv4 UDP send to {destination} failed: {source}")]
    SendIo {
        destination: SocketAddrV4,
        #[source]
        source: io::Error,
    },
    #[error("IPv4 UDP send reported {sent} bytes for a {expected}-byte datagram")]
    ShortSend { sent: usize, expected: usize },
}

/// Errors from a non-owning IPv4 UDP send handle.
#[derive(Debug, thiserror::Error)]
pub enum TokioIpv4UdpWeakSendError {
    /// Every strong owner of the bound socket has been dropped.
    #[error("IPv4 UDP transport has stopped")]
    Stopped,
    /// The live transport rejected or failed the send.
    #[error("IPv4 UDP weak send failed: {0}")]
    Transport(#[source] TokioIpv4UdpError),
}

type Io<'a, T> = Pin<Box<dyn Future<Output = io::Result<T>> + Send + 'a>>;

/// What the transport needs of a bound socket. The simulated crawler puts a network of its own in
/// its place, so that everything above it is the real one.
///
/// Whoever stops waiting for one of the two loses no datagram and sends no part of one.
pub trait Ipv4UdpSocket: fmt::Debug + Send + Sync {
    fn local_addr(&self) -> io::Result<SocketAddr>;
    fn recv_from<'a>(&'a self, buffer: &'a mut [u8]) -> Io<'a, (usize, SocketAddr)>;
    fn send_to<'a>(&'a self, datagram: &'a [u8], destination: SocketAddrV4) -> Io<'a, usize>;
}

impl Ipv4UdpSocket for UdpSocket {
    fn local_addr(&self) -> io::Result<SocketAddr> {
        UdpSocket::local_addr(self)
    }

    fn recv_from<'a>(&'a self, buffer: &'a mut [u8]) -> Io<'a, (usize, SocketAddr)> {
        Box::pin(UdpSocket::recv_from(self, buffer))
    }

    fn send_to<'a>(&'a self, datagram: &'a [u8], destination: SocketAddrV4) -> Io<'a, usize> {
        Box::pin(UdpSocket::send_to(self, datagram, destination))
    }
}

/// An unopened ownership split over one bound IPv4-only UDP socket.
///
/// Consuming this value produces one non-cloneable receive owner and a
/// cloneable send handle. Both share the same socket and cached bound address.
/// Tokio's `recv_from` and `send_to` futures are cancellation-safe, satisfying
/// the finite supervisor's receiver and sender admission contract.
#[derive(Debug)]
pub struct TokioIpv4UdpTransport {
    socket: Arc<dyn Ipv4UdpSocket>,
    local_addr: SocketAddrV4,
}

/// The unique receive owner for one bound IPv4 UDP socket.
#[derive(Debug)]
pub struct TokioIpv4UdpReceiver {
    socket: Arc<dyn Ipv4UdpSocket>,
    local_addr: SocketAddrV4,
}

/// A cloneable send handle sharing the receiver's bound IPv4 UDP socket.
#[derive(Clone, Debug)]
pub struct TokioIpv4UdpSender {
    socket: Arc<dyn Ipv4UdpSocket>,
    local_addr: SocketAddrV4,
}

/// A cloneable send handle that does not keep the bound socket alive.
///
/// Each send upgrades the socket weak reference once and retains that strong
/// reference until the send settles. Runtime clients can therefore retain and
/// clone this handle without extending the transport's bound-port lifetime.
#[derive(Clone, Debug)]
pub struct TokioIpv4UdpWeakSender {
    socket: Weak<dyn Ipv4UdpSocket>,
    local_addr: SocketAddrV4,
}

impl TokioIpv4UdpTransport {
    /// Bind one IPv4 UDP socket and cache its actual bound address.
    pub async fn bind(local_addr: SocketAddrV4) -> Result<Self, TokioIpv4UdpError> {
        let socket = UdpSocket::bind(local_addr)
            .await
            .map_err(TokioIpv4UdpError::Bind)?;
        Self::on(Arc::new(socket))
    }

    /// The transport over a socket that is bound already.
    pub fn on(socket: Arc<dyn Ipv4UdpSocket>) -> Result<Self, TokioIpv4UdpError> {
        let bound = socket.local_addr().map_err(TokioIpv4UdpError::LocalAddr)?;
        let SocketAddr::V4(local_addr) = bound else {
            return Err(TokioIpv4UdpError::UnexpectedLocalFamily(bound));
        };
        Ok(Self { socket, local_addr })
    }

    /// The cached actual IPv4 bind address, including an OS-assigned port.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddrV4 {
        self.local_addr
    }

    /// Bind to IPv4 loopback with an OS-assigned port.
    pub async fn bind_loopback() -> Result<Self, TokioIpv4UdpError> {
        Self::bind(SocketAddrV4::new(Ipv4Addr::LOCALHOST, 0)).await
    }

    /// Consume the bound transport into one receive owner and a cloneable
    /// sender. No second receive owner can be constructed through this API.
    #[must_use]
    pub fn into_parts(self) -> (TokioIpv4UdpReceiver, TokioIpv4UdpSender) {
        let receiver = TokioIpv4UdpReceiver {
            socket: Arc::clone(&self.socket),
            local_addr: self.local_addr,
        };
        let sender = TokioIpv4UdpSender {
            socket: self.socket,
            local_addr: self.local_addr,
        };
        (receiver, sender)
    }
}

impl TokioIpv4UdpReceiver {
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddrV4 {
        self.local_addr
    }
}

impl TokioIpv4UdpSender {
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddrV4 {
        self.local_addr
    }

    /// Create a cloneable sender that does not own the bound socket.
    #[must_use]
    pub fn downgrade(&self) -> TokioIpv4UdpWeakSender {
        TokioIpv4UdpWeakSender {
            socket: Arc::downgrade(&self.socket),
            local_addr: self.local_addr,
        }
    }
}

impl TokioIpv4UdpWeakSender {
    /// The cached address of the socket from which this handle was created.
    ///
    /// This remains available after the transport stops and is not a liveness
    /// check.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddrV4 {
        self.local_addr
    }
}

impl DatagramReceiver for TokioIpv4UdpReceiver {
    type Error = TokioIpv4UdpError;

    fn receive<'a>(
        &'a mut self,
        buffer: &'a mut [u8],
    ) -> Pin<Box<dyn Future<Output = Result<ReceivedDatagram, Self::Error>> + Send + 'a>> {
        Box::pin(async move {
            if buffer.len() < MAX_INBOUND_DATAGRAM_BYTES {
                return Err(TokioIpv4UdpError::ReceiveBufferTooSmall {
                    actual: buffer.len(),
                    minimum: MAX_INBOUND_DATAGRAM_BYTES,
                });
            }
            let (length, source) = loop {
                match self.socket.recv_from(buffer).await {
                    Err(error) if is_about_one_peer(&error) => {}
                    received => break received.map_err(TokioIpv4UdpError::ReceiveIo)?,
                }
            };
            if !source.is_ipv4() {
                return Err(TokioIpv4UdpError::UnexpectedSourceFamily(source));
            }
            Ok(ReceivedDatagram { length, source })
        })
    }
}

/// The answer to a datagram that was sent earlier: nobody listens there. Some systems report that at
/// the next receive, each time once. Linux does so only for a socket with one fixed peer, and this
/// one has none.
fn is_about_one_peer(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset
    )
}

impl DatagramSender for TokioIpv4UdpSender {
    type Error = TokioIpv4UdpError;

    fn send<'a>(
        &'a mut self,
        destination: SocketAddr,
        datagram: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
        Box::pin(async move { send_datagram(self.socket.as_ref(), destination, datagram).await })
    }
}

impl DatagramSender for TokioIpv4UdpWeakSender {
    type Error = TokioIpv4UdpWeakSendError;

    fn send<'a>(
        &'a mut self,
        destination: SocketAddr,
        datagram: &'a [u8],
    ) -> Pin<Box<dyn Future<Output = Result<(), Self::Error>> + Send + 'a>> {
        Box::pin(async move {
            let socket = self
                .socket
                .upgrade()
                .ok_or(TokioIpv4UdpWeakSendError::Stopped)?;
            send_datagram(socket.as_ref(), destination, datagram)
                .await
                .map_err(TokioIpv4UdpWeakSendError::Transport)
        })
    }
}

async fn send_datagram(
    socket: &dyn Ipv4UdpSocket,
    destination: SocketAddr,
    datagram: &[u8],
) -> Result<(), TokioIpv4UdpError> {
    let SocketAddr::V4(destination) = destination else {
        return Err(TokioIpv4UdpError::UnsupportedDestinationFamily(destination));
    };
    if datagram.len() > MAX_INBOUND_DATAGRAM_BYTES {
        return Err(TokioIpv4UdpError::DatagramTooLarge {
            actual: datagram.len(),
            maximum: MAX_INBOUND_DATAGRAM_BYTES,
        });
    }
    let sent = socket
        .send_to(datagram, destination)
        .await
        .map_err(|source| TokioIpv4UdpError::SendIo {
            destination,
            source,
        })?;
    if sent != datagram.len() {
        return Err(TokioIpv4UdpError::ShortSend {
            sent,
            expected: datagram.len(),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv6Addr, SocketAddrV6};

    use super::*;

    #[tokio::test]
    async fn weak_sender_sends_while_a_strong_socket_owner_is_alive() {
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let source = transport.local_addr();
        let (receiver, sender) = transport.into_parts();
        let mut weak = sender.downgrade();
        drop(sender);

        let peer = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let destination = peer.local_addr();
        let (mut peer_receiver, _peer_sender) = peer.into_parts();

        let payload = b"weak sender remains usable";
        weak.send(SocketAddr::V4(destination), payload)
            .await
            .unwrap();

        let mut buffer = vec![0; MAX_INBOUND_DATAGRAM_BYTES];
        let received = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            peer_receiver.receive(&mut buffer),
        )
        .await
        .expect("loopback receive completes")
        .unwrap();
        assert_eq!(received.source, SocketAddr::V4(source));
        assert_eq!(&buffer[..received.length], payload);

        drop(receiver);
    }

    #[tokio::test]
    async fn weak_sender_clones_stop_and_release_the_port_after_strong_owners_drop() {
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let local_addr = transport.local_addr();
        let (receiver, sender) = transport.into_parts();
        let mut weak = sender.downgrade();
        let mut weak_clone = weak.clone();
        assert_eq!(weak.socket.strong_count(), 2);

        drop(receiver);
        drop(sender);
        assert_eq!(weak.socket.strong_count(), 0);
        assert!(matches!(
            weak.send(SocketAddr::V4(local_addr), b"stopped").await,
            Err(TokioIpv4UdpWeakSendError::Stopped)
        ));
        assert!(matches!(
            weak_clone
                .send(SocketAddr::V4(local_addr), b"also stopped")
                .await,
            Err(TokioIpv4UdpWeakSendError::Stopped)
        ));

        let rebound = TokioIpv4UdpTransport::bind(local_addr).await.unwrap();
        assert_eq!(rebound.local_addr(), local_addr);
    }

    #[tokio::test]
    async fn a_peer_that_refuses_a_datagram_does_not_fail_the_next_receive() {
        let socket = Arc::new(UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap());
        let transport = TokioIpv4UdpTransport::on(Arc::clone(&socket) as _).unwrap();
        let local_addr = transport.local_addr();
        let (mut receiver, _sender) = transport.into_parts();
        let peer = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
        let peer_addr = peer.local_addr().unwrap();
        drop(peer);
        // With one fixed peer, Linux reports the refusal too.
        socket.connect(peer_addr).await.unwrap();
        socket.send(b"nobody listens").await.unwrap();
        let refusal = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                if let Some(refusal) = socket.take_error().unwrap() {
                    break refusal;
                }
                tokio::task::yield_now().await;
            }
        });
        let refusal = refusal.await.expect("the refusal comes back");
        assert!(is_about_one_peer(&refusal), "{refusal}");

        // This one waits in front of the datagram.
        socket.send(b"nobody listens").await.unwrap();
        let peer = std::net::UdpSocket::bind(peer_addr).unwrap();
        peer.send_to(b"here", local_addr).unwrap();
        let mut buffer = vec![0; MAX_INBOUND_DATAGRAM_BYTES];
        let received = receiver.receive(&mut buffer).await.unwrap();
        assert_eq!(received.source, peer_addr);
        assert_eq!(&buffer[..received.length], b"here");
    }

    #[tokio::test]
    async fn weak_sender_upgrades_when_polled_and_wraps_live_transport_errors() {
        let transport = TokioIpv4UdpTransport::bind_loopback().await.unwrap();
        let (receiver, sender) = transport.into_parts();
        let mut weak = sender.downgrade();
        assert_eq!(weak.local_addr(), sender.local_addr());

        let destination = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 6_881, 0, 0));
        assert!(matches!(
            weak.send(destination, b"unsupported").await,
            Err(TokioIpv4UdpWeakSendError::Transport(
                TokioIpv4UdpError::UnsupportedDestinationFamily(actual)
            )) if actual == destination
        ));

        let stopped_destination = SocketAddr::V4(sender.local_addr());
        let send = weak.send(stopped_destination, b"upgrade on poll");
        drop(receiver);
        drop(sender);
        assert!(matches!(
            send.await,
            Err(TokioIpv4UdpWeakSendError::Stopped)
        ));
    }
}

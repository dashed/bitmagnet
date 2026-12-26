//! Which addresses we send something to on our own.
//!
//! All that we ask are nodes and peers that others have named, and only those at a public address
//! count. A node can also move. So the address is checked
//! when something is sent, and not when it is named. Queries leave through [`QueryWayOut`], and
//! connections are opened by [`Reach::connect`].

use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

use thiserror::Error;
use tokio::net::{TcpSocket, TcpStream};

use crate::TokioIpv4UdpWeakSender;

/// The ranges of IPv4 that nobody on the public network has. Those for documentation are missing,
/// because nobody has them anywhere.
const NOT_PUBLIC: [(Ipv4Addr, u32); 11] = [
    (Ipv4Addr::new(0, 0, 0, 0), 8),      // this network
    (Ipv4Addr::new(10, 0, 0, 0), 8),     // private
    (Ipv4Addr::new(100, 64, 0, 0), 10),  // the inside of a provider, and some VPNs
    (Ipv4Addr::new(127, 0, 0, 0), 8),    // this machine
    (Ipv4Addr::new(169, 254, 0, 0), 16), // link-local
    (Ipv4Addr::new(172, 16, 0, 0), 12),  // private
    (Ipv4Addr::new(192, 0, 0, 0), 24),   // protocol assignments
    (Ipv4Addr::new(192, 168, 0, 0), 16), // private
    (Ipv4Addr::new(198, 18, 0, 0), 15),  // tests of network devices
    (Ipv4Addr::new(224, 0, 0, 0), 4),    // multicast
    (Ipv4Addr::new(240, 0, 0, 0), 4),    // reserved, and broadcast
];

/// Nobody of the public network is at the address, and nothing was sent. Whoever has the address can
/// forget it: that won't change.
#[derive(Clone, Copy, Debug, Error, Eq, PartialEq)]
#[error("{0} is not an address of the public network")]
pub struct NotPublic(pub SocketAddr);

/// Why there is no connection.
#[derive(Debug, Error)]
pub enum ConnectError {
    #[error("no connection was opened: {0}")]
    Refused(#[from] NotPublic),
    #[error("{0}")]
    Io(#[from] io::Error),
}

/// Whom we send something to.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum Reach {
    /// Only addresses that somebody on the public network can have.
    #[default]
    Public,
    /// All of them. This is for tests, whose nodes and peers are on this machine. No setting of a
    /// program leads here.
    Anybody,
}

impl Reach {
    /// The address to send to. We only have sockets for IPv4, so no other address passes.
    pub fn pass(self, addr: SocketAddr) -> Result<SocketAddrV4, NotPublic> {
        let ip = match addr {
            SocketAddr::V4(v4) => Some(*v4.ip()),
            SocketAddr::V6(v6) => v6.ip().to_ipv4_mapped(),
        };
        let to = ip.map(|ip| SocketAddrV4::new(ip, addr.port()));

        to.filter(|to| self == Self::Anybody || is_public(*to))
            .ok_or(NotPublic(addr))
    }

    /// Opens a connection to a peer. It has `TCP_NODELAY`, and whoever drops it ends it at once.
    pub async fn connect(self, peer: SocketAddr) -> Result<TcpStream, ConnectError> {
        self.connect_from(TcpSocket::new_v4()?, peer).await
    }

    async fn connect_from(
        self,
        socket: TcpSocket,
        peer: SocketAddr,
    ) -> Result<TcpStream, ConnectError> {
        let peer = self.pass(peer)?;
        socket.set_nodelay(true)?;
        socket.set_zero_linger()?;
        Ok(socket.connect(peer.into()).await?)
    }
}

/// Where our own queries leave. It gives nobody the sender without an address that has passed.
#[derive(Clone, Debug)]
pub(crate) struct QueryWayOut {
    sender: TokioIpv4UdpWeakSender,
    reach: Reach,
}

impl QueryWayOut {
    pub(crate) const fn new(sender: TokioIpv4UdpWeakSender, reach: Reach) -> Self {
        Self { sender, reach }
    }

    pub(crate) const fn local_addr(&self) -> SocketAddrV4 {
        self.sender.local_addr()
    }

    /// Right before a query is sent: the sender for it, and the address to send it to.
    pub(crate) fn to(
        &self,
        addr: SocketAddr,
    ) -> Result<(TokioIpv4UdpWeakSender, SocketAddr), NotPublic> {
        let to = self.reach.pass(addr)?;
        Ok((self.sender.clone(), to.into()))
    }
}

fn is_public(addr: SocketAddrV4) -> bool {
    let ip = addr.ip().to_bits();

    addr.port() != 0
        && !NOT_PUBLIC
            .iter()
            .any(|(first, bits)| (ip ^ first.to_bits()) >> (32 - bits) == 0)
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
#[path = "outbound_drive.rs"]
mod drive;

#[cfg(test)]
mod tests {
    use super::*;

    fn address(ip: &str, port: u16) -> SocketAddr {
        SocketAddr::new(ip.parse().unwrap(), port)
    }

    #[test]
    fn the_edges_of_every_range() {
        // The first and the last address of each range, and those next to them.
        for edges in [
            "- 0.0.0.0 0.255.255.255 1.0.0.0",
            "9.255.255.255 10.0.0.0 10.255.255.255 11.0.0.0",
            "100.63.255.255 100.64.0.0 100.127.255.255 100.128.0.0",
            "126.255.255.255 127.0.0.0 127.255.255.255 128.0.0.0",
            "169.253.255.255 169.254.0.0 169.254.255.255 169.255.0.0",
            "172.15.255.255 172.16.0.0 172.31.255.255 172.32.0.0",
            "191.255.255.255 192.0.0.0 192.0.0.255 192.0.1.0",
            "192.167.255.255 192.168.0.0 192.168.255.255 192.169.0.0",
            "198.17.255.255 198.18.0.0 198.19.255.255 198.20.0.0",
            "223.255.255.255 224.0.0.0 239.255.255.255 -",
            "- 240.0.0.0 255.255.255.255 -",
        ] {
            for (ip, public) in edges.split(' ').zip([true, false, false, true]) {
                if ip == "-" {
                    continue;
                }
                let to = SocketAddrV4::new(ip.parse().unwrap(), 6881);
                for form in [ip.to_owned(), format!("::ffff:{ip}")] {
                    let addr = address(&form, 6881);
                    let want = if public { Ok(to) } else { Err(NotPublic(addr)) };
                    assert_eq!(Reach::Public.pass(addr), want, "{form}");
                    assert_eq!(Reach::Anybody.pass(addr), Ok(to), "{form}");
                }
                assert!(Reach::Public.pass(address(ip, 0)).is_err(), "{ip}");
            }
        }
    }

    #[test]
    fn the_same_ranges_as_in_go() {
        #[derive(serde::Deserialize)]
        struct Range {
            range: String,
            edges: Vec<Edge>,
        }

        #[derive(serde::Deserialize)]
        struct Edge {
            address: String,
            public: bool,
        }

        let recorded = include_str!("../../../../testdata/parity/dht/not_public_ranges.jsonl");
        let mut theirs = Vec::new();
        for line in recorded.lines() {
            let Range { range, edges } = serde_json::from_str(line).unwrap();
            for Edge {
                address: ip,
                public,
            } in edges
            {
                let passes = Reach::Public.pass(address(&ip, 6881)).is_ok();
                assert_eq!(passes, public, "{ip}");
            }
            theirs.push(range);
        }
        let ours = NOT_PUBLIC.map(|(first, bits)| format!("{first}/{bits}"));
        assert_eq!(ours[..], theirs[..]);
    }

    #[test]
    fn there_is_no_socket_for_ipv6() {
        for ip in [
            "::",
            "::1",
            "2001:db8::1",
            "2a00:1450::1",
            "fd00::1",
            "fe80::1",
            "::1.2.3.4",
        ] {
            let addr = address(ip, 6881);
            assert_eq!(Reach::Public.pass(addr), Err(NotPublic(addr)));
            assert_eq!(Reach::Anybody.pass(addr), Err(NotPublic(addr)));
        }
    }
}

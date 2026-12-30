//! Which addresses we send something to on our own.
//!
//! All that we ask are nodes and peers that others have named, and only those at a public address
//! count. A node can also move. So the address passes a [`Door`] when something is sent, and not
//! when it is named. Queries leave through [`QueryWayOut`], and only an address that has [`Passed`]
//! gets a connection.

use std::io;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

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
    /// We only have sockets for IPv4, so no other address passes.
    fn pass(self, addr: SocketAddr) -> Result<SocketAddrV4, NotPublic> {
        let ip = match addr {
            SocketAddr::V4(v4) => Some(*v4.ip()),
            SocketAddr::V6(v6) => v6.ip().to_ipv4_mapped(),
        };
        let to = ip.map(|ip| SocketAddrV4::new(ip, addr.port()));

        to.filter(|to| self == Self::Anybody || is_public(*to))
            .ok_or(NotPublic(addr))
    }
}

/// What an address has to pass before something is sent to it. It counts those that it refuses, and
/// so do its clones, all together.
#[derive(Clone, Debug, Default)]
pub struct Door {
    reach: Reach,
    refused: Arc<AtomicU64>,
}

impl Door {
    /// It has refused nobody yet.
    #[must_use]
    pub fn new(reach: Reach) -> Self {
        Self {
            reach,
            refused: Arc::default(),
        }
    }

    /// The address to send to.
    pub fn pass(&self, addr: SocketAddr) -> Result<Passed, NotPublic> {
        let to = self.reach.pass(addr);
        if to.is_err() {
            self.refused.fetch_add(1, Ordering::Relaxed);
        }
        to.map(Passed)
    }

    /// How many were refused.
    #[must_use]
    pub fn refused(&self) -> u64 {
        self.refused.load(Ordering::Relaxed)
    }
}

/// An address that has passed a [`Door`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Passed(SocketAddrV4);

impl Passed {
    #[must_use]
    pub const fn addr(self) -> SocketAddrV4 {
        self.0
    }

    /// Opens a connection to it. It has `TCP_NODELAY`, and whoever drops it ends it at once.
    pub async fn connect(self) -> io::Result<TcpStream> {
        self.connect_from(TcpSocket::new_v4()?).await
    }

    async fn connect_from(self, socket: TcpSocket) -> io::Result<TcpStream> {
        socket.set_nodelay(true)?;
        socket.set_zero_linger()?;
        socket.connect(self.0.into()).await
    }
}

/// Where our own queries leave. It gives nobody the sender without an address that has passed.
#[derive(Clone, Debug)]
pub(crate) struct QueryWayOut {
    sender: TokioIpv4UdpWeakSender,
    door: Door,
}

impl QueryWayOut {
    pub(crate) fn new(sender: TokioIpv4UdpWeakSender, reach: Reach) -> Self {
        let door = Door::new(reach);
        Self { sender, door }
    }

    pub(crate) const fn door(&self) -> &Door {
        &self.door
    }

    pub(crate) const fn local_addr(&self) -> SocketAddrV4 {
        self.sender.local_addr()
    }

    /// Right before a query is sent: the sender for it, and the address to send it to.
    pub(crate) fn to(
        &self,
        addr: SocketAddr,
    ) -> Result<(TokioIpv4UdpWeakSender, SocketAddr), NotPublic> {
        let to = self.door.pass(addr)?;
        Ok((self.sender.clone(), to.addr().into()))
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
mod proofs {
    use std::net::{Ipv6Addr, SocketAddrV6};

    use super::*;

    /// Independent octet-range specification of every non-public IPv4 block in `NOT_PUBLIC`.
    fn is_non_public_octets([a, b, c, _]: [u8; 4]) -> bool {
        a == 0
            || a == 10
            || (a == 100 && (64..=127).contains(&b))
            || a == 127
            || (a == 169 && b == 254)
            || (a == 172 && (16..=31).contains(&b))
            || (a == 192 && b == 0 && c == 0)
            || (a == 192 && b == 168)
            || (a == 198 && (18..=19).contains(&b))
            || a >= 224
    }

    #[kani::proof]
    fn every_ipv4_address_and_port_passes_if_and_only_if_public() {
        let octets: [u8; 4] = kani::any();
        let port: u16 = kani::any();
        let v4 = SocketAddrV4::new(Ipv4Addr::from(octets), port);
        let addr = SocketAddr::V4(v4);

        let expected_public = if port != 0 && !is_non_public_octets(octets) {
            Ok(v4)
        } else {
            Err(NotPublic(addr))
        };
        let public = Reach::Public.pass(addr);
        assert!(
            public == expected_public,
            "Reach::Public accepts exactly public IPv4 addresses with nonzero port"
        );

        let anybody = Reach::Anybody.pass(addr);
        assert!(
            anybody == Ok(v4),
            "Reach::Anybody accepts every IPv4 address"
        );

        kani::cover!(public.is_ok(), "public IPv4 passes");
        kani::cover!(port == 0 && public.is_err(), "port 0 is refused");
        kani::cover!(
            port != 0 && octets[0] == 100 && octets[1] == 127 && public.is_err(),
            "top of CGNAT range is refused"
        );
        kani::cover!(
            port != 0 && octets[0] == 100 && octets[1] == 128 && public.is_ok(),
            "just above CGNAT range passes"
        );
    }

    #[kani::proof]
    fn every_ipv6_address_and_port_passes_only_if_ipv4_mapped_and_allowed() {
        let octets: [u8; 16] = kani::any();
        let port: u16 = kani::any();
        let flowinfo: u32 = kani::any();
        let scope_id: u32 = kani::any();
        let v6 = SocketAddrV6::new(Ipv6Addr::from(octets), port, flowinfo, scope_id);
        let addr = SocketAddr::V6(v6);

        let mapped = octets[0..10] == [0; 10] && octets[10] == 0xff && octets[11] == 0xff;
        let v4_octets = [octets[12], octets[13], octets[14], octets[15]];
        let v4 = SocketAddrV4::new(Ipv4Addr::from(v4_octets), port);

        let expected_anybody = if mapped { Ok(v4) } else { Err(NotPublic(addr)) };
        let expected_public = if mapped && port != 0 && !is_non_public_octets(v4_octets) {
            Ok(v4)
        } else {
            Err(NotPublic(addr))
        };

        let public = Reach::Public.pass(addr);
        let anybody = Reach::Anybody.pass(addr);
        assert!(
            public == expected_public,
            "Reach::Public accepts only public IPv4-mapped IPv6 addresses with nonzero port"
        );
        assert!(
            anybody == expected_anybody,
            "Reach::Anybody accepts only IPv4-mapped IPv6 addresses"
        );

        kani::cover!(mapped && public.is_ok(), "public IPv4-mapped IPv6 passes");
        kani::cover!(
            mapped && port != 0 && public.is_err(),
            "private IPv4-mapped IPv6 is refused"
        );
        kani::cover!(!mapped && anybody.is_err(), "native IPv6 is refused");
    }
}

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
    fn a_door_and_its_clones_count_together_whom_they_refuse() {
        let door = Door::default();
        let public = address("192.0.2.1", 6881);
        assert_eq!(
            door.pass(public).map(Passed::addr),
            Ok(SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 1), 6881))
        );
        assert_eq!(door.refused(), 0);
        for ip in ["127.0.0.1", "::ffff:127.0.0.1", "::1"] {
            let here = address(ip, 6881);
            assert_eq!(door.clone().pass(here), Err(NotPublic(here)));
        }
        assert!(door.pass(address("192.0.2.1", 0)).is_err());
        assert_eq!(door.refused(), 4);
        assert_eq!(Door::default().refused(), 0);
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

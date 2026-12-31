use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::slice::ChunksExact;
use std::str::FromStr;

pub use bitmagnet_model::InfoHash;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A 20-byte BitTorrent DHT node ID (distinct from a torrent [`InfoHash`]).
#[derive(Clone, Copy, Default, Hash, PartialEq, Eq, PartialOrd, Ord)]
pub struct NodeId([u8; 20]);

impl NodeId {
    pub const ZERO: Self = Self([0; 20]);

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; 20] {
        &self.0
    }

    pub fn from_slice(value: &[u8]) -> Result<Self, CompactCodecError> {
        let bytes: [u8; 20] = value
            .try_into()
            .map_err(|_| CompactCodecError::InvalidIdLength(value.len()))?;
        Ok(Self(bytes))
    }

    fn write_to(self, output: &mut Vec<u8>) {
        output.extend_from_slice(&self.0);
    }

    pub fn from_hex(value: &str) -> Result<Self, CompactCodecError> {
        Self::from_digits(value.as_bytes())
    }

    fn from_digits(digits: &[u8]) -> Result<Self, CompactCodecError> {
        let mut bytes = [0; 20];
        hex::decode_to_slice(digits, &mut bytes).map_err(|_| CompactCodecError::InvalidIdHex)?;
        // An ID has one text only, the one that Go writes.
        if digits.iter().any(u8::is_ascii_uppercase) {
            return Err(CompactCodecError::InvalidIdHex);
        }
        Ok(Self(bytes))
    }

    #[must_use]
    pub fn to_hex(self) -> String {
        self.digits().map(char::from).iter().collect()
    }

    fn digits(self) -> [u8; 40] {
        let mut digits = [0; 40];
        hex::encode_to_slice(self.0, &mut digits).expect("a byte has two digits");
        digits
    }
}

impl From<[u8; 20]> for NodeId {
    fn from(bytes: [u8; 20]) -> Self {
        Self(bytes)
    }
}

impl fmt::Debug for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_tuple("NodeId")
            .field(&self.to_hex())
            .finish()
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.to_hex())
    }
}

impl FromStr for NodeId {
    type Err = CompactCodecError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::from_hex(value)
    }
}

impl Serialize for NodeId {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_hex())
    }
}

impl<'de> Deserialize<'de> for NodeId {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::from_hex(&value).map_err(serde::de::Error::custom)
    }
}

/// Parses 20 raw network bytes into a DHT [`NodeId`].
pub(crate) fn parse_node_id(value: &[u8]) -> Result<NodeId, CompactCodecError> {
    NodeId::from_slice(value)
}

/// Parses 20 raw network bytes into a torrent [`InfoHash`].
pub(crate) fn parse_info_hash(value: &[u8]) -> Result<InfoHash, CompactCodecError> {
    InfoHash::from_slice(value).map_err(|_| CompactCodecError::InvalidIdLength(value.len()))
}

/// An IP address and big-endian port in BEP compact form.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactAddr {
    pub ip: IpAddr,
    pub port: u16,
}

impl CompactAddr {
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        let mut output = Vec::with_capacity(match self.ip {
            IpAddr::V4(_) => 6,
            IpAddr::V6(_) => 18,
        });
        self.write_to(&mut output);
        output
    }

    fn write_to(self, output: &mut Vec<u8>) {
        match self.ip {
            IpAddr::V4(ip) => output.extend_from_slice(&ip.octets()),
            IpAddr::V6(ip) => output.extend_from_slice(&ip.octets()),
        }
        output.extend_from_slice(&self.port.to_be_bytes());
    }

    pub fn decode(value: &[u8]) -> Result<Self, CompactCodecError> {
        let (ip, port_bytes) = match value.len() {
            6 => (
                IpAddr::V4(Ipv4Addr::new(value[0], value[1], value[2], value[3])),
                &value[4..],
            ),
            18 => {
                let octets: [u8; 16] = value[..16]
                    .try_into()
                    .expect("length branch guarantees sixteen IP bytes");
                (IpAddr::V6(Ipv6Addr::from(octets)), &value[16..])
            }
            length => return Err(CompactCodecError::InvalidAddressLength(length)),
        };
        let port = u16::from_be_bytes(
            port_bytes
                .try_into()
                .expect("length branch guarantees two port bytes"),
        );
        Ok(Self { ip, port })
    }
}

/// One compact node entry: 20-byte node ID followed by a compact address.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactNode {
    pub id: NodeId,
    pub addr: CompactAddr,
}

impl CompactNode {
    #[must_use]
    pub fn encode(self) -> Vec<u8> {
        let mut output = Vec::with_capacity(if self.addr.ip.is_ipv6() { 38 } else { 26 });
        self.write_to(&mut output);
        output
    }

    fn write_to(self, output: &mut Vec<u8>) {
        self.id.write_to(output);
        self.addr.write_to(output);
    }

    pub fn decode(value: &[u8]) -> Result<Self, CompactCodecError> {
        if !matches!(value.len(), 26 | 38) {
            return Err(CompactCodecError::InvalidNodeLength(value.len()));
        }
        Ok(Self {
            id: parse_node_id(&value[..20])?,
            addr: CompactAddr::decode(&value[20..])?,
        })
    }
}

/// Writes a node behind those that a list of one family has already.
fn write_next(
    node: &CompactNode,
    ipv6: bool,
    output: &mut Vec<u8>,
) -> Result<(), CompactCodecError> {
    if node.addr.ip.is_ipv6() != ipv6 {
        return Err(CompactCodecError::WrongAddressFamily {
            expected: if ipv6 { "IPv6" } else { "IPv4" },
        });
    }
    node.write_to(output);
    Ok(())
}

pub(crate) fn encode_nodes(
    nodes: &[CompactNode],
    ipv6: bool,
) -> Result<Vec<u8>, CompactCodecError> {
    let mut output = Vec::with_capacity(nodes.len() * if ipv6 { 38 } else { 26 });
    for node in nodes {
        write_next(node, ipv6, &mut output)?;
    }
    Ok(output)
}

/// The entries of a list. Nothing stands between them, so their width says where each is.
fn entries(value: &[u8], width: usize) -> Option<ChunksExact<'_, u8>> {
    value
        .len()
        .is_multiple_of(width)
        .then(|| value.chunks_exact(width))
}

/// Reads the next entry behind those that have been read. False if there is none.
fn read_next<T>(
    entries: &mut ChunksExact<'_, u8>,
    read: impl Fn(&[u8]) -> Result<T, CompactCodecError>,
    each: &mut Vec<T>,
) -> Result<bool, CompactCodecError> {
    let Some(entry) = entries.next() else {
        return Ok(false);
    };
    each.push(read(entry)?);
    Ok(true)
}

/// Reads each entry. A list says how many it has, so the room for them is taken once.
fn read_each<T>(
    mut entries: ChunksExact<'_, u8>,
    read: impl Fn(&[u8]) -> Result<T, CompactCodecError>,
) -> Result<Vec<T>, CompactCodecError> {
    let mut each = Vec::with_capacity(entries.len());
    while read_next(&mut entries, &read, &mut each)? {}
    Ok(each)
}

pub(crate) fn decode_nodes(
    value: &[u8],
    ipv6: bool,
) -> Result<Vec<CompactNode>, CompactCodecError> {
    let width = if ipv6 { 38 } else { 26 };
    let entries = entries(value, width).ok_or(CompactCodecError::MisalignedNodeList {
        length: value.len(),
        width,
    })?;
    read_each(entries, CompactNode::decode)
}

pub(crate) fn encode_samples(samples: &[InfoHash]) -> Vec<u8> {
    let mut output = Vec::with_capacity(samples.len() * 20);
    for sample in samples {
        output.extend_from_slice(sample.as_bytes());
    }
    output
}

pub(crate) fn decode_samples(value: &[u8]) -> Result<Vec<InfoHash>, CompactCodecError> {
    let entries = entries(value, 20).ok_or(CompactCodecError::MisalignedInfoHashes(value.len()))?;
    read_each(entries, parse_info_hash)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CompactCodecError {
    #[error("20-byte ID has length {0}")]
    InvalidIdLength(usize),
    #[error("20-byte ID is not lowercase hexadecimal")]
    InvalidIdHex,
    #[error("compact address has length {0}; expected 6 or 18")]
    InvalidAddressLength(usize),
    #[error("compact node has length {0}; expected 26 or 38")]
    InvalidNodeLength(usize),
    #[error("compact node list length {length} is not divisible by {width}")]
    MisalignedNodeList { length: usize, width: usize },
    #[error("compact info-hash list length {0} is not divisible by 20")]
    MisalignedInfoHashes(usize),
    #[error("compact entry has the wrong address family; expected {expected}")]
    WrongAddressFamily { expected: &'static str },
}

#[cfg(kani)]
mod proofs;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compact_addresses_and_nodes_round_trip() {
        for addr in [
            CompactAddr {
                ip: "1.2.3.4".parse().unwrap(),
                port: 0x1234,
            },
            CompactAddr {
                ip: "2001:db8::1".parse().unwrap(),
                port: 0xabcd,
            },
        ] {
            assert_eq!(CompactAddr::decode(&addr.encode()).unwrap(), addr);
            let node = CompactNode {
                id: NodeId::from_hex("0123456789abcdef0123456789abcdef01234567").unwrap(),
                addr,
            };
            assert_eq!(CompactNode::decode(&node.encode()).unwrap(), node);
        }
    }

    #[test]
    fn malformed_compact_values_fail_closed() {
        assert!(NodeId::from_hex("0123456789ABCDEF0123456789ABCDEF01234567").is_err());
        assert!(NodeId::from_hex("00").is_err());
        for length in [0, 19, 21] {
            assert!(NodeId::from_slice(&vec![0; length]).is_err());
            assert!(parse_info_hash(&vec![0; length]).is_err());
        }
        for length in [0, 1, 2, 5, 7, 17, 19] {
            assert!(CompactAddr::decode(&vec![0; length]).is_err());
        }
        for length in [0, 20, 25, 27, 37, 39] {
            assert!(CompactNode::decode(&vec![0; length]).is_err());
        }
        assert!(matches!(
            decode_nodes(&[0; 27], false),
            Err(CompactCodecError::MisalignedNodeList { .. })
        ));
        assert!(matches!(
            decode_samples(&[0; 21]),
            Err(CompactCodecError::MisalignedInfoHashes(21))
        ));
        assert!(decode_samples(&[0; 19]).is_err());
        for (ipv6, width) in [(false, 26), (true, 38)] {
            for length in [width - 1, width + 1, width * 2 + 1] {
                assert!(decode_nodes(&vec![0; length], ipv6).is_err());
            }
        }
    }

    #[test]
    fn compact_ports_cover_wire_boundaries() {
        for ip in [
            "0.0.0.0",
            "255.255.255.255",
            "::",
            "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
        ] {
            for port in [0, u16::MAX] {
                let addr = CompactAddr {
                    ip: ip.parse().unwrap(),
                    port,
                };
                assert_eq!(CompactAddr::decode(&addr.encode()).unwrap(), addr);
            }
        }
    }

    #[test]
    fn each_entry_of_a_long_list_has_its_own_place() {
        let node_ids = (0..40).map(|number| NodeId([number; 20]));
        let info_hashes = (0..40).map(|number| InfoHash::new([number; 20]));
        let nodes = |ip: fn(u8) -> IpAddr| {
            let nodes = node_ids.clone().zip(0..40).map(|(id, number)| CompactNode {
                id,
                addr: CompactAddr {
                    ip: ip(number),
                    port: 0x0100 + u16::from(number),
                },
            });
            nodes.collect::<Vec<_>>()
        };
        let ipv4 = nodes(|number| Ipv4Addr::new(192, 0, 2, number).into());
        let ipv6 =
            nodes(|number| Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, number.into()).into());
        let hashes = info_hashes.collect::<Vec<_>>();

        for count in [9, 20, 40] {
            let mut bytes = [Vec::new(), Vec::new(), Vec::new()];
            for number in 0..count as u8 {
                for list in &mut bytes {
                    list.extend([number; 20]);
                }
                bytes[0].extend([192, 0, 2, number, 1, number]);
                bytes[1].extend([0x20, 0x01, 0x0d, 0xb8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
                bytes[1].extend([number, 1, number]);
            }

            for (list, nodes, ipv6) in [(&bytes[0], &ipv4, false), (&bytes[1], &ipv6, true)] {
                assert_eq!(encode_nodes(&nodes[..count], ipv6).as_ref(), Ok(list));
                assert_eq!(decode_nodes(list, ipv6).unwrap(), nodes[..count]);
            }
            assert_eq!(encode_samples(&hashes[..count]), bytes[2]);
            assert_eq!(decode_samples(&bytes[2]).unwrap(), hashes[..count]);
        }
    }

    #[test]
    fn node_lists_reject_mixed_address_families() {
        let node = CompactNode {
            id: NodeId::ZERO,
            addr: CompactAddr {
                ip: "::1".parse().unwrap(),
                port: 1,
            },
        };
        assert!(matches!(
            encode_nodes(&[node], false),
            Err(CompactCodecError::WrongAddressFamily { expected: "IPv4" })
        ));
    }
}

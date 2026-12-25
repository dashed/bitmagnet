//! The metadata of a torrent, as its peers send it.

use std::collections::BTreeMap;

use sha1::{Digest as _, Sha1};
use sha2::Sha256;

use crate::{Hash, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Version {
    One,
    /// As in BEP 52, without the keys of version 1.
    Two,
    /// Both at once: the DHT knows it under two hashes.
    Hybrid,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Content {
    /// One file, which has the torrent's name.
    Single(u64),
    /// The directories and the name of each file, and its size. In version 2, a name can't be both a
    /// file and a directory, and no path may be there twice.
    Files(Vec<(Vec<Vec<u8>>, u64)>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Info {
    /// Not always valid text.
    pub name: Vec<u8>,
    pub version: Version,
    pub content: Content,
    pub is_private: Option<bool>,
    /// What stands for the hash of its content. Two torrents that differ in nothing else are two.
    pub root: [u8; 32],
    /// So many hashes of pieces, at 20 bytes each. Peers send metadata in parts of 16 KiB, so more
    /// than 800 of them need a second part. Version 2 alone has none.
    pub pieces: usize,
}

impl Info {
    #[must_use]
    pub fn new(name: &str, version: Version, content: Content) -> Self {
        Self {
            name: name.as_bytes().to_vec(),
            version,
            content,
            is_private: None,
            root: [9; 32],
            pieces: 1,
        }
    }

    #[must_use]
    pub fn size(&self) -> u64 {
        match &self.content {
            Content::Single(size) => *size,
            Content::Files(files) => files.iter().map(|(_, size)| size).sum(),
        }
    }

    /// The bytes that have the hash.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        let mut entries = BTreeMap::new();
        let mut add = |key: &str, value| entries.insert(key.as_bytes().to_vec(), value);
        add("name", Value::bytes(&self.name));
        add("piece length", Value::Number(16_384));
        if let Some(is_private) = self.is_private {
            add("private", Value::Number(is_private.into()));
        }
        if self.version != Version::Two {
            add("pieces", Value::Bytes(self.root[..20].repeat(self.pieces)));
            match &self.content {
                Content::Single(size) => add("length", number(*size)),
                Content::Files(files) => add("files", list_of(files)),
            };
        }
        if self.version != Version::One {
            add("meta version", Value::Number(2));
            let tree = match &self.content {
                Content::Single(size) => {
                    self.tree_of([(std::slice::from_ref(&self.name), *size)].into_iter())
                }
                Content::Files(files) => {
                    self.tree_of(files.iter().map(|(path, size)| (path.as_slice(), *size)))
                }
            };
            add("file tree", tree);
        }
        Value::Dictionary(entries).encode()
    }

    /// What the DHT calls it: one hash, or for a hybrid those of version 1 and 2 in this order.
    #[must_use]
    pub fn hashes(&self) -> Vec<Hash> {
        let raw = self.encode();
        let one = || Sha1::digest(&raw).into();
        // The DHT has room for the beginning of it.
        let two = || Sha256::digest(&raw)[..20].try_into().expect("20 bytes");
        match self.version {
            Version::One => vec![one()],
            Version::Two => vec![two()],
            Version::Hybrid => vec![one(), two()],
        }
    }

    fn tree_of<'a>(&self, files: impl Iterator<Item = (&'a [Vec<u8>], u64)>) -> Value {
        let mut tree = BTreeMap::new();
        for (path, size) in files {
            let mut directory = &mut tree;
            for name in path {
                let entry = (directory.entry(name.clone()))
                    .or_insert_with(|| Value::Dictionary(BTreeMap::new()));
                let Value::Dictionary(inside) = entry else {
                    unreachable!("only dictionaries are put there");
                };
                directory = inside;
            }
            let mut file = BTreeMap::from([(b"length".to_vec(), number(size))]);
            // An empty file has no hash.
            if size > 0 {
                file.insert(b"pieces root".to_vec(), Value::bytes(self.root));
            }
            directory.insert(Vec::new(), Value::Dictionary(file));
        }
        Value::Dictionary(tree)
    }
}

fn number(size: u64) -> Value {
    Value::Number(i64::try_from(size).expect("a size of a file"))
}

fn list_of(files: &[(Vec<Vec<u8>>, u64)]) -> Value {
    let file = |(path, size): &(Vec<Vec<u8>>, u64)| {
        let path = path.iter().map(Value::bytes).collect();
        Value::dictionary([("length", number(*size)), ("path", Value::List(path))])
    };
    Value::List(files.iter().map(file).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(info: &Info) -> String {
        String::from_utf8_lossy(&info.encode())
            .replace(&"\t".repeat(32), "ROOT")
            .replace(&"\t".repeat(20), "PIECE")
    }

    #[test]
    fn each_version_has_its_keys() {
        let mut info = Info::new("a name", Version::One, Content::Single(5));
        assert_eq!(
            text(&info),
            "d6:lengthi5e4:name6:a name12:piece lengthi16384e6:pieces20:PIECEe"
        );
        assert_eq!(info.hashes().len(), 1);
        info.version = Version::Two;
        assert_eq!(
            text(&info),
            "d9:file treed6:a named0:d6:lengthi5e11:pieces root32:ROOTeee\
             12:meta versioni2e4:name6:a name12:piece lengthi16384ee"
        );
        let second = info.hashes();
        assert_eq!(second.len(), 1);
        info.version = Version::Hybrid;
        assert_eq!(info.hashes().len(), 2);
        assert!(text(&info).contains("6:lengthi5e12:meta versioni2e"));
        info.root = [8; 32];
        assert_ne!(info.hashes()[1], second[0]);
    }

    #[test]
    fn a_directory_has_its_files_together() {
        let path = |names: &[&str]| names.iter().map(|name| name.as_bytes().to_vec()).collect();
        let files = vec![(path(&["d", "b"]), 0), (path(&["d", "a"]), 1)];
        let mut info = Info::new("n", Version::Two, Content::Files(files));
        assert!(text(&info).starts_with(
            "d9:file treed1:dd1:ad0:d6:lengthi1e11:pieces root32:ROOTee1:bd0:d6:lengthi0eeeee"
        ));
        info.version = Version::One;
        assert!(text(&info)
            .starts_with("d5:filesld6:lengthi0e4:pathl1:d1:beed6:lengthi1e4:pathl1:d1:aeee"));
    }

    #[test]
    fn many_pieces_make_large_metadata() {
        let mut info = Info::new("n", Version::One, Content::Single(1));
        info.pieces = 2_000;
        assert!(info.encode().len() > 40_000);
    }
}

//! What an info costs is more than the memory that it takes until it is saved.

use std::fmt::Write as _;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use bitmagnet_dht::Id20;
use bitmagnet_metainfo::{check_default_banning, CheckedInfo};
use sha1::{Digest as _, Sha1};
use sha2::Sha256;

use super::*;
use crate::counted_memory::peak_of;

const SIZE: usize = 4_000_000;
/// For what doesn't grow with the info.
const SLACK: isize = 256 * 1024;

/// As many of them as fit into this many bytes.
fn numbered(size: usize, mut write: impl FnMut(&mut String, usize)) -> String {
    let mut text = String::new();
    for number in 0.. {
        if text.len() >= size {
            break;
        }
        write(&mut text, number);
    }
    text
}

fn v1(files: &str) -> String {
    format!("d5:filesl{files}e4:name9:some name12:piece lengthi16384e6:pieces0:e")
}

fn v2(tree: &str) -> String {
    format!("d9:file treed{tree}e12:meta versioni2e4:name9:some name12:piece lengthi16384ee")
}

fn infos() -> Vec<(&'static str, String)> {
    const ROOT: &str = "11:pieces root32:0123456789abcdef0123456789abcdef";
    macro_rules! many {
        ($size:expr, $($format:tt)*) => {
            numbered($size, |text, n| write!(text, $($format)*, n = n).unwrap())
        };
    }
    vec![
        (
            "30,000 files",
            v1(&numbered(2_700_000, |text, n| {
                let name = format!("{n}-{}", "x".repeat(20 + n * 7 % 41));
                write!(
                    text,
                    "d6:lengthi{}e4:pathl11:some folder{}:{name}ee",
                    n * 331,
                    name.len()
                )
                .unwrap();
            })),
        ),
        (
            "pieces",
            format!(
                "d6:lengthi5000e4:name9:some name12:piece lengthi16384e6:pieces{SIZE}:{}e",
                "p".repeat(SIZE)
            ),
        ),
        (
            "smallest files",
            v1(&"d6:lengthi9e4:pathl0:ee".repeat(SIZE / 23)),
        ),
        (
            "short names",
            v1(&many!(SIZE, "d6:lengthi123456e4:pathl10:{n:06}.jpgee")),
        ),
        (
            "long names",
            v1(&many!(
                SIZE,
                "d6:lengthi1234567e4:pathl12:some folder.35:some long name of a file {n:06}.jpgee"
            )),
        ),
        (
            "parts",
            v1(&format!(
                "d6:lengthi5000e4:pathl{}ee",
                "1:a".repeat(SIZE / 3)
            )),
        ),
        (
            "empty parts",
            v1(&format!(
                "d6:lengthi5000e4:pathl{}ee",
                "0:".repeat(SIZE / 2)
            )),
        ),
        (
            "nothing we read",
            format!(
                "d1:al{}e5:filesld6:lengthi5000e4:pathl1:aeed6:lengthi5000e4:pathl1:beee\
                 4:name9:some name12:piece lengthi16384e6:pieces0:e",
                "0:lede".repeat(SIZE / 6)
            ),
        ),
        (
            "v2, smallest",
            v2(&many!(SIZE, "6:{n:06}d0:d6:lengthi9eee")),
        ),
        (
            "v2",
            v2(&numbered(SIZE, |text, n| {
                write!(text, "10:{n:06}.jpgd0:d6:lengthi123456e{ROOT}ee").unwrap();
            })),
        ),
        (
            "v2, long dir",
            v2(&format!(
                "200:{}d{}e",
                "x".repeat(200),
                many!(SIZE, "10:{n:06}.jpgd0:d6:lengthi123456eee")
            )),
        ),
        (
            "v2, small dirs",
            v2(&many!(
                SIZE,
                "8:dir{n:05}d1:ad0:d6:lengthi123456eee1:bd0:d6:lengthi1234eeee"
            )),
        ),
        (
            "v2, nested dirs",
            // Its many directories cost much for its size, and a larger one is refused.
            v2(&numbered(500_000, |text, n| {
                write!(
                    text,
                    "6:{n:06}d1:ad1:bd1:cd1:dd0:d6:lengthi123456e{ROOT}eeeeee"
                )
                .unwrap();
            })),
        ),
    ]
}

#[test]
fn the_cost_is_above_the_memory() {
    for (name, info) in infos() {
        let raw = info.as_bytes();
        let hash: [u8; 20] = if name.starts_with("v2") {
            Sha256::digest(raw)[..20].try_into().unwrap()
        } else {
            Sha1::digest(raw).into()
        };
        let planner = DhtTorrentPlanner::new(DhtTorrentPlanConfig {
            save_pieces: true,
            save_files_threshold: 500_000,
        });
        let existing = DhtResolvedExistingV2::new();

        let ((cost, _request, plan), peak) = peak_of(|| {
            // The bytes that arrived are there twice while they are put together, and once after that.
            let (pieces, arrived) = (raw.to_vec(), raw.to_vec());
            drop(pieces);
            let checked = CheckedInfo::new(hash, &arrived).expect(name);
            let cost = checked.cost() as isize;
            let parsed = checked.decode().expect(name);
            drop(arrived);
            assert!(check_default_banning(parsed.info()).is_ok(), "{name}");
            let request = DhtPersistTorrentRequest {
                info_hash: Id20::from_slice(&hash).unwrap(),
                source_node_addr: SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 6_881)),
                meta_info: Arc::new(parsed.into()),
            };
            let plan = planner.plan(std::slice::from_ref(&request), &existing);
            (cost, request, plan)
        });
        println!(
            "{name}: info {}, cost {cost}, at the peak {peak}, left {}",
            raw.len(),
            cost - peak
        );
        assert!(peak < cost + SLACK, "{name}");
        assert_eq!(plan.transaction.torrents.len(), 1, "{name}");
    }
}

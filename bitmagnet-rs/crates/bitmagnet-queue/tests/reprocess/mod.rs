//! The page jobs expected from the recorded reprocess requests, in browser order.

use serde::Deserialize;
use serde_json::Value;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Child {
    pub(crate) name: String,
    pub(crate) args: Vec<String>,
    pub(crate) priority: i32,
    pub(crate) payload: Value,
}

pub(crate) fn children() -> [Child; 3] {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../testdata/parity/queue/reprocess_children.json"
    );
    let text = std::fs::read_to_string(path).expect("the expected page jobs");
    let children: [Child; 3] = serde_json::from_str(&text).expect("three reprocess requests");
    assert!(children.iter().all(|child| !child.args.is_empty()));
    children
}

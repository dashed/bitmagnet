//! The manifest: which segments lie on top of the base.
//!
//! It is a small text with a strict format: an unknown line is an error, not a thing to skip, so
//! a later change of the format cannot make an old reader leave something out.

use anyhow::{Context, Result};

const HEADER: &str = "bmfs-manifest v1";

/// Base generation recorded by the manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BaseEntry {
    pub version: u64,
    pub cut: i64,
}

/// One sealed segment. `version` is an immutable identity token; the true
/// carved window is recorded by `from`/`to`, ordered oldest to newest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentEntry {
    pub version: u64,
    pub from: i64,
    pub to: i64,
    pub tier: u8,
}

/// Parsed manifest file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub mver: u64,
    pub base: BaseEntry,
    pub segments: Vec<SegmentEntry>,
}

impl Manifest {
    /// Build and validate a manifest value.
    pub(crate) fn new(mver: u64, base: BaseEntry, segments: Vec<SegmentEntry>) -> Result<Self> {
        let m = Self {
            mver,
            base,
            segments,
        };
        m.validate()?;
        Ok(m)
    }

    /// Parse the exact v1 text format.
    pub(crate) fn parse(text: &str) -> Result<Self> {
        let mut lines = text.lines();
        match lines.next() {
            Some(HEADER) => {}
            Some(other) => anyhow::bail!("bad manifest header: {other:?}"),
            None => anyhow::bail!("empty manifest"),
        }

        let mver_line = lines.next().context("manifest missing mver line")?;
        let mver = parse_mver_line(mver_line)?;

        let base_line = lines.next().context("manifest missing base line")?;
        let base = parse_base_line(base_line)?;

        let mut segments = Vec::new();
        for line in lines {
            segments.push(parse_segment_line(line)?);
        }

        Self::new(mver, base, segments)
    }

    /// Serialize in the spec's line-oriented format.
    pub(crate) fn serialize(&self) -> String {
        let mut out = String::new();
        out.push_str(HEADER);
        out.push('\n');
        out.push_str(&format!("mver {}\n", self.mver));
        out.push_str(&format!(
            "base v{} cut {}\n",
            self.base.version, self.base.cut
        ));
        for s in &self.segments {
            out.push_str(&format!(
                "seg  v{} from {} to {} tier {}\n",
                s.version, s.from, s.to, s.tier
            ));
        }
        out
    }

    /// Check the tiling and version invariants that make the manifest safe to
    /// use as the segment liveness source.
    pub(crate) fn validate(&self) -> Result<()> {
        let mut expected_from = self.base.cut;
        let mut prev_version = self.base.version;
        for (idx, s) in self.segments.iter().enumerate() {
            if s.from != expected_from {
                anyhow::bail!(
                    "manifest segment {idx} starts at {}, expected contiguous from {}",
                    s.from,
                    expected_from
                );
            }
            if s.to <= s.from {
                anyhow::bail!(
                    "manifest segment {idx} has non-positive window: from {} to {}",
                    s.from,
                    s.to
                );
            }
            if s.version <= prev_version {
                anyhow::bail!(
                    "manifest segment {idx} version v{} is not greater than previous v{}",
                    s.version,
                    prev_version
                );
            }
            expected_from = s.to;
            prev_version = s.version;
        }
        Ok(())
    }

    /// Last sealed cut point: base cut when there are no segments.
    pub(crate) fn cut(&self) -> i64 {
        self.segments.last().map(|s| s.to).unwrap_or(self.base.cut)
    }
}

fn parse_mver_line(line: &str) -> Result<u64> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    match parts.as_slice() {
        ["mver", value] => value
            .parse()
            .with_context(|| format!("invalid mver value: {value}")),
        _ => anyhow::bail!("bad manifest mver line: {line:?}"),
    }
}

fn parse_base_line(line: &str) -> Result<BaseEntry> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    match parts.as_slice() {
        ["base", version, "cut", cut] => Ok(BaseEntry {
            version: parse_v(version)?,
            cut: cut
                .parse()
                .with_context(|| format!("invalid base cut value: {cut}"))?,
        }),
        _ => anyhow::bail!("bad manifest base line: {line:?}"),
    }
}

fn parse_segment_line(line: &str) -> Result<SegmentEntry> {
    let parts: Vec<&str> = line.split_whitespace().collect();
    match parts.as_slice() {
        ["seg", version, "from", from, "to", to, "tier", tier] => Ok(SegmentEntry {
            version: parse_v(version)?,
            from: from
                .parse()
                .with_context(|| format!("invalid segment from value: {from}"))?,
            to: to
                .parse()
                .with_context(|| format!("invalid segment to value: {to}"))?,
            tier: tier
                .parse()
                .with_context(|| format!("invalid segment tier value: {tier}"))?,
        }),
        _ => anyhow::bail!("unknown or malformed manifest line: {line:?}"),
    }
}

fn parse_v(token: &str) -> Result<u64> {
    token
        .strip_prefix('v')
        .context("version token must start with v")?
        .parse()
        .with_context(|| format!("invalid version token: {token}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Manifest {
        Manifest::new(
            7,
            BaseEntry {
                version: 100,
                cut: 90,
            },
            vec![
                SegmentEntry {
                    version: 120,
                    from: 90,
                    to: 110,
                    tier: 0,
                },
                SegmentEntry {
                    version: 130,
                    from: 110,
                    to: 125,
                    tier: 1,
                },
            ],
        )
        .unwrap()
    }

    #[test]
    fn parse_serialize_roundtrip() {
        let m = sample();
        assert_eq!(Manifest::parse(&m.serialize()).unwrap(), m);
    }

    #[test]
    fn unknown_line_is_rejected() {
        let text = "bmfs-manifest v1\nmver 1\nbase v100 cut 90\nfuture x\n";
        assert!(Manifest::parse(text).is_err());
    }

    #[test]
    fn tiling_invariants_reject_gap_overlap_and_non_contiguous_first() {
        let overlap = "bmfs-manifest v1\nmver 1\nbase v100 cut 90\nseg  v101 from 90 to 100 tier 0\nseg  v102 from 99 to 110 tier 0\n";
        let gap = "bmfs-manifest v1\nmver 1\nbase v100 cut 90\nseg  v101 from 90 to 100 tier 0\nseg  v102 from 101 to 110 tier 0\n";
        let bad_first =
            "bmfs-manifest v1\nmver 1\nbase v100 cut 90\nseg  v101 from 91 to 100 tier 0\n";
        assert!(Manifest::parse(overlap).is_err());
        assert!(Manifest::parse(gap).is_err());
        assert!(Manifest::parse(bad_first).is_err());
    }

    #[test]
    fn strictly_increasing_versions_are_required() {
        let text = "bmfs-manifest v1\nmver 1\nbase v100 cut 90\nseg  v101 from 90 to 100 tier 0\nseg  v101 from 100 to 110 tier 0\n";
        assert!(Manifest::parse(text).is_err());
    }
}

//! Which torrents nobody wants.

use std::fmt;

use thiserror::Error;

use crate::Info;

/// How many bytes the name of a torrent has at least.
pub const DEFAULT_MIN_NAME_BYTES: usize = 8;

/// How large all files of a torrent are together at least.
pub const DEFAULT_MIN_TOTAL_LENGTH: u64 = 1_024;

/// The texts are those of the Go app.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum DefaultBanIssue {
    #[error("name too short")]
    NameTooShort,
    #[error("size too small")]
    SizeTooSmall,
    #[error("meta info contains an invalid utf8 string")]
    InvalidUtf8,
}

/// Everything that is wrong with a torrent, in the order of [`DefaultBanIssue`].
#[derive(Debug, PartialEq, Eq)]
pub struct DefaultBanReport {
    issues: Vec<DefaultBanIssue>,
}

impl DefaultBanReport {
    #[must_use]
    pub fn issues(&self) -> &[DefaultBanIssue] {
        &self.issues
    }
}

impl fmt::Display for DefaultBanReport {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, issue) in self.issues.iter().enumerate() {
            if index != 0 {
                formatter.write_str("\n")?;
            }
            fmt::Display::fmt(issue, formatter)?;
        }
        Ok(())
    }
}

impl std::error::Error for DefaultBanReport {}

pub fn check_default_banning(info: &Info) -> Result<(), DefaultBanReport> {
    let valid = |name: &[u8]| std::str::from_utf8(name).is_ok() && !name.contains(&0);
    let issues: Vec<_> = [
        (
            info.name().len() < DEFAULT_MIN_NAME_BYTES,
            DefaultBanIssue::NameTooShort,
        ),
        (
            info.total_length() < DEFAULT_MIN_TOTAL_LENGTH,
            DefaultBanIssue::SizeTooSmall,
        ),
        (!info.names().all(valid), DefaultBanIssue::InvalidUtf8),
    ]
    .into_iter()
    .filter_map(|(is_wrong, issue)| is_wrong.then_some(issue))
    .collect();

    if issues.is_empty() {
        Ok(())
    } else {
        Err(DefaultBanReport { issues })
    }
}

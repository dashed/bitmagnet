//! Whether an earlier try may have saved a part.

use super::Answer;

/// Only [`Answer::Unknown`] sets it, and nothing takes it back. A part that ends or is halved takes it
/// along. This is a module of its own, so that nobody else can make one that is set or cleared.
#[derive(Clone, Copy, Debug)]
pub(super) struct MaybeSaved(bool);

impl MaybeSaved {
    /// Before the first try.
    pub(super) const fn no() -> Self {
        Self(false)
    }

    pub(super) const fn after(self, answer: Answer) -> Self {
        match answer {
            Answer::Unknown => Self(true),
            Answer::Saved | Answer::Busy | Answer::Rejected | Answer::TooMuch | Answer::Failed => {
                self
            }
        }
    }

    pub(super) const fn get(self) -> bool {
        self.0
    }
}

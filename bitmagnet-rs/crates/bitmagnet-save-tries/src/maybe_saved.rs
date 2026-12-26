//! Whether an earlier try may have saved a part.

use super::Answer;

/// Only [`Answer::Unknown`] sets it, and nothing takes it back. A part that is halved gives it to both
/// halves. This is a module of its own, so that nobody else can set one or clear it.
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

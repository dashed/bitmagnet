//! An import, from its bytes to its last word.
//!
//! [`import`] is what the command and the server have in common. It reads pieces of bytes, saves the
//! torrents in groups, and says line by line what becomes of them. Whoever calls it brings the bytes and
//! takes what it says.

use std::error::Error as _;
use std::fmt;
use std::future::Future;
use std::io;
use std::ops::ControlFlow;
use std::pin::{pin, Pin};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bitmagnet_db::{Ended, SaveError, SavesInParts};
use bitmagnet_import_lines::{Books, Cutter, End, Line, Read};
use futures::{FutureExt as _, Stream, StreamExt as _};
use sqlx::PgPool;
use tokio::time::sleep;

use crate::save::{numbers, Group, Numbered};
use crate::{Record, LONGEST_LINE};

/// The first pause before something is tried again.
const FIRST_PAUSE: Duration = Duration::from_secs(1);
/// How often it looks for how long it has been waiting.
const LOOKS_EVERY: Duration = Duration::from_millis(500);
/// After so many saved lines it says how far it is.
const EVERY: u64 = 1_000;

/// What the caller can choose.
#[derive(Clone, Debug)]
pub struct Settings {
    /// The rows of the sources get it as `import_id`.
    pub id: String,
    /// Only a local command may show the database's own error text.
    pub show_database_errors: bool,
    /// The lines before this one are passed over. The first line is line 1.
    pub from_line: u64,
    /// So many refused lines are named. The rest is only counted.
    pub names: u64,
    /// If so many lines are refused before the first good one, it is the wrong file.
    pub gives_up_after: u64,
    /// So many lines are saved together, and no more are held.
    pub group: usize,
    /// If the sender pauses for longer than this, a group is saved that is not full.
    pub pause: Duration,
    /// One try to save a group ends after this.
    pub limit: Duration,
    /// How long the import waits for a database that can't save.
    pub patience: Duration,
}

impl Settings {
    /// So many lines are named, unless somebody wants another number.
    pub const NAMES: u64 = 1_000;
    /// After so many lines it gives up, unless somebody wants another number.
    pub const GIVES_UP_AFTER: u64 = 1_000;

    /// As in the original importer, the default ID is the number of seconds since 1970.
    #[must_use]
    pub fn with_id(id: Option<String>) -> Self {
        Self::new(id.unwrap_or_else(|| {
            let since = SystemTime::now().duration_since(UNIX_EPOCH);
            since.unwrap_or_default().as_secs().to_string()
        }))
    }

    /// For a whole import, with the numbers above.
    #[must_use]
    pub fn new(id: String) -> Self {
        Self {
            id,
            show_database_errors: true,
            from_line: 1,
            names: Self::NAMES,
            gives_up_after: Self::GIVES_UP_AFTER,
            group: 100,
            pause: Duration::from_millis(500),
            limit: Duration::from_secs(30),
            patience: Duration::from_secs(60),
        }
    }
}

/// What has become of an import. As text it is the last line of the answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[must_use = "it says whether the import is complete"]
pub struct Verdict {
    pub saved: u64,
    pub refused: u64,
    pub unknown: u64,
    /// The first line that is neither saved nor refused, if there may be one.
    pub goes_on_from: Option<u64>,
}

impl Verdict {
    #[must_use]
    pub fn is_complete(&self) -> bool {
        self.refused == 0 && self.goes_on_from.is_none()
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, to: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_complete() {
            return to.write_str("import complete");
        }
        let Self {
            saved,
            refused,
            unknown,
            goes_on_from,
        } = self;
        write!(
            to,
            "import incomplete: {saved} saved, {refused} refused, {unknown} unknown"
        )?;
        match goes_on_from {
            Some(line) => write!(to, "; go on from line {line}"),
            None => Ok(()),
        }
    }
}

/// Imports what comes in `pieces`, and calls `say` with each line of the answer but the last one.
///
/// It ends when the pieces do, at their first error, or once `stop` is done, and it looks for that after
/// each line. The group at that time is still saved, unless `time_is_up` comes first. That one may only
/// come after `stop`.
pub async fn import(
    pieces: impl Stream<Item = io::Result<impl AsRef<[u8]>>>,
    stop: impl Future<Output = ()>,
    time_is_up: impl Future<Output = ()>,
    settings: Settings,
    pool: &PgPool,
    say: impl FnMut(String) + Send,
) -> Verdict {
    let (mut pieces, mut stop) = (pin!(pieces), pin!(stop));
    let pause = settings.pause;
    #[expect(
        clippy::disallowed_methods,
        reason = "the lines before a pause of the sender are saved in it"
    )]
    let a_pause = || sleep(pause);
    let time_is_up = pin!(time_is_up);
    let mut import = Import::new(settings, pool, time_is_up, say);
    // The last line of the bytes counts only if all of them have come.
    let mut all_have_come = false;
    while import.goes_on() {
        let piece = tokio::select! {
            biased;
            () = &mut stop => break,
            piece = pieces.next() => piece,
            () = a_pause(), if !import.group.is_empty() => {
                import.save().await;
                continue;
            }
        };
        match piece {
            Some(Ok(piece)) => {
                if import.take(piece.as_ref(), stop.as_mut()).await.is_break() {
                    break;
                }
            }
            Some(Err(error)) => {
                import.answer.say(format!("could not read: {error}"));
                break;
            }
            None => {
                all_have_come = true;
                break;
            }
        }
    }
    import.finish(all_have_come).await
}

struct Import<'a, U, F> {
    pool: &'a PgPool,
    /// Nobody waits for a save any longer then.
    time_is_up: Pin<&'a mut U>,
    cutter: Cutter,
    group: Vec<Numbered>,
    saves: SavesInParts,
    answer: Answer<F>,
    settings: Settings,
    /// A save took too long.
    has_given_up: bool,
}

impl<'a, U: Future<Output = ()>, F: FnMut(String) + Send> Import<'a, U, F> {
    fn new(settings: Settings, pool: &'a PgPool, time_is_up: Pin<&'a mut U>, say: F) -> Self {
        Self {
            pool,
            time_is_up,
            cutter: Cutter::new(LONGEST_LINE),
            group: Vec::new(),
            saves: SavesInParts::new(FIRST_PAUSE),
            answer: Answer {
                books: Books::new(),
                names: settings.names,
                show_database_errors: settings.show_database_errors,
                say,
            },
            settings,
            has_given_up: false,
        }
    }

    fn goes_on(&self) -> bool {
        let books = &self.answer.books;
        let has_a_good_one = books.saved() > 0 || books.unknown() > 0 || !self.group.is_empty();
        !self.has_given_up && (has_a_good_one || books.refused() < self.settings.gives_up_after)
    }

    /// Takes the lines up to the end of the import. A piece can have those of many groups.
    async fn take(
        &mut self,
        piece: &[u8],
        mut stop: Pin<&mut impl Future<Output = ()>>,
    ) -> ControlFlow<()> {
        for byte in piece {
            if let Some(line) = self.cutter.push(*byte) {
                self.line(&line).await;
                if !self.goes_on() || stop.as_mut().now_or_never().is_some() {
                    return ControlFlow::Break(());
                }
            }
        }
        ControlFlow::Continue(())
    }

    async fn line(&mut self, line: &Line) {
        let books = &mut self.answer.books;
        if books.next_line() < self.settings.from_line {
            books.read(Read::Nothing);
            return;
        }
        match Record::read(line) {
            Ok(None) => {
                books.read(Read::Nothing);
            }
            Ok(Some(Record { item, lost_hints })) => {
                let number = books.read(Read::Waits);
                if lost_hints {
                    let why = "its hints are left out, as it has no `contentType`";
                    self.answer.name(format!("line {number}: {why}"));
                }
                self.group.push(Numbered { line: number, item });
                if self.group.len() >= self.settings.group {
                    self.save().await;
                }
            }
            Err(refusal) => {
                let number = books.read(Read::Refused);
                self.answer
                    .name(format!("line {number} refused: {refusal}"));
            }
        }
    }

    async fn save(&mut self) {
        let items = std::mem::take(&mut self.group);
        let Settings {
            id,
            limit,
            patience,
            ..
        } = &self.settings;
        let mut group = Group::new(self.pool, id, *limit, |lines, end| {
            self.answer.ended(lines, end);
        });
        let gives_up = tokio::select! {
            () = self.saves.save(&mut group, items, self.pool) => None,
            () = waits_too_long(&self.saves, *patience) => {
                Some(format!("the database could save nothing for {patience:?}"))
            }
            () = self.time_is_up.as_mut() => Some("there was no time left to save more".to_owned()),
        };
        let may_be_saved = group.may_be_saved();
        if let Some(why) = gives_up {
            self.has_given_up = true;
            if !may_be_saved.is_empty() {
                self.answer.unknown(&may_be_saved);
            }
            self.answer.say(why);
        }
    }

    async fn finish(mut self, all_have_come: bool) -> Verdict {
        if all_have_come && self.goes_on() {
            let cutter = std::mem::replace(&mut self.cutter, Cutter::new(0));
            if let Some(line) = cutter.end() {
                self.line(&line).await;
            }
        }
        if !self.group.is_empty() && !self.has_given_up {
            self.save().await;
        }
        if !self.goes_on() && !self.has_given_up {
            let lines = self.settings.gives_up_after;
            self.answer.say(format!(
                "the first {lines} lines are all refused, so this ends here"
            ));
        }
        let books = &self.answer.books;
        let is_through = all_have_come && self.goes_on() && books.unknown() == 0;
        Verdict {
            saved: books.saved(),
            refused: books.refused(),
            unknown: books.unknown(),
            goes_on_from: (!is_through).then(|| books.goes_on_from()),
        }
    }
}

#[expect(
    clippy::disallowed_methods,
    reason = "it looks now and then since when the database has been out of reach"
)]
async fn waits_too_long(saves: &SavesInParts, patience: Duration) {
    loop {
        sleep(LOOKS_EVERY).await;
        let since = saves.in_the_way().waiting_since;
        if since.is_some_and(|since| since.elapsed() >= patience) {
            return;
        }
    }
}

/// The books, and whoever hears what is in them.
struct Answer<F> {
    books: Books,
    /// So many more lines are named.
    names: u64,
    show_database_errors: bool,
    say: F,
}

impl<F: FnMut(String)> Answer<F> {
    fn say(&mut self, line: String) {
        (self.say)(line);
    }

    /// Says something about one line, unless there was too much of that already.
    fn name(&mut self, line: String) {
        if let Some(left) = self.names.checked_sub(1) {
            self.names = left;
            self.say(line);
            if left == 0 {
                self.say("no more lines are named from here on, only counted".to_owned());
            }
        }
    }

    fn ended(&mut self, lines: &[Numbered], end: &Ended) {
        match end {
            Ended::Saved => {
                let before = self.books.saved();
                self.books.end(lines.len(), End::Saved);
                let saved = self.books.saved();
                if saved / EVERY > before / EVERY {
                    self.say(format!("{} items imported", saved / EVERY * EVERY));
                }
            }
            Ended::Refused(error) | Ended::TooSlow(error) => {
                self.books.end(lines.len(), End::Refused);
                let is_its_fault = matches!(error, SaveError::Rejected(_));
                let why = if self.show_database_errors {
                    error
                        .source()
                        .map_or_else(|| error.to_string(), ToString::to_string)
                } else if is_its_fault {
                    "the database refused the line".to_owned()
                } else {
                    "the database could not save the line in time".to_owned()
                };
                for Numbered { line, .. } in lines {
                    if is_its_fault {
                        self.name(format!("line {line} refused: {why}"));
                    } else {
                        // Such as if somebody else holds its torrent. Each takes seconds, so they are few.
                        self.say(format!(
                            "line {line} not saved: {why}; it can be sent again"
                        ));
                    }
                }
            }
            Ended::Unknown(_) => self.unknown(&numbers(lines)),
        }
    }

    fn unknown(&mut self, lines: &[u64]) {
        self.books.end(lines.len(), End::Unknown);
        self.say(format!("unknown whether saved: {}", listed(lines)));
    }
}

/// Names lines, such as `lines 3, 5 to 9`.
fn listed(lines: &[u64]) -> String {
    let runs = lines.chunk_by(|line, next| line + 1 == *next);
    let runs: Vec<_> = runs
        .map(|run| match run {
            [first, .., last] => format!("{first} to {last}"),
            _ => run.iter().map(u64::to_string).collect(),
        })
        .collect();
    let kind = if lines.len() == 1 { "line" } else { "lines" };
    format!("{kind} {}", runs.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_named_in_runs() {
        assert_eq!(listed(&[7]), "line 7");
        assert_eq!(listed(&[3, 5, 6, 9, 10, 11]), "lines 3, 5 to 6, 9 to 11");
    }

    #[test]
    fn the_last_word_says_where_to_go_on() {
        let verdict = |refused, unknown, goes_on_from| {
            let verdict = Verdict {
                saved: 7,
                refused,
                unknown,
                goes_on_from,
            };
            (verdict.to_string(), verdict.is_complete())
        };
        assert_eq!(verdict(0, 0, None), ("import complete".to_owned(), true));
        for (refused, unknown, goes_on_from, says) in [
            (1, 0, None, "7 saved, 1 refused, 0 unknown"),
            (
                0,
                0,
                Some(8),
                "7 saved, 0 refused, 0 unknown; go on from line 8",
            ),
            (
                1,
                2,
                Some(3),
                "7 saved, 1 refused, 2 unknown; go on from line 3",
            ),
        ] {
            let expected = (format!("import incomplete: {says}"), false);
            assert_eq!(verdict(refused, unknown, goes_on_from), expected);
        }
    }
}

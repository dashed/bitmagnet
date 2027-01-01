//! The text of a job's error, as `queue_jobs.error` holds it.
//!
//! A claim writes the error together with the job's new status. If PostgreSQL refused the text, the job
//! would stay as it was, and come first again at the next claim. So [`ErrorText`] is all that a claim can
//! write, and there is only one way to make one.

/// The longest text, in bytes. An error with a line for each torrent of a large job is longer.
const LONGEST: usize = 8 * 1024;

/// The end of a text that was cut.
const CUT: &str = "…";

/// An error that PostgreSQL can store: without a zero byte, which its `text` can't hold, and no longer than
/// [`LONGEST`]. A URL in it has no query, and no user or password. Making one from the text of another
/// changes nothing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ErrorText(String);

impl ErrorText {
    pub(crate) fn new(text: &str) -> Self {
        // The queries go first: half of one would be left if the text were cut before.
        let text = without_url_queries(text).replace('\0', "\u{FFFD}");
        if text.len() <= LONGEST {
            return Self(text);
        }
        let end = text.floor_char_boundary(LONGEST - CUT.len());
        // The cut can be in what is left of a query. This makes it end as every other does.
        Self(without_url_queries(&format!("{}{CUT}", &text[..end])))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl From<ErrorText> for String {
    fn from(text: ErrorText) -> Self {
        text.0
    }
}

/// The text with `?…` in place of the query of each URL, and `…@` in place of a user and a password.
///
/// A URL ends at a space. One that starts after a `"` ends at the next `"`, as it can have spaces if
/// it is no valid one. A bracket does not end it, because a query can have one.
#[must_use]
pub fn without_url_queries(text: &str) -> String {
    let mut shown = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(scheme_ends) = rest.find("://") {
        let is_scheme = |c: char| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.');
        let is_quoted = rest[..scheme_ends]
            .trim_end_matches(is_scheme)
            .ends_with('"');
        let (before, url) = rest.split_at(scheme_ends);
        let ends = |c: char| c == '"' || (!is_quoted && c.is_whitespace());
        let (url, after) = url.split_at(url.find(ends).unwrap_or(url.len()));
        shown.push_str(before);
        let (address, query) = match url.split_once('?') {
            Some((address, query)) => (address, Some(query)),
            None => (url, None),
        };
        // An `@` behind the host is part of the path.
        let host_ends = address[3..]
            .find(['/', '#'])
            .map_or(address.len(), |at| at + 3);
        if let Some(user_ends) = address[..host_ends].rfind('@') {
            shown.push_str("://…");
            shown.push_str(&address[user_ends..]);
        } else {
            shown.push_str(address);
        }
        if let Some(query) = query {
            shown.push_str("?…");
            // What the sentence goes on with.
            let of_the_query =
                query.trim_end_matches([')', ']', '}', '\\', '\'', ':', ',', ';', '.']);
            shown.push_str(&query[of_the_query.len()..]);
        }
        rest = after;
    }
    shown.push_str(rest);
    shown
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(text: &str) -> String {
        ErrorText::new(text).into()
    }

    #[test]
    fn an_error_shows_a_url_without_its_query_or_a_password() {
        for (error, shown) in [
            ("no URL? None at all", "no URL? None at all"),
            ("at http://a.b/c: refused", "at http://a.b/c: refused"),
            (
                r#"Get "https://a.b/c?x=1&y=SECRET": timeout?"#,
                r#"Get "https://a.b/c?…": timeout?"#,
            ),
            (
                "request for url (https://a.b/c?x=(1)&y=SECRET): timeout",
                "request for url (https://a.b/c?…): timeout",
            ),
            (
                r#"parse "https://a.b/c?x=1 2&y=SECRET": not valid"#,
                r#"parse "https://a.b/c?…": not valid"#,
            ),
            (
                r#"{"error":"Get \"HTTPS://a.b?y=SECRET\": timeout"}"#,
                r#"{"error":"Get \"HTTPS://a.b?…\": timeout"}"#,
            ),
            (
                "http://a?SECRET http://b/?u=http://c?SECRET, and\nhttp://d?SECRET",
                "http://a?… http://b/?…, and\nhttp://d?…",
            ),
            ("\"http://a.b/c?y=SECR", "\"http://a.b/c?…"),
            ("é://ü?SECRET.", "é://ü?…."),
            ("://", "://"),
            (
                "at postgres://user:SECRET@host:5432/db: refused",
                "at postgres://…@host:5432/db: refused",
            ),
            (
                r#"Get "https://SECRET:S@CRET@a.b?x=SECRET": timeout"#,
                r#"Get "https://…@a.b?…": timeout"#,
            ),
            (
                "at https://a.b/@c/d@e: refused",
                "at https://a.b/@c/d@e: refused",
            ),
        ] {
            assert_eq!(without_url_queries(error), shown, "{error}");
            assert_eq!(stored(error), shown, "{error}");
            assert_eq!(stored(shown), shown, "once more");
        }
    }

    #[test]
    fn a_zero_byte_is_replaced() {
        assert_eq!(
            stored("\0before\0after\0"),
            "\u{FFFD}before\u{FFFD}after\u{FFFD}"
        );
        assert_eq!(stored("http://a?x\0y \0"), "http://a?… \u{FFFD}");
    }

    /// Wherever the cut falls: in a character, in a URL, in what is left of its query or behind it.
    #[test]
    fn a_long_text_is_cut_between_two_characters() {
        let end = "é \"http://é:SECRET@é.b/c?x=SECRET&y=(SECRET)\"). \0 http://d?SECRET).,;";
        for before in LONGEST - 2 * end.len()..=LONGEST + 1 {
            let error = "e".repeat(before) + end;
            let text = stored(&error);
            assert!(text.len() <= LONGEST, "{before}: {} bytes", text.len());
            assert!(!text.contains("SECRET") && !text.contains('\0'), "{before}");
            assert!(text.starts_with(&"e".repeat(before.min(LONGEST - CUT.len()))));
            assert_eq!(stored(&text), text, "{before}: once more");
        }
        let longest = "e".repeat(LONGEST);
        assert_eq!(stored(&longest), longest);
        let cut = stored(&(longest + "e"));
        assert_eq!(cut, "e".repeat(LONGEST - CUT.len()) + CUT);
    }
}

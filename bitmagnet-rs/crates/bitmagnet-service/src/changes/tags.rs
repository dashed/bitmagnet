//! The tags of torrents.

use std::collections::BTreeSet;

use bitmagnet_db::BoundedTransaction;
use bitmagnet_model::InfoHash;
use sqlx::Row as _;

use super::{bytes, lock, Change, ChangeError, Lock};

/// A name that a torrent can have as a tag: letters from `a` to `z`, digits, and a `-` between them.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Tag(String);

impl Tag {
    /// The most characters of a tag.
    pub const LONGEST: usize = 30;
    /// What it looks like, as a regular expression. `torrent_tags` has the same.
    pub const PATTERN: &'static str = "^[a-z0-9]+(-[a-z0-9]+)*$";

    /// Nothing if `name` can't be a tag.
    #[must_use]
    pub fn new(name: String) -> Option<Self> {
        let is_word = |word: &str| {
            let mut letters = word.bytes();
            !word.is_empty() && letters.all(|it| it.is_ascii_lowercase() || it.is_ascii_digit())
        };
        (name.len() <= Self::LONGEST && name.split('-').all(is_word)).then_some(Self(name))
    }
}

/// Gives the same tags to several torrents, or takes them away.
///
/// The answer is how many torrents have other tags than before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeTags {
    /// Which torrents.
    pub torrents: Vec<InfoHash>,
    /// What happens to the tags of each.
    pub change: TagChange,
}

/// What happens to the tags of a torrent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TagChange {
    /// It gets these as well.
    Add(Vec<Tag>),
    /// It loses these. If it did not have them, or if it is gone, that is as good.
    Remove(Vec<Tag>),
    /// It has these, and no others.
    Set(Vec<Tag>),
}

impl Change for ChangeTags {
    type Answer = usize;

    async fn take(
        &self,
        transaction: BoundedTransaction,
    ) -> Result<BoundedTransaction<usize>, ChangeError> {
        // Two that set the tags of a torrent at once would leave those of both.
        let (kept, tags, statement) = match &self.change {
            TagChange::Add(tags) => (Some(Lock::Stays), tags, ADD),
            TagChange::Remove(tags) => (None, tags, REMOVE),
            TagChange::Set(tags) => (Some(Lock::Alone), tags, SET),
        };
        let transaction = match kept {
            Some(kept) => lock(transaction, &self.torrents, kept).await?,
            None => transaction,
        };
        let names: Vec<&str> = tags.iter().map(|Tag(name)| name.as_str()).collect();
        let changed = sqlx::query(statement)
            .bind(bytes(&self.torrents))
            .bind(names);
        let changed = transaction.fetch_all(changed).await?;
        changed
            .check(|rows| {
                let torrents: BTreeSet<Vec<u8>> = rows.iter().map(|row| row.get(0)).collect();
                Ok(torrents.len())
            })
            .await
    }
}

/// These return a torrent for each row of a tag that comes or goes.
const ADD: &str = "\
    INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
    SELECT torrent, tag, now(), now() \
    FROM unnest($1::bytea[]) AS torrent, unnest($2::text[]) AS tag \
    ORDER BY torrent, tag \
    ON CONFLICT (info_hash, name) DO NOTHING RETURNING info_hash";
const REMOVE: &str = "\
    DELETE FROM torrent_tags WHERE info_hash = ANY($1::bytea[]) AND name = ANY($2::text[]) \
    RETURNING info_hash";
const SET: &str = "\
    WITH gone AS ( \
      DELETE FROM torrent_tags WHERE info_hash = ANY($1::bytea[]) AND name <> ALL($2::text[]) \
      RETURNING info_hash \
    ), new AS ( \
      INSERT INTO torrent_tags (info_hash, name, created_at, updated_at) \
      SELECT torrent, tag, now(), now() \
      FROM unnest($1::bytea[]) AS torrent, unnest($2::text[]) AS tag \
      ORDER BY torrent, tag \
      ON CONFLICT (info_hash, name) DO NOTHING RETURNING info_hash \
    ) \
    SELECT info_hash FROM gone UNION ALL SELECT info_hash FROM new";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tag_is_words_with_a_dash_between_them() {
        for name in ["a", "tag-1", "a0-b9", &"a".repeat(30)] {
            assert!(Tag::new(name.to_owned()).is_some(), "{name}");
        }
        for name in [
            "",
            "Upper",
            "a_b",
            "-a",
            "a-",
            "a--b",
            "é",
            "a b",
            "a\n",
            &"a".repeat(31),
        ] {
            assert!(Tag::new(name.to_owned()).is_none(), "{name:?}");
        }
    }
}

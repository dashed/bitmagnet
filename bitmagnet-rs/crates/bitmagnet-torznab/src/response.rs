//! Torznab caps, RSS feed, and error response value types.

use chrono::{DateTime, FixedOffset, NaiveDate};
use thiserror::Error;

use crate::categories::top_level_categories;

/// Chrono format equivalent to Go's `Mon, 02 Jan 2006 15:04:05 -0700` layout.
pub(crate) const RSS_DATE_FORMAT: &str = "%a, %d %b %Y %H:%M:%S %z";

/// A Torznab capabilities document.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Caps {
    pub(crate) server: CapsServer,
    pub(crate) limits: CapsLimits,
    pub(crate) searching: CapsSearching,
    pub(crate) categories: Vec<Category>,
    pub(crate) tags: String,
}

/// Server metadata rendered as attributes on the caps `server` element.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct CapsServer {
    pub(crate) title: String,
}

/// Search limits rendered as attributes on the caps `limits` element.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct CapsLimits {
    pub(crate) max: u32,
    pub(crate) default: u32,
}

/// The six Torznab search modes, in their wire-order.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct CapsSearching {
    pub(crate) search: CapsSearch,
    pub(crate) tv_search: CapsSearch,
    pub(crate) movie_search: CapsSearch,
    pub(crate) music_search: CapsSearch,
    pub(crate) audio_search: CapsSearch,
    pub(crate) book_search: CapsSearch,
}

/// Availability and supported parameters for one Torznab search mode.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct CapsSearch {
    pub(crate) available: String,
    pub(crate) supported_params: String,
}

/// A top-level Torznab category and its subcategories.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Category {
    pub(crate) id: i32,
    pub(crate) name: String,
    pub(crate) subcat: Vec<Subcategory>,
}

impl Category {
    /// Returns true when `id` identifies this category or one of its subcategories.
    #[must_use]
    pub(crate) fn has(&self, id: i32) -> bool {
        self.id == id || self.subcat.iter().any(|subcategory| subcategory.id == id)
    }
}

/// A leaf Torznab category.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Subcategory {
    pub(crate) id: i32,
    pub(crate) name: String,
}

/// A complete Torznab RSS search result.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct SearchResult {
    pub(crate) channel: Channel,
}

/// RSS channel metadata and search result items.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Channel {
    pub(crate) title: Option<String>,
    pub(crate) link: Option<String>,
    pub(crate) description: Option<String>,
    pub(crate) language: Option<String>,
    pub(crate) pub_date: RssDate,
    pub(crate) last_build_date: RssDate,
    pub(crate) docs: Option<String>,
    pub(crate) generator: Option<String>,
    pub(crate) response: Response,
    pub(crate) items: Vec<Item>,
}

/// Newznab paging metadata.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Response {
    pub(crate) offset: u64,
    pub(crate) total: u32,
}

/// One Torznab RSS result item.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Item {
    pub(crate) title: String,
    pub(crate) guid: Option<String>,
    pub(crate) pub_date: RssDate,
    pub(crate) category: Option<String>,
    pub(crate) link: Option<String>,
    pub(crate) size: u64,
    pub(crate) description: Option<String>,
    pub(crate) comments: Option<String>,
    pub(crate) enclosure: Enclosure,
    pub(crate) torznab_attrs: Vec<TorznabAttr>,
}

/// RSS enclosure attributes for a result's magnet URI.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct Enclosure {
    pub(crate) url: String,
    pub(crate) length: String,
    pub(crate) type_: String,
}

/// A literal `torznab:attr` name/value pair.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(crate) struct TorznabAttr {
    pub(crate) name: String,
    pub(crate) value: String,
}

/// A Torznab error response.
#[derive(Clone, Debug, Eq, Error, PartialEq)]
#[error("{description}")]
pub(crate) struct TorznabError {
    pub(crate) code: i32,
    pub(crate) description: String,
}

/// An RSS date with the same formatting behavior as the Go adapter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct RssDate(pub DateTime<FixedOffset>);

impl RssDate {
    /// Formats this date using the RSS layout shared by elements and Torznab attributes.
    #[must_use]
    pub(crate) fn format(&self) -> String {
        self.0.format(RSS_DATE_FORMAT).to_string()
    }
}

impl Default for RssDate {
    fn default() -> Self {
        let date = NaiveDate::from_ymd_opt(1, 1, 1)
            .and_then(|value| value.and_hms_opt(0, 0, 0))
            .expect("year 1 at midnight is a valid chrono date");
        let offset = FixedOffset::east_opt(0).expect("UTC is a valid fixed offset");

        Self(DateTime::from_naive_utc_and_offset(date, offset))
    }
}

impl From<DateTime<FixedOffset>> for RssDate {
    fn from(value: DateTime<FixedOffset>) -> Self {
        Self(value)
    }
}

/// Builds the fixed caps profile exposed by the Go Torznab adapter.
#[must_use]
pub(crate) fn caps(title: &str, max_limit: u32, default_limit: u32) -> Caps {
    Caps {
        server: CapsServer {
            title: title.to_owned(),
        },
        limits: CapsLimits {
            max: max_limit,
            default: default_limit,
        },
        searching: CapsSearching {
            search: CapsSearch {
                available: "yes".to_owned(),
                supported_params: "q,imdbid,tmdbid".to_owned(),
            },
            tv_search: CapsSearch {
                available: "yes".to_owned(),
                supported_params: "q,imdbid,tmdbid,season,ep".to_owned(),
            },
            movie_search: CapsSearch {
                available: "yes".to_owned(),
                supported_params: "q,imdbid,tmdbid".to_owned(),
            },
            music_search: CapsSearch {
                available: "yes".to_owned(),
                supported_params: "q".to_owned(),
            },
            audio_search: CapsSearch {
                available: "no".to_owned(),
                supported_params: String::new(),
            },
            book_search: CapsSearch {
                available: "yes".to_owned(),
                supported_params: "q".to_owned(),
            },
        },
        categories: top_level_categories(),
        tags: String::new(),
    }
}

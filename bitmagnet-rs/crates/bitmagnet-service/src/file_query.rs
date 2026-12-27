//! The request the file and path indexes have in common.

use bitmagnet_search_query::{HydrateOptions, SearchOptions};
use bitmagnet_search_serve::{FileOrder, Filters, QueryOptions, SearchRequest};

use crate::error::Error;
use crate::query::PageSize;

/// One search for files.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FileQuery {
    /// Which files. Without a text, those of any name.
    pub filters: Filters,
    /// What comes first: the largest, if this is empty. All but the size, the path and the info hash
    /// needs a text, as only the path index reads the torrents.
    pub order: Vec<FileOrder>,
    /// Files of a page. It can have fewer than that before the last one, as an index may still name a
    /// file whose torrent is gone.
    pub limit: PageSize,
    /// Files before the page.
    pub offset: u32,
    /// Count all files.
    pub total_count: bool,
}

/// How many files have an extension.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionCount {
    /// Without a dot, and empty for the files that have none.
    pub extension: String,
    /// How many.
    pub files: u64,
    /// Their size together.
    pub bytes: u64,
}

/// For a server that has no search for files.
pub(crate) const NO_SEARCH: Error = Error::NotConfigured("file search");

/// Reads candidates for a request that has no other filter.
pub(crate) fn any_candidate() -> QueryOptions {
    let files = SearchRequest {
        options: SearchOptions {
            limit: None,
            ..SearchOptions::default()
        },
        hydrate: HydrateOptions {
            files_data: true,
            ..HydrateOptions::default()
        },
    };
    let mut agg = files.clone();
    agg.hydrate = HydrateOptions::default();
    QueryOptions {
        combined: files.clone(),
        refine: Some(files),
        agg,
        retain_refine_files: false,
    }
}

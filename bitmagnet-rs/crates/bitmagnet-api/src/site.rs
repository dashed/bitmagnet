//! The API takes one snapshot of a trusted, read-only React build during startup.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::io::Read as _;
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context as _, Result};
use axum::body::Bytes;
use axum::Router;
use bitmagnet_api::ReactPage;
use bitmagnet_program::Start;

#[derive(Debug, clap::Args)]
pub(crate) struct ReactSettings {
    /// Serve the compiled React app at /app from this read-only directory. Otherwise Go serves it.
    #[arg(long, env = "BITMAGNET_API_REACT_DIR")]
    react_dir: Option<PathBuf>,

    /// Select JSON for every operation. Requires --react-dir and an empty operation list.
    #[arg(long, env = "BITMAGNET_API_REACT_JSON")]
    react_json: bool,

    /// Comma-separated operations to ask over JSON. The rest stay with Go. Only used with --react-dir.
    #[arg(long, env = "WEBUI_JSON_OPERATIONS", default_value = "")]
    webui_json_operations: OsString,
}

impl ReactSettings {
    pub(crate) async fn routes(&self, start: &Start) -> Result<Option<Router>> {
        let Some(dir) = self.react_dir.clone() else {
            ensure!(
                !self.react_json,
                "React JSON requires BITMAGNET_API_REACT_DIR"
            );
            return Ok(None);
        };
        let list = self.webui_json_operations.clone();
        let json = self.react_json;
        ensure!(
            !json || list.is_empty(),
            "React JSON cannot be combined with WEBUI_JSON_OPERATIONS"
        );
        let routes = start
            .blocking(move || {
                let page = if json {
                    ReactPage::Json
                } else {
                    ReactPage::WithGo(list.to_str().context("React operations must be UTF-8")?)
                };
                load(&dir, page)
            })
            .await
            .context("could not load the React build")?;
        Ok(Some(routes))
    }
}

// Bound the number of entries and their total uncompressed bytes, including the entry page.
const MAX_FILES: usize = 256;
const MAX_BYTES: u64 = 16 * 1024 * 1024;

fn load(root: &Path, page: ReactPage<'_>) -> Result<Router> {
    ensure!(root.symlink_metadata()?.is_dir(), "expected a directory");
    for entry in fs::read_dir(root)? {
        let name = entry?.file_name();
        ensure!(
            name == "index.html" || name == "assets",
            "unexpected React build entry"
        );
    }
    let assets = root.join("assets");
    ensure!(
        assets.symlink_metadata()?.is_dir(),
        "expected an assets directory"
    );

    let mut remaining = MAX_BYTES;
    let mut files = BTreeMap::new();
    let mut add = |name: String| -> Result<()> {
        ensure!(files.len() < MAX_FILES, "too many React files");
        let path = root.join(&name);
        let info = path.symlink_metadata()?;
        ensure!(
            info.is_file() && info.len() > 0,
            "expected a nonempty regular file"
        );
        ensure!(info.len() <= remaining, "React build too large");
        let mut bytes = Vec::with_capacity(info.len() as usize + 1);
        fs::File::open(path)?
            .take(info.len() + 1)
            .read_to_end(&mut bytes)?;
        ensure!(
            bytes.len() as u64 == info.len(),
            "React file size changed during startup"
        );
        remaining -= info.len();
        files.insert(name, Bytes::from(bytes));
        Ok(())
    };
    add("index.html".into())?;
    for entry in fs::read_dir(assets)? {
        let name = entry?.file_name();
        let name = name.to_str().context("React filenames must be UTF-8")?;
        add(format!("assets/{name}"))?;
    }
    ensure!(
        files.keys().any(|name| name.ends_with(".js"))
            && files.keys().any(|name| name.ends_with(".css")),
        "expected the built React scripts and styles"
    );
    page.routes(files)
}

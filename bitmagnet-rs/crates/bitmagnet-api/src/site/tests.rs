//! Only a complete, bounded snapshot can be mounted. The process test uses the real build.

use std::fs;
use std::path::PathBuf;

use bitmagnet_api::ReactPage;

use super::{load, MAX_BYTES, MAX_FILES};

struct Build(PathBuf);

impl Drop for Build {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn the_build_is_flat_and_bounded() {
    let dir = std::env::temp_dir().join(format!("bitmagnet-api-react-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let build = Build(dir);
    let load_page = |list: &str| load(&build.0, ReactPage::WithGo(list));
    let assets = build.0.join("assets");
    fs::create_dir(&assets).unwrap();
    fs::write(assets.join("main.js"), "export {};").unwrap();
    assert!(load_page("").is_err());
    let index = build.0.join("index.html");
    fs::write(&index, r#"<meta name="bitmagnet-api" content="graphql" />"#).unwrap();
    assert!(load_page("").is_err());
    fs::write(assets.join("main.css"), "body{}").unwrap();
    assert!(load_page("").is_ok());
    assert!(load_page("version").is_ok());
    assert!(load_page("version,version").is_err());

    for path in ["extra", "assets/.hidden.js", "assets/main.map"] {
        let file = build.0.join(path);
        fs::write(&file, "extra").unwrap();
        assert!(load_page("").is_err(), "{path}");
        fs::remove_file(file).unwrap();
    }
    let nested = assets.join("nested.js");
    fs::create_dir(&nested).unwrap();
    assert!(load_page("").is_err());
    fs::remove_dir(&nested).unwrap();
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(assets.join("main.js"), &nested).unwrap();
        assert!(load_page("").is_err());
        fs::remove_file(&nested).unwrap();
    }

    // Each file fits by itself. Together they exceed the snapshot limit.
    fs::File::create(&nested)
        .unwrap()
        .set_len(MAX_BYTES)
        .unwrap();
    assert!(load_page("").is_err());
    fs::remove_file(&nested).unwrap();
    for i in 3..MAX_FILES {
        fs::write(assets.join(format!("{i}.js")), "x").unwrap();
    }
    assert!(load_page("").is_ok());
    fs::write(nested, "x").unwrap();
    assert!(load_page("").is_err());
}

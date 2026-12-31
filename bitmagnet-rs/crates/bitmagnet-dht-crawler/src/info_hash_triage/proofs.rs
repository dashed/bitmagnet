//! For one allowed hash with its final row (if any), the need determines the route.
//! All file policy and time inputs vary independently, including missing counts.

use super::{DhtInfoHashTriageConfig, DhtTorrentTriageRow, FilesStatus, InfoHash, Lacks, Route};
use std::time::Duration;

#[kani::proof]
#[kani::unwind(3)]
fn each_row_has_the_right_route() {
    let seconds: u64 = kani::any();
    let nanos = kani::any_where(|&n: &u32| n < 1_000_000_000);
    let policy = DhtInfoHashTriageConfig {
        save_files_threshold: kani::any(),
        rescrape_threshold: Duration::new(seconds, nanos),
        ..Default::default()
    };
    let now: i64 = kani::any();
    let status = match kani::any::<(bool, bool)>() {
        (false, false) => FilesStatus::NoInfo,
        (false, true) => FilesStatus::Single,
        (true, false) => FilesStatus::Multi,
        (true, true) => FilesStatus::OverThreshold,
    };
    let row = DhtTorrentTriageRow {
        info_hash: InfoHash::ZERO,
        files_status: status,
        files_count: kani::any(),
        dht_seeders: kani::any(),
        dht_leechers: kani::any(),
        dht_updated_at_unix_micros: kani::any(),
    };
    let found: bool = kani::any();
    let mut read = false;
    let need = policy.lacks(found.then_some(&row), || {
        read = true;
        now
    });

    // A single file is its own list. A known multi-file list needs its count.
    // An omitted list suffices only while it would still exceed the limit.
    let files_present = match status {
        FilesStatus::NoInfo => false,
        FilesStatus::Single => true,
        FilesStatus::Multi => row.files_count.is_some(),
        FilesStatus::OverThreshold => row
            .files_count
            .is_some_and(|n| n > policy.save_files_threshold),
    };
    let has_files = found && files_present;
    let counted = row.dht_seeders.is_some() && row.dht_leechers.is_some();
    // Timestamps lie on a microsecond grid. Rescrape.lean proves that this
    // elapsed-time test agrees with the full nanosecond comparison.
    let age = i128::try_from(policy.rescrape_threshold.as_micros()).unwrap();
    let fresh = row
        .dht_updated_at_unix_micros
        .is_some_and(|then| i128::from(now) - i128::from(then) <= age);
    let route = need.map(Lacks::route);
    assert!(
        (route == Some(Route::New)) == !has_files,
        "ask peers exactly for missing torrent or file data"
    );
    assert!(
        read == (has_files && counted),
        "only complete counts consult the clock"
    );
    assert!(
        (route == Some(Route::Scraped)) == (has_files && !(counted && fresh)),
        "refresh exactly the absent or stale counts"
    );
    assert!(
        (need == Some(Lacks::Torrent)) == !found,
        "distinguish an absent torrent"
    );
    assert!(
        (need == Some(Lacks::Files)) == (found && status == FilesStatus::NoInfo),
        "distinguish unavailable file data"
    );
    assert!(
        (need == Some(Lacks::NumberOfFiles))
            == (found
                && matches!(status, FilesStatus::Multi | FilesStatus::OverThreshold)
                && row.files_count.is_none()),
        "distinguish an unknown file count"
    );
    assert!(
        (need == Some(Lacks::Counts)) == (has_files && !counted),
        "distinguish missing counts from old counts"
    );

    assert!(
        (need == Some(Lacks::SavedFiles))
            == (found
                && status == FilesStatus::OverThreshold
                && row
                    .files_count
                    .is_some_and(|n| n <= policy.save_files_threshold)),
        "retrieve an omitted list only if it now fits"
    );
    assert!(
        (need == Some(Lacks::NewCounts)) == (has_files && counted && !fresh),
        "distinguish stale counts from missing counts"
    );

    kani::cover!(need == Some(Lacks::Torrent));
    kani::cover!(need == Some(Lacks::Files));
    kani::cover!(need == Some(Lacks::NumberOfFiles));
    kani::cover!(
        need == Some(Lacks::SavedFiles) && row.files_count == Some(policy.save_files_threshold)
    );
    kani::cover!(need == Some(Lacks::Counts));
    kani::cover!(need == Some(Lacks::NewCounts) && row.dht_updated_at_unix_micros.is_some());
    kani::cover!(need == Some(Lacks::NewCounts) && row.dht_updated_at_unix_micros.is_none());
    kani::cover!(
        need.is_none() && row.dht_updated_at_unix_micros == Some(now) && seconds == 0 && nanos == 0
    );
}

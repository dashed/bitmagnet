//! What the generated jobs need beside plain chance: a job that is split hardly
//! ever comes of [`scenario`] alone, which none of 1,500 did.

use std::ops::ControlFlow;

use bitmagnet_campaign::prelude::*;

use crate::scenario::{scenario, shrink, title, torrent, Hint, Kind, Scenario};
use crate::settlement::Around;

/// A scenario, and what happens around its job.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Staged {
    pub(crate) scenario: Scenario,
    pub(crate) around: Around,
}

pub(crate) fn staged(g: &mut Source) -> Staged {
    // The scenario comes first, so that it stays the same whatever follows.
    let scenario = scenario(g);
    let scenario = if g.bool_with(0.1) {
        clash(g, scenario)
    } else if g.bool_with(0.03) {
        delete_beside_a_failure(g, scenario)
    } else {
        scenario
    };
    Staged {
        scenario,
        around: Around {
            child_waits: g.bool_with(0.3),
            commit_fails: g.bool_with(0.3),
        },
    }
}

pub(crate) fn shrink_staged(
    staged: &Staged,
    visit: &mut dyn FnMut(Staged) -> ControlFlow<()>,
) -> ControlFlow<()> {
    for calm in [
        |around: &mut Around| around.child_waits = false,
        |around: &mut Around| around.commit_fails = false,
    ] {
        let mut smaller = staged.clone();
        calm(&mut smaller.around);
        if smaller != *staged {
            visit(smaller)?;
        }
    }
    shrink(&staged.scenario, &mut |scenario| {
        visit(Staged {
            scenario,
            around: staged.around,
        })
    })
}

/// A scenario whose job has nothing to classify: it deletes its torrents, and
/// names one more, which is gone. Go does nothing then.
fn delete_beside_a_failure(g: &mut Source, mut scenario: Scenario) -> Scenario {
    if scenario.torrents.is_empty() {
        let doomed = torrent(g, &scenario.titles);
        scenario.torrents.push(doomed);
    }
    for torrent in &mut scenario.torrents {
        torrent.banned = true;
    }
    scenario.job.missing = scenario.job.missing.or(Some(g.bool()));
    scenario
}

/// A scenario in which two torrents of one title disagree about it: one finds it
/// in the database, and the other asks TMDB. Go stores one after the other. The
/// worker refuses to choose, and alone it splits the job.
pub(crate) fn clash(g: &mut Source, mut scenario: Scenario) -> Scenario {
    let mut title = title(g, 650);
    title.kind = *g.pick(&[Kind::Movie, Kind::Show]);
    (title.local, title.tmdb) = (true, true);
    // The database cannot find it by its IMDb id, and TMDB can.
    title.details.imdb = false;
    title.details.broken = false;
    while scenario.torrents.len() < 2 {
        let another = torrent(g, &scenario.titles);
        scenario.torrents.push(another);
    }
    let content = [("tmdb", title.id.to_string()), ("imdb", title.imdb_id())];
    let at = g.int(0..=scenario.torrents.len() - 2);
    for (torrent, content) in scenario.torrents[at..].iter_mut().zip(content) {
        torrent.banned = false;
        torrent.hint = Some(Hint {
            content_type: title.kind.content_type(),
            content: Some(content),
            episodes: None,
            languages: None,
            video_resolution: None,
            video_source: None,
            video_codec: None,
            video_3d: None,
            video_modifier: None,
            release_group: None,
        });
    }
    scenario.titles.push(title);
    scenario.job.flags = *g.pick(&[[None; 3], [Some(true); 3], [Some(false), None, None]]);
    scenario
}

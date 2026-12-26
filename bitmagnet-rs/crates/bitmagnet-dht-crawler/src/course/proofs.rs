//! Proofs about the course of the crawler, run by Kani.
//!
//! Each begins with any state that [`is_possible`]. The first two say that these are all that
//! there are: the machine begins in one, and whatever happens leads to another. So the others
//! hold after every history, however long, in whatever order things happen and however often
//! they are said.
//!
//! What "ended" and "started" mean is told here with a list of the parts, not with the bits
//! that the code uses.

use super::*;
use DhtCrawlerPipelineDownstreamChild as Stage;
use DhtCrawlerPipelineLifecycle::{Ready, Starting, Stopped, Stopping};

const PARTS: [Part; 7] = [
    Part::Maintenance,
    Part::Stage(Stage::Triage),
    Part::Stage(Stage::GetPeers),
    Part::Stage(Stage::RequestMetaInfo),
    Part::Stage(Stage::PersistTorrent),
    Part::Stage(Stage::Scrape),
    Part::Stage(Stage::PersistSource),
];

/// Whether each part is in there, one after the other.
fn each(parts: Parts) -> [bool; 7] {
    PARTS.map(|part| parts.has(part))
}

fn has_everything(parts: Parts) -> bool {
    let [a, b, c, d, e, f, g] = each(parts);
    a && b && c && d && e && f && g
}

/// Whether what the machine has told so far fits what it has heard.
fn is_possible(course: &Course) -> bool {
    let given = course.given;
    let ends = course.trigger.is_some();
    let maintenance_ended = course.ended.has(Part::Maintenance);
    let all_ended = has_everything(course.ended);
    let drops = course.is_time_up || course.is_broken;
    course.started.0 < 128
        && course.ended.0 < 128
        // Before the stop nothing has ended, or nothing ever began.
        && (ends || !(drops || course.runtime_ended || course.has_failed))
        && (ends || course.ended == Parts(0) || all_ended)
        && given.begin == ends
        && given.close_first_queue == (ends && maintenance_ended)
        && given.stop_runtime == (ends && all_ended)
        // What drops something is only told if there is a reason, and always if that is needed.
        && (!given.drop_maintenance || course.is_time_up)
        && (given.drop_maintenance || !course.is_time_up || maintenance_ended)
        && (!given.stop_stages || drops)
        && (given.stop_stages || !drops || all_ended)
}

fn any_possible() -> Course {
    let course: Course = kani::any();
    kani::assume(is_possible(&course));
    course
}

fn is_an_end(happened: Happened) -> bool {
    !matches!(happened, Happened::Started(_) | Happened::TimeIsUp)
}

#[kani::proof]
fn a_course_begins_in_a_possible_state_and_has_told_nothing() {
    for course in [Course::new(), Course::without_parts()] {
        assert!(is_possible(&course));
        assert_eq!(course.given, Orders::default());
        assert_eq!(course.lifecycle(), Starting);
    }
    assert_eq!(each(Course::new().ended), [false; 7]);
    assert_eq!(each(Course::without_parts().ended), [true; 7]);
    kani::cover!(
        Course::new() != Course::without_parts(),
        "there are two of them"
    );
}

#[kani::proof]
fn whatever_happens_leads_to_a_possible_state() {
    let mut course = any_possible();

    let _ = course.after(kani::any());

    assert!(is_possible(&course));
    kani::cover!(course.is_over(), "everything has ended");
    kani::cover!(
        !course.ended.has(Part::Maintenance) && course.is_broken,
        "broken early"
    );
}

/// What it hears is what it knows after that, and nothing else changes.
#[kani::proof]
fn it_knows_what_has_happened() {
    let before = any_possible();
    let happened: Happened = kani::any();
    let mut course = before;

    let _ = course.after(happened);

    let i = kani::any_where(|&i: &usize| i < 7);
    let part = PARTS[i];
    let ends = matches!(happened, Happened::Ended { part: p, .. } if p == part);
    let was_started = each(before.started)[i];
    let was_ended = each(before.ended)[i];
    let has_started = was_started || happened == Happened::Started(part);
    assert_eq!(each(course.started)[i], has_started);
    let has_ended = was_ended || ends;
    assert_eq!(each(course.ended)[i], has_ended);
    let runtime_ends = matches!(happened, Happened::RuntimeEnded { .. });
    let runtime_ended = before.runtime_ended || runtime_ends;
    assert_eq!(course.runtime_ended, runtime_ended);
    // Before the stop there is no clock whose time could be up.
    let is_time_up =
        before.is_time_up || (happened == Happened::TimeIsUp && before.trigger.is_some());
    assert_eq!(course.is_time_up, is_time_up);
    // Before the end of the maintenance, no stage has a reason to end.
    let breaks = match happened {
        Happened::Ended {
            part: Part::Stage(_),
            badly,
        } => badly || !before.ended.has(Part::Maintenance),
        _ => false,
    };
    let is_broken = before.is_broken || breaks;
    assert_eq!(course.is_broken, is_broken);
    kani::cover!(!was_ended && ends, "a part ends");
    kani::cover!(!before.is_time_up && is_time_up, "the time is up");
    kani::cover!(!before.is_broken && is_broken, "a stage is broken");
}

/// It is ready if all parts have started, and as long as nothing ends it.
#[kani::proof]
fn it_is_ready_exactly_while_all_parts_have_started_and_none_has_ended() {
    let mut course = any_possible();

    let _ = course.after(kani::any());

    let is_ready = course.lifecycle() == Ready;
    let runs = has_everything(course.started) && course.trigger.is_none();
    assert_eq!(is_ready, runs);
    if is_ready {
        assert!(!course.is_broken && !course.is_time_up && !course.runtime_ended);
    }
    kani::cover!(is_ready, "it is ready");
}

/// So once it ends, it is never ready again, and once it has ended, it stays so.
#[kani::proof]
fn a_course_goes_only_forward() {
    let mut course = any_possible();
    let before = course.lifecycle();

    let _ = course.after(kani::any());

    let after = course.lifecycle();
    assert!(match before {
        Starting => true,
        Ready => after != Starting,
        Stopping => after == Stopping || after == Stopped,
        Stopped => after == Stopped,
    });
    kani::cover!(before == Ready && after == Stopping, "a stop begins");
    kani::cover!(before == Stopping && after == Stopped, "a stop ends");
}

/// The clock starts with it, so there is one limit, from the first reason to end on.
#[kani::proof]
fn a_stop_begins_once_with_the_first_thing_that_ends_the_crawler() {
    let before = any_possible();
    let happened: Happened = kani::any();
    let mut course = before;

    let orders = course.after(happened);

    let begins = before.trigger.is_none() && is_an_end(happened);
    assert_eq!(orders.begin, begins);
    if let Some(first) = before.trigger {
        assert_eq!(course.trigger, Some(first));
    }
    if begins {
        use DhtCrawlerPipelineTrigger::{Downstream, ExternalShutdown, Maintenance, Runtime};
        let trigger = course.trigger;
        assert!(match happened {
            Happened::StopAsked => trigger == Some(ExternalShutdown),
            Happened::RuntimeEnded { .. } => trigger == Some(Runtime),
            Happened::Ended {
                part: Part::Stage(stage),
                ..
            } => trigger == Some(Downstream(stage)),
            _ => trigger == Some(Maintenance),
        });
    }
    kani::cover!(begins, "a stop begins");
    kani::cover!(!begins && is_an_end(happened), "the next thing ends it too");
}

#[kani::proof]
fn each_order_is_given_once() {
    let before = any_possible();
    let mut course = before;

    let orders = course.after(kani::any());

    // Of each order: what was given before is not new, and what is new is given from now on.
    let bits = |o: Orders| {
        [
            o.begin,
            o.drop_maintenance,
            o.close_first_queue,
            o.stop_stages,
            o.stop_runtime,
        ]
    };
    let i = kani::any_where(|&i: &usize| i < 5);
    let (old, new, now) = (
        bits(before.given)[i],
        bits(orders)[i],
        bits(course.given)[i],
    );
    assert!(!(old && new));
    assert_eq!(now, old || new);
    kani::cover!(new && i == 0, "the stop begins");
    kani::cover!(new && i == 1, "the maintenance is dropped");
    kani::cover!(new && i == 2, "the first queue is closed");
    kani::cover!(new && i == 3, "the stages drop what they have");
    kani::cover!(new && i == 4, "the network is told to end");
}

/// What the maintenance still had is not lost, and after that nobody sends any more.
#[kani::proof]
fn the_first_queue_is_closed_exactly_when_the_maintenance_has_ended() {
    let before = any_possible();
    let mut course = before;

    let orders = course.after(kani::any());

    let was_closed = before.trigger.is_some() && before.ended.has(Part::Maintenance);
    let is_due = course.trigger.is_some() && course.ended.has(Part::Maintenance) && !was_closed;
    assert_eq!(orders.close_first_queue, is_due);
    kani::cover!(is_due, "it is closed");
}

/// So no part asks a network that is gone, unless that has ended by itself.
#[kani::proof]
fn the_network_is_told_to_end_exactly_after_all_parts_have() {
    let before = any_possible();
    let mut course = before;

    let orders = course.after(kani::any());

    let was_told = before.trigger.is_some() && has_everything(before.ended);
    let is_due = course.trigger.is_some() && has_everything(course.ended) && !was_told;
    assert_eq!(orders.stop_runtime, is_due);
    kani::cover!(is_due, "it is told");
}

#[kani::proof]
fn nothing_is_dropped_without_a_reason() {
    let mut course = any_possible();
    let happened = kani::any();

    let orders = course.after(happened);

    if orders.drop_maintenance {
        assert!(course.is_time_up);
    }
    if orders.stop_stages {
        assert!(course.is_time_up || course.is_broken);
        // Not for the end of a stage that has a reason to end.
        if let Happened::Ended { badly: false, .. } = happened {
            assert!(!course.ended.has(Part::Maintenance));
        }
    }
    kani::cover!(orders.drop_maintenance, "the maintenance is dropped");
    kani::cover!(
        orders.stop_stages && !course.is_time_up,
        "a stage was broken"
    );
}

/// While something has not ended, it has been told all that it needs to end. Whatever it may
/// have to wait for has ended, or is in this list as well.
#[kani::proof]
fn whatever_still_runs_has_been_told_to_end() {
    let mut course = any_possible();

    let _ = course.after(kani::any());

    kani::assume(course.trigger.is_some());
    let given = course.given;
    let a_stage_runs = each(course.ended)[1..].contains(&false);
    assert!(given.begin);
    if !course.ended.has(Part::Maintenance) {
        assert!(given.drop_maintenance || !course.is_time_up);
    } else if a_stage_runs {
        assert!(given.close_first_queue);
    } else {
        assert!(given.stop_runtime);
    }
    if a_stage_runs && (course.is_time_up || course.is_broken) {
        assert!(given.stop_stages);
    }
    kani::cover!(!course.ended.has(Part::Maintenance), "the maintenance runs");
    kani::cover!(a_stage_runs && given.stop_stages, "a stage is dropped");
    kani::cover!(!course.runtime_ended, "the network runs");
}

#[kani::proof]
fn it_is_over_exactly_when_everything_has_ended() {
    let mut course = any_possible();
    let was_over = course.is_over();

    let orders = course.after(kani::any());

    let has_ended = has_everything(course.ended) && course.runtime_ended;
    assert_eq!(course.is_over(), has_ended);
    if was_over {
        assert!(course.is_over());
        assert_eq!(orders, Orders::default());
    }
    kani::cover!(!was_over && course.is_over(), "it ends");
    kani::cover!(was_over, "it had ended before");
}

/// What has failed is not forgotten, whatever ends well after that, and nothing else counts as a
/// failure. So a stop from outside is clean if everything ends well, and only then.
#[kani::proof]
fn an_end_is_clean_exactly_if_somebody_asked_for_it_and_everything_ended_well() {
    let before = any_possible();
    let happened: Happened = kani::any();
    let mut course = before;

    let _ = course.after(happened);

    let fails = match happened {
        Happened::Ended { badly, .. } | Happened::RuntimeEnded { badly } => badly,
        _ => false,
    };
    let has_failed = before.has_failed || fails;
    assert_eq!(course.has_failed, has_failed);
    // Of what ended well, only the end of a stage can have come too early, see `is_broken`.
    let was_asked = course.trigger == Some(DhtCrawlerPipelineTrigger::ExternalShutdown);
    let expected = course.lifecycle() == Stopped && was_asked && !has_failed && !course.is_broken;
    assert_eq!(course.is_clean(), expected);
    kani::cover!(course.is_clean(), "a clean end");
    kani::cover!(
        course.is_over() && was_asked && course.is_time_up && !course.is_clean(),
        "something was dropped"
    );
}

#[kani::proof]
fn what_is_said_twice_changes_nothing() {
    let mut course = any_possible();
    let happened = kani::any();
    let _ = course.after(happened);
    let before = course;

    let orders = course.after(happened);

    assert_eq!(orders, Orders::default());
    assert_eq!(course, before);
    kani::cover!(before.given != Orders::default(), "there were orders");
}

//! From the command line to the three limits that the crawler will install.

use bitmagnet_campaign::prelude::{gens, BoxGen, Config};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};

use super::{parse_without_environment, take_places, DhtCrawlerAppConfigErrorKind};
use crate::stage_places::StagePlaces;

// Measured steady-state slot-seconds per saved torrent (`work_seconds / torrents_persisted`),
// kept independent of `stage_places::STAGES` so mutations to the implementation are caught.
const HELD: [u128; 3] = [2_784, 236, 1_569];

// Minimum places each stage needs to sustain rate `num / den` (`ceil(num * held / den)`, >= 1).
fn needed(num: u128, den: u128) -> [u128; 3] {
    HELD.map(|held| (num * held).div_ceil(den).max(1))
}

// Minimum budget that allows a split strictly faster than `num / den`: every stage must have
// `places * den > num * held`, i.e. `places >= floor(num * held / den) + 1`.
fn strictly_faster_budget(num: u128, den: u128) -> u128 {
    HELD.into_iter().map(|held| (num * held) / den + 1).sum()
}

// Tightest stage's rate `places / held` as an exact fraction `(num, den)`.
fn brake(places: [u128; 3]) -> (u128, u128) {
    let mut best = (places[0], HELD[0]);
    for i in 1..3 {
        if places[i] * best.1 < best.0 * HELD[i] {
            best = (places[i], HELD[i]);
        }
    }
    best
}

fn chosen(parts: StagePlaces) -> [usize; 3] {
    [
        parts.sample_infohashes.get().get(),
        parts.get_peers.get().get(),
        parts.request_meta_info.get().get(),
    ]
}

fn check((budget, scale): (u64, usize)) -> Result<Seen, Refusal> {
    let factor = scale.to_string();
    let number = budget.to_string();
    let mut args = vec![
        "bitmagnet-dht-crawler",
        "--expected-goose-version",
        "29",
        "--dht-crawler-scaling-factor",
        &factor,
    ];
    let mut baseline = parse_without_environment(&args).projection().unwrap();
    args.extend(["--dht-crawler-places", &number]);
    let config = parse_without_environment(&args);
    let allowed = u128::from(budget);
    // `HELD[0]` is the largest stage holding time, so `sample_infohashes` overflows `usize::MAX`
    // first, exactly when a split strictly faster than `usize::MAX / HELD[0]` fits in `budget`.
    let overflow_budget = strictly_faster_budget(usize::MAX as u128, HELD[0]);
    let mut seen = Seen::nothing();
    let planned = config.stage_places().map(chosen);
    let mut graph = match config.projection() {
        Err(err) if allowed < 3 || overflow_budget <= allowed => {
            let why = DhtCrawlerAppConfigErrorKind::PlacesOutOfRange { budget };
            if err.kind() != &why || planned.as_ref().err().map(|e| e.kind()) != Some(&why) {
                return Err(Refusal::new("wrong reason for refusing a budget", err));
            }
            seen.mark(true, "no split fits");
            return Ok(seen);
        }
        Err(err) => return Err(Refusal::new("a feasible budget was refused", err)),
        Ok(graph) => graph,
    };
    let got = take_places(&mut graph);
    if planned.ok() != Some(got) {
        return Err(Refusal::new(
            "a stage did not get its part",
            format!("{got:?}"),
        ));
    }
    take_places(&mut baseline);
    if graph != baseline {
        return Err(Refusal::new("the budget changed another setting", budget));
    }
    let got_u128 = got.map(|n| n as u128);
    let [a, b, c] = got_u128;
    let (rate_num, rate_den) = brake(got_u128);
    let used = a + b + c;
    if rate_num == 0
        || used > allowed
        || got_u128 != needed(rate_num, rate_den)
        || strictly_faster_budget(rate_num, rate_den) <= allowed
    {
        return Err(Refusal::new(
            "the three limits do not give the cheapest best rate",
            format!("budget {budget}, got {got:?}"),
        ));
    }
    let exact_proportion = a * HELD[1] == b * HELD[0] && a * HELD[2] == c * HELD[0];
    seen.mark(got == [1, 1, 1], "one place each");
    seen.mark(used < allowed, "unused places");
    seen.mark(used == allowed, "all places used");
    seen.mark(a != b && b != c && a != c, "three different limits");
    seen.mark(!exact_proportion, "a rounded split");
    Ok(seen)
}

#[test]
fn the_limits_match_the_rate_at_the_edges() {
    for budget in (0..=14).chain([
        999,
        1_000,
        4_589,
        4_590,
        4_591,
        8_000,
        10_000,
        u64::from(u32::MAX),
        u64::MAX,
    ]) {
        if let Err(why) = check((budget, 1)) {
            panic!("budget {budget}: {why}");
        }
    }
}

#[test]
#[ignore = "the release job runs generated crawler histories"]
fn the_command_sets_the_limits_of_the_three_stages() {
    let budgets = gens::frequency(vec![
        (1, BoxGen::new(gens::int(0..=14_u64))),
        (1, BoxGen::new(gens::int(4_588..=4_592_u64))),
        (1, BoxGen::new(gens::int(0..=10_000_u64))),
        (1, BoxGen::new(gens::int(0..=u64::MAX))),
    ]);
    let config = Config::default()
        .name("crawler_places")
        .seed(20_261_227)
        .tests(1_000)
        .no_regressions();
    let report = bitmagnet_campaign::run(&config, (budgets, gens::int(1..=100_usize)), check);
    let labels = [
        "no split fits",
        "one place each",
        "unused places",
        "all places used",
        "three different limits",
        "a rounded split",
    ];
    assert_seen(&report, labels.map(|label| (label, 1)));
}

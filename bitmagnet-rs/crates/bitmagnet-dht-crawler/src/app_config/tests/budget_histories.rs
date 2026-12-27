//! From the command line to the three limits that the crawler will install.

use bitmagnet_campaign::prelude::{gens, BoxGen, Config};
use bitmagnet_campaign::{assert_seen, Refusal, Seen};

use super::{parse_without_environment, take_places, DhtCrawlerAppConfigErrorKind};
use crate::stage_places::StagePlaces;

// Count throughput per four ticks. The three stages take one, two and four ticks,
// so their rates are 4a, 2b and c. The best common rate must be an integer.
fn needed(rate: u128) -> [u128; 3] {
    [rate.div_ceil(4), rate.div_ceil(2), rate]
}

fn cost(rate: u128) -> u128 {
    needed(rate).into_iter().sum()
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
    let mut seen = Seen::nothing();
    let planned = config.stage_places().map(chosen);
    let mut graph = match config.projection() {
        Err(err) if allowed < 3 || cost(usize::MAX as u128 + 1) <= allowed => {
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
    let [a, b, c] = got.map(|n| n as u128);
    let rate = (4 * a).min(2 * b).min(c);
    let used = a + b + c;
    if rate == 0 || used > allowed || [a, b, c] != needed(rate) || cost(rate + 1) <= allowed {
        return Err(Refusal::new(
            "the three limits do not give the cheapest best rate",
            format!("budget {budget}, got {got:?}"),
        ));
    }
    seen.mark(got == [1, 1, 1], "one place each");
    seen.mark(used < allowed, "unused places");
    seen.mark(used == allowed, "all places used");
    seen.mark(a != b && b != c, "three different limits");
    seen.mark(!rate.is_multiple_of(4), "a rounded split");
    Ok(seen)
}

#[test]
fn the_limits_match_the_rate_at_the_edges() {
    for budget in (0..=14).chain([999, 1_000, u64::from(u32::MAX), u64::MAX]) {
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

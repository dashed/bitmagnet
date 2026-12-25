#!/usr/bin/env python3
"""What a crawler could gain if its split followed the measurements. Prints the tables of the README.

Everything here is a number of the model, and none was measured. A stage with n places, of which a saved
torrent needs d, lets n / d torrents through, and the tightest stage is the brake (#192). What a torrent
needs wanders around 1 : 2 : 4: each of the three by itself, log-normal, with the spread `sigma`.
"""
import math
import random

NEEDS = (1, 2, 4)
SPREADS = (0.1, 0.2, 0.3)


def rate(split, needs):
    return min(n / d for n, d in zip(split, needs))


def best(budget, needs, costs=(1, 1, 1)):
    whole = sum(c * d for c, d in zip(costs, needs))
    return [budget * d / whole for d in needs]


def wandered(rnd, sigma):
    return [d * math.exp(rnd.gauss(0, sigma)) for d in NEEDS]


def mean_part(split, budget, sigma, costs=(1, 1, 1), draws=20_000):
    """What this split saves, as a part of what the best split of that budget saves at each moment."""
    rnd = random.Random(1)
    parts = 0
    for _ in range(draws):
        needs = wandered(rnd, sigma)
        parts += rate(split, needs) / rate(best(budget, needs, costs), needs)
    return parts / draws


def row(name, values):
    print(f"  {name:<58}" + "".join(f"{100 * value:8.1f} %" for value in values))


def fixed_splits():
    print("Fixed splits, as a part of the best split at each moment, for a spread of 10, 20 and 30 %")
    for more in (0, 0.1, 0.25, 0.5):
        split = best(700 * (1 + more), NEEDS)
        row(f"measured once, {100 * more:.0f} % more places", [mean_part(split, 700, s) for s in SPREADS])
    for price in (1, 3, 10, 100):
        costs = (1, 1, price)
        budget = sum(c * 100 * d for c, d in zip(costs, NEEDS))
        split = best(budget, (2, 4, 4), costs)
        name = f"third stage {price} times as dear, the others get twice the need"
        row(name, [mean_part(split, budget, s, costs) for s in SPREADS])


def windows():
    print("Torrents that have to be saved in one window until a gain is surely seen (4 times the noise)")
    for gain in (0.03, 0.05, 0.1, 0.2, 0.3):
        # Three standard deviations of a count, as a part of it, are 3 / sqrt(count).
        # If ten minutes vary by 10 %, an hour varies by 10 % / sqrt(6), and so on.
        hours = (4 * 3 * 0.1 / gain) ** 2 / 6
        print(f"  gain of {100 * gain:.0f} %: {(4 * 3 / gain) ** 2:,.0f}, or {hours:,.1f} hours if ten minutes vary by 10 %")


def follow(hours_to_wander, an_hour, window, seed, sigma=0.2, hours=90 * 24):
    """The crawler of the statechart: it tries what the allocator answers, and takes it back if that isn't better."""
    rnd = random.Random(seed)
    keep = math.exp(-1 / hours_to_wander)
    logs = [0.0] * 3
    fixed = split = by_hand = best(700, NEEDS)
    unit = an_hour / rate(fixed, NEEDS)
    noise = 3 / math.sqrt(an_hour * window)
    saved = dict(best=0.0, fixed=0.0, by_hand=0.0, follows=0.0)
    week, seen, count = [], [], 0.0
    before, base, since, rest = None, 0.0, 0, 4 * window
    tries = taken_back = 0
    for hour in range(1, hours + 1):
        logs = [keep * x + rnd.gauss(0, sigma * math.sqrt(1 - keep * keep)) for x in logs]
        needs = [d * math.exp(x) for d, x in zip(NEEDS, logs)]
        now = dict(best=best(700, needs), fixed=fixed, by_hand=by_hand, follows=split)
        for name, places in now.items():
            saved[name] += unit * rate(places, needs)
        week.append(needs)
        if hour % 168 == 0:
            by_hand, week = best(700, [sum(x) / len(week) for x in zip(*week)]), []
        true = unit * rate(split, needs)
        count += rnd.gauss(true, math.sqrt(true))
        seen.append(needs)
        since += 1
        if hour % window:
            continue
        shown, count = count / window, 0.0
        average, seen = [sum(x) / window for x in zip(*seen)], []
        if before:
            if shown > base * (1 + 2 * noise):
                since, rest = 0, 4 * window
            else:
                split, since, rest, taken_back = before, 0, min(2 * rest, 336), taken_back + 1
            before = None
        elif since >= rest:
            other = best(700, average)
            if rate(other, average) > rate(split, average) * (1 + 2 * noise):
                before, base, split, tries = split, shown, other, tries + 1
    return [saved[x] / saved["best"] for x in ("fixed", "by_hand", "follows")] + [tries, taken_back]


def following():
    print("90 days with a spread of 20 %, windows of an hour: measured once, by hand every week, following")
    for an_hour in (1_000, 10_000, 100_000):
        for days in (1, 7, 30):
            runs = [follow(24 * days, an_hour, 1, seed) for seed in range(8)]
            *parts, tries, taken_back = (sum(x) / len(runs) for x in zip(*runs))
            name = f"{an_hour:,} an hour, wanders in {days} days"
            row(f"{name} ({tries:.0f} tries, {taken_back:.0f} taken back)", parts)


if __name__ == "__main__":
    fixed_splits()
    windows()
    following()

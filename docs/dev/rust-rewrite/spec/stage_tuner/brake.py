#!/usr/bin/env python3
"""Two stages of a made-up crawler, event by event: which way of choosing the places gains anything?

A lookup asks an address, which may be asked once a second, and waits in its place for that turn. If it
finds a peer, a download follows, and some of those are saved. How many lookups find a peer goes up and
down. All numbers are made up.

    "own limit"  There are few addresses. The lookups wait for their turn, and the downloads have nearly
                 all their places taken. No split changes anything.
    "places"     There are plenty of addresses. The downloads are the brake, and the lookups wait for room.
"""
import heapq
import math
import random
import statistics
from collections import deque

BUDGET, START = 235, (150, 85)
QUEUE = 200
WINDOW, WINDOWS, GROUP = 600, 36, 6
SCENARIOS = {"own limit": 20, "places": 2_000}  # how many addresses there are


class Crawler:
    def __init__(self, addresses, split, seed=1):
        self.rnd = random.Random(seed)
        # The same ups and downs for everybody.
        self.ups_and_downs = random.Random(seed + 1_000)
        self.turns = [0.0] * addresses
        self.allowed, self.target, self.budget = list(split), list(split), sum(split)
        self.taken = [0, 0]
        self.queue, self.blocked = 0, deque()
        self.now, self.events, self.luck = 0.0, [], 0.0
        self.clear()
        self.fill()

    def clear(self):
        self.saved = 0
        self.worked, self.held_back, self.handed_on, self.free = [0.0, 0.0], 0.0, 0.0, 0.0

    def held(self):
        return sum(max(t, a) for t, a in zip(self.taken, self.allowed))

    def set(self, split, budget=None):
        self.target, self.budget = list(split), budget or self.budget
        self.allowed = [min(a, t) for a, t in zip(self.allowed, split)]
        self.fill()

    def fill(self):
        """Hands out what the budget has, and lets work begin wherever it may."""
        for stage in (0, 1):
            while self.allowed[stage] < self.target[stage] and self.held() < self.budget:
                self.allowed[stage] += 1
        while self.taken[1] < self.allowed[1] and self.queue:
            self.queue -= 1
            self.download()
            if self.blocked:
                self.handed_on += self.now - self.blocked.popleft()
                self.queue += 1
                self.taken[0] -= 1
        while self.taken[0] < self.allowed[0]:
            self.taken[0] += 1
            address = self.rnd.randrange(len(self.turns))
            turn = max(self.now, self.turns[address])
            self.turns[address] = turn + 1
            answer = self.rnd.expovariate(1)
            self.held_back += turn - self.now
            self.worked[0] += answer
            heapq.heappush(self.events, (turn + answer, 0))

    def download(self):
        self.taken[1] += 1
        time = self.rnd.expovariate(1 / 8)
        self.worked[1] += time
        heapq.heappush(self.events, (self.now + time, 1))

    def window(self):
        """Runs one window, and tells what each place did, as a part of the stage's places."""
        self.clear()
        self.luck = 0.7 * self.luck + self.ups_and_downs.gauss(0, 0.02)
        finds = min(1, 0.5 * math.exp(self.luck))
        end = self.now + WINDOW
        while self.events[0][0] < end:
            at, stage = heapq.heappop(self.events)
            self.free += (at - self.now) * max(0, self.allowed[1] - self.taken[1])
            self.now = at
            if stage == 1:
                self.taken[1] -= 1
                self.saved += self.rnd.random() < 0.3
            elif self.rnd.random() < finds:
                if self.queue < QUEUE:
                    self.queue += 1
                    self.taken[0] -= 1
                else:
                    self.blocked.append(at)
            else:
                self.taken[0] -= 1
            self.fill()
        lookups, downloads = (WINDOW * a for a in self.allowed)
        waiting = self.handed_on + sum(self.now - since for since in self.blocked)
        return dict(saved=self.saved, worked=[w / WINDOW for w in self.worked], free=self.free / downloads,
                    held_back=self.held_back / lookups, handing_on=min(1, waiting / lookups))


def stays(crawler):
    while True:
        yield


def follows_full_places(crawler):
    """A stage with nearly all its places taken gets a quarter more, at most four times what it had."""
    while True:
        seen = yield
        full = (True, seen["free"] < 0.1)
        split = [min(4 * s, round(a * 1.25)) if f else a for a, f, s in zip(crawler.target, full, START)]
        crawler.set(split, sum(split))


def tries(looks_who_waits):
    def policy(crawler):
        """The statechart. It asks for the best split, and takes a change back that brought nothing."""
        rest = 0
        while True:
            seen = []
            for _ in range(GROUP):
                seen.append((yield))
            base, noise = mean_and_noise(seen)
            rest -= GROUP
            downloads_brake = average(seen, "free") < 0.01 and average(seen, "handing_on") > 0.05
            if rest > 0 or (looks_who_waits and not downloads_brake):
                continue
            needs = [statistics.mean(s["worked"][k] for s in seen) for k in (0, 1)]
            places = max(1, round(BUDGET * needs[0] / sum(needs)))
            before = tuple(crawler.target)
            other = (places, BUDGET - places)
            if abs(other[0] - before[0]) < 0.05 * BUDGET:
                continue
            crawler.set(other)
            yield
            seen = []
            for _ in range(GROUP):
                seen.append((yield))
            shown, _ = mean_and_noise(seen)
            if shown <= base * (1 + 2 * noise):
                crawler.set(before)
                yield
                rest = 2 * GROUP
    return policy


def average(seen, name):
    return statistics.mean(s[name] for s in seen)


def mean_and_noise(seen):
    counts = [s["saved"] for s in seen]
    mean = statistics.mean(counts)
    return mean, 3 * statistics.stdev(counts) / math.sqrt(len(counts)) / mean


def run(addresses, policy, split=START, seed=1):
    crawler = Crawler(addresses, split, seed)
    crawler.window()
    chooses = policy(crawler)
    next(chooses)
    saved, changes, last = 0, 0, list(split)
    for _ in range(WINDOWS):
        seen = crawler.window()
        saved += seen["saved"]
        chooses.send(seen)
        changes += crawler.target != last
        last = list(crawler.target)
    return saved / (WINDOW * WINDOWS / 3600), changes, last, seen


def table():
    policies = {"follows full places": follows_full_places,
                "tries, without looking who waits": tries(False), "the statechart": tries(True)}
    for scenario, addresses in SCENARIOS.items():
        def show(name, result):
            rate, changes, split, _ = result
            print(f"  {name:<40}{rate:8,.0f} an hour  {changes:2} changes  {split[0]:3} + {split[1]:3} places", flush=True)

        fixed = run(addresses, stays)
        print(f'"{scenario}", at the end of the fixed split: ' + ", ".join(
            f"{name} {100 * fixed[3][name]:.0f} %" for name in ("held_back", "handing_on", "free")))
        possible = [run(addresses, stays, (n, BUDGET - n)) for n in (20, 25, 30, 45, 70, 100, 130, START[0])]
        show("best fixed split of the same budget", max(possible))
        show("fixed", fixed)
        show("fixed, half as many more for downloads", run(addresses, stays, (START[0], START[1] * 3 // 2)))
        for name, policy in policies.items():
            show(name, run(addresses, policy))


if __name__ == "__main__":
    table()

#!/usr/bin/env python3
"""The verdict that campaigns.py gives on reports of the real tools, and on the same reports with
one thing wrong. The reports are cut down to what campaigns.py reads. Needs no tool."""

import contextlib
import io
import json
import os
import re
import signal
import subprocess
import sys
import tempfile
import threading
import time
import tomllib
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

sys.dont_write_bytecode = True
import assurance
import campaigns
import evidence
import kani_controls
import planted_bugs
import planted_runs
import proof_controls

# These tests also run in the jobs that somebody starts by hand for some crates only.
os.environ.pop("ONLY_FOR", None)

LIST = """
[job]
model queue_standby::standby  ok
model queue_standby::bug_standby_ignores_the_lag  invariant State::standby_waits_for_the_lag
model sole_settlement::traces  ok in only 0 states
inductive stage_ledger::any_size  proved 154 obligations
inductive stage_ledger::any_size~DropsUncounted  refused State::end preserves State::no_hash_is_lost
chart worker_loop/WorkerLoop  ok
chart worker_loop/known_limit_full_list_blocks_the_queue  liveness GoodJobsSettle
driver queue_standby::go_queue_server  works  ok in 300 runs, 6 of 7 actions
    never State::stop: the server of this test is never stopped
driver queue_standby::bug_short_lag  waits  diverges
trace sole_settlement/split::traces  matches all 6 lines
trace sole_settlement/split::traces_split_a_single_torrent  invariant State::no_torrent_lost at line 4
trace sole_settlement/split~persisted::traces  diverges at line 6
generated worker_loop  passed 60 tests, seed 20261223
    reached a flush, and a stop; a job settles
    reached the list is full
test worker_pg::worker_loop::an_altered_run_is_refused  ok

[another job]
generated classification  passed 20000 tests, seed 20261223
"""

SPOCK_CHECK = """\
{"spec":"spec/queue_standby.spock","model":"standby","outcome":{"kind":"ok"},"distinct":35019,"seconds":3.4,"expected":"ok","passed":true}
{"spec":"spec/queue_standby.spock","model":"bug_standby_ignores_the_lag","outcome":{"kind":"invariant","name":"State::standby_waits_for_the_lag"},"distinct":21,"seconds":0.1,"expected":"invariant(State::standby_waits_for_the_lag)","passed":true}
{"spec":"spec/sole_settlement.spock","model":"traces","outcome":{"kind":"ok"},"distinct":0,"seconds":0.1,"expected":"ok","passed":true}
"""
SPOCK_PROVE = """\
{"spec":"spec/stage_ledger.spock","model":"any_size","outcome":{"kind":"proved"},"obligations":154,"proved":154,"failed":0,"unknown":0,"seconds":68.3,"expected":"ok","passed":true}
"""
SPOCK_PROVE_FLAWED = """\
{"spec":"/tmp/x/stage_ledger.spock","model":"any_size","outcome":{"kind":"failed"},"obligations":154,"proved":153,"failed":1,"unknown":0,"seconds":54.0,"failures":[{"label":"State::end preserves State::no_hash_is_lost"}]}
"""
SPOCK_TEST = """[
{"spec":"spec/queue_standby.spock","name":"go_queue_server","entry":"spec/drive-go-queue.sh","passed":true,"expected":"ok","actual":"ok","seeds_run":300,"failed_seed":null,"seconds":20.1,"actions_covered":6,"actions_total":7,"missing_actions":["State::stop"]},
{"spec":"spec/queue_standby.spock","name":"bug_short_lag","entry":"spec/drive-go-queue.sh","passed":true,"expected":"diverges","actual":"diverges","seeds_run":1,"failed_seed":0,"original_steps":35,"shrunk_steps":21,"seconds":2.2,"actions_covered":7,"actions_total":7,"missing_actions":[]}
]"""
EVERYSTATE = '{"status":"ok","generated":113018,"distinct":28758,"queue":0,"depth":33}'
# It does not name the property that failed.
EVERYSTATE_LIVENESS = '{"status":"liveness","generated":733,"distinct":248,"queue":0,"depth":18}'
TRACE = '{"outcome":{"kind":"matches"},"matched":6}'
TRACE_BROKEN = '{"outcome":{"kind":"invariant","name":"State::no_torrent_lost","line":4},"matched":3}'
TRACE_ALTERED = '{"outcome":{"kind":"diverges","line":6},"matched":5}'
EPHYRA = '{"name":"worker_loop","status":"Passed","seed":20261223,"tests":60,"labels":{"a flush, and a stop":3,"a job settles":58,"the list is full":9},"failure":null}\n'


def ephyra_failed(message):
    """What `bitmagnet-campaign` writes: the reason, and below it the smallest case."""
    failure = {"kind": "Error", "iteration": 7, "message": message}
    return json.dumps({"name": "worker_loop", "status": "Failed", "seed": 20261223, "tests": 7,
                       "labels": {"a job settles": 7}, "failure": failure}) + "\n"


WORKER_PG = """
running 2 tests
test a_sole_worker_splits_a_job_the_loader_refuses_whole ... ok
test worker_loop::an_altered_run_is_refused ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 274.67s
"""


@contextlib.contextmanager
def spock_that_says(report, code):
    with tempfile.TemporaryDirectory() as scratch:
        spock = Path(scratch) / "spock"
        spock.write_text(f"#!/bin/sh\necho '{report.strip()}'\nexit {code}\n")
        spock.chmod(0o755)
        with mock.patch.object(campaigns, "SPOCK", spock):
            yield


def reports():
    return {
        "check": SPOCK_CHECK,
        "prove": SPOCK_PROVE,
        "prove flawed": SPOCK_PROVE_FLAWED,
        "test": SPOCK_TEST,
        "chart": EVERYSTATE,
        "chart liveness": EVERYSTATE_LIVENESS,
        "trace": TRACE,
        "trace broken": TRACE_BROKEN,
        "trace altered": TRACE_ALTERED,
        "ephyra": EPHYRA,
        "worker_pg": WORKER_PG,
    }


def verdict(reports, wanted=LIST):
    """The exit code and the output of `campaigns.py verdict` for a job that got these reports."""

    def results():
        yield from campaigns.from_spock_check(reports["check"] + reports["prove"])
        yield campaigns.from_spock_prove(json.loads(reports["prove flawed"]), "DropsUncounted")
        yield from campaigns.from_everystate("worker_loop/WorkerLoop", ["A", "B"], reports["chart"])
        limit = "worker_loop/known_limit_full_list_blocks_the_queue"
        yield from campaigns.from_everystate(limit, ["GoodJobsSettle"], reports["chart liveness"])
        for name, report in (
            ("split::traces", "trace"),
            ("split::traces_split_a_single_torrent", "trace broken"),
            ("split~persisted::traces", "trace altered"),
        ):
            yield from campaigns.from_spock_trace(f"sole_settlement/{name}", reports[report])
        yield from campaigns.from_spock_test(reports["test"])

    with tempfile.TemporaryDirectory() as scratch:
        listed = Path(scratch) / "campaigns.txt"
        listed.write_text(wanted)
        kept = Path(scratch) / "kept"
        (kept / "tests").mkdir(parents=True)
        saved, broken = campaigns.collect(results())
        (kept / "all.json").write_text(json.dumps({"results": saved, "broken": broken}))
        if reports["ephyra"] is not None:
            (kept / "ephyra").mkdir()
            (kept / "ephyra" / "worker_pg.jsonl").write_text(reports["ephyra"])
        (kept / "tests" / "worker_pg.txt").write_text(reports["worker_pg"])
        with (mock.patch.multiple(campaigns, LIST=listed, of_no_job=lambda: []),
              contextlib.redirect_stdout(io.StringIO()) as printed):
            code = campaigns.verdict("job", kept)
        return code, printed.getvalue()


# What is wrong, the report it is in, the text there, what it says instead, the exit code, and a
# line that the job must print.
CASES = [
    ("a driver is gone", "test", SPOCK_TEST, SPOCK_TEST.replace("go_queue_server", "other"), 2,
     "DID NOT RUN driver queue_standby::go_queue_server, which must end with `ok in 300 runs, 6 of 7 actions`"),
    ("a driver is new", "test", "go_queue_server", "batch_worker", 2,
     "campaigns.txt, under [job], with `waits` instead if it uses less than half a processor:\n"
     "driver queue_standby::batch_worker  works  ok in 300 runs, 6 of 7 actions\n    never State::stop: WHY"),
    ("a driver took fewer seeds", "test", '"seeds_run":300', '"seeds_run":1', 1,
     "WRONG END   driver queue_standby::go_queue_server: `ok in 1 runs, 6 of 7 actions`, not "
     "`ok in 300 runs, 6 of 7 actions`"),
    ("a driver ran zero seeds", "test", '"seeds_run":300', '"seeds_run":0', 2,
     "NO VERDICT  driver queue_standby::go_queue_server: error: `ok` in 0 runs"),
    ("a broken driver failed before a step", "test", '"failed_seed":0,"original_steps":35,"shrunk_steps":21,"seconds":2.2,"actions_covered":7',
     '"failed_seed":0,"seconds":2.2,"actions_covered":0', 2,
     "NO VERDICT  driver queue_standby::bug_short_lag: error: `diverges` with 0 of 7 actions. The line has to "
     "say where, such as `diverges at State::init in FIELD`"),
    ("a driver takes no step", "test", '"actions_covered":6,"actions_total":7,"missing_actions":["State::stop"]',
     '"actions_covered":0,"actions_total":7,"missing_actions":["State::stop"]', 2,
     "NO VERDICT  driver queue_standby::go_queue_server: error: `ok` with 0 of 7 actions"),
    ("a driver takes a step less", "test", '"actions_covered":6,"actions_total":7,"missing_actions":["State::stop"]',
     '"actions_covered":5,"actions_total":7,"missing_actions":["State::stop","State::claim"]', 1,
     "`ok in 300 runs, 5 of 7 actions`, not `ok in 300 runs, 6 of 7 actions`; the run has `never State::claim`, "
     "and its line has not"),
    ("a driver misses another step", "test", '"missing_actions":["State::stop"]', '"missing_actions":["State::claim"]', 1,
     "WRONG END   driver queue_standby::go_queue_server: its line has `never State::stop`, and the run has not; "
     "the run has `never State::claim`, and its line has not"),
    ("a driver died", "test", '"passed":true,"expected":"diverges","actual":"diverges"',
     '"passed":false,"detail":"driver exited before responding","expected":"diverges","actual":"error"', 2,
     "NO VERDICT  driver queue_standby::bug_short_lag: error, but its `expect` is diverges: "
     "driver exited before responding"),
    ("spock test was killed", "test", SPOCK_TEST, "", 2, "NO VERDICT  a report could not be read: JSONDecodeError"),
    ("a new driver fails", "test", '"name":"bug_short_lag","entry":"spec/drive-go-queue.sh","passed":true,"expected":"diverges","actual":"diverges"',
     '"name":"new","entry":"spec/drive-go-queue.sh","passed":false,"detail":"why","expected":"ok","actual":"diverges"', 2,
     "NO LINE     driver queue_standby::new: `diverges, but its `expect` is ok: why`"),
    ("a model is gone", "check", SPOCK_CHECK.splitlines(True)[1], "", 2,
     "DID NOT RUN model queue_standby::bug_standby_ignores_the_lag"),
    ("a model breaks another rule", "check", '"name":"State::standby_waits_for_the_lag"',
     '"name":"State::other"', 1, "`invariant State::other`, not `invariant State::standby_waits"),
    ("a model explores next to nothing", "check", '"distinct":35019', '"distinct":1', 1,
     "model queue_standby::standby: `ok in only 1 states`, not `ok`"),
    ("a model does not compile", "check", '{"kind":"ok"},"distinct":0,"seconds":0.1,"expected":"ok","passed":true',
     '{"kind":"error","message":"no such field"},"distinct":0,"seconds":0.1,"expected":null,"passed":false', 2,
     "NO VERDICT  model sole_settlement::traces: error no such field"),
    ("a proof has less to show", "prove", '"obligations":154,"proved":154', '"obligations":2,"proved":2', 1,
     "inductive stage_ledger::any_size: `proved 2 obligations`, not `proved 154 obligations`"),
    ("a proof has nothing to show", "prove", '"obligations":154,"proved":154', '"obligations":0,"proved":0', 2,
     "NO VERDICT  inductive stage_ledger::any_size: error proved, 0 of 0 obligations have no answer"),
    ("a proof fails", "prove", SPOCK_PROVE, SPOCK_PROVE_FLAWED.replace('"seconds"', '"passed":false,"expected":"ok","seconds"'), 1,
     "`refused State::end preserves State::no_hash_is_lost, but its `expect` is ok`, not `proved 154"),
    ("a proof ran out of time", "prove", '{"kind":"proved"},"obligations":154,"proved":154,"failed":0,"unknown":0',
     '{"kind":"unknown"},"obligations":154,"proved":150,"failed":0,"unknown":4', 2,
     "NO VERDICT  inductive stage_ledger::any_size: error unknown, 4 of 154 obligations have no answer"),
    ("a flaw does not break its proof", "prove flawed", SPOCK_PROVE_FLAWED, SPOCK_PROVE, 1,
     "inductive stage_ledger::any_size~DropsUncounted: `proved 154 obligations`, not `refused State::end"),
    ("a flaw breaks another rule", "prove flawed", "State::no_hash_is_lost", "State::the_limit_holds", 1,
     "`refused State::end preserves State::the_limit_holds`, not `refused State::end preserves State::no_hash"),
    ("a chart breaks another property", "chart liveness", '"liveness"', '"liveness","name":"StopsWhenTold"', 1,
     "`liveness StopsWhenTold`, not `liveness GoodJobsSettle`"),
    ("a recording was cut short", "trace", '"matched":6', '"matched":1', 1,
     "trace sole_settlement/split::traces: `matches all 1 lines`, not `matches all 6 lines`"),
    ("a recording is malformed", "trace", '{"kind":"matches"}',
     '{"kind":"error","message":"expected a JSON object on each line"}', 2,
     "NO VERDICT  trace sole_settlement/split::traces: error expected a JSON object on each line"),
    ("a broken model refuses for another reason", "trace broken",
     '{"kind":"invariant","name":"State::no_torrent_lost","line":4}', '{"kind":"diverges","line":2}', 1,
     "`diverges at line 2`, not `invariant State::no_torrent_lost at line 4`"),
    ("an altered recording is refused too early", "trace altered", '"line":6', '"line":2', 1,
     "`diverges at line 2`, not `diverges at line 6`"),
    ("an altered recording is accepted", "trace altered", TRACE_ALTERED, TRACE, 1,
     "`matches all 6 lines`, not `diverges at line 6`"),
    ("Ephyra generated nothing", "ephyra", '"tests":60', '"tests":0', 1,
     "generated worker_loop: `passed 0 tests, seed 20261223`, not `passed 60 tests, seed 20261223`"),
    ("Ephyra had another seed", "ephyra", '"seed":20261223', '"seed":7', 1,
     "generated worker_loop: `passed 60 tests, seed 7`, not `passed 60 tests, seed 20261223`"),
    ("Ephyra did not get to a label", "ephyra", '"a flush, and a stop":3,', "", 1,
     "WRONG END   generated worker_loop: its line has `reached a flush, and a stop`, and the run has not"),
    ("Ephyra label has count zero", "ephyra", '"a flush, and a stop":3', '"a flush, and a stop":0', 1,
     "WRONG END   generated worker_loop: its line has `reached a flush, and a stop`, and the run has not"),
    ("Ephyra labels all have count zero", "ephyra",
     '"labels":{"a flush, and a stop":3,"a job settles":58,"the list is full":9}',
     '"labels":{"a flush, and a stop":0,"a job settles":0,"the list is full":0}', 2,
     "NO VERDICT  generated worker_loop: error: passed 60 tests, seed 20261223, and says no label"),
    ("Ephyra got to nothing", "ephyra", '"labels":{"a flush, and a stop":3,"a job settles":58,"the list is full":9}',
     '"labels":{}', 2, "NO VERDICT  generated worker_loop: error: passed 60 tests, seed 20261223, and says no label"),
    ("Ephyra got to something new", "ephyra", '"the list is full":9', '"the list is full":9,"a retry":1', 1,
     "WRONG END   generated worker_loop: the run has `reached a retry`, and its line has not"),
    ("a label does not fit into the list", "ephyra", '"the list is full":9', '"the list; is full":9', 2,
     "NO VERDICT  generated worker_loop: error: the list can't have ['the list; is full'], of a run that passed 60 tests"),
    ("Ephyra ran out of time", "ephyra", '"status":"Passed","seed":20261223,"tests":60', '"status":"TimedOut","seed":20261223,"tests":53', 2,
     "NO VERDICT  generated worker_loop: error TimedOut after 53 tests"),
    ("Ephyra found a failure", "ephyra", EPHYRA, ephyra_failed("it hangs\n[3, 4]; # and so on"), 1,
     "WRONG END   generated worker_loop: `failed 7 tests, seed 20261223`, not `passed 60 tests, seed 20261223`; "
     "its line has `reached a flush, and a stop; a job settles; the list is full`, and the run has not; "
     "the run has `because it hangs`, and its line has not"),
    ("Ephyra found a failure without a message", "ephyra", EPHYRA, ephyra_failed(None), 2,
     "NO VERDICT  generated worker_loop: error: failed 7 tests, seed 20261223, and says no reason"),
    ("Ephyra found a failure with an odd reason", "ephyra", EPHYRA, ephyra_failed("it; hangs\n"), 2,
     "error: the list can't have ['it; hangs'], of a run that failed 7 tests"),
    ("Ephyra ran twice", "ephyra", EPHYRA, EPHYRA * 2, 2, "RAN TWICE   generated worker_loop"),
    ("Ephyra never ran", "ephyra", EPHYRA, None, 2, "DID NOT RUN generated worker_loop"),
    ("the filter matched nothing", "worker_pg", WORKER_PG, "running 0 tests\n", 2,
     "DID NOT RUN test worker_pg::worker_loop::an_altered_run_is_refused"),
    ("a test was skipped", "worker_pg", "is_refused ... ok", "is_refused ... ignored", 1,
     "`ignored`, not `ok`"),
    ("a test beside a listed one is new", "worker_pg", "test a_sole_worker_splits",
     "test worker_loop::splits", 2, "test worker_pg::worker_loop::splits_a_job"),
]


def crates_with(package, lock):
    """The crates that Cargo gives a package to, under whatever name, and also if only their tests need it."""
    return {crate["name"] for crate in tomllib.loads(lock)["package"]
            if package in {needed.split()[0] for needed in crate.get("dependencies", [])}}


class Together:
    """Drivers that go on until `enough` of them run at the same time. If they went on for a length of time, a busy
    machine could begin the last one after the first has ended. Without enough they end after ten seconds."""

    def __init__(self, enough):
        self.enough, self.seen, self.running = enough, [], set()
        self.changed, self.ends = threading.Condition(), time.monotonic() + 10

    def drive(self, name):
        with self.changed:
            self.running.add(name)
            self.seen.append(frozenset(self.running))
            self.changed.notify_all()
            self.changed.wait_for(lambda: any(map(self.enough, self.seen)), max(0, self.ends - time.monotonic()))
        time.sleep(0.02)  # One too many would come now.
        with self.changed:
            self.running.remove(name)


def only_late_if(stands_still):
    """campaigns.py, where only a command that stands still reaches its limit. Each other has a minute, because a busy
    machine can take longer for it than the short limit of a test."""
    within = campaigns.within

    def patient(seconds, command, **around):
        return within(seconds if stands_still(list(map(str, command)), around) else 60, command, **around)

    return mock.patch.object(campaigns, "within", patient)


class GeneratedCampaigns(unittest.TestCase):
    def test_only_one_crate_can_run_them(self):
        """So each takes its labels from what the code did, and is made smaller for one reason."""
        lock = (campaigns.WORKSPACE / "Cargo.lock").read_text()
        self.assertEqual(crates_with("ephyra", lock), {"bitmagnet-campaign"}, "use bitmagnet_campaign::run")
        other = '[[package]]\nname = "other"\nversion = "0.1.0"\ndependencies = ["anyhow", "ephyra 0.0.1"]\n'
        self.assertEqual(crates_with("ephyra", lock + other), {"bitmagnet-campaign", "other"})


class Verdict(unittest.TestCase):
    maxDiff = None

    def test_the_reports_as_they_are(self):
        code, printed = verdict(reports())
        self.assertEqual(code, 0, printed)
        self.assertIn("Holds: 8\n", printed)
        self.assertIn("Refused, as it must be: 5\n", printed)
        self.assertIn("Known limits: 1\n  chart worker_loop/known_limit_", printed)
        self.assertNotIn("a_sole_worker_splits", printed)

    def test_one_thing_wrong(self):
        for name, report, old, new, want_code, want in CASES:
            with self.subTest(name):
                altered = reports()
                self.assertEqual(altered[report].count(old), 1)
                altered[report] = altered[report].replace(old, new) if new is not None else None
                code, printed = verdict(altered)
                self.assertIn(want, printed)
                self.assertEqual(code, want_code, printed)

    def test_a_job_without_a_section_runs_nothing_that_is_expected(self):
        code, printed = verdict(reports(), LIST.replace("[job]", "[renamed]"))
        self.assertEqual(code, 2)
        self.assertIn("NO LINE", printed)

    def test_somebody_asks_for_some_tests_by_hand(self):
        line = next(line for line in LIST.splitlines() if line.startswith("test "))
        more = LIST.replace(line, line + "\n" + line.replace("::", "::and_", 1))
        code, printed = verdict(reports(), more)
        self.assertEqual(code, 2, printed)
        self.assertIn("DID NOT RUN", printed)
        with mock.patch.dict(os.environ, {"ONLY_FOR": "bitmagnet-queue queue_standby"}):
            code, printed = verdict(reports(), more)
            self.assertEqual(code, 0, printed)
            self.assertNotIn("DID NOT RUN", printed)
            self.assertNotRegex(printed, r"(?m)^All ")
            self.assertRegex(printed, r"ran for bitmagnet-queue queue_standby ended as .* This is no verdict about job: 1 of")
            # What did run still has to end as its line says.
            for name, report, old, new, want_code, want in CASES:
                if new is not None and "DID NOT RUN" not in want:
                    with self.subTest(name):
                        altered = reports()
                        altered[report] = altered[report].replace(old, new)
                        code, printed = verdict(altered)
                        self.assertIn(want, printed)
                        self.assertEqual(code, want_code, printed)

    def test_a_manual_run_needs_a_test_or_driver_that_was_requested(self):
        for reports, passed, code in (
                ({}, "", 2),
                ({"helper": "starting"}, "", 2),
                ({"helper": "starting"}, "bitmagnet-db", 2),
                ({"helper": WORKER_PG}, "bitmagnet-queue", 0)):
            with self.subTest(passed, files=sorted(reports)), tempfile.TemporaryDirectory() as scratch:
                campaigns_txt, kept = Path(scratch, "campaigns.txt"), Path(scratch, "kept")
                campaigns_txt.write_text(LIST)
                (kept / "tests").mkdir(parents=True)
                (kept / "tests/server.test.txt").write_text("--- PASS: TestA (0.00s)\nPASS\n")
                for name, printed in reports.items():
                    (kept / f"tests/{name}.txt").write_text(printed)
                if passed:
                    (kept / "passed").mkdir()
                    (kept / "passed" / passed).touch()
                with (mock.patch.multiple(campaigns, LIST=campaigns_txt, of_no_job=lambda: []),
                      mock.patch.dict(os.environ, {"ONLY_FOR": "bitmagnet-queue"}),
                      contextlib.redirect_stdout(io.StringIO()) as printed):
                    self.assertEqual(campaigns.verdict("job", kept), code, printed.getvalue())
                self.assertEqual("nothing ran for bitmagnet-queue" in printed.getvalue(), code == 2)

    def test_selected_drivers_leave_their_results_with_the_tests_to_upload(self):
        drivers = list(campaigns.from_spock_test(SPOCK_TEST))
        wrong = [drivers[0], (drivers[1][0], "ok", "")]
        for requested, binary, ran, broken, code in (
                ("queue_standby", False, drivers, [], 0),
                ("queue_standby bitmagnet-queue", True, drivers, [], 0),
                ("bitmagnet-queue", True, [], [], 0),
                ("queue_standby", False, drivers[:1], [], 2),
                ("queue_standby bitmagnet-queue", True, [], [], 2),
                ("queue_standby", False, [], [], 2),
                ("queue_standby", False, wrong, [], 1),
                ("queue_standby", False, drivers, ["missing final report"], 2)):
            with (self.subTest(asked=requested, ran=ran, broken=broken), tempfile.TemporaryDirectory() as scratch,
                  mock.patch.dict(os.environ, {"ONLY_FOR": requested}), contextlib.redirect_stdout(io.StringIO()) as log):
                here = Path(scratch)
                listed = here / "campaigns.txt"
                listed.write_text(LIST)
                (here / "drivers.json").write_text(json.dumps({"results": ran, "broken": broken}))
                output = here / "tests"
                if binary:
                    (here / "passed").mkdir()
                    (here / "passed/bitmagnet-queue").touch()
                    output.mkdir()
                    (output / "worker_pg.txt").write_text(WORKER_PG)
                with mock.patch.multiple(campaigns, LIST=listed, of_no_job=lambda: []):
                    self.assertEqual(campaigns.verdict("job", here), code, log.getvalue())
                if binary:
                    self.assertEqual((output / "worker_pg.txt").read_text(), WORKER_PG)
                evidence = output / "drivers.json"
                if code == 0 and ran:
                    self.assertTrue(evidence.is_file(), "the upload must include the selected drivers")
                    self.assertEqual(json.loads(evidence.read_text()), list(map(list, drivers)))
                else:
                    self.assertFalse(evidence.exists())

    def test_other_commands_do_nothing_then(self):
        for command in campaigns.KINDS.keys() - {"drivers"}:
            with (self.subTest(command), mock.patch.dict(os.environ, {"ONLY_FOR": "bitmagnet-queue"}),
                  mock.patch.object(sys, "argv", ["campaigns.py", command]),
                  mock.patch.object(campaigns, "collect", side_effect=AssertionError("it ran")),
                  contextlib.redirect_stdout(io.StringIO()) as printed):
                self.assertEqual(campaigns.main(), 0)
                self.assertIn("Left out", printed.getvalue())

    def test_only_the_drivers_of_some_models(self):
        listed = [{"spec": f"{model}.spock", "name": "a", "seeds": 300, "entry": f"drive-{model}.sh"} for model in "st"]
        seen = []

        def run(_, command, *rest, **__):
            if "--list" in rest:
                return json.dumps(listed)
            seen.append(Path(rest[0]).stem)
            return json.dumps([json.loads(SPOCK_TEST)[0] | {"spec": rest[0], "name": "a"}])

        for asked, expected in (("", ["s", "t"]), ("t", ["t"]), ("bitmagnet-queue t", ["t"]), ("bitmagnet-queue", [])):
            seen.clear()
            with (self.subTest(asked), tempfile.TemporaryDirectory() as scratch,
                  mock.patch.dict(os.environ, {"ONLY_FOR": asked})):
                for model in "st":
                    Path(scratch, f"{model}.spock").write_text("test a {\n}\n")
                    Path(scratch, f"drive-{model}.sh").touch()
                Path(scratch, "campaigns.txt").write_text("[job]\n")
                with mock.patch.multiple(campaigns, SPEC=Path(scratch), LIST=Path(scratch, "campaigns.txt"), run=run,
                                         version=lambda _: ()):
                    _, broken = campaigns.collect(campaigns.drivers())
                self.assertEqual((sorted(seen), broken), (expected, []))

    def test_only_user_changes_needs_its_final_reports(self):
        names = ["search_route", "user_changes"]
        listed = [{"spec": f"{name}.spock", "name": "a", "seeds": 300, "entry": f"drive-{name}.sh"}
                  for name in names]
        ways = ("Mutations", "Endpoints", "PutsBack")

        def marker(way):
            return f"user_changes {way} ok\n".encode()

        def run(_, command, *args, **__):
            if "--list" in args:
                return json.dumps(listed)
            name = Path(args[0]).stem
            seen.append(name)
            if name == "user_changes":
                for way in ways:
                    if way != bad or replacement is not None:
                        report(way).write_bytes(replacement if way == bad else marker(way))
            return json.dumps([json.loads(SPOCK_TEST)[0] | {"spec": args[0], "name": "a"}])

        variants = [(None, None)]
        for way in ways:
            other = next(name for name in ways if name != way)
            wrong = (None, b" \n", b"\xff", marker(way)[:-1], marker(way) + b"x", marker(other))
            variants += [(way, data) for data in wrong]
        for asked, selected in (("", names), (" \t ", names), ("user_changes", ["user_changes"]),
                                ("bitmagnet-api\tuser_changes", ["user_changes"]),
                                ("search_route", ["search_route"]), ("bitmagnet-api", []),
                                ("user_changes_more", [])):
            for bad, replacement in variants if "user_changes" in selected else [(None, None)]:
                with self.subTest(asked=asked, bad=bad, data=replacement), tempfile.TemporaryDirectory() as scratch:
                    here = Path(scratch)
                    seen = []
                    files = here / "campaigns.txt"
                    files.write_text("[search-service-pg]\ntool spock  0.18.0\n")
                    env = {"ONLY_FOR": asked, "GITHUB_JOB": "search-service-pg",
                           "SPOCK_DRIVE_HAPPENED": str(here / "seen")}

                    def report(way):
                        return here / f"seen.{way}"

                    if bad:
                        report(bad).write_bytes(marker(bad))  # A valid report, but from an earlier run.
                    with (mock.patch.dict(os.environ, env), contextlib.redirect_stdout(io.StringIO()),
                          mock.patch.multiple(campaigns, SPEC=here, LIST=files, run=run, version=lambda _: ())):
                        _, broken = campaigns.collect(campaigns.drivers())
                    self.assertEqual(sorted(seen), selected)
                    if bad:
                        self.assertEqual(len(broken), 1)
                        self.assertIn(report(bad).name, broken[0])
                    else:
                        self.assertEqual(broken, [])

    def test_a_missing_model_cannot_waive_the_reports(self):
        with tempfile.TemporaryDirectory() as scratch, contextlib.redirect_stdout(io.StringIO()):
            here = Path(scratch)
            files = here / "campaigns.txt"
            files.write_text("[search-service-pg]\ntool spock  0.18.0\n")
            for base, why in (("", "SPOCK_DRIVE_HAPPENED"), (str(here / "seen"), "seen.PutsBack")):
                env = {"ONLY_FOR": "bitmagnet-api user_changes", "GITHUB_JOB": "search-service-pg",
                       "SPOCK_DRIVE_HAPPENED": base}
                with (self.subTest(base=base), mock.patch.dict(os.environ, env),
                      mock.patch.multiple(campaigns, SPEC=here, LIST=files, run=lambda *_: "[]", version=lambda _: ())):
                    _, broken = campaigns.collect(campaigns.drivers())
                    self.assertEqual(len(broken), 1)
                    self.assertIn(why, broken[0])

    def test_the_service_workflow_leaves_the_report_check_to_the_driver_runner(self):
        workflow = (campaigns.SPEC.parents[3] / ".github/workflows/rust.yml").read_text()
        job = workflow.split("\n  search-service-pg:\n")[1]
        step = job.split("SPOCK_DRIVE_HAPPENED: ", 1)[1].split("\n      - ", 1)[0]
        commands = [line.strip() for line in step.splitlines() if line.strip() and not line.lstrip().startswith("#")]
        self.assertEqual(commands, [
            "${{ runner.temp }}/changes-happened", "run: docs/dev/rust-rewrite/spec/campaigns.py drivers"])

    def test_a_missing_tool_is_no_verdict(self):
        results, broken = campaigns.collect(campaigns.version("/nonexistent/spock"))
        self.assertEqual((results, len(broken)), ([], 1))
        self.assertIn("did not start", broken[0])

    def test_a_job_does_not_start_without_its_tools(self):
        with tempfile.TemporaryDirectory() as scratch:
            campaigns_txt = Path(scratch) / "campaigns.txt"
            campaigns_txt.write_text(LIST)
            for name in ("spock", "everystate", "jq"):
                (Path(scratch) / name).write_text("#!/bin/sh\n")
                (Path(scratch) / name).chmod(0o755)
            with (mock.patch.object(campaigns, "LIST", campaigns_txt),
                  mock.patch.dict(os.environ, {"PATH": scratch, "GITHUB_JOB": "job"})):
                self.assertEqual(
                    campaigns.absent("job"),
                    ["z3 is missing, which the `inductive` lines of job need"])
                with self.assertRaises(SystemExit) as ended, contextlib.redirect_stderr(io.StringIO()):
                    campaigns.start(Path(scratch) / "kept")
                self.assertEqual(ended.exception.code, 2)
                self.assertFalse((Path(scratch) / "kept").exists())
                self.assertEqual(campaigns.absent("another job"), [])
                (Path(scratch) / "z3").symlink_to("spock")
                self.assertEqual(campaigns.absent("job"), [])
                (Path(scratch) / "everystate").unlink()
                self.assertIn("everystate is missing", campaigns.absent("job")[0])

    def test_the_version_of_a_tool(self):
        for said, line in (("spock 0.18.0", ("tool spock", "0.18.0", "")),
                           ("Z3 version 4.8.12 - 64 bit", ("tool z3", "4.8.12", ""))):
            with spock_that_says(said, 0):
                self.assertEqual(list(campaigns.version(campaigns.SPOCK)), [line])
        with spock_that_says("no idea", 0), self.assertRaises(campaigns.NoVerdict):
            list(campaigns.version(campaigns.SPOCK))

    def test_an_altered_recording_is_one_field_away(self):
        lines = ['{"state":{"a":1,"b":1}}', '{"action":"x","state":{"a":1,"b":2}}']
        with tempfile.TemporaryDirectory() as scratch:
            recorded = Path(scratch) / "run.jsonl"
            recorded.write_text("\n".join(lines))
            altered = campaigns.undone(recorded, "b").splitlines()
            self.assertEqual([json.loads(line)["state"]["b"] for line in altered], [1, 1])
            with self.assertRaises(campaigns.NoVerdict):
                campaigns.undone(recorded, "a")

    def test_a_comment_begins_after_a_space(self):
        part = "refused State::end preserves State::the_limit_holds#2"
        text = f"# models\n[job]\nmodel s::a  ok # in a minute\n\ninductive s::a~Bad  {part}\n"
        self.assertEqual(campaigns.sections(text), {"job": {"model s::a": "ok", "inductive s::a~Bad": part}})

    def test_a_flaw_goes_into_its_own_model_only(self):
        spec = "model a {\n    x;\n    const FLAWS = {};\n}\n\nmodel b {\n    const FLAWS = {};\n}\n"
        self.assertEqual(campaigns.flawed(spec, "b", "Bad"),
                         spec.replace("model b {\n    const FLAWS = {}", "model b {\n    const FLAWS = {Bad}"))
        for missing in "c", "x":
            with self.assertRaises(campaigns.NoVerdict):
                campaigns.flawed(spec, missing, "Bad")
        with self.assertRaises(campaigns.NoVerdict):
            campaigns.flawed("model a {\n    ..b;\n}\n\n" + spec.partition("\n\n")[2], "a", "Bad")

    def test_a_flawed_proof_is_a_verdict_whichever_rule_it_breaks(self):
        # Spock has an exit code for an invariant, and another for a rule about steps.
        for code in 12, 13:
            with self.subTest(code), spock_that_says(SPOCK_PROVE_FLAWED, code):
                name, ended, _ = campaigns.flawed_proof("stage_ledger::any_size~DropsUncounted")
                self.assertEqual(name, "inductive stage_ledger::any_size~DropsUncounted")
                self.assertEqual(ended, "refused State::end preserves State::no_hash_is_lost")

    def test_the_solver_gets_more_time_only_if_it_was_too_slow(self):
        proved = SPOCK_PROVE.strip()
        slow = (proved.replace('"proved":154', '"proved":153').replace('"unknown":0', '"unknown":1')
                .replace('{"kind":"proved"}', '{"kind":"failed"}'))
        for first, then, want in [
            (slow, proved, proved),
            (slow, slow, slow),
            (proved, slow, proved),
            (SPOCK_PROVE_FLAWED.strip(), proved, SPOCK_PROVE_FLAWED.strip()),
            (SPOCK_CHECK.splitlines()[0], proved, SPOCK_CHECK.splitlines()[0]),
        ]:
            log = io.StringIO()
            with self.subTest(first=first, then=then), spock_that_says(then, 0), \
                    contextlib.redirect_stderr(log):
                self.assertEqual(campaigns.answered(first), want)
                self.assertEqual("no answer for 1 of 154 steps" in log.getvalue(), first == slow)

    def test_every_proof_is_tried_with_a_flaw(self):
        lines = {line for line in campaigns.expected("inductive")}
        for line in lines:
            if "~" not in line:
                self.assertTrue(any(other.startswith(f"{line}~") for other in lines), line)

    def test_every_model_for_recorded_runs_needs_a_line(self):
        names = [line.removeprefix("trace ") for line in campaigns.expected("trace")]
        self.assertEqual(campaigns.unused(names), [])
        control = "::traces_split_a_single_torrent"
        names = [name for name in names if not name.endswith(control)]
        self.assertEqual(campaigns.unused(names), [f"sole_settlement{control}"])

    def test_a_new_recording_is_read_with_the_model_of_its_kind(self):
        for run, model in ("new", "traces"), ("commits-new", "commits"):
            name = campaigns.its_model(Path("sole_settlement") / f"{run}.jsonl")
            self.assertEqual(name, f"sole_settlement/{run}::{model}")

    def test_the_tests_of_cargo_and_of_go(self):
        rust = "test a ... ok\ntest b - should panic ... ok\ntest m::c ... FAILED\n"
        self.assertEqual(list(campaigns.from_test_binary("reader", rust)), [
            ("test reader::a", "ok", ""), ("test reader::b", "ok", ""),
            ("test reader::m::c", "FAILED", "")])
        go = "--- PASS: TestA (0.1s)\n    --- PASS: TestA/one (0.1s)\n--- SKIP: TestB (0.00s)\n"
        self.assertEqual(list(campaigns.from_test_binary("importer.test", go)), [
            ("test importer.test::TestA", "ok", ""), ("test importer.test::TestB", "skipped", "")])

    def test_a_driver_without_a_report_does_not_hide_the_others(self):
        passes = json.loads(SPOCK_TEST)[0] | {"spec": "s.spock"}
        listed = [{"spec": "s.spock", "name": name, "seeds": 300, "entry": "drive-a.sh"} for name in ("b", "a")]
        with tempfile.TemporaryDirectory() as scratch:
            spock = Path(scratch) / "spock"
            spock.write_text(f"""#!/bin/sh
case "$*" in
  --version) echo 'spock 0.18.0' ;;
  *--list*) echo '{json.dumps(listed)}' ;;
  *"--test a "*) echo '{json.dumps([passes | {"name": "a"}])}' ;;
  *) exit 150 ;;
esac
""")
            spock.chmod(0o755)
            (Path(scratch) / "drive-b.sh").touch()
            with mock.patch.multiple(campaigns, SPEC=Path(scratch), SPOCK=spock):
                results, broken = campaigns.collect(campaigns.drivers())
        self.assertEqual([result[:2] for result in results], [
            ("tool spock", "0.18.0"), ("driver s::a", "ok in 300 runs, 6 of 7 actions\nnever State::stop")])
        self.assertIn("no `test` block starts drive-b.sh; ", broken[0])
        self.assertIn("s.spock --test b --json` gave no report (exit 150)", broken[0])

    def test_the_place_at_which_a_driver_leaves_its_model(self):
        """With what spock 0.18.0 says."""
        for detail, where in (
            ("error: no behavior of m matches line 2 of t#seed=0\n"
             "the spec's State::up(2) gives n = 2, and the line says n = 1", ("State::up", "n")),
            ("error: no behavior of m matches line 12 of t#seed=0\nthe spec's State::up(2) differs from the line:\n"
             "  n: the line says 3, the spec gives 2\n  m: the line says 4, the spec gives 0", ("State::up", "n")),
            ("error: no behavior of m matches line 7 of t#seed=0\nthe spec's State::up(1) isn't enabled",
             ("State::up", None)),
            ("error: no behavior of m matches line 1 of t#seed=0\n"
             "the spec's State::init gives n = 0, and the line says n = 3", ("State::init", "n")),
            ("driver refused `State::down`([]) which is enabled in every candidate model state", ("State::down", None)),
            ('error: invariant State::few is violated at line 6 of t#seed=0\n --> t#seed=0:6:1\n  |\n'
             '6 | {"action":"State::down","state":{"m":3,"n":1}}', ("State::down", None)),
            ("driver step error on `State::down`: the database is gone", (None, None)),
            ("driver exited before responding", (None, None)),
        ):
            with self.subTest(detail):
                self.assertEqual(campaigns.place(detail), where)

    def test_a_line_can_say_where_a_driver_leaves_its_model(self):
        spec = """test good {
    model = m;
}

test waits {
    ..good;
    expect = refused_enabled;
}

test other {
    ..good;
    expect = diverges;
}

test same {
    ..waits;
    model = n;
}
"""
        ends = {"waits": "refused_enabled at State::commit", "same": "refused_enabled at State::commit", "other": "diverges at State::commit in contents",
                "good": "ok in 300 runs, 6 of 7 actions\nnever State::stop"}
        details = {"waits": 'driver refused `State::commit`(["b"]) which is enabled in every candidate model state',
                   "other": "no behavior of m matches line 3\n  the spec's State::commit(a) gives contents = {}, "
                            "running = {}, and the line says contents = {Unknown}, running = {1}"}
        details["same"] = details["waits"]
        started = []

        def drive(ends, details):
            def run(_, command, *rest, **__):
                if "--list" in rest:
                    expected = {"good": "ok", "waits": "refused_enabled", "other": "diverges", "same": "refused_enabled"}
                    return json.dumps([{"spec": str(file), "name": name, "seeds": 300,
                                        "entry": "docs/drive-a.sh", "expect": end}
                                       for name, end in expected.items()])
                text, name = Path(rest[0]).read_text(), rest[2]
                block = text.split(f"test {name} {{")[1].split("}")[0]
                started.append((name, Path(rest[0]) == file, rest[4:], text.count("expect"), "expect" in block))
                report = json.loads(SPOCK_TEST)[0] | {"spec": rest[0], "name": name}
                if name in details:
                    kind = "diverges" if name == "other" else "refused_enabled"
                    report |= {"passed": False, "actual": kind, "detail": details[name], "failed_seed": 299}
                return json.dumps([report])

            with tempfile.TemporaryDirectory() as scratch:
                file, lines = Path(scratch) / "s.spock", Path(scratch) / "campaigns.txt"
                file.write_text(spec)
                lines.write_text("[job]\n" + "".join(
                    campaigns.as_listed(f"driver s::{name}", end, "works").replace("WHY", "it can't") + "\n"
                    for name, end in ends.items()))
                with mock.patch.multiple(campaigns, SPEC=Path(scratch), LIST=lines, run=run,
                                         version=lambda _: ()):
                    results, broken = campaigns.collect(campaigns.drivers())
                self.assertEqual(sorted(os.listdir(scratch)), ["campaigns.txt", "s.spock"])
                for _, end, shown in results:
                    self.assertEqual(", run 300 of 300, " in shown, not end.startswith("ok"), shown)
            return {name.removeprefix("driver s::"): end for name, end, _ in results}, broken

        self.assertEqual(drive(ends, details), (ends, []))
        script = "--entry-bin", f"docs/drive-a.sh={campaigns.WORKSPACE.parent}/docs/drive-a.sh"
        self.assertEqual(sorted(started), [
            ("good", True, (), 2, False), ("other", False, script, 1, False),
            ("same", False, script, 3, True), ("waits", False, script, 1, False)])

        elsewhere = details | {"waits": details["waits"].replace("commit", "write"),
                               "other": details["other"].replace("contents", "tagged")}
        results, _ = drive(ends, elsewhere)
        self.assertEqual((results["waits"], results["other"]),
                         ("refused_enabled at State::write", "diverges at State::commit in tagged"))
        fits, _ = drive(ends, {})
        self.assertEqual((fits["waits"], fits["other"]), (ends["good"],) * 2)
        _, broken = drive(ends, details | {"other": "it was the weather"})
        self.assertIn("spock does not say where: it was the weather", broken[0])
        _, broken = drive(ends | {"waits": "diverges at State::commit"}, details)
        self.assertIn("the test waits does not say `expect = diverges;`", broken[0])
        _, broken = drive(ends | {"same": "diverges at State::commit"}, details)
        self.assertIn("the test same does not say `expect = diverges;`", broken[0])
        # One without a line says where as well, so the line to add has it.
        for omitted in "other", "same":
            without = {name: end for name, end in ends.items() if name != omitted}
            self.assertEqual(drive(without, details), (ends, []))

    def test_a_driver_line_has_to_say_where_the_driver_leaves_its_model(self):
        for end in "diverges", "refused_enabled":
            text = f"[job]\ndriver s::a  works  {end} at State::up\ndriver s::new  waits  {end}\n"
            with tempfile.TemporaryDirectory() as scratch:
                lines = Path(scratch) / "campaigns.txt"
                lines.write_text(text)
                with mock.patch.object(campaigns, "LIST", lines), self.assertRaises(campaigns.NoVerdict) as error:
                    campaigns.time_of_drivers()
            why = str(error.exception).splitlines()
            self.assertIn("campaigns.txt has to say of each driver that leaves its model where it does.", why[0])
            self.assertEqual(why[1:], [f"driver s::new  waits  {end}"])

    def test_a_driver_says_itself_how_often_it_offers_what_its_path_refuses(self):
        spec = """model whole {
    init = State::init;
    next = State::next;
}

model larger {
    ..whole;
    const SIZE = 3;
}

model to_the_end {
    ..larger;
    next = State::to_the_end;
}

model to_a_later_end {
    ..to_the_end;
    const SIZE = 4;
}

test worker {
    model = whole;
    mode = drive;
    disabled_every = 10;
}

test larger_worker {
    ..worker;
    model = larger;
}

test ends {
    ..larger_worker;
    model = to_the_end;
}

test ends_later {
    ..ends;
    model = to_a_later_end;
}
"""
        def wrong(before="", after=""):
            self.assertIn(before, spec)
            return [re.match(r"the test (\w+) takes `disabled_every = 10` over from worker,", line)[1]
                    for line in campaigns.refused_elsewhere(spec.replace(before, after, 1))]

        self.assertEqual(wrong(), ["ends", "ends_later"])
        for number in 0, 10:
            says = f"    model = to_the_end;\n    disabled_every = {number};\n"
            self.assertEqual(wrong("    model = to_the_end;\n", says), [])
            # What a comment says is no number.
            self.assertEqual(wrong("    model = to_the_end;\n", says.replace("disabled", "// disabled")),
                             ["ends", "ends_later"])
        # No such step is offered if nobody asks for it, and only to a driver.
        self.assertEqual(wrong("    disabled_every = 10;\n"), [])
        self.assertEqual(wrong("mode = drive", "mode = dst"), [])
        with self.assertRaisesRegex(campaigns.NoVerdict, "there is no `larger` that says `next`"):
            wrong("model larger {", "model another {")

        with tempfile.TemporaryDirectory() as scratch:
            (Path(scratch) / "s.spock").write_text(spec)
            with (mock.patch.multiple(campaigns, SPEC=Path(scratch), run=mock.DEFAULT) as fakes,
                  self.assertRaisesRegex(campaigns.NoVerdict, "s: the test ends takes .* So say it in ends: 0 ")):
                list(campaigns.drivers())
        fakes["run"].assert_not_called()

    def test_our_drivers_say_it(self):
        self.assertEqual([why for file in sorted(campaigns.SPEC.glob("*.spock"))
                          for why in campaigns.refused_elsewhere(file.read_text())], [])

    def test_a_driver_that_can_not_work_refuses_nothing(self):
        """With what spock 0.18.0 says of a driver without its database, of a script that ends at once, of
        one that ends at the first step, of a program that is not there, and of one that supports no step.
        Whether the line says where or not."""
        for actual, detail in (
            ("error", "driver reset error: connection refused"),
            ("error", "driver exited before responding"),
            ("error", "driver step error on `State::take`: connection refused"),
            ("error", "failed to spawn driver `drive-a.sh`: No such file or directory (os error 2)"),
            ("coverage", "coverage gate failed (missing actions: [State::take, State::give]); use "
                         "`coverage = partial;` to opt out"),
        ):
            for expected in "refused_enabled", "diverges":
                report = json.loads(SPOCK_TEST)[1] | {
                    "actual": actual, "expected": expected, "passed": False, "detail": detail, "seeds_run": 1,
                    "actions_covered": 0, "missing_actions": ["State::take", "State::give"], "failed_seed": 0}
                for placed in None, "driver s::bug":
                    with self.subTest(detail, expected=expected, placed=placed):
                        [(_, ended, _)] = campaigns.from_spock_test(json.dumps([report]), placed, 300)
                        self.assertTrue(ended.startswith("error"), ended)

    def test_a_driver_that_takes_no_step_needs_a_place(self):
        """In its first state, or at the first step that it refuses."""
        start = ("error: no behavior of two matches line 1 of t#seed=0\n"
                 "the spec's State::init gives free = 2, and the line says free = 3")
        refuses = "driver refused `State::take`([]) which is enabled in every candidate model state"
        for actual, detail, ends in (("diverges", start, "diverges at State::init in free"),
                                     ("refused_enabled", refuses, "refused_enabled at State::take")):
            report = json.loads(SPOCK_TEST)[1] | {
                "actual": actual, "expected": actual, "passed": True, "detail": detail, "seeds_run": 1,
                "actions_covered": 0, "missing_actions": ["State::take"], "failed_seed": 0}
            [(_, ended, _)] = campaigns.from_spock_test(json.dumps([report]))
            self.assertTrue(ended.startswith(f"error: `{actual}` with 0 of 7 actions. The line has to say"), ended)
            placed = "driver queue_standby::bug_short_lag"
            failed = report | {"expected": "ok", "passed": False}
            [(_, ended, _)] = campaigns.from_spock_test(json.dumps([failed]), placed, 300)
            self.assertEqual(ended, ends)
            # Without any actions the initial state can still disagree, but no step can be enabled.
            empty = json.dumps([failed | {"actions_total": 0, "missing_actions": []}])
            if actual == "diverges":
                [(_, ended, _)] = campaigns.from_spock_test(empty, placed, 300)
                self.assertEqual(ended, ends)
            else:
                with self.subTest(actual=actual, total=0), self.assertRaisesRegex(
                        campaigns.NoVerdict, "no failing run of this test"):
                    list(campaigns.from_spock_test(empty, placed, 300))
            for change in ({"spec": "other.spock"}, {"name": "other"}, {"expected": actual},
                           {"passed": True}, {"failed_seed": None}, {"failed_seed": False}, {"failed_seed": ""},
                           {"failed_seed": -1}, {"failed_seed": 300}, {"seeds_run": 0}, {"seeds_run": 301},
                           {"seeds_run": True},
                           {"seeds_run": 1.5}, {"actions_covered": -1}, {"actions_covered": 8},
                           {"actions_total": True}, {"actions_covered": []}):
                with self.subTest(actual=actual, change=change), self.assertRaisesRegex(
                        campaigns.NoVerdict, "no failing run of this test"):
                    list(campaigns.from_spock_test(json.dumps([failed | change]), placed, 300))

    def test_what_a_line_says_below(self):
        text = """[job]
driver s::a  works  ok in 3 runs, 2 of 4 actions   # said by the model
    never S::x, S::y: nobody asks for it: ever
generated g  passed 3 tests, seed 5
    # The common ones.
    reached b, and c; a #1

    reached d
model m  ok
"""
        expected = [("job", "driver s::a", "ok in 3 runs, 2 of 4 actions\nnever S::x\nnever S::y", "works"),
                    ("job", "generated g", "passed 3 tests, seed 5\nreached a\nreached b, and c\nreached d", None),
                    ("job", "model m", "ok", None)]
        self.assertEqual(list(campaigns.entries(text)), expected)
        # What it prints for the list is read as the same.
        printed = "[job]\n" + "\n".join(campaigns.as_listed(*entry[1:]) for entry in expected)
        self.assertEqual(list(campaigns.entries(printed)), expected)
        for wrong, why in (("driver s::a  works  ok\n    never S::x", "why does the driver never get there"),
                           ("driver s::a  works  ok\n    never S::x: ", "why does the driver never get there"),
                           ("generated g  passed 3 tests\n    a label", "begins with never, reached or because"),
                           ("    reached a label", "without a campaign above it")):
            with self.subTest(wrong), self.assertRaisesRegex(campaigns.NoVerdict, why):
                list(campaigns.entries(f"[job]\n{wrong}\n"))
        with self.assertRaisesRegex(campaigns.NoVerdict, "without a campaign above it"):
            list(campaigns.entries("[a]\nmodel m  ok\n[b]\n    reached a label\n"))

    def test_a_line_without_labels_or_a_reason_is_no_way_around_them(self):
        line = "generated worker_loop  passed 60 tests, seed 20261223"
        labels = "\n    reached a flush, and a stop; a job settles\n    reached the list is full"
        self.assertIn(line + labels, LIST)
        no_labels = EPHYRA.replace('"labels":{"a flush, and a stop":3,"a job settles":58,"the list is full":9}', '"labels":{}')
        self.assertNotEqual(no_labels, EPHYRA)
        for ran, ended, missing in ((no_labels, "passed 60 tests", "label"),
                                    (ephyra_failed(None), "failed 7 tests", "reason"),
                                    (ephyra_failed(""), "failed 7 tests", "reason")):
            with self.subTest(ended, ran=ran):
                wanted = LIST.replace(line + labels, line.replace("passed 60 tests", ended))
                code, printed = verdict(reports() | {"ephyra": ran}, wanted)
                self.assertEqual(code, 2, printed)
                self.assertIn(f"NO VERDICT  generated worker_loop: error: {ended}, seed 20261223, "
                              f"and says no {missing}", printed)

    def test_no_generated_job_is_left_out_of_the_replay(self):
        """`job_parity` says of a job whether Spock replayed it, or why not. Today it replays each."""
        source = campaigns.WORKSPACE / "crates/bitmagnet-live-parity/tests/job_parity/settlement.rs"
        reason = re.search(r'FARES_OTHERWISE: &str = "([^"]+)"', source.read_text())[1]
        name = "generated job_parity"
        wanted = campaigns.expected("generated")[name]
        self.assertNotIn(reason, wanted)
        ran = "\n".join([wanted, f"reached {reason}"])
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            self.assertEqual(campaigns.compare("test-pg", {name: wanted}, [(name, ran, "")]), 1)
        self.assertIn(f"WRONG END   {name}: the run has `reached {reason}`, and its line has not", printed.getvalue())

    def test_drivers_that_are_refused_only_late_are_shown(self):
        """And nothing fails for it."""
        runs = {"first": (1, 3), "early": (15, 150), "late": (41, 150), "bug_last": (150, 150), "fits": (150, 150)}
        fits = "ok in 150 runs, 6 of 7 actions\n    never State::stop: nobody stops it"
        leaves = "diverges at State::up in n"
        lines = "".join(f"driver s::{name}  works  {fits if name == 'fits' else leaves}\n" for name in runs)

        def run(_, command, *rest, **__):
            if "--list" in rest:
                return json.dumps([{"spec": "s.spock", "name": name, "seeds": seeds, "entry": "drive-a.sh"}
                                   for name, (_, seeds) in runs.items()])
            name = rest[2]
            report = json.loads(SPOCK_TEST)[name != "fits"] | {"spec": "s.spock", "name": name}
            if name != "fits":
                report |= {"expected": "ok", "passed": False, "failed_seed": runs[name][0] - 1, "detail":
                           "no behavior of m matches line 2 of t\nthe spec's State::up(2) gives n = 2, and the line says n = 1"}
            return json.dumps([report | {"seeds_run": runs[name][0]}])

        with tempfile.TemporaryDirectory() as scratch:
            (Path(scratch) / "campaigns.txt").write_text("[job]\n" + lines)
            (Path(scratch) / "s.spock").write_text("".join(
                f"test {name} {{\n    expect = diverges;\n}}\n" for name in runs))
            with (mock.patch.multiple(campaigns, SPEC=Path(scratch), LIST=Path(scratch) / "campaigns.txt", run=run,
                                      version=lambda _: ()), contextlib.redirect_stdout(io.StringIO()) as printed):
                results, broken = campaigns.collect(campaigns.drivers())
                self.assertEqual(campaigns.compare("job", campaigns.expected("driver"), results, broken), 0)
        printed = printed.getvalue()
        self.assertIn("  driver s::early  diverges at State::up in n  (7 of 7 actions, run 15 of 150, 21 steps, 2 s)\n", printed)
        self.assertIn("Refused only late: 2. ", printed)
        self.assertEqual(printed.split("nothing fails for it.\n")[1].split("\n")[:3],
                         ["  driver s::late  run 41 of 150", "  driver s::bug_last  run 150 of 150",
                          "All 5 ran, and ended as campaigns.txt says."])

    def test_few_drivers_run_at_once_if_they_depend_on_real_time(self):
        for script in campaigns.REAL_TIME:
            self.assertTrue((campaigns.SPEC / script).exists(), script)
        entries = ["drive-go-queue.sh", "drive-queue-worker.sh", "drive-a.sh", "drive-b.sh"]
        listed = [{"spec": "s.spock", "name": f"n{number}", "seeds": 300, "entry": entries[number % 4]}
                  for number in range(24)]
        passes = json.loads(SPOCK_TEST)[0] | {"spec": "s.spock"}

        def in_real_time(names):
            return sum(entries[int(name[1:]) % 4] in campaigns.REAL_TIME for name in names)

        drivers = Together(lambda names: (in_real_time(names), len(names)) == (campaigns.REAL_TIME_AT_ONCE, 8))

        def run(_, command, *rest, **__):
            if "--list" in rest:
                return json.dumps(listed)
            drivers.drive(rest[2])
            return json.dumps([passes | {"name": rest[2]}])

        with (tempfile.TemporaryDirectory() as scratch,
              mock.patch.multiple(campaigns, SPEC=Path(scratch), run=run, version=lambda _: ()),
              mock.patch.object(os, "sched_getaffinity", lambda _: range(8))):
            results, broken = campaigns.collect(campaigns.drivers())
        self.assertEqual(broken, [])
        self.assertEqual([name for name, *_ in results], [f"driver s::n{n}" for n in range(24)])
        self.assertEqual((max(map(in_real_time, drivers.seen)), max(map(len, drivers.seen))),
                         (campaigns.REAL_TIME_AT_ONCE, 8))

    def drive(self, text, names, enough=lambda _: True):
        """Runs drivers with this list on 4 processors, see `Together`: (what `drivers` gave, which ones ran whenever
        one began)."""
        listed = [{"spec": "s.spock", "name": name, "seeds": 300, "entry": "drive-a.sh"} for name in names]
        passes = json.loads(SPOCK_TEST)[0] | {"spec": "s.spock"}
        drivers = Together(enough)

        def run(_, command, *rest, **__):
            if "--list" in rest:
                return json.dumps(listed)
            drivers.drive(rest[2])
            return json.dumps([passes | {"name": rest[2]}])

        with tempfile.TemporaryDirectory() as scratch:
            lines = Path(scratch) / "campaigns.txt"
            lines.write_text(text)
            with (mock.patch.multiple(campaigns, SPEC=Path(scratch), LIST=lines, run=run,
                                      version=lambda _: ()),
                  mock.patch.object(os, "sched_getaffinity", lambda _: range(4)),
                  mock.patch.dict(os.environ, GITHUB_JOB="job")):
                return campaigns.collect(campaigns.drivers()), drivers.seen

    def test_two_drivers_that_wait_run_beside_those_that_work(self):
        works, waits = [f"work{n}" for n in range(8)], [f"wait{n}" for n in range(8)]
        text = "[job]\n" + "".join(f"driver s::{name}  {'works' if name in works else 'waits'}  ok in 300 runs\n"
                                   for name in works + waits)

        def kinds(names):
            return len(names & set(works)), len(names & set(waits))

        (results, broken), seen = self.drive(text, works + waits, lambda names: kinds(names) == (4, 2))
        self.assertEqual((len(results), broken), (16, []))
        at_once = set(map(kinds, seen))
        self.assertIn((4, 2), at_once)
        self.assertEqual({(work, wait) for work, wait in at_once if work > 4 or work + wait > 6}, set())
        self.assertEqual({(work, wait) for work, wait in at_once if work == 4 and wait > 2}, set())

    def test_who_has_no_more_work_helps_with_those_that_wait(self):
        waits = [f"wait{n}" for n in range(6)]
        text = "[job]\n" + "".join(f"driver s::{name}  waits  ok in 300 runs\n" for name in waits)
        (results, broken), seen = self.drive(text, waits, lambda names: len(names) == 6)
        self.assertEqual((len(results), broken), (6, []))
        self.assertIn(set(waits), seen)

    def test_a_driver_line_has_to_say_whether_it_works_or_waits(self):
        text = "[job]\ndriver s::a  works  ok in 300 runs\ndriver s::new  ok in 300 runs\n"
        (results, (why,)), seen = self.drive(text, ["a", "new"])
        self.assertEqual((results, seen), ([], []))
        self.assertIn("campaigns.txt has to say of each driver whether it works or waits.", why)
        self.assertEqual(why.splitlines()[1:], ["driver s::new  works  ok in 300 runs"])
        # The job says so before it builds anything.
        with tempfile.TemporaryDirectory() as scratch:
            lines = Path(scratch) / "campaigns.txt"
            lines.write_text(text)
            with (mock.patch.multiple(campaigns, LIST=lines, absent=lambda _: []),
                  mock.patch.dict(os.environ, GITHUB_JOB="job"),
                  self.assertRaises(SystemExit) as ended,
                  contextlib.redirect_stderr(io.StringIO()) as printed):
                campaigns.start(Path(scratch) / "kept")
            self.assertEqual(ended.exception.code, 2)
            self.assertIn("driver s::new  works  ok in 300 runs", printed.getvalue())
            self.assertFalse((Path(scratch) / "kept").exists())

    def test_a_driver_that_stands_still_is_ended_and_named(self):
        listed = json.dumps([{"spec": "s.spock", "name": name, "seeds": 300, "entry": "drive-a.sh"}
                             for name in ("stands", "goes_on")])
        passes = json.dumps([json.loads(SPOCK_TEST)[0] | {"spec": "s.spock", "name": "goes_on"}])
        with tempfile.TemporaryDirectory() as scratch:
            scratch = Path(scratch)
            (scratch / "campaigns.txt").write_text(
                "[job]\ndriver s::stands  works  ok in 300 runs\ndriver s::goes_on  works  ok in 300 runs\n")
            (scratch / "spock").write_text(f"""#!/bin/sh
case "$*" in
  --version) echo spock 0.18.0 ;;
  *--list*) echo '{listed}' ;;
  *goes_on*) echo '{passes}' ;;
  *) trap 'touch "{scratch}/cleaned"; exit' TERM
     # What it starts has the same output, and doesn't listen.
     (trap '' TERM; exec sleep 60) & echo $! >"{scratch}/child"; wait ;;
esac
""")
            (scratch / "spock").chmod(0o755)
            began = time.monotonic()
            with (only_late_if(lambda command, _: "stands" in command),
                  mock.patch.multiple(campaigns, SPEC=scratch, LIST=scratch / "campaigns.txt", SPOCK=scratch / "spock",
                                      DRIVER_MINUTES=0.05, PATIENCE=1)):
                results, broken = campaigns.collect(campaigns.drivers())
            self.assertLess(time.monotonic() - began, 40)
            self.assertEqual([name for name, *_ in results], ["tool spock", "driver s::goes_on"])
            self.assertEqual(len(broken), 1, broken)
            self.assertIn("test s.spock --test stands --json` stood still: it still ran after 0.05 minutes", broken[0])
            self.assertTrue((scratch / "cleaned").exists())
            self.assertTrue(self.has_ended(scratch / "child"))

    def test_what_a_stopped_script_has_started_ends_too(self):
        for sent in (signal.SIGTERM, signal.SIGINT):
            with self.subTest(sent=sent), tempfile.TemporaryDirectory() as scratch:
                child = Path(scratch) / "child"
                (Path(scratch) / "spock").write_text(f"#!/bin/sh\nsleep 60 & echo $! >'{child}'; wait\n")
                (Path(scratch) / "spock").chmod(0o755)
                script = subprocess.Popen([campaigns.SPEC / "campaigns.py", "models"],
                                          env=os.environ | {"SPOCK": f"{scratch}/spock"})
                while not child.exists() or not child.read_text().strip():
                    self.assertIsNone(script.poll(), "it has ended without starting anything")
                    time.sleep(0.05)
                script.send_signal(sent)
                self.assertEqual(script.wait(timeout=30), 128 + sent)
                self.assertTrue(self.has_ended(child))

    def has_ended(self, file):
        for _ in range(100):
            # One that has ended is still there until somebody has asked for its exit code. In a container
            # often nobody does, so that counts as not ended.
            if not Path(f"/proc/{int(file.read_text())}").exists():
                return True
            time.sleep(0.05)
        return False

    def test_go_keeps_the_flags_of_the_workflow(self):
        for flags, kept in (({}, ""), ({"GOFLAGS": "-timeout=5m -v"}, " -timeout=5m -v")):
            with (tempfile.TemporaryDirectory() as scratch,
                  mock.patch.dict(os.environ, {"GITHUB_JOB": "none", **flags}),
                  contextlib.redirect_stdout(io.StringIO()) as printed):
                if not flags:
                    os.environ.pop("GOFLAGS", None)
                campaigns.start(Path(scratch) / "kept")
            self.assertIn(f"GOFLAGS=-exec={campaigns.SPEC / 'ran.sh'}{kept}\n", printed.getvalue())

    def test_everything_is_compiled_before_the_first_driver(self):
        scripts = sorted(campaigns.SPEC.glob("drive-*.sh"))
        with_cargo = [script for script in scripts if "cargo test" in script.read_text()]
        self.assertGreater(len(with_cargo), 10)
        self.assertEqual([script for script in scripts if campaigns.cargo_builds(script)],
                         with_cargo)

        did = []
        passes = json.loads(SPOCK_TEST)[0] | {"spec": "s.spock"}
        builds = {"a": "cargo test -p x --test y --no-run \\", "b": "cargo test -p x --lib --no-run |",
                  "c": "(cd x && cargo test -p x --test y --no-run)", "d": "# Cargo: cargo\ngo test -c",
                  "e": "cargo build -p x", "of-another-job": "cargo test -p z --lib --no-run"}

        def run(_, command, *rest, **__):
            if "--list" in rest:
                return json.dumps([{"spec": "s.spock", "name": name, "seeds": 300, "entry": f"drive-{name}.sh"}
                                   for name in builds])
            did.append("drives")
            return json.dumps([passes | {"name": rest[2]}])

        def cargo(command, **_):
            did.append(" ".join(command))
            if "--lib" in command:
                raise subprocess.CalledProcessError(101, command)

        with tempfile.TemporaryDirectory() as scratch:
            for name, build in builds.items():
                (Path(scratch) / f"drive-{name}.sh").write_text(f"{build}\n")
            lines = Path(scratch) / "campaigns.txt"
            lines.write_text("[one]\ndriver s::a  works  ok\n[two]\n"
                             "driver s::of-another-job  works  ok\n")
            with (mock.patch.multiple(campaigns, SPEC=Path(scratch), LIST=lines, run=run,
                                      version=lambda _: ()),
                  mock.patch.object(subprocess, "run", cargo),
                  mock.patch.dict(os.environ, GITHUB_JOB="one")):
                results, broken = campaigns.collect(campaigns.drivers())
        self.assertEqual(did, ["cargo test -p x --lib --no-run", "cargo test -p x --test y --no-run",
                               *["drives"] * 5])
        self.assertEqual(len(results), 5)
        self.assertIn("drive-e.sh calls cargo in another way", broken[0])
        self.assertIn("`cargo test -p x --lib --no-run` failed", broken[0])

    def test_a_job_runs_its_own_drivers_and_those_of_nobody(self):
        listed = [{"spec": "s.spock", "name": name, "seeds": 300, "entry": "drive-a.sh"} for name in "abc"]
        passes = json.loads(SPOCK_TEST)[0] | {"spec": "s.spock"}
        with tempfile.TemporaryDirectory() as scratch:
            spock, lines = Path(scratch) / "spock", Path(scratch) / "campaigns.txt"
            lines.write_text("[one]\ndriver s::a  works  ok in 300 runs\n"
                             "[two]\ndriver s::b  waits  ok in 300 runs\n")
            spock.write_text(f"""#!/bin/sh
case "$*" in
  --version) echo 'spock 0.18.0' ;;
  *--list*) echo '{json.dumps(listed)}' ;;
  *) echo '{json.dumps([passes])}' | sed "s/go_queue_server/$4/" ;;
esac
""")
            spock.chmod(0o755)
            for job, ran in ("one", "ac"), ("two", "bc"), ("other", "abc"), ("", "abc"):
                with (mock.patch.multiple(campaigns, SPEC=Path(scratch), LIST=lines, SPOCK=spock),
                      mock.patch.dict(os.environ, GITHUB_JOB=job)):
                    results, _ = campaigns.collect(campaigns.drivers())
                self.assertEqual([name for name, *_ in results[1:]],
                                 [f"driver s::{name}" for name in ran])

    def test_each_section_belongs_to_a_job_that_compares_it(self):
        self.assertEqual(campaigns.of_no_job(), [])
        with tempfile.TemporaryDirectory() as scratch:
            scratch = Path(scratch)
            (scratch / "rust.yml").write_text(
                "jobs:\n  one:\n    steps:\n      - run: spec/campaigns.py verdict\n"
                "  two:\n    steps:\n      - run: spec/campaigns.py start x\n")
            (scratch / "list").write_text(
                "[one]\nmodel a::a  ok\n[two]\nmodel b::b  ok\n[three]\nmodel c::c  ok\n")
            with mock.patch.multiple(campaigns, WORKFLOWS=scratch, LIST=scratch / "list"):
                self.assertEqual(campaigns.of_no_job(), ["two", "three"])
                printed = io.StringIO()
                with contextlib.redirect_stdout(printed):
                    code = campaigns.verdict("one", scratch)
        self.assertEqual(code, 2)
        self.assertIn("NO VERDICT  [three] in list: no job of this name", printed.getvalue())

    def test_a_job_may_come_more_than_once(self):
        first, second = "generated worker_loop  passed 60 tests", "model a::b  ok"
        jobs = campaigns.sections(f"[job]\n{first}\n[other]\n{first}\n[job]\n{second}\n")
        self.assertEqual(list(jobs["job"]), ["generated worker_loop", "model a::b"])
        with self.assertRaises(campaigns.NoVerdict):
            campaigns.sections(f"[job]\n{first}\n[other]\n[job]\n{first}\n")

    def test_a_line_taken_out_or_changed_shows(self):
        def git(*command):
            identity = ("-c", "user.name=t", "-c", "user.email=t@example.com")
            subprocess.run(["git", *identity, *command], cwd=scratch, check=True)

        with tempfile.TemporaryDirectory() as scratch:
            listed = Path(scratch) / "campaigns.txt"
            git("init", "-q")
            moved = "generated classification  passed 20000 tests, seed 20261223\n"
            self.assertIn(moved, LIST)
            now = LIST.replace("model sole", "# ").replace("in 300 runs", "in 1 runs")
            now = now.replace("a job settles", "a job ends")
            now = now.replace(moved, "") + moved
            for text in LIST, now:
                listed.write_text(text)
                git("add", ".")
                git("commit", "-q", "-m", "a list")
            with (mock.patch.multiple(campaigns, SPEC=Path(scratch), LIST=listed),
                  contextlib.redirect_stdout(io.StringIO()) as printed):
                campaigns.no_longer_expected()
        self.assertEqual(printed.getvalue().splitlines(), [
            "::warning::job no longer expects: model sole_settlement::traces  ok in only 0 states",
            "::warning::job no longer expects: driver queue_standby::go_queue_server  ok in 300 runs, 6 of 7 actions",
            "::warning::job no longer expects: generated worker_loop  reached a job settles",
        ])


class Everywhere(unittest.TestCase):
    """The check that no ignored test is left out of CI."""

    LISTED = "test persist_pg::saves\ntest backfill::tests::indexes\n"
    RAN = {"test-pg/persist_pg": "test saves ... ok\ntest other ... ok\n",
           "test-search/backfill": "test tests::indexes ... ok\n",
           # A plain run of the same binary says that it ignored the test.
           "live/persist_pg": "test saves ... ignored, needs PostgreSQL\n"}

    def judge(self, listed, ran):
        with tempfile.TemporaryDirectory() as scratch:
            for name, text in {"test/ignored": listed, **ran}.items():
                if text is not None:
                    file = Path(scratch) / f"{name}.txt"
                    file.parent.mkdir(parents=True, exist_ok=True)
                    file.write_text(text)
            with contextlib.redirect_stdout(io.StringIO()) as printed:
                return campaigns.everywhere(Path(scratch)), printed.getvalue()

    def test_each_ran(self):
        self.assertEqual(self.judge(self.LISTED, self.RAN),
                         (0, "Each of the 2 ignored tests passed in a job.\n"))

    def test_one_is_left_out(self):
        for what, changed in (
            ("its job is gone", {"test-search/backfill": None}),
            ("the filter misses it", {"test-search/backfill": "test tests::other ... ok\n"}),
            ("it failed", {"test-search/backfill": "test tests::indexes ... FAILED\n"}),
            ("it was ignored there", {"test-search/backfill": "test tests::indexes ... ignored\n"}),
            ("a test of that name ran in another binary",
             {"test-search/backfill": None, "test-search/other": "test tests::indexes ... ok\n"}),
        ):
            with self.subTest(what):
                code, printed = self.judge(self.LISTED, self.RAN | changed)
                self.assertEqual(code, 2)
                self.assertIn("RAN NOWHERE test backfill::tests::indexes:", printed)
                self.assertNotIn("persist_pg", printed)

    def test_nothing_to_compare_with(self):
        for listed in (None, ""):
            with self.subTest(listed=listed):
                self.assertEqual(self.judge(listed, self.RAN)[0], 2)

    def test_two_tests_of_one_name(self):
        code, printed = self.judge(self.LISTED + "test persist_pg::saves\n", self.RAN)
        self.assertEqual(code, 2)
        self.assertIn("TWO TESTS   test persist_pg::saves:", printed)


class Theorems(unittest.TestCase):
    """What Theorems.lean prints, against lines for the job that builds the proofs."""

    WANTED = {"theorem Queue.ends": "propext, Quot.sound",
              "theorem Queue.known_limit_zero": "no axioms"}
    ENDS = '{"name":"Queue.ends","theorem":true,"replaced":false,"axioms":["propext","Quot.sound"]}\n'
    ZERO = '{"name":"Queue.known_limit_zero","theorem":true,"replaced":false,"axioms":[]}\n'

    def judge(self, text, wanted=WANTED):
        results, broken = campaigns.collect(campaigns.from_lean(text))
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            return campaigns.compare("lean", wanted, results, broken), printed.getvalue()

    def test_each_is_proven(self):
        code, printed = self.judge(self.ENDS + self.ZERO)
        self.assertEqual(code, 0, printed)
        self.assertIn("Holds: 1\n  theorem Queue.ends  propext, Quot.sound\n", printed)
        self.assertIn("Known limits: 1\n  theorem Queue.known_limit_zero  no axioms\n", printed)

    def test_one_thing_wrong(self):
        native = "Queue.ends._native.native_decide.ax_1"
        definition = self.ENDS.replace("ends", "handle").replace("true", "false")
        for what, text, want_code, want in (
            ("a theorem is gone", self.ZERO, 2, "DID NOT RUN theorem Queue.ends"),
            ("nothing was listed", "", 2, "DID NOT RUN theorem Queue.known_limit_zero"),
            ("a theorem is new", self.ENDS + self.ZERO + self.ZERO.replace("zero", "one"), 2,
             "under [lean]:\ntheorem Queue.known_limit_one  no axioms"),
            ("it needs another axiom", self.ENDS + self.ZERO.replace("[]", '["propext"]'), 1,
             "WRONG END   theorem Queue.known_limit_zero: `propext`, not `no axioms`"),
            ("a proof is left out", self.ENDS.replace("propext", "sorryAx") + self.ZERO, 2,
             "NO VERDICT  theorem Queue.ends: error: rests on sorryAx"),
            ("a proof trusts the compiler", self.ENDS.replace("propext", native) + self.ZERO, 2,
             f"error: rests on {native}"),
            ("a definition is left out",
             self.ENDS + self.ZERO + definition.replace("propext", "sorryAx"), 2,
             "NO VERDICT  definition Queue.handle: error: rests on sorryAx"),
            ("the program is another one",
             self.ENDS + self.ZERO + definition.replace('"replaced":false', '"replaced":true'), 2,
             "NO VERDICT  definition Queue.handle: error: the program runs other code"),
        ):
            with self.subTest(what):
                code, printed = self.judge(text)
                self.assertIn(want, printed)
                self.assertEqual(code, want_code, printed)

    def test_the_list_cannot_allow_an_axiom(self):
        code, _ = self.judge(self.ZERO.replace("[]", '["sorryAx"]'),
                             {"theorem Queue.known_limit_zero": "error: rests on sorryAx"})
        self.assertEqual(code, 2)


class Proofs(unittest.TestCase):
    """The same for bitmagnet-proofs, where only the promises have lines."""

    PROMISE = ('{"name":"tree.ends","module":"Tree.Promises","theorem":true,"replaced":false,'
               '"axioms":["propext"]}\n')
    REFINEMENT = PROMISE.replace("ends", "refines_spec").replace("Tree.Promises", "Tree.Refinement")
    LEMMA = PROMISE.replace("ends", "helps").replace("Tree.Promises", "Tree.Proof.Bits")
    CODE = LEMMA.replace("helps", "put").replace("Proof.Bits", "Translated").replace("true", "false")

    def judge(self, text, wanted=None):
        results, broken = campaigns.collect(campaigns.from_proofs(text))
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            wanted = {"proof tree.ends": "propext"} if wanted is None else wanted
            return campaigns.compare("proofs", wanted, results, broken), printed.getvalue()

    def test_only_a_promise_needs_a_line(self):
        code, printed = self.judge(self.PROMISE + self.LEMMA)
        self.assertEqual(code, 0, printed)
        self.assertIn("Holds: 1\n  proof tree.ends  propext\n", printed)

    def test_refinement_theorems_are_classified_and_checked(self):
        wanted = {"proof tree.ends": "propext", "refinement tree.refines_spec": "propext"}
        code, printed = self.judge(self.PROMISE + self.REFINEMENT + self.LEMMA, wanted=wanted)
        self.assertEqual(code, 0, printed)
        self.assertIn("Holds: 2\n  proof tree.ends  propext\n  refinement tree.refines_spec  propext\n", printed)
        code, printed = self.judge(self.PROMISE + self.REFINEMENT.replace("propext", "sorryAx"), wanted=wanted)
        self.assertEqual(code, 2, printed)
        self.assertIn("NO VERDICT  refinement tree.refines_spec: error: rests on sorryAx", printed)
        code, printed = self.judge(self.PROMISE + self.REFINEMENT, wanted={"proof tree.ends": "propext"})
        self.assertEqual(code, 2, printed)
        self.assertIn("under [proofs]:\nrefinement tree.refines_spec  propext", printed)

    def test_one_thing_wrong(self):
        for what, text, want in (
            ("a promise is gone", self.LEMMA, "DID NOT RUN proof tree.ends"),
            ("a promise is new", self.PROMISE + self.PROMISE.replace("ends", "starts"),
             "under [proofs]:\nproof tree.starts  propext"),
            ("a lemma is left out", self.PROMISE + self.LEMMA.replace("propext", "sorryAx"),
             "NO VERDICT  lemma tree.helps: error: rests on sorryAx"),
            ("a function has no translation", self.PROMISE + self.CODE.replace("propext", "tree.put"),
             "NO VERDICT  definition tree.put: error: rests on tree.put"),
        ):
            with self.subTest(what):
                code, printed = self.judge(text)
                self.assertIn(want, printed)
                self.assertEqual(code, 2, printed)

    def test_each_crate_is_read_by_itself(self):
        """Lean can't read two translations at once that each have a type of the same name."""
        def run(*command, cwd, **_):
            modules = command[command.index("--run") + 2:]
            if len({module.split(".")[0] for module in modules}) > 1:
                raise campaigns.NoVerdict("environment already contains 'instDiscriminantNextIsize'")
            lines = []
            for module in modules:
                if module.endswith(".Promises"):
                    lines.append(self.PROMISE.replace("Tree.Promises", module).replace("tree", module.split(".")[0]))
                elif module.endswith(".Refinement"):
                    lines.append(self.REFINEMENT.replace("Tree.Refinement", module).replace("tree", module.split(".")[0]))
            return "".join(lines)

        with tempfile.TemporaryDirectory() as scratch:
            proofs = Path(scratch)
            (proofs / "crates.txt").write_text("# crate folder\nour-tree Tree\nour-list List\n")
            for folder in ("Tree", "List"):
                (proofs / folder).mkdir()
                for name in ("Promises", "Spec", "Translated"):
                    (proofs / folder / f"{name}.lean").touch()
            (proofs / "Tree" / "Refinement.lean").touch()
            fake_compiler = mock.Mock(
                tag="v4.36.0-slean.1.31.0",
                lean_version="4.36.0",
                lake=proofs / "slean/bin/lake",
                env=lambda: {},
            )
            with (mock.patch.multiple(campaigns, PROOFS=proofs, run=run, verified_slean=lambda _: fake_compiler),
                  mock.patch.object(campaigns.subprocess, "run", return_value=mock.Mock(returncode=0))):
                found = list(campaigns.proofs())
        self.assertEqual([name for name, *_ in found], [
            "tool slean", "tool lean", "proof List.ends", "proof Tree.ends", "refinement Tree.refines_spec"])


class SleanToolchain(unittest.TestCase):
    """Authoritative slean pin verification: zero silent fallback to official Lean, ambient PATH, or elan."""

    def make_repo(self, scratch, *, tag="v4.36.0-slean.1.31.0", lean_version="4.36.0",
                  commit="40115ef1712df58f3b962a063e4c42a4870f2473",
                  include_release=True, release_overrides=None,
                  nested_lean_override=None, lake_outside_prefix=False,
                  lean_toolchain_override=None, proofs_toolchain_override=None):
        repo = scratch / "repo"
        (repo / "bitmagnet-lean").mkdir(parents=True)
        (repo / "bitmagnet-proofs").mkdir(parents=True)
        pin = {
            "compiler": "slean",
            "repo": "vjeux/slean",
            "tag": tag,
            "toolchain": f"vjeux/slean:{tag}",
            "lean_version": lean_version,
            "lean_toolchain": f"leanprover/lean4:v{lean_version}",
            "commit": commit,
            "archives": {
                "linux-x86_64": {
                    "file": f"slean-{tag.lstrip('v')}-linux.tar.zst",
                    "sha256": "0" * 64,
                    "platform": "linux",
                    "arch": "x86_64",
                }
            },
        }
        (repo / "bitmagnet-lean/slean-toolchain.json").write_text(json.dumps(pin))
        (repo / "bitmagnet-lean/lean-toolchain").write_text(
            (lean_toolchain_override or pin["lean_toolchain"]) + "\n")
        (repo / "bitmagnet-proofs/lean-toolchain").write_text(
            (proofs_toolchain_override or pin["lean_toolchain"]) + "\n")

        prefix = scratch / "slean-prefix"
        bin_dir = prefix / "bin"
        bin_dir.mkdir(parents=True)
        if include_release:
            release = {"tag": tag, "lean_version": lean_version, "commit": commit}
            if release_overrides:
                release.update(release_overrides)
            (prefix / "slean-release.json").write_text(json.dumps(release))

        lean_bin = bin_dir / "lean"
        lean_bin.write_text(
            "#!/bin/sh\n"
            f'case "$1" in\n'
            f'  --print-prefix) echo "{prefix}" ;;\n'
            f'  --short-version) echo "{lean_version}" ;;\n'
            f'  --version) echo "Lean (version {lean_version}, Release)" ;;\n'
            f'  *) exit 0 ;;\n'
            f'esac\n'
        )
        lean_bin.chmod(0o755)

        nested_dir = bin_dir
        if nested_lean_override is not None:
            other_dir = scratch / "other-lean/bin"
            other_dir.mkdir(parents=True)
            other_lean = other_dir / "lean"
            other_lean.write_text(lean_bin.read_text())
            other_lean.chmod(0o755)
            nested_dir = other_dir

        lake_script = (
            "#!/bin/sh\n"
            'if [ "$1" = "--version" ]; then\n'
            f'  echo "Lake version 5.0.0 (Lean version {lean_version})"\n'
            '  exit 0\n'
            'fi\n'
            'if [ "$1" = "env" ]; then\n'
            '  shift\n'
            f'  PATH="{nested_dir}:$PATH" exec "$@"\n'
            'fi\n'
            'exit 0\n'
        )
        if lake_outside_prefix:
            elan_dir = scratch / "elan/bin"
            elan_dir.mkdir(parents=True)
            lake_bin = elan_dir / "lake"
        else:
            lake_bin = bin_dir / "lake"
        lake_bin.write_text(lake_script)
        lake_bin.chmod(0o755)
        return repo, prefix, lake_bin

    def test_accepts_pinned_slean_and_pins_env(self):
        tc = campaigns.load_toolchain_module()
        with tempfile.TemporaryDirectory() as scratch:
            repo, prefix, lake_bin = self.make_repo(Path(scratch))
            with mock.patch.dict(os.environ, {"PATH": "/usr/bin:/bin"}, clear=True):
                verified = tc.verify(project=repo / "bitmagnet-lean", lake=lake_bin, root=repo)
            self.assertEqual(verified.tag, "v4.36.0-slean.1.31.0")
            self.assertEqual(verified.lean_version, "4.36.0")
            self.assertEqual(verified.prefix, prefix.resolve())
            env = verified.env({"PATH": "/usr/bin:/bin"})
            self.assertTrue(env["PATH"].startswith(str(prefix.resolve() / "bin") + os.pathsep))
            self.assertEqual(env["LAKE"], str(prefix.resolve() / "bin/lake"))
            self.assertEqual(env["LEAN"], str(prefix.resolve() / "bin/lean"))

    def test_rejects_official_lean_wrong_pin_and_fallbacks(self):
        tc = campaigns.load_toolchain_module()
        cases = [
            ("official Lean without slean-release.json", {"include_release": False}, "not slean"),
            ("wrong slean tag", {"release_overrides": {"tag": "v4.36.0-slean.1.10.0"}}, "wrong slean release"),
            ("wrong slean commit", {"release_overrides": {"commit": "deadbeef"}}, "wrong slean commit"),
            ("wrong Lean version", {"release_overrides": {"lean_version": "4.35.0"}}, "incompatible slean Lean"),
            ("nested lean mismatch (#591)", {"nested_lean_override": True}, "nested `lake env lean`"),
            ("elan proxy outside prefix", {"lake_outside_prefix": True}, "elan shims and ambient PATH"),
            ("drifted bitmagnet-lean/lean-toolchain", {"lean_toolchain_override": "leanprover/lean4:v4.35.0"},
             "bitmagnet-lean/lean-toolchain"),
            ("drifted bitmagnet-proofs/lean-toolchain", {"proofs_toolchain_override": "leanprover/lean4:v4.35.0"},
             "bitmagnet-proofs/lean-toolchain"),
        ]
        for label, kwargs, expected_msg in cases:
            with self.subTest(label), tempfile.TemporaryDirectory() as scratch:
                repo, _, lake_bin = self.make_repo(Path(scratch), **kwargs)
                with (mock.patch.dict(os.environ, {"PATH": "/usr/bin:/bin"}, clear=True),
                      self.assertRaises(tc.ToolchainError) as raised):
                    tc.verify(project=repo / "bitmagnet-lean", lake=lake_bin, root=repo)
                self.assertIn(expected_msg, str(raised.exception))

    def test_rejects_missing_lake_and_mismatched_slean_prefix(self):
        tc = campaigns.load_toolchain_module()
        with tempfile.TemporaryDirectory() as scratch:
            repo, _, lake_bin = self.make_repo(Path(scratch))
            with (mock.patch.dict(os.environ, {"PATH": "/usr/bin:/bin"}, clear=True),
                  self.assertRaises(tc.ToolchainError) as missing):
                tc.verify(project=repo / "bitmagnet-lean", lake="/nonexistent/lake", root=repo)
            self.assertIn("does not exist", str(missing.exception))
            with (mock.patch.dict(os.environ, {"PATH": "/usr/bin:/bin", "SLEAN_PREFIX": str(Path(scratch) / "other")},
                                  clear=True),
                  self.assertRaises(tc.ToolchainError) as mismatch):
                tc.verify(project=repo / "bitmagnet-lean", lake=lake_bin, root=repo)
            self.assertIn("SLEAN_PREFIX=", str(mismatch.exception))


class Harnesses(unittest.TestCase):
    """Kani's report, against lines for the job that runs Kani."""

    WANTED = {"tool kani": "0.69.0", "tool cbmc": "6.11.0",
              "harness bloom::proofs::cells": "2 covers",
              "harness bloom::proofs::entries": "1 covers, any_cell_of for bloom_index"}

    def judge(self, change=lambda report, cells: None, wanted=WANTED):
        def harness(name, covers, stubs):
            return {
                "name": f"proofs::{name}", "crate_name": "bloom",
                "attributes": {"stubs": stubs, "verified_stubs": []},
                "outcome": {"kind": "COMPLETED", "verdict": "SUCCESS"},
                "failed_properties": [], "resources": {"verification_time_s": 1.5},
                "checks": {"total": 40, "unreachable": ["alloc::free.assertion.1"]},
                "covers": {"total": covers, "unsatisfiable": [], "unreachable": [],
                           "undetermined": [],
                           "satisfied": [f"proofs::{name}.cover.{n}" for n in range(covers)]}}
        checks = ("memory_safety", "overflow", "unwinding", "undefined_function",
                  "assertion_reach_checks")
        report = {
            "run_state": "COMPLETE",
            "tools": {"kani": "0.69.0", "cbmc": "6.11.0 (cbmc-6.11.0)"},
            "configuration": {"checks": dict.fromkeys(checks, True) | {"prove_safety_only": False}},
            "harness_selection": {"requested_filters": []},
            "harnesses": [
                harness("cells", 2, []),
                harness("entries", 1, [{"original": "bloom::bloom_index",
                                        "replacement": "bloom::proofs::any_cell_of"}])]}
        change(report, report["harnesses"][0])
        results, broken = campaigns.collect(campaigns.from_kani(json.dumps(report)))
        with contextlib.redirect_stdout(io.StringIO()) as printed:
            return campaigns.compare("kani", wanted, results, broken), printed.getvalue()

    def test_each_is_proven(self):
        code, printed = self.judge()
        self.assertEqual(code, 0, printed)
        self.assertIn("  harness bloom::proofs::cells  2 covers  (40 checks, 2 s)\n", printed)

    def test_one_thing_wrong(self):
        def refuted(_, cells):
            cells["outcome"]["verdict"] = "FAILURE"
            cells["failed_properties"] = [{"description": "attempt to subtract with overflow"}]

        def lost_cover(_, cells):
            cells["covers"].update(total=1, satisfied=["proofs::cells.cover.0"])

        def no_cover(_, cells):
            cells["covers"].update(total=0, satisfied=[])

        def missed_cover(_, cells):
            cells["covers"].update(satisfied=["proofs::cells.cover.0"],
                                   unsatisfiable=["proofs::cells.cover.1"])

        for what, change, want_code, want in (
            ("a proof fails", refuted, 1,
             "WRONG END   harness bloom::proofs::cells: `refuted: attempt to subtract with overflow`"),
            ("the solver gave up", lambda _, cells: cells["outcome"].update(verdict="FAILURE"), 2,
             "cells: error: not every check has an answer"),
            ("a cover is gone", lost_cover, 1, "`1 covers`, not `2 covers`"),
            ("every cover is gone", no_cover, 2, "cells: error: it has no cover"),
            ("a cover is not reached", missed_cover, 2,
             "error: not every cover is reached: proofs::cells.cover.1"),
            ("its assertion is not reached",
             lambda _, cells: cells["checks"]["unreachable"].append("proofs::cells.assertion.1"), 2,
             "error: never reached: proofs::cells.assertion.1"),
            ("it ran out of time", lambda _, cells: cells.update(outcome={"kind": "TIMEOUT"}), 2,
             "cells: error: TIMEOUT"),
            ("a harness is gone", lambda report, _: report["harnesses"].pop(0), 2,
             "DID NOT RUN harness bloom::proofs::cells"),
            ("a harness replaces more", lambda _, cells: cells["attributes"]["stubs"].append(
                {"original": "bloom::get_cell", "replacement": "bloom::proofs::zero"}), 1,
             "`2 covers, zero for get_cell`, not `2 covers`"),
            ("a harness trusts a contract",
             lambda _, cells: cells["attributes"]["verified_stubs"].append("bloom::decrement"), 1,
             "`2 covers, by the contract of decrement`, not `2 covers`"),
            ("a check is off",
             lambda report, _: report["configuration"]["checks"].update(overflow=False), 2,
             "NO VERDICT  Kani ran without overflow"),
            ("a filter leaves proofs out",
             lambda report, _: report["harness_selection"].update(requested_filters=["cells"]), 2,
             "NO VERDICT  Kani ran only a part"),
            ("it was stopped", lambda report, _: report.update(run_state="INCOMPLETE"), 2,
             "NO VERDICT  Kani did not finish: INCOMPLETE"),
            ("another version", lambda report, _: report["tools"].update(kani="0.70.0"), 1,
             "WRONG END   tool kani: `0.70.0`, not `0.69.0`"),
        ):
            with self.subTest(what):
                code, printed = self.judge(change)
                self.assertIn(want, printed)
                self.assertEqual(code, want_code, printed)

    def test_a_proof_need_not_use_all_of_what_stands_for_a_function(self):
        code, printed = self.judge(lambda report, _: report["harnesses"][1]["checks"][
            "unreachable"].append("proofs::any_cell_of.panic.6"))
        self.assertEqual(code, 0, printed)

    def test_each_module_is_in_a_job_and_a_job_misses_only_its_own(self):
        def run(workflow, *parts):
            with tempfile.TemporaryDirectory() as scratch:
                (Path(scratch) / "proofs.yml").write_text(workflow)
                (Path(scratch) / "list").write_text(
                    "[kani]\nharness one_a::p::x  1 covers\nharness two::p::y  1 covers\n"
                    "harness two::q::z  1 covers\n")
                # This proof is not on the list.
                file = Path(scratch) / "crates/two/src/new/proofs.rs"
                file.parent.mkdir(parents=True)
                file.write_text("#[kani::proof]")
                results = [("harness one_a::p::x", "1 covers", "")]
                with (mock.patch.multiple(campaigns, LIST=Path(scratch) / "list", WORKFLOWS=Path(scratch),
                                          WORKSPACE=Path(scratch), kani=mock.DEFAULT,
                                          from_kani=lambda *_: iter(results)) as patched,
                      mock.patch.object(sys, "argv", ["campaigns.py", "harnesses", *parts]),
                      mock.patch.dict(os.environ), contextlib.redirect_stdout(io.StringIO()) as printed):
                    os.environ.pop("CAMPAIGNS", None)
                    code = campaigns.main()
            return code, printed.getvalue(), [[*call.args[0], *call.args[1:]] for call in patched["kani"].call_args_list]

        split = "- campaigns.py harnesses one-a\n- campaigns.py harnesses two\n"
        self.assertEqual(run(split, "one-a")[::2], (0, [["one-a"]]))
        for workflow, parts in ((split, ()), ("- campaigns.py harnesses\n", ()), (split, ("one-a", "two"))):
            code, printed, ran = run(workflow, *parts)
            self.assertEqual((code, ran), (2, [["one-a", "two"]]))
            self.assertIn("DID NOT RUN harness two::p::y", printed)
        for workflow, left in (
            ("- campaigns.py harnesses one-a\n", "two::new::proofs, two::p, two::q"),
            ("- campaigns.py harnesses one-a\n- campaigns.py harnesses two::p two::q\n", "two::new::proofs"),
            ("- campaigns.py harnesses one-a\n- campaigns.py harnesses two::ne two::p two::q\n",
             "two::new::proofs"),
        ):
            code, printed, ran = run(workflow, "one-a")
            self.assertEqual((code, ran), (2, []))
            self.assertIn(f"NO VERDICT  no job runs the harnesses of {left}\n", printed)
        modules = "- campaigns.py harnesses one-a\n- campaigns.py harnesses two::new two::p\n- campaigns.py harnesses two::q\n"
        code, printed, ran = run(modules, "two::new", "two::p")
        self.assertEqual((code, ran), (2, [["two", "--harness", "new::", "--harness", "p::"]]))
        self.assertIn("DID NOT RUN harness two::p::y", printed)
        self.assertNotIn("two::q::z", printed)
        for parts in (("one-a", "two::q"), ("one-a::p", "two::q"), ("two", "two::q")):
            code, printed, ran = run(modules, *parts)
            self.assertEqual((code, ran), (2, []))
            self.assertIn("NO VERDICT  modules can be named only of one crate", printed)

    def test_the_list_cannot_allow_a_proof_without_a_cover(self):
        def no_cover(_, cells):
            cells["covers"].update(total=0, satisfied=[])

        ended = "error: it has no cover, so nothing shows that it reaches anything"
        wanted = self.WANTED | {"harness bloom::proofs::cells": ended}
        self.assertEqual(self.judge(no_cover, wanted)[0], 2)


class KaniControls(unittest.TestCase):
    def test_each_fits_the_code_and_a_harness_that_runs(self):
        lines = campaigns.expected("harness")
        for (crate, file, module), controls in kani_controls.CONTROLS.items():
            code = (campaigns.WORKSPACE / "crates" / crate / file).read_text()
            for bug, harness, _, *edits in controls:
                with self.subTest(bug):
                    self.assertNotEqual(kani_controls.planted(code, edits), code)
                    self.assertIn(f"harness {crate.replace('-', '_')}::{module}::{harness}", lines)

    def test_the_jobs_plant_each_once(self):
        planted = []

        def refused(planting, _):
            place, control = planting
            planted.append((place, control[0]))
            return True

        def run(*arguments):
            made = contextlib.nullcontext([Path("one"), Path("two")])
            with (mock.patch.multiple(kani_controls, refused=refused, copies=lambda *_: made),
                  mock.patch.object(sys, "argv", ["kani_controls.py", *arguments]),
                  contextlib.redirect_stdout(io.StringIO())):
                return kani_controls.main()

        jobs = [job for file in campaigns.WORKFLOWS.glob("*.yml")
                for job in re.findall(r"- kani_controls\.py(( [a-z0-9/-]+)*)$", file.read_text(), re.M)]
        for job, _ in jobs:
            self.assertEqual(run(*job.split()), 0)
        self.assertCountEqual(planted, [(place, bug) for place, controls in kani_controls.CONTROLS.items()
                                        for bug, *_ in controls])
        self.assertRaises(SystemExit, run, "bitmagnet-queue", "99/99")

    def test_each_is_planted_in_a_copy_and_nothing_else_is_there(self):
        """With a stand-in for Kani: it looks at the code, and finds the second bug and no other."""
        place = ("one", "src/lib.rs", "proofs")
        report = json.dumps({"harnesses": [{"name": "proofs::x", "outcome": {"kind": "COMPLETED", "verdict": "FAILURE"},
                                            "failed_properties": [{"description": "it is 2", "id": "f.1"}]}]})
        proven = json.dumps({"harnesses": [{"name": "proofs::x",
                                            "outcome": {"kind": "COMPLETED", "verdict": "SUCCESS"}}]})
        seen = []

        def kani(crates, *_, workspace):
            code = (workspace / "crates/one/src/lib.rs").read_text()
            seen.append(code)
            self.assertNotEqual(workspace, campaigns.WORKSPACE)
            self.assertEqual((workspace.parent / "beside").read_text(), "beside")
            self.assertEqual([entry.name for entry in (workspace / "target").iterdir()], ["kani"])
            if "3" in code:
                raise campaigns.NoVerdict
            return report if "2" in code else proven

        with tempfile.TemporaryDirectory() as scratch:
            workspace = Path(scratch) / "bitmagnet-rs"
            for folder in ("crates/one/src", "target/kani", "target/debug"):
                (workspace / folder).mkdir(parents=True)
            (workspace / "crates/one/src/lib.rs").write_text("0 1")
            (Path(scratch) / "beside").write_text("beside")
            controls = {place: [("two", "x", "it is 2", ("1", "2")), ("none", "x", "it is 2", ("1", "4")),
                                ("another", "x", "it is 5", ("0", "2")), ("broken", "x", "it is 2", ("1", "3"))]}
            with (mock.patch.multiple(campaigns, WORKSPACE=workspace, kani=kani),
                  mock.patch.object(kani_controls, "CONTROLS", controls),
                  mock.patch.object(sys, "argv", ["kani_controls.py", "one"]),
                  contextlib.redirect_stdout(io.StringIO()) as printed):
                self.assertEqual(kani_controls.main(), 1)
            self.assertEqual((workspace / "crates/one/src/lib.rs").read_text(), "0 1")
        # One that runs out of time is not refused, and neither is one that another check refuses.
        self.assertCountEqual(seen, ["0 2", "0 4", "2 1", "0 3"])
        self.assertEqual(printed.getvalue().split("\nNot as predicted:\n")[1], "none\nanother\nbroken\n")


class PlantedBugs(unittest.TestCase):
    """With stand-ins for cargo, Spock, go and psql. The code that they get says how the only test ends, and
    the only driver. A function in the database can say it too."""

    CARGO = r"""#!/bin/sh
program="$CARGO_TARGET_DIR/program" server="$CARGO_TARGET_DIR/server"
case "$*" in
*--no-run*)
  code="$(cat crates/one/src/lib.rs)"
  case "$code" in
  *broken*) echo "error: it is broken" >&2; exit 101 ;;
  *killed*) exit 137 ;;
  *private*) printf 'error[E0451]: field `0` of `Saved` is private\n --> src/lib.rs:1:2\n\n' >&2 ;;
  esac
  case "$code" in
  *private*typo*) printf 'error[E0425]: cannot find it\n --> src/lib.rs:1:9\n\n' >&2 ;;
  esac
  case "$code" in
  *types*) printf 'warning: unused\n\nerror[E0308]: mismatched types\n --> src/lib.rs:1:2\n  | ^ expected `%s`, found `u8`\n\n' \
      "${code#*types }" >&2 ;;
  esac
  case "$code" in
  *private* | *types*) echo 'error: could not compile `one` (lib test) due to 1 previous error' >&2; exit 101 ;;
  *unnoticed*) ;;
  *served*) echo "$code" > "$server"; echo fine > "$program" ;;
  *) echo fine > "$server"; echo "$code" > "$program" ;;
  esac
  echo '{"reason":"compiler-artifact","executable":"'"$server"'","profile":{"test":false}}'
  echo '{"reason":"compiler-artifact","executable":"'"$program"'","profile":{"test":true}}'
  echo '{"reason":"build-finished","success":true}'
  exit ;;
esac
echo "$DATABASE" >> "$CARGO_TARGET_DIR/databases"
[ -z "$OTHER_SIDE" ] || "$OTHER_SIDE" >> "$CARGO_TARGET_DIR/helped"
panicked() { printf "\nthread '%s' (7) panicked at src/lib.rs:1:2:\n%s\n" "$1" "$2"; }
fails() {
  printf 'test a::b ... FAILED\n\nfailures:\n\n---- a::b stdout ----\n'
  "$@"
  printf 'note: run with it\n\n\nfailures:\n    a::b\n\ntest result: FAILED. 0 passed; 1 failed; 0 ignored\n'
  exit 101
}
elsewhere() { panicked worker "it is 2"; panicked a::b "it is 3"; }
case "$(cat "$program" "$server" "$CARGO_TARGET_DIR/function" 2>/dev/null)" in
*two*) fails panicked a::b "it is 2, not 1" ;;
*sides*) fails panicked a::b "the sides differ
  left: 2
 right: 1" ;;
*three*) fails panicked a::b "it is 3" ;;
*elsewhere*) fails elsewhere ;;
*silent*) fails true ;;
*hangs*) exec sleep 60 ;;
*aborts*) echo "it is 2" ;;
*nameless*) printf 'test result: ok. 0 passed; 0 failed; 0 ignored\n' ;;
*) printf 'test a::b ... ok\n\ntest result: ok. 1 passed; 0 failed; 0 ignored\n' ;;
esac
"""

    # It starts the script that it is told to, which prints the code beside it. The reports are Spock 0.18.0's,
    # with the lines that say why.
    SPOCK = r"""#!/usr/bin/env python3
import json, subprocess, sys, time
script = "docs/spec/drive-one.sh"
if "--list" in sys.argv:
    print(json.dumps([{"name": "t", "expect": "ok", "entry": script, "seeds": 30},
                      {"name": "broken_on_purpose", "expect": "diverges", "entry": script, "seeds": 30}]))
    sys.exit()
entry, _, path = sys.argv[sys.argv.index("--entry-bin") + 1].partition("=")
code = subprocess.run([path if entry == script else script], stdout=subprocess.PIPE, text=True).stdout.strip()
code = code.replace("fine but ", "")
late, code = code.endswith(" late"), code.removesuffix(" late")
STEP = '''error: no behavior of count matches line 12 of t#seed=0
  --> t#seed=0:12:1
   |
12 | {"action":"State::up","args":[2],"state":{"m":0,"n":1}}
   | ^^^
the spec's State::up(2) gives n = 2, and the line says n = 1
a behavior that matches lines 1 to 11, 11 states:
  1  State::init  // line 1'''
ends = {
    "fine": ("ok", None),
    "leaves": ("diverges", STEP),
    "leaves elsewhere": ("diverges", STEP.replace("up", "down").replace(" gives n = 2, and the line says n = 1",
        " differs from the line:\n  n: the line says 1, the spec gives 2\n  m: the line says 4, the spec gives 0")),
    "starts elsewhere": ("diverges", '''error: no behavior of count matches line 1 of t#seed=0
 --> t#seed=0:1:1
  |
1 | {"action":"State::init","state":{"m":0,"n":3}}
  | ^^^
the spec's State::init gives n = 0, and the line says n = 3'''),
    "refuses": ("refused_enabled", "driver refused `State::up`([]) which is enabled in every candidate model state"),
    "breaks a rule": ("invariant(State::few)", '''error: invariant State::few is violated at line 6 of t#seed=0
 --> t#seed=0:6:1
  |
6 | {"action":"State::up","args":[1],"state":{"m":3,"n":1}}'''),
    "dies": ("error", "driver exited before responding"),
}
if code == "hangs":
    time.sleep(60)
if code in ends:
    ended, detail = ends[code]
    runs = 30 if ended == "ok" else 4 if late else 3
    print(json.dumps([{"actual": ended, "seeds_run": runs} | ({"detail": detail} if detail else {})]))
sys.exit(code != "fine")
"""
    SCRIPT = """#!/bin/sh
cd "$(dirname "$0")/../../bitmagnet-rs"
driver="$(cargo test -p one --no-run)"
cat crates/one/src/lib.rs
"""
    PSQL = """#!/bin/sh
echo "$*" >> "$CARGO_TARGET_DIR/../sql"
case "$*" in
*"CREATE DATABASE"*) rm -f "$CARGO_TARGET_DIR/function" ;;
*) echo "$*" > "$CARGO_TARGET_DIR/function" ;;
esac
"""

    def plant(self, *bugs, code="fine", also="", command="run", catch=None, program="", first=None,
              file="crates/one/src/lib.rs", migrations=()):
        """The exit code, what was printed, the results, and the databases."""
        listed = (f'{also if also.startswith("bugs_on") else ""}[programs.p]\ncargo = "-p one"\nlimit = 2\n'
                  f'databases = {{ DATABASE = "some_test" }}\n{program}\n[programs.d]\nspec = "some"\nlimit = 2\n'
                  f'{"" if also.startswith("bugs_on") else also}')
        for bug in bugs:
            message = "left: 2 right: 1" if bug == "sides" else "it is 2"
            catches = catch or f'program = "p", test = "a::b", message = "{message}"'
            listed += (f'[[bugs]]\nname = "{bug}"\nfile = "{file}"\n'
                       f'edits = [{{ old = "fine", new = "{bug}" }}]\ncaught_by = [{{ {catches} }}]\n')
        with tempfile.TemporaryDirectory() as scratch:
            scratch = Path(scratch)
            source = scratch / "repository/bitmagnet-rs/crates/one/src/lib.rs"
            spec = scratch / "repository/docs/spec"
            for folder in (scratch / "bin", scratch / "target", source.parent, spec, scratch / "repository/migrations"):
                folder.mkdir(parents=True)
            for name, text in dict(migrations).items():
                (scratch / "repository/migrations" / name).write_text(text)
            source.write_text(code)
            (scratch / "some.toml").write_text(listed)
            for file, does in ((scratch / "bin/cargo", self.CARGO), (scratch / "bin/spock", self.SPOCK),
                               (spec / "drive-one.sh", self.SCRIPT),
                               (scratch / "bin/psql", self.PSQL)):
                file.write_text(does)
                file.chmod(0o755)
            around = {"PATH": f"{scratch}/bin:{os.environ['PATH']}", "CARGO_TARGET_DIR": str(scratch / "target"),
                      "POSTGRES_DSN": "postgres://me@localhost:5432/migrated?sslmode=disable",
                      "HELPERS": str(scratch / "helpers"), "CI": "true"}
            arguments = [command, "some", *(["1/1", str(scratch / "results")] if command == "run" else [])]
            planted_bugs.driver.cache_clear()

            def stands_still(command, around):
                return "--no-run" not in command and any(
                    "hangs" in file.read_text() for file in Path(around["cwd"]).rglob("lib.rs"))

            with (only_late_if(stands_still), mock.patch.multiple(campaigns, WORKSPACE=scratch / "repository/bitmagnet-rs", SPEC=spec),
                  mock.patch.object(planted_bugs, "LISTS", scratch),
                  mock.patch.dict(os.environ, around), mock.patch.object(sys, "argv", ["planted_bugs.py", *arguments]),
                  contextlib.redirect_stdout(io.StringIO()) as printed):
                try:
                    if first:
                        getattr(planted_bugs, first)("some", scratch / "helpers")
                    ended = planted_bugs.main()
                except SystemExit as error:
                    ended = str(error.code)
            self.assertEqual(source.read_text(), code)

            for name, text in dict(migrations).items():
                self.assertEqual((scratch / "repository/migrations" / name).read_text(), text)

            def kept(name):
                return (scratch / name).read_text() if (scratch / name).exists() else ""

            self.helped = kept("target/helped")
            return ended, printed.getvalue(), json.loads(kept("results") or "[]"), kept("target/databases"), kept("sql")

    def test_only_the_predicted_failure_counts(self):
        ended, printed, rows, databases, sql = self.plant(
            "two", "three", "sides", "elsewhere", "broken", "well", "silent", "hangs", "aborts", "nameless",
            "unnoticed")
        self.assertEqual(ended, 1)
        self.assertEqual({row["bug"]: row["said"] for row in rows}, {
            "two": "it is 2, not 1",
            "three": "the test says something else: it is 3",
            "sides": "the sides differ … left: 2 right: 1",
            # Its own thread said something else.
            "elsewhere": "the test says something else: it is 3",
            "broken": "it does not build: error: it is broken",
            "well": "the test passes",
            "silent": "it failed without a panic of its own",
            "hangs": "it still ran after 2 s",
            "aborts": "the test program gave no result",
            "nameless": "no test has that name",
            "unnoticed": "the program is the same as without this bug"})
        self.assertEqual([row["bug"] for row in rows if row["caught"]], ["two", "sides"])
        wrong = printed.split("\nNot as predicted:\n")[1].split("\n")
        self.assertEqual(wrong, ["three", "elsewhere", "broken", "well", "silent", "hangs", "aborts", "nameless",
                                 "unnoticed", ""])
        # Each test has a new copy of the database, also the one without a bug.
        self.assertEqual(databases, "postgres://me@localhost:5432/some_test?sslmode=disable\n" * 10)
        self.assertEqual(sql.count('CREATE DATABASE "some_test" TEMPLATE "migrated"'), 10)

    def test_a_driver_has_to_leave_its_model_as_predicted(self):
        def plant(*bugs, ends="diverges", **more):
            return self.plant(*bugs, catch=f'program = "d", driver = "t", ends = "{ends}", at = "up"', **more)

        gives = "the spec's State::up(2) gives n = 2, and the line says n = 1"
        refuses = "driver refused `State::up`([]) which is enabled in every candidate model state"
        breaks = "error: invariant State::few is violated at line 6 of t#seed=0"
        ended, _, rows, *_ = plant("leaves", "leaves elsewhere", "starts elsewhere", "refuses",
                                   "breaks a rule", "dies", "hangs", "silent")
        self.assertEqual((ended, {row["bug"]: row["said"] for row in rows}), (1, {
            "leaves": f"diverges at up in run 3 of 30: {gives}",
            "leaves elsewhere": "the driver ends in another way: diverges at down: the spec's State::down(2) differs "
                                "from the line: n: the line says 1, the spec gives 2",
            "starts elsewhere": "the driver ends in another way: diverges at init: "
                                "the spec's State::init gives n = 0, and the line says n = 3",
            "refuses": f"the driver ends in another way: refused_enabled at up: {refuses}",
            "breaks a rule": f"the driver ends in another way: invariant(State::few) at up: {breaks}",
            "dies": "the driver ends in another way: error at no action: driver exited before responding",
            "hangs": "it still ran after 2 s",
            "silent": "Spock gave no report"}))
        self.assertEqual([row["bug"] for row in rows if row["caught"]], ["leaves"])
        for ends, bug in (("refused_enabled", "refuses"), ("invariant(State::few)", "breaks a rule")):
            ended, _, rows, *_ = plant("leaves", "refuses", "breaks a rule", ends=ends)
            self.assertEqual((ended, [row["bug"] for row in rows if row["caught"]]), (1, [bug]))
        ended, _, rows, *_ = plant("leaves", code="fine but refuses")
        self.assertEqual((ended, rows), (f"Without a bug, d d::t: it fails: refused_enabled up {refuses} 3", []))

    def test_a_driver_that_notices_a_bug_only_late_needs_a_reason(self):
        for run, runs, late in ((1, 1, False), (1, 3, False), (4, 5, True), (2, 19, True), (2, 20, False),
                                (15, 150, False), (16, 150, True), (144, 150, True)):
            self.assertEqual(campaigns.is_late(run, runs), late, (run, runs))

        def plant(*bugs, more=""):
            return self.plant(*bugs, catch=f'program = "d", driver = "t", ends = "diverges", at = "up"{more}')

        ended, _, rows, *_ = plant("leaves", "leaves late")
        self.assertEqual((ended, [row["caught"] for row in rows]), (1, [True, False]))
        self.assertIn("noticed only in run 4 of 30, which is luck", rows[1]["said"])
        self.assertIn("Give this bug a path of its own", rows[1]["said"])
        ended, _, rows, *_ = plant("leaves", "leaves late", more=', late_because = "few runs reach 7"')
        gives = "the spec's State::up(2) gives n = 2, and the line says n = 1"
        self.assertEqual((ended, [row["said"] for row in rows]), (0, [
            f"diverges at up in run 3 of 30: {gives}",
            f"diverges at up in run 4 of 30 (late, because few runs reach 7): {gives}"]))
        # A reason is no excuse for another end.
        ended, _, rows, *_ = plant("refuses late", more=', late_because = "few runs reach 7"')
        self.assertEqual((ended, rows[0]["caught"]), (1, False))
        self.assertIn("the driver ends in another way: refused_enabled", rows[0]["said"])

    def test_only_a_driver_that_fits_its_model_can_notice_a_bug(self):
        for name in ("broken_on_purpose", "gone"):
            ended, *_ = self.plant("leaves", catch=f'program = "d", driver = "{name}", ends = "diverges", at = "up"')
            self.assertEqual(ended, f"some.spock has no driver {name} that fits its model")

    def test_the_compiler_has_to_refuse_it_for_the_predicted_reason_only(self):
        ended, _, rows, *_ = self.plant("private", "private and typo", "broken", "killed", "two",
                                        catch='program = "p", refused = "is private"')
        self.assertEqual((ended, {row["bug"]: (row["caught"], row["said"]) for row in rows}), (1, {
            "private": (True, "error[E0451]: field `0` of `Saved` is private"),
            "private and typo": (False, "the compiler says something else: error[E0425]: cannot find it"),
            "broken": (False, "the compiler says something else: error: it is broken"),
            "killed": (False, "the compiler says something else: it does not build: cargo says no more"),
            "two": (False, "the compiler takes it")}))

    def test_only_a_numbered_migration_can_replace_a_function_in_a_test_database(self):
        for file in ("../migrations/f.sql", "../migrations/2_f.txt", "../other/2_f.sql",
                     "../migrations/sub/2_f.sql", "../migrations/../other/2_f.sql"):
            with self.subTest(file=file):
                ended, _, rows, _, sql = self.plant("two", file=file)
                self.assertEqual(ended, "some.toml: two: expected a workspace file, a role or a numbered SQL migration")
                self.assertEqual((rows, sql), ([], ""))
        ended, _, rows, _, sql = self.plant(
            "two", file="../migrations/2_f.sql", catch='program = "d", driver = "t", ends = "diverges", at = "up"')
        self.assertEqual(ended, "some.toml: two: a migration needs a test database for each check")
        self.assertEqual((rows, sql), ([], ""))

    def test_a_bug_in_a_function_of_the_database(self):
        def creates(*functions, down="", body="fine"):
            return "-- +goose Up\n" + "".join(
                f"CREATE FUNCTION public.{name}(\n) RETURNS bigint\nAS $function$\n{body}\n$function$;\n"
                for name in functions) + f"-- +goose Down\nCREATE FUNCTION public.old(\n) {body}\n{down}"

        def plant(*bugs, **migrations):
            return self.plant(*bugs, file="../migrations/2_f.sql",
                              migrations={f"{name[1:]}.sql": text for name, text in migrations.items()})

        ended, _, rows, databases, sql = plant("two", "three", "well", _2_f=creates("f"))
        self.assertEqual((ended, {row["bug"]: row["said"] for row in rows}), (1, {
            "two": "it is 2, not 1", "three": "the test says something else: it is 3", "well": "the test passes"}))
        # Each has its own database, and the first run has the function as it is.
        changed = [part.split("\nAS $function$\n")[1].split("\n")[0]
                   for part in sql.split("CREATE OR REPLACE FUNCTION public.f(")[1:]]
        self.assertEqual((databases.count("some_test"), sql.count("CREATE DATABASE"), changed),
                         (4, 4, ["two", "three", "well"]))
        # A later one that has the function only on its way back doesn't matter.
        self.assertEqual(plant("two", _2_f=creates("f"), _1_f=creates("f"), _3_g=creates("g", down="public.f("))[0], 0)
        self.assertEqual(plant("two", _2_f=creates("f"), _3_new=creates("f"))[0],
                         "two: public.f is another one since 3_new.sql")
        self.assertEqual(plant("two", _2_f=creates("f", "g"))[0], "2_f.sql creates 2 functions, and a bug needs one")
        self.assertIn("`fine` is 0 times in the code", plant("two", _2_f=creates("f", body="other"))[0])

    def test_the_reason_may_be_below_the_headline_of_the_error(self):
        """Which types don't match is only there. What the compiler says about something else is no reason."""
        for refused, caught, said in (
                ("expected `Hash`, found `u8`", (True, False),
                 ("error[E0308]: mismatched types … expected `Hash`, found `u8`",
                  "the compiler says something else: error[E0308]: mismatched types")),
                ("unused", (False, False), ("the compiler says something else: error[E0308]: mismatched types",) * 2),
                ("could not compile", (False, False),
                 ("the compiler says something else: error[E0308]: mismatched types",) * 2)):
            with self.subTest(refused):
                _, _, rows, *_ = self.plant("types Hash", "types Name", catch=f'program = "p", refused = "{refused}"')
                self.assertEqual([(row["caught"], row["said"]) for row in rows], list(zip(caught, said, strict=True)))

    def test_a_type_mismatch_needs_the_predicted_label_on_each_error(self):
        reason = "expected type parameter `H`, found type parameter `I`"
        catch = planted_bugs.Refused("p", reason)
        error = "error[E0308]: mismatched types\n"
        label = f"  |   ^^^^^ {reason}\n"
        other = error + label.replace("`I`", "`A`")

        def check(stderr):
            failed = mock.Mock(returncode=101, stderr=stderr)
            with mock.patch.object(subprocess, "run", return_value=failed), contextlib.redirect_stdout(io.StringIO()):
                return planted_bugs.refusal(catch, "", ".")

        self.assertIn(reason, check((error + label) * 2))
        for stderr in (other, other + f"4 | // {reason}\n", other + f"  = note: {reason}\n",
                       error + f"warning: {reason}\n", error + "help: try another type\n" + label,
                       error + label + other, error + label + label, "error[E0451]: private\n" + label,
                       error + label.rstrip() + " or something else\n", "error: could not compile `one`\n", ""):
            with self.subTest(stderr=stderr), self.assertRaises(planted_bugs.NotCaught):
                check(stderr)

    def test_helpers(self):
        builds = r'printf "#!/bin/sh\necho \"$PWD${CI-, no CI}\"" > "$OUT"'
        with mock.patch.object(planted_bugs, "HELPERS", {"one": builds, "two": "exit 1"}):
            def plant(helper, **more):
                return self.plant("two", "sides", program=f'helpers = {{ OTHER_SIDE = "{helper}" }}', **more)

            self.assertEqual(plant("one", command="helpers")[:2], (0, '["one"]\n'))
            self.assertIn("p: three is not among the HELPERS", str(plant("three")[0]))
            self.assertIn("one is not in HELPERS", str(plant("one")[0]))
            # One run of the test without a bug, and one for each.
            ended, *_ = plant("one", first="helpers")
            self.assertEqual(ended, 0)
            self.assertRegex(self.helped, r"\A(/.*/repository, no CI\n)\1\1\Z")

    def test_all_caught(self):
        # The last one is only in a server that the test starts.
        ended, printed, rows, *_ = self.plant("two", "sides", "served two")
        self.assertEqual((ended, [row["caught"] for row in rows]), (0, [True, True, True]))
        self.assertIn("Each of the 3 was refused, for the reason that was predicted.", printed)

    def test_each_test_of_a_bug_has_to_fail(self):
        ended, _, rows, *_ = self.plant(also="""
[[bugs]]
name = "both"
file = "crates/one/src/lib.rs"
edits = [{ old = "fine", new = "two" }]
caught_by = [{ program = "p", test = "a::b", message = "it is 2" }, { program = "p", test = "a::b", message = "it is 3" }]
""")
        self.assertEqual((ended, [row["caught"] for row in rows]), (1, [True, False]))

    def test_nothing_is_planted_if_the_test_fails_without_a_bug(self):
        for code, why in (("fine but three", "it fails: it is 3"), ("fine but broken", "it does not build"),
                          ("fine but nameless", "no test has that name")):
            with self.subTest(code):
                ended, _, rows, *_ = self.plant("two", code=code)
                self.assertIn(f"Without a bug, p a::b: {why}", str(ended))
                self.assertEqual(rows, [])

    def test_a_list_that_is_wrong_says_so_before_anything_is_built(self):
        bug = '[[bugs]]\nname = "x"\nfile = "crates/one/src/lib.rs"\n'
        edit = 'edits = [{ old = "fine", new = "x" }]\n'
        caught = 'caught_by = [{ program = "p", test = "t", message = "m" }]\n'
        leaves = 'caught_by = [{ program = "d", driver = "t", ends = "diverges", at = "up" }]\n'
        for also, why in (
            (bug + edit + caught.replace('"p"', '"q"'), "q is not among the programs"),
            (bug + edit + caught.replace('"m"', '" "'), "say what t fails with"),
            (bug + edit + "caught_by = []\n", "something that catches it"),
            (bug + edit + leaves.replace('"d"', '"p"'), "is for drivers, and only for those"),
            (bug + edit + caught.replace('"p"', '"d"'), "is for drivers, and only for those"),
            (bug + edit + leaves.replace("diverges", "error"), "can't end with `error`"),
            (bug + edit + leaves.replace("diverges", "ok"), "can't end with `ok`"),
            (bug + edit + leaves.replace('at = "up"', 'at = ""'), "say what d::t fails with"),
            (bug + edit + leaves.replace('"up"', '"up", late_because = " "'), "say what d::t fails with"),
            (bug + edit + caught.replace('"m"', '"m", late_because = "why"'), "argument 'late_because'"),
            ('[programs.x]\nlimit = 3\n' + bug + edit + caught, "x: it needs either `cargo` or `spec`"),
            (bug + "edits = []\n" + caught, "it needs an edit"),
            (bug + edit + 'caught_by = [{ proof = "a_spec", loses = ["it_adds"] }]\n', "a test has to notice the bug too"),
            (bug + edit + caught + 'no_test_yet = "no driver gets there yet"\n', "a proof notices and no test"),
            (bug + edit + caught.replace("[{", '[{ proof = "a_spec", loses = ["it_adds"] }, {') +
             'no_test_yet = "no driver gets there yet"\n', "a proof notices and no test"),
            (bug + edit + 'caught_by = []\nno_test_yet = "no driver gets there yet"\n', "a proof notices and no test"),
            (bug + edit + 'caught_by = [{ proof = "a_spec", loses = ["it_adds"] }]\nno_test_yet = "not yet"\n',
             "and says why"),
            (bug + edit + caught.replace("[{", '[{ proof = "a_spec", loses = [] }, {'), "and what it `loses`"),
            (bug + edit + caught + 'expect = "x"\n', "unexpected keyword argument 'expect'"),
            (bug + edit, "KeyError: 'caught_by'"),
            (bug + edit.replace("fine", "gone") + caught, "`gone` is 0 times in the code"),
            (2 * (bug + edit + caught), "each with a name of its own"),
        ):
            for command in ("parts", "run"):
                with self.subTest(why, command=command):
                    ended, _, _, databases, _ = self.plant(also=also, command=command)
                    self.assertIn(why, str(ended))
                    self.assertEqual(databases, "")

    def test_each_machine_gets_some(self):
        self.assertEqual(self.plant(*map(str, range(6)), command="parts")[1], '["1/1"]\n')
        self.assertEqual(self.plant(*map(str, range(7)), command="parts")[1], '["1/2", "2/2"]\n')
        self.assertEqual(json.loads(self.plant(*map(str, range(99)), command="parts")[1])[-1], "6/6")
        self.assertEqual(self.plant(*map(str, range(4)), also="bugs_on_a_machine = 2\n", command="parts")[1],
                         '["1/2", "2/2"]\n')

    ONLY_A_PROOF = ('[[bugs]]\nname = "nobody sees it"\nfile = "crates/one/src/lib.rs"\nedits = [{ old = "fine", '
                    'new = "x" }]\ncaught_by = [{ proof = "a_spec", loses = ["it_adds"] }]\n'
                    'no_test_yet = "no driver gets there yet"\n')

    def test_what_no_test_notices_yet_does_not_run(self):
        self.assertEqual(self.plant(*map(str, range(6)), also=self.ONLY_A_PROOF, command="parts")[1], '["1/1"]\n')
        ended, printed, *_ = self.plant("two", also=self.ONLY_A_PROOF)
        self.assertEqual(ended, 0, printed)
        self.assertIn("Each of the 1 was refused", printed)

    def test_the_table_misses_what_did_not_run(self):
        bugs = [planted_bugs.Bug(name, "f", [], [planted_bugs.Fails("p", "t", "m")]) for name in ("one", "two")]
        bugs.append(planted_bugs.Bug("three", "f", [], [], [planted_bugs.Unproven("a", ["b"])], "no driver gets there"))
        ran = [{"bug": "one", "program": "p", "test": "t", "caught": True, "said": "a | b", "build": 8.6, "ran": 0.4},
               {"bug": "two", "program": "p", "test": "t", "caught": False, "said": "the test passes", "ran": 1}]
        for rows, code, line in (
            (ran, 1, "| two | `t` | **not as predicted:** the test passes | 0 + 1 |"),
            (ran[:1], 1, "| two | `t` | **not as predicted:** it did not run | 0 + 0 |"),
            ([ran[0], ran[1] | {"caught": True}], 0, "| one | `t` | a \\| b | 9 + 0 |"),
        ):
            with (self.subTest(line), tempfile.NamedTemporaryFile("w+") as file,
                  mock.patch.object(planted_bugs, "read", lambda _: planted_bugs.Listed({}, bugs, 6)),
                  contextlib.redirect_stdout(io.StringIO()) as printed):
                json.dump(rows, file)
                file.flush()
                self.assertEqual(planted_bugs.table("some", [file.name]), code)
                self.assertIn(f"\n{line}\n", printed.getvalue())
                self.assertEqual("2 bugs, and all 2 tests" in printed.getvalue(), not code)
                self.assertTrue(printed.getvalue().endswith("only a proof:**\n\n- three: no driver gets there\n"))

    def fits(self, lists, code):
        """What `fit` says about these lists and these files of the workspace."""
        with tempfile.TemporaryDirectory() as scratch:
            for folder, files in (("lists", lists), ("workspace", code)):
                (Path(scratch) / folder).mkdir()
                for name, text in files.items():
                    (Path(scratch) / folder / name).write_text(text)
            with (mock.patch.object(planted_bugs, "LISTS", Path(scratch) / "lists"),
                  mock.patch.object(campaigns, "WORKSPACE", Path(scratch) / "workspace"),
                  mock.patch.object(sys, "argv", ["planted_bugs.py", "fit"]),
                  contextlib.redirect_stdout(io.StringIO()) as printed):
                ended = planted_bugs.main()
            return ended, printed.getvalue().replace(scratch, "").splitlines()

    def test_a_bug_that_no_longer_fits_the_code_is_named(self):
        def listed(*bugs):
            return '[programs.p]\ncargo = "-p one"\n' + "".join(
                f'[[bugs]]\nname = "{name}"\nfile = "{file}"\nedits = ['
                + ", ".join(f'{{ old = "{old}", new = "{new}" }}' for old, new in edits)
                + ']\ncaught_by = [{ program = "p", test = "t", message = "m" }]\n' for name, file, *edits in bugs)

        code = {"a.rs": "one two two"}
        good = listed(("x", "a.rs", ("one", "1")))
        # The second edit is for what the first one leaves.
        after = listed(("y", "a.rs", ("one two", "three"), ("three two", "")))
        self.assertEqual(self.fits({"good.toml": good, "after.toml": after}, code),
                         (0, ["All 2 bugs of the 2 lists fit the code."]))
        for wrong, why in (
            (listed(("x", "a.rs", ("four", ""))), "x: `four` is 0 times in the code, so this control needs a change"),
            (listed(("x", "a.rs", ("two", ""))), "x: `two` is 2 times in the code, so this control needs a change"),
            (listed(("x", "a.rs", ("one", ""), ("one", ""))),
             "x: `one` is 0 times in the code, so this control needs a change"),
            (listed(("x", "gone.rs", ("one", ""))), "x: there is no gone.rs"),
            ("bugs = []\n" + listed(), "it needs bugs, each with a name of its own"),
            (listed(), "KeyError: 'bugs'"),
        ):
            with self.subTest(why):
                self.assertEqual(self.fits({"bad.toml": wrong, "good.toml": good}, code), (1, [f"bad.toml: {why}"]))
        # One doesn't hide another, in the same list or in the next.
        two = listed(("x", "a.rs", ("four", "")), ("y", "a.rs", ("five", "")))
        self.assertEqual(len(self.fits({"bad.toml": two, "worse.toml": two}, code)[1]), 4)
        self.assertEqual(self.fits({"good.txt": good}, code), (1, ["there is no list good.txt in /lists"]))
        self.assertEqual(self.fits({}, code), (1, ["there are no lists in /lists"]))


class Evidence(unittest.TestCase):
    """What a line of campaigns.txt is about. `assurance.py controls` plants faults in the matrix itself."""

    def repository(self, **files):
        """The checker looks at these files, for the length of a test."""
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        root = Path(scratch.name)
        for name, text in files.items():
            file = root / name.replace("__", "/").replace("_rs", ".rs").replace("_sh", ".sh").replace("_spock", ".spock")
            file = file.with_name(file.name.replace("_json", ".json"))
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_text(text)
        patched = mock.patch.multiple(evidence, ROOT=root, CRATES=root / "bitmagnet-rs/crates", SPEC=root / "spec")
        cached = (evidence.is_in, evidence.module_of, evidence.driven, evidence.built_from, evidence.behind,
                  evidence.routes, evidence.test_programs)
        for one in cached:
            one.cache_clear()
            self.addCleanup(one.cache_clear)
        patched.start()
        self.addCleanup(patched.stop)

    WITH_A_TEST = ('[programs.p]\ncargo = "-p one"\n[[bugs]]\nname = "seen"\nfile = "crates/one/src/lib.rs"\n'
                   'edits = [{ old = "a", new = "b" }]\ncaught_by = [{ program = "p", test = "t", message = "m" }]\n')

    def test_an_assumption_needs_a_test_even_when_a_proof_notices_the_bug(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            (root / "stage.rs").write_text("fn run() {}")
            lists = root / "planted"
            lists.mkdir()
            (lists / "some.toml").write_text(self.WITH_A_TEST + PlantedBugs.ONLY_A_PROOF)
            evidence.noticed_by_tests.cache_clear()
            self.addCleanup(evidence.noticed_by_tests.cache_clear)
            with (mock.patch.multiple(assurance, ROOT=root, SPEC=root),
                  mock.patch.object(planted_bugs, "LISTS", lists)):
                watched = ["planted/some.toml: seen"]
                assumes = [{"what": "Each batch goes to work", "where": "stage.rs::run", "watched": watched}]
                self.assertEqual(list(assurance.unwatched({"assumes": assumes}, {}, set())), [])
                watched.append("planted/some.toml: nobody sees it")
                errors = list(assurance.unwatched({"assumes": assumes}, {}, set()))
                self.assertEqual(len(errors), 1)
                self.assertIn(f"`{watched[1]}` does not watch over an assumption", errors[0])

    def test_no_level_5_with_a_bug_that_no_test_notices(self):
        owner, line = "bitmagnet-rs/crates/one/src/lib.rs", "proof one.it_adds"
        guarantee = {"owner": [owner], "levels": [1, 5], "states": {line: "Both numbers come out as their sum"}}
        counted = [(line, "one", True), ("proof one.it_is_wrong", "one", False)]
        for file, why in (("one", [f"level 5 needs a test that notices each bug planted in {owner}, and "
                                   "planted/some.toml has none for `nobody sees it`"]), ("two", [])):
            with (self.subTest(file), tempfile.TemporaryDirectory() as scratch,
                  mock.patch.object(planted_bugs, "LISTS", Path(scratch))):
                proof = PlantedBugs.ONLY_A_PROOF.replace("/one/", f"/{file}/")
                Path(scratch, "some.toml").write_text(self.WITH_A_TEST + proof)
                evidence.without_a_test.cache_clear()
                self.addCleanup(evidence.without_a_test.cache_clear)
                self.assertEqual(list(assurance.without_proof(guarantee, counted, 5)), why)

    def test_driver_and_generated_evidence_require_coverage_and_place(self):
        self.assertTrue(evidence.judged("driver a::b", "ok in 30 runs, 6 of 7 actions"))
        self.assertTrue(evidence.judged("driver a::b", "ok in 30 runs, 6 of 7 actions\nnever State::stop"))
        self.assertIsNone(evidence.judged("driver a::b", "ok in 30 runs"))
        self.assertIsNone(evidence.judged("driver a::b", "ok in 30 runs, 0 of 7 actions"))
        self.assertIsNone(evidence.judged("driver a::b", "ok in 0 runs, 1 of 7 actions"))
        self.assertFalse(evidence.judged("driver a::bug", "diverges at State::step in field"))
        self.assertFalse(evidence.judged("driver a::bug", "refused_enabled at State::step"))
        self.assertFalse(evidence.judged("driver a::bug", "invariant(State::rule)"))
        self.assertIsNone(evidence.judged("driver a::bug", "diverges"))
        self.assertIsNone(evidence.judged("driver a::bug", "refused_enabled"))
        self.assertIsNone(evidence.judged("driver a::bug", "diverges at State::init in field"))
        self.assertIsNone(evidence.judged("driver a::bug", "refused_enabled at State::init"))
        self.assertTrue(evidence.judged("generated a", "passed 60 tests, seed 20261223\nreached a label"))
        self.assertIsNone(evidence.judged("generated a", "passed 60 tests"))
        self.assertIsNone(evidence.judged("generated a", "passed 60 tests, seed 20261223"))
        self.assertIsNone(evidence.judged("generated a", "passed 0 tests, seed 20261223\nreached a label"))
        self.assertFalse(evidence.judged("generated a", "failed 0 tests, seed 20261224\nbecause it broke"))
        self.assertIsNone(evidence.judged("generated a", "failed 7 tests"))
        self.assertIsNone(evidence.judged("generated a", "failed 7 tests, seed 20261223"))

    def test_refinement_evidence_judging_source_and_l6_validation(self):
        self.assertTrue(evidence.judged("refinement one.refines_spec", "no axioms"))
        self.assertTrue(evidence.judged("refinement one.refines_spec", "Classical.choice, Quot.sound, propext"))
        self.assertIsNone(evidence.judged("refinement one.refines_spec", "propext, sorryAx"))
        self.assertIsNone(evidence.judged("refinement one.refines_spec", "Lean.ofReduceBool"))

        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            proofs = root / "bitmagnet-proofs"
            (proofs / "One").mkdir(parents=True)
            (proofs / "Two").mkdir(parents=True)
            (proofs / "crates.txt").write_text("one One\ntwo Two\n")
            (proofs / "One" / "Refinement.lean").write_text(
                "module\nnamespace one\ntheorem refines_spec : True := trivial\nend one\n"
            )
            cached = (evidence.translated, evidence.translated_folders, evidence.theorems)
            for one in cached:
                one.cache_clear()
                self.addCleanup(one.cache_clear)
            with (mock.patch.object(campaigns, "PROOFS", proofs),
                  mock.patch.object(evidence, "ROOT", root)):
                guarantee = {"owner": ["bitmagnet-rs/crates/one/src/lib.rs"]}
                self.assertEqual(evidence.source("refinement one.refines_spec", guarantee), ("one", None))
                self.assertEqual(
                    evidence.source("refinement one.missing", guarantee),
                    (None, "One/Refinement.lean has no theorem one.missing"),
                )
                self.assertEqual(
                    evidence.source("refinement two.refines_spec", guarantee),
                    (None, "two is not a translated crate of its `owner`"),
                )
                self.assertEqual(
                    evidence.source("refinement two.refines_spec", {"owner": ["bitmagnet-rs/crates/two/src/lib.rs"]}),
                    (None, "Two/Refinement.lean has no theorem two.refines_spec"),
                )

        owner = "bitmagnet-rs/crates/one/src/lib.rs"
        proof_line, ref_line = "proof one.it_adds", "refinement one.refines_spec"
        counted = [(proof_line, "one", True), (ref_line, "one", True)]
        guarantee = {
            "owner": [owner],
            "levels": [1, 5, 6],
            "states": {
                proof_line: "Both numbers come out as their sum",
                ref_line: "The translated crate refines the abstract specification",
            },
            "planted": ["planted/some.toml"],
        }
        with (mock.patch.object(evidence, "without_a_test", return_value=[]),
              mock.patch.object(evidence, "noticed", side_effect=lambda _, __, lines: int(ref_line in lines))):
            self.assertEqual(list(assurance.without_proof(guarantee, counted, 6)), [])
            self.assertIn(
                "level 5 needs something that is refused",
                "\n".join(assurance.without_proof(guarantee, counted, 5)),
            )
        with (mock.patch.object(evidence, "without_a_test", return_value=[]),
              mock.patch.object(evidence, "noticed", side_effect=lambda _, __, lines: int(proof_line in lines))):
            self.assertEqual(list(assurance.without_proof(guarantee, counted, 5)), [])
            self.assertIn(
                "level 6 needs something that is refused",
                "\n".join(assurance.without_proof(guarantee, counted, 6)),
            )

    def test_proofs_in_a_file_of_their_own_belong_to_the_file_that_has_them_for_tests_only(self):
        for says, belongs in {
                "#[cfg(kani)]\nmod proofs;\n": True,
                "#[cfg(kani)]\npub(super) mod proofs;\n": True,
                "#[cfg(any(test, kani))]\n#[allow(dead_code)]\npub(crate) mod proofs;\n": True,
                "mod proofs;\n": False,
                "pub(super) mod proofs;\n": False,
                "#[cfg(unix)]\npub(super) mod proofs;\n": False}.items():
            self.repository(**{"bitmagnet-rs__crates__one__src__lib_rs": says,
                               "bitmagnet-rs__crates__one__src__proofs_rs": "fn holds() {}\n"})
            self.assertEqual(evidence.is_in("one::proofs::holds", "bitmagnet-rs/crates/one/src/lib.rs"), belongs, says)

    def test_a_request_counts_only_if_this_test_sends_it_to_the_real_server(self):
        starts, asks = 'env!("CARGO_BIN_EXE_one");\n', 'ask("/api/jobs");\n'
        for main, jobs, why in (
                (starts, asks, None),
                (starts, 'format!("http://{address}/api/jobs");\n', None),
                ("", asks, "does not start"),
                (f"// {starts}", asks, "does not start"),
                ('env!("CARGO_BIN_EXE_other");\n', asks, "does not start"),
                # Only another test asks for it.
                (starts + asks, "", "does not ask"),
                (starts, f"// {asks}", "does not ask"),
                (starts, f"other(); // {asks}", "does not ask"),
                (starts, f"/* It was\n{asks}*/\n", "does not ask"),
                (starts, 'ask("/api/jobs/old");\n', "does not ask"),
                (starts, 'ask("/old/api/jobs");\n', "does not ask")):
            self.repository(**{
                "bitmagnet-rs__crates__one__openapi_json": '{"paths": {"/api/jobs": {"post": {}}}}',
                "bitmagnet-rs__crates__one__tests__go__main_rs": f"mod jobs;\n{main}",
                "bitmagnet-rs__crates__one__tests__go__jobs_rs": f'config("jobs_parity");\n{jobs}'})
            for line in "generated jobs_parity", "test go::jobs::both":
                with self.subTest(line=line, main=main, jobs=jobs), mock.patch.object(evidence, "noticed", return_value=1):
                    said = evidence.not_asked(line, ["POST /api/jobs"], {"owner": [], "planted": ["planted/jobs.toml"]})
                    self.assertTrue(said is None if why is None else said and why in said, said)

    def test_a_test_runs_what_its_own_crate_needs_for_tests_and_not_what_a_crate_below_needs_for_them(self):
        def crate(name, **tables):
            lines = [f'[package]\nname = "{name}"']
            lines += [f"[{table}]\n" + "\n".join(f'{one} = "1"' for one in names) for table, names in tables.items()]
            return {f"bitmagnet-rs__crates__{name}__Cargo.toml": "\n".join([*lines, ""]),
                    f"bitmagnet-rs__crates__{name}__src__lib_rs": ""}

        self.repository(**{
            **crate("top", dependencies=["below", "serde"], **{"dev-dependencies": ["helper", "tokio"]}),
            **crate("below", **{"dev-dependencies": ["unseen"]}),
            **crate("helper", dependencies=["deeper"], **{"dev-dependencies": ["unseen"]}),
            **crate("deeper"), **crate("unseen"),
            "bitmagnet-rs__crates__top__tests__whole_rs": 'fn whole() { Config::new().name("whole_runs"); }\n'})
        for line in ("generated whole_runs", "test whole::whole"):
            self.assertEqual(evidence.crates_run(line), {"top", "below", "helper", "deeper"}, line)
        self.assertEqual(evidence.built_from("top"), {"top", "below"})
        self.assertEqual(evidence.crates_run("generated nobody"), set())

    def test_a_server_answers_with_what_it_is_built_from_and_not_with_what_its_tests_need(self):
        self.repository(**{
            "bitmagnet-rs__crates__one__Cargo.toml": """
[dependencies]
two = { path = "../two" }

[dev-dependencies]
three = { path = "../three" }
""",
            "bitmagnet-rs__crates__two__Cargo.toml": "", "bitmagnet-rs__crates__three__Cargo.toml": "",
            "bitmagnet-rs__crates__one__openapi_json": '{"paths": {"/api/jobs": {"post": {}}}}',
            "bitmagnet-rs__crates__one__tests__go_rs": 'env!("CARGO_BIN_EXE_one"); config("jobs"); ask("/api/jobs");\n'})
        self.assertEqual(evidence.crates_run("generated jobs"), {"one", "two", "three"})
        with mock.patch.object(evidence, "noticed", return_value=1):
            for owner, why in {"two": None, "three": "the program one is built without three"}.items():
                row = {"owner": [f"bitmagnet-rs/crates/{owner}/src/lib.rs"], "planted": ["planted/jobs.toml"]}
                self.assertEqual(evidence.not_asked("generated jobs", ["POST /api/jobs"], row), why)

    def test_each_driver_says_something_about_the_crates_that_it_starts_itself(self):
        manifest = "[dependencies]\n"
        self.repository(**{
            "bitmagnet-rs__crates__one__Cargo.toml": manifest, "bitmagnet-rs__crates__two__Cargo.toml": manifest,
            "drive-one_sh": "cargo test -p one --no-run\n", "drive-two_sh": "cargo test -p two --no-run\n",
            "drive-go_sh": "go test -c ./internal\n",
            "spec__some_spock": """
test real {
    entry = "drive-one.sh";
    seeds = 3;
}

test bug_real {
    ..real;
    expect = diverges;
}

test bug_real_again {
    ..bug_real;
    // As in Go: entry = "drive-go.sh";
}

test other {
    ..real;
    entry = "drive-two.sh";
}

test go {
    entry = "drive-go.sh";
}

model lonely {
    seeds = 3;
}
"""})
        self.assertEqual({name: evidence.driven(f"some::{name}") for name in
                          ("real", "bug_real", "bug_real_again", "other", "go", "lonely", "gone")},
                         {"real": {"one"}, "bug_real": {"one"}, "bug_real_again": {"one"}, "other": {"two"},
                          "go": set(), "lonely": set(), "gone": set()})


class ProofControls(unittest.TestCase):
    """With stand-ins for Lean and for the translator, whose translation is the code itself. A line `-- says WHAT`
    in the code makes Lean say that."""

    TRANSLATE = """#!/bin/sh
code="$(cat "$2/crates/one/src/lib.rs")"
case "$code" in *untranslated*) exit 2 ;; esac
printf 'module\\npublic import Aeneas\\n@[expose] public section\\n%s\\n' "$code" > "$4"
"""
    LAKE = r"""#!/usr/bin/env python3
import json, re, sys
lines = open(sys.argv[-1]).read().splitlines()
said = dict(re.findall(r"^-- (\w+) says (.*)$", "\n".join(lines), re.M))
for name, what in said.items():
    at = [number for number, line in enumerate(lines, 1) if re.search(rf"\b{name}\b", line)][-1]
    if name in ("add_spec", "all_spec", "add"):
        print(json.dumps({"severity": "error", "pos": {"line": at + 1, "column": 2}, "data": what}))
for line in lines:
    if line.startswith("#print axioms "):
        name = line.split()[-1]
        rests = said.get(name.split(".")[-1], "propext")
        if rests != "nothing":
            print(json.dumps({"severity": "information", "pos": {"line": len(lines), "column": 0},
                              "data": f"'{name}' depends on axioms: [{rests}]"}))
"""
    FILES = {
        "Proof/Lemmas.lean": "module\npublic import One.Translated\npublic import One.Spec\n\n"
                             "@[expose] public section\n\nnamespace one\n\n@[step]\ntheorem T.add_spec : True :=\n"
                             "  trivial\n\ntheorem all_spec : True :=\n  trivial\n\nend one\n",
        "Spec.lean": "module\npublic import Mathlib.Order.Basic\n\n@[expose] public section\n",
        "Promises.lean": "module\npublic import One.Proof.Lemmas\n\n@[expose] public section\n\nnamespace one\n\n"
                         "private theorem own : True :=\n  trivial\n\ntheorem it_adds : True :=\n  trivial\n\n"
                         "theorem it_ends : True :=\n  trivial\n\nend one\n",
    }
    BREAKS = ("add_spec says unsolved goals", "it_adds says propext, sorryAx")

    def plant(self, bugs, code="def add := 1", catch='proof = "add_spec", loses = ["it_adds"]', arguments=(),
              beside=None):
        """The exit code and what was printed. `bugs` are {name: what Lean says then}. `beside` is another list."""
        with tempfile.TemporaryDirectory() as scratch:
            scratch = Path(scratch)
            source, proofs = scratch / "bitmagnet-rs/crates/one/src/lib.rs", scratch / "bitmagnet-proofs"
            listed = '[programs.p]\ncargo = "-p one"\n'
            for name, says in bugs.items():
                planted = "\\n".join([code, *(f"-- {line}" for line in says)])
                listed += (f'[[bugs]]\nname = "{name}"\nfile = "crates/one/src/lib.rs"\nedits = [{{ old = "{code}", '
                           f'new = "{planted}" }}]\ncaught_by = [{{ {catch} }}, '
                           '{ program = "p", test = "a", message = "b" }]\n')
            if beside:
                (scratch / "other.toml").write_text(beside)
            for file, text in {source: code, scratch / "some.toml": listed, scratch / "lake": self.LAKE,
                               proofs / "translate.sh": self.TRANSLATE, proofs / "crates.txt": "# A\none  One\n",
                               proofs / "One/Translated.lean":
                                   f"module\npublic import Aeneas\n@[expose] public section\ndef add := 1\n",
                               **{proofs / "One" / name: text for name, text in self.FILES.items()}}.items():
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_text(text)
                file.chmod(0o755)
            cached = (proof_controls.planted, proof_controls.modules, proof_controls.theorems, evidence.theorems)
            for one in cached:
                one.cache_clear()
            try:
                with (mock.patch.multiple(campaigns, WORKSPACE=scratch / "bitmagnet-rs", PROOFS=proofs,
                                          LAKE=str(scratch / "lake")),
                      mock.patch.object(proof_controls, "verify_toolchain", return_value=None),
                      mock.patch.object(evidence, "ROOT", scratch), mock.patch.object(planted_bugs, "LISTS", scratch),
                      mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(scratch / "summary")}),
                      mock.patch.object(sys, "argv", ["proof_controls.py", *arguments]),
                      contextlib.redirect_stdout(io.StringIO()) as printed):
                    try:
                        ended = proof_controls.main()
                    except SystemExit as error:
                        ended = str(error.code)
                    self.summary = (scratch / "summary").read_text() if (scratch / "summary").exists() else ""
            finally:
                for one in cached:
                    one.cache_clear()
            return ended, printed.getvalue()

    def test_a_proof_has_to_stop_where_the_list_says(self):
        ended, printed = self.plant({"it adds two": self.BREAKS})
        self.assertEqual(ended, 0, printed)
        self.assertIn("One: without a bug every proof goes through", printed)
        self.assertIn("refused: it adds two", printed)
        self.assertIn("add_spec: unsolved goals\n  without a proof: it_adds\n", printed)
        self.assertIn("| it adds two | add_spec | unsolved goals | it_adds |", self.summary)

    def test_refinement_theorems_are_checked_by_proof_controls(self):
        refinement = ("module\npublic import One.Proof.Lemmas\n\n@[expose] public section\n\nnamespace one\n\n"
                      "theorem refines_spec : True :=\n  trivial\n\nend one\n")
        with mock.patch.dict(self.FILES, {"Refinement.lean": refinement}):
            catch = 'proof = "add_spec", loses = ["it_adds", "refines_spec"]'
            breaks = (*self.BREAKS, "refines_spec says propext, sorryAx")
            ended, printed = self.plant({"breaks refinement": breaks}, catch=catch)
            self.assertEqual(ended, 0, printed)
            self.assertIn("without a proof: it_adds, refines_spec\n", printed)
            ended, printed = self.plant({"keeps refinement": self.BREAKS}, catch=catch)
            self.assertEqual(ended, 1, printed)
            self.assertIn("still proven: refines_spec", printed)

    def test_nothing_else_is_refused(self):
        lost = "it_adds says sorryAx"
        for why, says in {
                "it has no translation": ("untranslated",),
                "every proof goes through": ("another way to write it",),
                "Lean refuses the translation itself: type mismatch": ("add says type mismatch", *self.BREAKS),
                **{f"at one.T.add_spec Lean gives no verdict about the proof: {says}": (f"add_spec says {says}", lost)
                   for says in ("(deterministic) timeout at `whnf`", "(kernel) deterministic timeout",
                                "(kernel) excessive memory consumption detected", "(kernel) deep recursion detected",
                                "(kernel) interrupted", "Unknown constant `one.add`",
                                "Invalid field `add`: The environment does not contain `one.add`")},
                "Lean stops at one.all_spec: unsolved goals": ("all_spec says unsolved goals", lost),
                "still proven: it_adds": ("add_spec says unsolved goals",),
                "Lean says nothing about it_ends": (*self.BREAKS, "it_ends says nothing"),
        }.items():
            with self.subTest(why):
                ended, printed = self.plant({"a bug": says, "a real one": self.BREAKS})
                self.assertEqual(ended, 1)
                self.assertIn("NOT AS PREDICTED: a bug", printed)
                self.assertIn(f"add_spec: {why}", printed)
                self.assertIn("refused: a real one", printed)
                self.assertTrue(printed.endswith("\nNot as predicted:\na bug\n"), printed)

    def test_a_bug_that_changes_no_translation_says_nothing(self):
        ended, printed = self.plant({"no change": ()})
        self.assertEqual(ended, 1)
        self.assertIn("add_spec: the translation is the same as without this bug", printed)

    def test_the_proofs_have_to_go_through_without_a_bug(self):
        self.assertEqual(self.plant({"a bug": self.BREAKS}, code="def add := 2")[0],
                         "Without a bug, One: the translation is not the committed one")
        for says, why in {"add_spec says unsolved goals": "at one.T.add_spec Lean says: unsolved goals",
                          "it_ends says propext, sorryAx": "no proof for one.it_ends",
                          "it_ends says nothing": "no proof for one.it_ends"}.items():
            always = self.LAKE.replace("said = dict(", f"said = dict([{says.split(' says ')}] + ")
            with self.subTest(why), mock.patch.object(self, "LAKE", always):
                self.assertEqual(self.plant({"a bug": self.BREAKS})[0], f"Without a bug, One: {why}")

    def test_the_list_has_to_name_what_is_there(self):
        for catch, why in {
                'proof = "sub_spec", loses = ["it_adds"]': "a bug: One has no theorem sub_spec",
                'proof = "add_spec", loses = ["own"]': "a bug: One has no promise own",
                'proof = "add_spec", loses = []': "some.toml: a bug: name one `proof`, the first that stops, and what "
                                                  "it `loses`"}.items():
            self.assertEqual(self.plant({"a bug": self.BREAKS}, catch=catch)[0], why)
        self.assertIn("crates.txt has no Two", self.plant({"a bug": self.BREAKS}, arguments=["Two"])[0])
        self.assertEqual(self.plant({"a bug": self.BREAKS}, arguments=["One"])[0], 0)

    def test_a_name_that_two_theorems_have_needs_its_namespace(self):
        lemmas = self.FILES["Proof/Lemmas.lean"].replace(
            "end one", "section\nnamespace U\n\ntheorem add_spec : True :=\n  trivial\n\nend U\nend\n\nend one")
        with mock.patch.dict(self.FILES, {"Proof/Lemmas.lean": lemmas}):
            self.assertEqual(self.plant({"a bug": self.BREAKS})[0],
                             "a bug: One has more than one add_spec: one.T.add_spec, one.U.add_spec")
            # The stand-in for Lean stops at the last one with this name.
            for name, ended in (("U.add_spec", 0), ("one.U.add_spec", 0), ("T.add_spec", 1)):
                with self.subTest(name):
                    catch = f'proof = "{name}", loses = ["it_adds"]'
                    self.assertEqual(self.plant({"a bug": self.BREAKS}, catch=catch)[0], ended)

    def test_the_full_name_of_a_theorem(self):
        text = ("theorem a : x\nnamespace One.Two\nprivate theorem b : x\nsection\n@[simp]\ntheorem c : x\nend\n"
                "noncomputable section More\ntheorem d : x\nend More\nmutual\ntheorem e : x\nend\ntheorem f : x\n"
                "end One.Two\ntheorem T.g : x\ninstance : x := y\n")
        found = [name for line, (_, name) in zip(text.splitlines(), proof_controls.declared(text), strict=True)
                 if " : " in line]
        self.assertEqual(found, ["a", "One.Two.b", "One.Two.c", "One.Two.d", "One.Two.e", "One.Two.f", "T.g",
                                 "instance"])

    def test_a_folder_without_a_bug_is_named(self):
        test = '{ program = "p", test = "a", message = "b" }'
        ended, printed = self.plant({"a bug": self.BREAKS}, catch=test[2:-2])
        self.assertEqual((ended, printed), (0, "One: no list has a bug for these proofs\n"))

    def test_only_the_bugs_for_the_proofs_have_to_fit(self):
        test = '{ program = "p", test = "a", message = "b" }'
        gone = ('[programs.p]\ncargo = "-p one"\n[[bugs]]\nname = "an old one"\nfile = "crates/one/src/lib.rs"\n'
                'edits = [{ old = "is gone", new = "" }]\ncaught_by = [%s]\n')
        ended, printed = self.plant({"a bug": self.BREAKS}, beside=gone % test)
        self.assertEqual(ended, 0, printed)
        self.assertNotIn("an old one", printed)
        ended, _ = self.plant({"a bug": self.BREAKS},
                              beside=gone % ('{ proof = "add_spec", loses = ["it_adds"] }, ' + test))
        self.assertIn("is gone", ended)

    def test_what_depends_on_the_translation_is_in_one_file(self):
        text, where = proof_controls.joined("BatchPlan", "module\npublic import Aeneas\ndef it := 1\n\n@[simp]\ndef "
                                                         "other := 2\n")
        lines = text.splitlines()
        self.assertEqual(lines[:2], ["module", "public import Aeneas"])
        # This one does not, so it stays compiled.
        self.assertIn("public import BatchPlan.Proof.Loop", lines)
        self.assertNotIn("public import BatchPlan.Proof.Page", lines)
        self.assertEqual(where[lines.index("def it := 1")], ("BatchPlan.Translated", "it"))
        self.assertEqual(where[lines.index("@[simp]")], ("BatchPlan.Translated", "other"))
        at = next(number for number, line in enumerate(lines) if line.startswith("theorem page_is_taken_iff"))
        self.assertEqual(where[at], ("BatchPlan.Promises", "bitmagnet_batch_plan.page_is_taken_iff"))


class PlantedRuns(unittest.TestCase):
    NOW = datetime(2027, 1, 20, 21, 47, tzinfo=timezone.utc)

    def at(self, days):
        return self.NOW - timedelta(days=days)

    def test_the_lists_that_waited_longest_run_tonight(self):
        def tonight(found):
            found = {name: [(self.at(days), ended) for days, ended in each] for name, each in found.items()}
            with mock.patch.object(planted_runs, "NIGHTS", 2):
                return planted_runs.tonight(["a", "b", "c", "d"], found, self.NOW)

        good, bad = "success", "failure"
        self.assertEqual(tonight({}), ["a", "b"])
        self.assertEqual(tonight({"a": [(8, good)], "b": [(9, good)], "c": [(1, good)], "d": [(20, good)]}), ["d", "b"])
        # One that never ran goes first, and one that fails waits like the others.
        self.assertEqual(tonight({"a": [(8, good)], "b": [(1, bad), (30, good)], "c": [(9, bad)]}), ["d", "c"])
        # What was cancelled was no run, and what still waits is one.
        self.assertEqual(tonight({"a": [(1, "cancelled"), (8, good)], "b": [(0, None), (9, good)], "c": [(2, good)],
                                  "d": [(3, good)]}), ["a"])
        # The evening of the same weekday comes a little earlier now and then.
        self.assertEqual(tonight({name: [(6.9, good)] for name in "abcd"}), ["a", "b"])
        self.assertEqual(tonight({name: [(6, good)] for name in "abcd"}), [])

    def test_each_list_has_its_turn_before_it_is_late(self):
        for names in (planted_runs.lists(), ["a"], [f"{number}" for number in range(100)]):
            with self.subTest(len(names)):
                self.each_has_its_turn(names)

    def test_a_few_busy_evenings_make_no_list_late(self):
        for busy in (range(20, 25), range(1, 60, 7), range(0, 60, 3)):
            with self.subTest(busy):
                self.each_has_its_turn(planted_runs.lists(), busy, range(6, 11))

    def each_has_its_turn(self, names, busy=(), times=(8, 9, 10)):
        found, started = {}, []
        for day in range(60):
            now = self.NOW + timedelta(days=day)
            tonight = [] if day in busy else planted_runs.tonight(names, found, now)
            started.append(len(tonight))
            # Those of yesterday have ended. Tonight's have only been started when the workflow looks.
            found = {name: [(at, "success") for at, _ in each] for name, each in found.items()}
            for name in tonight:
                found.setdefault(name, []).insert(0, (now, None))
            with mock.patch.object(planted_runs, "new_ones", lambda names, now: names if day < 14 else ()):
                self.assertEqual(planted_runs.standing(names, found, now)[1], [])
        self.assertLessEqual(max(started), len(names) / 6 + 1)
        self.assertEqual({len(each) for each in found.values()} - set(times), set())

    def ends(self, command, pages, before=0, wait=()):
        """`before` is how many commits have changed a list more than 14 days ago, and `wait` how many jobs wait in
        each of the runs that haven't ended."""
        def gh(arguments, **_):
            if pages is None:
                return subprocess.CompletedProcess(arguments, 1, "", "HTTP 403: rate limit exceeded")
            asked.append(arguments[-1] if arguments[2] == "graphql" else arguments[2])
            if arguments[2] == "graphql":
                counts = {f"list{number}": {"totalCount": before} for number in range(asked[-1].count("history("))}
                answer = {"data": {"repository": {"object": counts}}}
            elif found := re.search(r"/runs/(\d+)/jobs", asked[-1]):
                # On two pages, and one job of the run works.
                jobs = [{"status": "in_progress"}] + wait[int(found[1])] * [{"status": "queued"}]
                answer = [{"jobs": jobs[:20]}, {"jobs": jobs[20:]}]
            elif found := re.search(r"/actions/runs\?status=(\w+)", asked[-1]):
                answer = [{"workflow_runs": [{"id": number} for number in range(len(wait))
                                             if (number % 2 == 0) == (found[1] == "queued")]}]
            else:
                answer = pages
            return subprocess.CompletedProcess(arguments, 0, json.dumps(answer), "")

        asked = []
        with tempfile.TemporaryDirectory() as scratch, contextlib.redirect_stdout(io.StringIO()) as printed, \
                mock.patch.object(planted_runs, "lists", lambda: ["a", "b"]), \
                mock.patch.object(planted_runs.subprocess, "run", gh), \
                mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": f"{scratch}/summary"}), \
                mock.patch.object(sys, "argv", ["planted_runs.py", command]), \
                contextlib.redirect_stderr(io.StringIO()) as self.beside:
            try:
                ended = planted_runs.main()
            except SystemExit as why:
                ended = why.code
            summary = Path(scratch, "summary")
            return ended, printed.getvalue(), summary.read_text() if summary.exists() else "", asked

    def test_only_a_late_list_fails_and_only_the_nightly_run(self):
        def run(name, days, ended="success"):
            date = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
            return {"display_title": f"Planted bugs, {name}", "created_at": date, "conclusion": ended}

        fine = [{"workflow_runs": [run("a", 2)]}, {"workflow_runs": [run("b", 13.9)]}]
        for command in ("late", "fail"):
            ended, printed, summary, asked = self.ends(command, fine)
            self.assertEqual((ended, len(asked)), (0, 1))
            self.assertIn("branch=alberto/my-fork&", asked[0])
            self.assertIn("| a | 2 days ago | success |  |", printed)
            self.assertIn("| b | 13 days ago | success |  |", summary)
            self.assertNotIn("::", printed)
        # The last one failed, and the good one before it is too old.
        late = [{"workflow_runs": [run("a", 0.1), run("b", 3, "failure"), run("b", 14.1)]}]
        for command, code, word in (("late", 0, "::warning"), ("fail", 1, "::error")):
            ended, printed, summary, _ = self.ends(command, late, 3)
            self.assertEqual(ended, code)
            self.assertIn("| b | 14 days ago | failure | **late** |", summary)
            self.assertIn(f"{word} title=Planted bugs::No good run in the last 14 days", printed)
            self.assertTrue(printed.endswith("these bugs: b\n"))
        # Never a good one: late if the list was there 14 days ago, and not if it is new or not merged yet.
        never = [{"workflow_runs": [run("a", 1), run("b", 3, "failure")]}]
        for before, code, says in ((1, 1, "none in 14 days"), (0, 0, "none yet, and it is new")):
            ended, printed, _, asked = self.ends("fail", never, before)
            self.assertEqual(ended, code)
            self.assertIn(f"| b | {says} | failure |", printed)
            until = datetime.fromisoformat(re.search(r'/planted/b\.toml", until: "([^"]+)"', asked[1])[1])
            self.assertAlmostEqual((datetime.now(timezone.utc) - until) / timedelta(days=1), 14, 2)
            self.assertNotIn("/a.toml", asked[1])
        # However many there are, that is one question.
        self.assertEqual(len(self.ends("fail", [{"workflow_runs": []}])[3]), 2)

    def test_no_list_runs_while_many_jobs_wait(self):
        never = [{"workflow_runs": []}]
        for wait, lists in (((), "a\n"), ((40,), "a\n"), ((20, 20), "a\n"), ((41,), ""), ((0, 41), ""), ((30, 11), "")):
            with self.subTest(wait):
                self.assertEqual(self.ends("next", never, wait=wait)[:2], (0, lists))
                self.assertEqual("More than 40 jobs wait" in self.beside.getvalue(), not lists)
        # Once it's too many it asks no more, and it doesn't ask at all if no list is due.
        self.assertEqual(len(self.ends("next", never, wait=(1, 41, 1, 1, 1))[3]), 3)
        ran = [{"display_title": f"Planted bugs, {name}", "conclusion": "success",
                "created_at": datetime.now(timezone.utc).isoformat()} for name in "ab"]
        self.assertEqual(len(self.ends("next", [{"workflow_runs": ran}], wait=(41,))[3]), 1)

    def test_without_an_answer_from_github(self):
        self.assertEqual(self.ends("late", None)[:2], (0, "::warning title=Planted bugs::GitHub gives no answer: "
                                                          "HTTP 403: rate limit exceeded\n"))
        for command in ("fail", "next"):
            self.assertIn("GitHub gives no answer", self.ends(command, None)[0])


class TestBinaries(unittest.TestCase):
    """ran.sh, on stand-ins that print what a test binary of Cargo or Go prints."""

    def ran(self, name, prints, code=0):
        with tempfile.TemporaryDirectory() as scratch:
            binary = Path(scratch) / name
            binary.write_text(f"#!/bin/sh\ncat <<'EOF'\n{prints}\nEOF\nexit {code}\n")
            binary.chmod(0o755)
            done = subprocess.run(
                [campaigns.SPEC / "ran.sh", binary, "--ignored"],
                env=os.environ | {"CAMPAIGNS": scratch}, capture_output=True, text=True)
            kept = [file.name for file in Path(scratch).glob("tests/*")]
            return done.returncode, "NO TEST RAN" in done.stdout, kept

    def test_it_fails_when_nothing_ran(self):
        none = "running 0 tests\n\ntest result: ok. 0 passed; 0 failed; 0 ignored; 78 filtered out"
        rust, go = "worker_pg-7646659738e172a8", "server.test"
        for name, prints, code, want in [
            (rust, WORKER_PG, 0, (0, False, ["worker_pg.txt"])),
            (rust, none, 0, (1, True, ["worker_pg.txt"])),
            (rust, "test result: FAILED. 1 passed; 1 failed", 101, (101, False, ["worker_pg.txt"])),
            ("rust_out", "a doctest", 0, (0, False, ["rust_out.txt"])),
            (go, "=== RUN   TestA\n--- PASS: TestA (0.00s)\nPASS", 0, (0, False, ["server.test.txt"])),
            (go, "=== RUN   TestA\n--- SKIP: TestA (0.00s)\nPASS", 0, (1, True, ["server.test.txt"])),
            (go, "testing: warning: no tests to run\nPASS", 0, (1, True, ["server.test.txt"])),
            (go, "--- FAIL: TestA (0.00s)\nFAIL", 1, (1, False, ["server.test.txt"])),
        ]:
            with self.subTest(prints):
                self.assertEqual(self.ran(name, prints, code), want)

    def test_it_leaves_out_what_nobody_has_asked_for(self):
        rust, go = "worker_pg-7646659738e172a8", "server.test"
        for name, package, asked, runs in (
                (rust, "bitmagnet-queue", "bitmagnet-queue", True),
                (rust, "bitmagnet-queue", "bitmagnet-db bitmagnet-queue", True),
                (rust, "bitmagnet-queue", "bitmagnet-db\tbitmagnet-queue", True),
                (rust, "bitmagnet-queue", "", True),
                (rust, "bitmagnet-queue", " \t ", True),
                (rust, "bitmagnet-queue", "bitmagnet-db", False),
                (rust, "bitmagnet-queue", "bitmagnet-queue-more", False),
                (go, None, "bitmagnet-db", True)):
            with self.subTest(f"{name} {package}, {asked}"), mock.patch.dict(os.environ, {"ONLY_FOR": asked}):
                os.environ.pop("CARGO_PKG_NAME", None)
                if package:
                    os.environ["CARGO_PKG_NAME"] = package
                prints = WORKER_PG if name == rust else "--- PASS: TestA (0.00s)\nPASS"
                code, _, kept = self.ran(name, prints)
                self.assertEqual((code, bool(kept)), (0, runs))

    def test_torrent_delete_runs_the_whole_round_trip_or_none_of_it(self):
        repo = campaigns.SPEC.parents[3]
        workflow = (repo / ".github/workflows/rust.yml").read_text()
        step = workflow.split("name: Run GraphQL torrent-delete Go-Rust-Go differential\n")[1].split("\n      - name:")[0]
        self.assertIn("--test torrent_delete_mutations_pg", step)
        self.assertIn("TestTorrentDeleteParityGoVerifyAfterRust", step)
        shell = next((line.split("shell: ", 1)[1] for line in step.splitlines() if line.strip().startswith("shell: ")),
                     "bash --noprofile --norc -eo pipefail {0}")
        command = shell.split()
        self.assertEqual(command.pop(), "{0}")
        good = ["seed", "write", "verify"]
        for asked, fail, code, want in [
                ("bitmagnet-queue ensure_job", False, 0, []),
                ("bitmagnet-graphql-extra", False, 0, []),
                ("", False, 0, good),
                (" \t ", False, 0, good),
                ("bitmagnet-queue\tbitmagnet-graphql", False, 0, good),
                ("bitmagnet-graphql", True, 1, ["seed", "write"])]:
            with self.subTest(asked=asked, fail=fail), tempfile.TemporaryDirectory() as scratch:
                script = Path(scratch) / "run.sh"
                script.write_text("echo seed\necho write\n" + ("false | true\n" if fail else "") + "echo verify\n")
                result = subprocess.run([*command, script], cwd=repo, env=os.environ | {"ONLY_FOR": asked},
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, code, result.stderr)
                ran = [line for line in result.stdout.splitlines() if not line.startswith("LEFT OUT: ")]
                self.assertEqual(ran, want)

    def test_a_missing_round_trip_is_an_error_even_when_filtered_out(self):
        for args in ([], ["", "missing"], ["bitmagnet-graphql", "missing"]):
            with self.subTest(args=args), tempfile.TemporaryDirectory() as scratch:
                done = subprocess.run([campaigns.SPEC / "ran.sh", "--for-crate", *args], cwd=scratch,
                                      env=os.environ | {"ONLY_FOR": "bitmagnet-queue"}, capture_output=True)
                self.assertEqual(done.returncode, 2)

    def test_only_a_successful_rust_test_counts_toward_a_manual_selection(self):
        for text, code, passed in (("helper output", 0, False), (WORKER_PG, 1, False), (WORKER_PG, 0, True)):
            with self.subTest(text, code=code), tempfile.TemporaryDirectory() as scratch:
                binary = Path(scratch) / "worker_pg"
                binary.write_text(f"#!/bin/sh\ncat <<'EOF'\n{text}\nEOF\nexit {code}\n")
                binary.chmod(0o755)
                env = os.environ | {"CAMPAIGNS": scratch, "ONLY_FOR": "bitmagnet-queue", "CARGO_PKG_NAME": "bitmagnet-queue"}
                result = subprocess.run([campaigns.SPEC / "ran.sh", binary], env=env, capture_output=True)
                self.assertEqual(result.returncode, code)
                self.assertEqual(Path(scratch, "passed/bitmagnet-queue").is_file(), passed)

    def test_each_binary_has_a_file_for_ephyra(self):
        with tempfile.TemporaryDirectory() as scratch:
            for name in "worker_pg-7646659738e172a8", "job_parity-0123456789abcdef":
                binary = Path(scratch) / name
                binary.write_text("#!/bin/sh\necho $0 >> $EPHYRA_REPORT_JSON\n")
                binary.chmod(0o755)
                subprocess.run([campaigns.SPEC / "ran.sh", binary], check=True,
                               env=os.environ | {"CAMPAIGNS": scratch})
            self.assertEqual(
                {file.name: len(file.read_text().splitlines())
                 for file in Path(scratch).glob("ephyra/*")},
                {"worker_pg.jsonl": 1, "job_parity.jsonl": 1})


if __name__ == "__main__":
    unittest.main()

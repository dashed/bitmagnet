#!/usr/bin/env python3
"""The verdict that campaigns.py gives on reports of the real tools, and on the same reports with
one thing wrong. The reports are cut down to what campaigns.py reads. Needs no tool."""

import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.dont_write_bytecode = True
import campaigns

LIST = """
[job]
model queue_standby::standby  ok
model queue_standby::bug_standby_ignores_the_lag  invariant State::standby_waits_for_the_lag
model sole_settlement::traces  ok in only 0 states
chart worker_loop/WorkerLoop  ok
chart worker_loop/known_limit_full_list_blocks_the_queue  liveness GoodJobsSettle
driver queue_standby::go_queue_server  ok in 300 runs
driver queue_standby::bug_short_lag  diverges
trace sole_settlement/split::traces  matches all 6 lines
trace sole_settlement/split::traces_split_a_single_torrent  invariant State::no_torrent_lost at line 4
trace sole_settlement/split~persisted::traces  diverges at line 6
generated worker_loop  passed 60 tests
test worker_pg::worker_loop::an_altered_run_is_refused  ok

[another job]
generated classification  passed 20000 tests
"""

SPOCK_CHECK = """\
{"spec":"spec/queue_standby.spock","model":"standby","outcome":{"kind":"ok"},"distinct":35019,"seconds":3.4,"expected":"ok","passed":true}
{"spec":"spec/queue_standby.spock","model":"bug_standby_ignores_the_lag","outcome":{"kind":"invariant","name":"State::standby_waits_for_the_lag"},"distinct":21,"seconds":0.1,"expected":"invariant(State::standby_waits_for_the_lag)","passed":true}
{"spec":"spec/sole_settlement.spock","model":"traces","outcome":{"kind":"ok"},"distinct":0,"seconds":0.1,"expected":"ok","passed":true}
"""
SPOCK_TEST = """[
{"spec":"spec/queue_standby.spock","name":"go_queue_server","entry":"spec/drive-go-queue.sh","passed":true,"expected":"ok","actual":"ok","seeds_run":300,"failed_seed":null,"seconds":20.1,"actions_covered":7,"actions_total":7},
{"spec":"spec/queue_standby.spock","name":"bug_short_lag","entry":"spec/drive-go-queue.sh","passed":true,"expected":"diverges","actual":"diverges","seeds_run":1,"failed_seed":0,"original_steps":35,"shrunk_steps":21,"seconds":2.2,"actions_covered":7,"actions_total":7}
]"""
EVERYSTATE = '{"status":"ok","generated":113018,"distinct":28758,"queue":0,"depth":33}'
# It does not name the property that failed.
EVERYSTATE_LIVENESS = '{"status":"liveness","generated":733,"distinct":248,"queue":0,"depth":18}'
TRACE = '{"outcome":{"kind":"matches"},"matched":6}'
TRACE_BROKEN = '{"outcome":{"kind":"invariant","name":"State::no_torrent_lost","line":4},"matched":3}'
TRACE_ALTERED = '{"outcome":{"kind":"diverges","line":6},"matched":5}'
EPHYRA = '{"name":"worker_loop","status":"Passed","seed":20261223,"tests":60,"labels":{"a job settles":58}}\n'
WORKER_PG = """
running 2 tests
test a_sole_worker_splits_a_job_the_loader_refuses_whole ... ok
test worker_loop::an_altered_run_is_refused ... ok

test result: ok. 2 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 274.67s
"""


def reports():
    return {
        "check": SPOCK_CHECK,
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
        yield from campaigns.from_spock_check(reports["check"])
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
            (kept / "ephyra.jsonl").write_text(reports["ephyra"])
        (kept / "tests" / "worker_pg.txt").write_text(reports["worker_pg"])
        with (mock.patch.object(campaigns, "LIST", listed),
              contextlib.redirect_stdout(io.StringIO()) as printed):
            code = campaigns.verdict("job", kept)
        return code, printed.getvalue()


# What is wrong, the report it is in, the text there, what it says instead, the exit code, and a
# line that the job must print.
CASES = [
    ("a driver is gone", "test", SPOCK_TEST, SPOCK_TEST.replace("go_queue_server", "other"), 2,
     "DID NOT RUN driver queue_standby::go_queue_server, which must end with `ok in 300 runs`"),
    ("a driver is new", "test", "go_queue_server", "batch_worker", 2,
     "campaigns.txt, under [job]:\n"
     "driver queue_standby::batch_worker  ok in 300 runs"),
    ("a driver took fewer seeds", "test", '"seeds_run":300', '"seeds_run":1', 1,
     "WRONG END   driver queue_standby::go_queue_server: `ok in 1 runs`, not `ok in 300 runs`"),
    ("a broken driver failed before a step", "test", '"failed_seed":0,"original_steps":35,"shrunk_steps":21,"seconds":2.2,"actions_covered":7',
     '"failed_seed":0,"seconds":2.2,"actions_covered":0', 1,
     "WRONG END   driver queue_standby::bug_short_lag: `diverges before its first step`, not `diverges`"),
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
     "generated worker_loop: `passed 0 tests`, not `passed 60 tests`"),
    ("Ephyra ran out of time", "ephyra", '"status":"Passed","seed":20261223,"tests":60', '"status":"TimedOut","seed":20261223,"tests":53', 2,
     "NO VERDICT  generated worker_loop: error TimedOut after 53 tests"),
    ("Ephyra found a failure", "ephyra", '"status":"Passed","seed":20261223,"tests":60', '"status":"Failed","seed":20261223,"tests":7', 1,
     "WRONG END   generated worker_loop: `failed 7 tests`, not `passed 60 tests`"),
    ("Ephyra ran twice", "ephyra", EPHYRA, EPHYRA * 2, 2, "RAN TWICE   generated worker_loop"),
    ("Ephyra never ran", "ephyra", EPHYRA, None, 2, "DID NOT RUN generated worker_loop"),
    ("the filter matched nothing", "worker_pg", WORKER_PG, "running 0 tests\n", 2,
     "DID NOT RUN test worker_pg::worker_loop::an_altered_run_is_refused"),
    ("a test was skipped", "worker_pg", "is_refused ... ok", "is_refused ... ignored", 1,
     "`ignored`, not `ok`"),
    ("a test beside a listed one is new", "worker_pg", "test a_sole_worker_splits",
     "test worker_loop::splits", 2, "test worker_pg::worker_loop::splits_a_job"),
]


class Verdict(unittest.TestCase):
    maxDiff = None

    def test_the_reports_as_they_are(self):
        code, printed = verdict(reports())
        self.assertEqual(code, 0, printed)
        self.assertIn("Holds: 7\n", printed)
        self.assertIn("Refused, as it must be: 4\n", printed)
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

    def test_a_missing_tool_is_no_verdict(self):
        results, broken = campaigns.collect(campaigns.version("/nonexistent/spock"))
        self.assertEqual((results, len(broken)), ([], 1))
        self.assertIn("did not start", broken[0])


    def test_an_altered_recording_is_one_field_away(self):
        lines = ['{"state":{"a":1,"b":1}}', '{"action":"x","state":{"a":1,"b":2}}']
        with tempfile.TemporaryDirectory() as scratch:
            recorded = Path(scratch) / "run.jsonl"
            recorded.write_text("\n".join(lines))
            altered = campaigns.undone(recorded, "b").splitlines()
            self.assertEqual([json.loads(line)["state"]["b"] for line in altered], [1, 1])
            with self.assertRaises(campaigns.NoVerdict):
                campaigns.undone(recorded, "a")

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
        listed = [{"spec": "s.spock", "name": name, "entry": "drive-a.sh"} for name in ("b", "a")]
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
        self.assertEqual([result[:2] for result in results],
                         [("tool spock", "0.18.0"), ("driver s::a", "ok in 300 runs")])
        self.assertIn("no `test` block starts drive-b.sh; ", broken[0])
        self.assertIn("s.spock --test b --json` gave no report (exit 150)", broken[0])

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
            moved = "generated worker_loop  passed 60 tests\n"
            now = LIST.replace("model sole", "# ").replace("in 300 runs", "in 1 runs")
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
            "::warning::job no longer expects: driver queue_standby::go_queue_server  ok in 300 runs",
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
    """Kani's report, against lines for the job that runs the proofs."""

    WANTED = {"tool kani": "0.69.0", "tool cbmc": "6.11.0",
              "proof bloom::proofs::cells": "2 covers",
              "proof bloom::proofs::entries": "1 covers, any_cell_of for bloom_index"}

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
        self.assertIn("  proof bloom::proofs::cells  2 covers  (40 checks, 2 s)\n", printed)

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
             "WRONG END   proof bloom::proofs::cells: `refuted: attempt to subtract with overflow`"),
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
             "DID NOT RUN proof bloom::proofs::cells"),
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

    def test_the_list_cannot_allow_a_proof_without_a_cover(self):
        def no_cover(_, cells):
            cells["covers"].update(total=0, satisfied=[])

        ended = "error: it has no cover, so nothing shows that it reaches anything"
        wanted = self.WANTED | {"proof bloom::proofs::cells": ended}
        self.assertEqual(self.judge(no_cover, wanted)[0], 2)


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


if __name__ == "__main__":
    unittest.main()

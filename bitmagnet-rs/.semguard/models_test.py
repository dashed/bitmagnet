"""Small regressions for the source checks that run next to the real scan."""

from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import check
import models


class SourceChecks(unittest.TestCase):
    def test_a_marker_belongs_to_one_file_rule_and_line(self):
        name = "example.spock"
        hit = dict(file=name, line=7, rule=models.TRUE, bindings=dict(File=name, Line=7, Name="planted_true"))
        report = dict(files=dict(total=1, computed=1), rules=[dict(name=r) for r in models.FAULTS])
        expected = {(name, 7, models.TRUE): dict(Name="planted_true")}

        def problems(*hits):
            return list(models.problems([name], dict(report, violations=hits), expected.copy()))

        self.assertEqual(problems(hit), [])
        self.assertTrue(problems())
        self.assertTrue(problems(hit, hit))
        for change in (dict(file="different.spock"), dict(line=8), dict(rule="spock/no-hole"),
                       dict(file="different.spock", bindings=dict(hit["bindings"], File="different.spock")),
                       dict(line=8, bindings=dict(hit["bindings"], Line=8)),
                       dict(bindings=dict(hit["bindings"], Name="is_only_for_tests"))):
            with self.subTest(change=change):
                self.assertTrue(problems(dict(hit, **change)))

    def test_only_the_declared_view_is_allowed_to_be_true(self):
        model = """model Run {
    view = State::is_only_for_tests;
}
impl State {
    fn is_only_for_tests(self) -> Bool {
        true
    }
}
"""
        self.assertEqual(list(models.test_views(model)), [5])
        self.assertEqual(list(models.test_views(model.replace("impl State", "impl Other"))), [])
        self.assertIn("model Run", models.without_tests("test unfinished {\n" + model))

    def test_a_workspace_member_must_actually_take_the_lints(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(check, "ROOT", Path(directory)):
            (check.ROOT / "Cargo.toml").write_text('[workspace]\nmembers = ["crates/one"]\n')
            filename = "crates/one/Cargo.toml"
            member = check.ROOT / filename
            member.parent.mkdir(parents=True)
            member.write_text('description = """\n[lints]\nworkspace = true\n"""\n')
            self.assertTrue(list(check.lint_problems([filename])))
            member.write_text("lints.workspace = true # inherited\n")
            self.assertEqual(list(check.lint_problems([filename])), [])
            self.assertTrue(list(check.lint_problems([])))


if __name__ == "__main__":
    unittest.main()

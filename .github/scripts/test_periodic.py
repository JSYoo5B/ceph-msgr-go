import contextlib
import io
import json
from pathlib import Path
import re
import tempfile
import unittest
from unittest import mock

import periodic
from test_tests import MALFORMED, registry, registry_page


NAMES = ["Test%02d" % number for number in range(40)]
RELEASES = {release: NAMES for release in ("18.2.4", "19.2.8", "20.2.6")}


def simulate(days, names=RELEASES, ledger=None, result="pass"):
    ledger = {} if ledger is None else ledger
    for day in range(days):
        for release, chosen in periodic.plan(ledger, names, str(day), jobs=2, minutes=20):
            results = {name: {"result": result, "seconds": 60 + 10 * int(name[-1])} for name in chosen}
            periodic.record(ledger, [{"release": release, "results": results}], "day %03d" % day)
    return ledger


def counts(ledger, name):
    return sum(periodic.runs(ledger, release, name) for release in ledger)


class Plan(unittest.TestCase):
    def test_every_case_and_every_patch_get_an_even_share(self):
        ledger = simulate(60)
        per_case = [counts(ledger, name) for name in NAMES]
        self.assertLessEqual(max(per_case) - min(per_case), 2)
        per_patch = [sum(row["runs"] for row in cell.values()) for cell in ledger.values()]
        self.assertEqual(len(per_patch), len(RELEASES))
        self.assertLessEqual(max(per_patch) - min(per_patch), max(per_patch) // 4)

    def test_a_patch_that_runs_fewer_cases_gets_no_more_than_its_share(self):
        ledger = simulate(60, {**RELEASES, "18.2.4": NAMES[:10]})
        average = {release: sum(row["runs"] for row in cell.values()) / len(cell) for release, cell in ledger.items()}
        self.assertLessEqual(max(average.values()) - min(average.values()), 2)

    def test_a_share_fills_its_time_and_no_more(self):
        ledger = {"20.2.6": {name: {"runs": 1, "seconds": 300} for name in NAMES}}
        for _, chosen in periodic.plan(ledger, RELEASES, "seed", jobs=3, minutes=20):
            self.assertEqual(len(chosen), 4)
            self.assertEqual(len(set(chosen)), 4)

    def test_a_suite_that_has_not_run_fills_a_share(self):
        names = {"20.2.6": ["Test%d suite" % number for number in range(9)]}
        self.assertEqual([len(chosen) for _, chosen in periodic.plan({}, names, "seed")], [1])

    def test_a_case_longer_than_a_share_still_runs(self):
        ledger = {"20.2.6": {"TestLong": {"runs": 1, "seconds": 9999}}}
        self.assertEqual(periodic.plan(ledger, {"20.2.6": ["TestLong"]}, "seed"), [("20.2.6", ["TestLong"])])

    def test_a_new_release_and_a_new_case_come_first(self):
        planned = periodic.plan(simulate(30), {**RELEASES, "21.2.2": NAMES + ["TestNew"]}, "seed", jobs=1, minutes=20)
        self.assertEqual([release for release, _ in planned], ["21.2.2"])
        planned = periodic.plan(simulate(30), {"20.2.6": NAMES + ["TestNew"]}, "seed", jobs=1, minutes=20)
        self.assertIn("TestNew", planned[0][1])

    def test_the_same_day_plans_the_same(self):
        self.assertEqual(periodic.plan({}, RELEASES, "2026-12-29"), periodic.plan({}, RELEASES, "2026-12-29"))


class Record(unittest.TestCase):
    def test_the_last_result_counts_with_the_earlier_runs(self):
        ledger = {"20.2.6": {"TestA": {"runs": 1, "last": "a", "result": "pass", "seconds": 90}}}
        periodic.record(ledger, [{"release": "20.2.6", "results": {"TestA": {"result": "fail", "seconds": 7}}}], "b")
        self.assertEqual(ledger, {"20.2.6": {"TestA": {"runs": 2, "last": "b", "result": "fail", "seconds": 7}}})

    def test_the_table_names_what_fails(self):
        names = {"20.2.6": ["Test01"]}
        rows = [line for line in periodic.table(simulate(3, names, result="fail"), names).splitlines() if line.startswith("| 20")]
        self.assertEqual(rows, ["| 20.2.6 | 1 of 1 | 3 | 3 | day 002 | Test01 |"])

    def test_the_commands_read_and_write_the_ledger(self):
        with tempfile.TemporaryDirectory() as directory, registry(), \
                mock.patch.object(periodic.tests, "write_output") as write:
            ledger, table = Path(directory, "periodic.json"), Path(directory, "README.md")
            cases, others = periodic.tests.find_cases()
            periodic.main(["plan", "--ledger", str(ledger)])
            jobs = json.loads(write.call_args[0][1])
            self.assertEqual({job["release"] for job in jobs}, set(periodic.tests.RELEASES))
            areas = {job["release"]: {cases[name].area for name in job["cases"]} for job in jobs}
            self.assertLessEqual(areas["19.2.8"], {"mon", "mgr", "mds", "rbd", "rgw"})
            self.assertEqual(areas["18.2.7"], {"rbd"})
            self.assertEqual(areas["17.2.8"], {"rbd"})
            job, name = jobs[0], jobs[0]["cases"][0]
            result = Path(directory, "results.json")
            result.write_text(json.dumps({**job, "results": {name: {"result": "pass", "seconds": 9}}}))
            periodic.main(["record", "--ledger", str(ledger), "--table", str(table), str(result)])
            self.assertEqual(json.loads(ledger.read_text())[job["release"]][name]["runs"], 1)
            self.assertIn("| %s | 1 of " % job["release"], table.read_text())
            self.assertRegex(table.read_text(), r"\| 21\.2\.2 \| \d of %d \|" % len(periodic.tests.select(["all"], cases, others, "21.2.2")))

    def releases(self, ledger):
        """What a day visits."""
        with mock.patch.object(periodic.tests, "write_output") as write:
            periodic.main(["plan", "--ledger", str(ledger)])
        jobs = json.loads(write.call_args[0][1])
        return {job["release"]: job for job in jobs}

    def test_a_later_patch_is_visited_as_soon_as_it_is_published(self):
        pinned = set(periodic.tests.RELEASES)
        cases, _ = periodic.tests.find_cases()
        with tempfile.TemporaryDirectory() as directory:
            ledger, table, result = (Path(directory, name) for name in ("periodic.json", "README.md", "results.json"))
            # Every pinned patch has run before, so the new one comes first although
            # the patches together are more than the jobs of a run.
            ran = {"runs": 1, "last": "2026-12-01", "result": "pass", "seconds": 9}
            ledger.write_text(json.dumps({release: {names[0]: ran} for release, names in periodic.automatic(pinned).items()}))
            with registry("18.2.6", "19.2.7", "19.2.10", "19.2.10-20261201"):
                planned = self.releases(ledger)
            self.assertIn("19.2.10", planned)
            self.assertLessEqual(set(planned), pinned | {"19.2.10"})
            self.assertEqual(len(planned), periodic.JOBS)
            self.assertLessEqual({cases[name].area for name in planned["19.2.10"]["cases"]}, {"mon", "mgr", "mds", "rbd", "rgw"})
            name = planned["19.2.10"]["cases"][0]
            result.write_text(json.dumps({**planned["19.2.10"], "results": {name: {"result": "fail", "seconds": 9}}}))
            # The results of the day are written down whatever the registry says by then.
            with registry(error="timed out"):
                periodic.main(["record", "--ledger", str(ledger), "--table", str(table), str(result)])
            self.assertRegex(table.read_text(), r"\| 19\.2\.10 \| 1 of \d+ \| .* \| %s \|" % re.escape(name))

    def test_without_the_registry_the_pinned_patches_are_visited(self):
        printed = io.StringIO()
        with registry(error="timed out"), contextlib.redirect_stderr(printed):
            self.assertEqual(set(self.releases(Path("missing"))), set(periodic.tests.RELEASES))
        self.assertIn("::warning title=No newer patches of Ceph 19::the Ceph registry could not be read (timed out)", printed.getvalue())

    def test_a_malformed_registry_page_keeps_the_pinned_patches(self):
        for page in MALFORMED:
            printed = io.StringIO()
            with self.subTest(page), registry_page(page), contextlib.redirect_stderr(printed):
                self.assertEqual(set(self.releases(Path("missing"))), set(periodic.tests.RELEASES))
                self.assertIn("::warning title=No newer patches of Ceph 19::the Ceph registry could not be read", printed.getvalue())

    def test_a_ledger_of_patches_that_no_longer_run_does_not_stop_it(self):
        self.assertEqual(periodic.visited({"19.2.7": {}, "17.2.7": {}, "19.2.9": {}}), [*periodic.tests.RELEASES, "19.2.9"])


if __name__ == "__main__":
    unittest.main()

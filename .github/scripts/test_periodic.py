import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import periodic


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
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(periodic.tests, "write_output") as write:
            ledger, table = Path(directory, "periodic.json"), Path(directory, "README.md")
            cases, others = periodic.tests.find_cases()
            periodic.main(["plan", "--ledger", str(ledger)])
            jobs = json.loads(write.call_args[0][1])
            self.assertEqual({job["release"] for job in jobs}, set(periodic.tests.RELEASES))
            areas = {job["release"]: {cases[name].area for name in job["cases"]} for job in jobs}
            self.assertLessEqual(areas["19.2.8"], {"rbd", "rgw"})
            job, name = jobs[0], jobs[0]["cases"][0]
            result = Path(directory, "results.json")
            result.write_text(json.dumps({**job, "results": {name: {"result": "pass", "seconds": 9}}}))
            periodic.main(["record", "--ledger", str(ledger), "--table", str(table), str(result)])
            self.assertEqual(json.loads(ledger.read_text())[job["release"]][name]["runs"], 1)
            self.assertIn("| %s | 1 of " % job["release"], table.read_text())
            self.assertRegex(table.read_text(), r"\| 19\.2\.8 \| \d of %d \|" % len(periodic.tests.select(["all"], cases, others, "19.2.8")))


if __name__ == "__main__":
    unittest.main()

import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock

import periodic
from test_tests import registry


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

    def test_failed_patch_and_case_win_until_they_pass(self):
        ledger = {"old": {"failed": {"runs": 10, "result": "fail", "seconds": 1200}}}
        names = {"new": ["other"], "old": ["new", "failed"]}
        self.assertEqual(periodic.plan(ledger, names, "seed", jobs=1), [("old", ["failed"])])
        periodic.record(ledger, [{"release": "old", "results": {"failed": {"result": "pass", "seconds": 1200}}}], "today")
        self.assertEqual(periodic.plan(ledger, names, "seed", jobs=1), [("new", ["other"])])

    def test_fill_around_a_case_that_would_not_fit(self):
        ledger = {"v": {"first": {"runs": 1, "seconds": 800}, "large": {"runs": 2, "seconds": 500},
                        "small": {"runs": 3, "seconds": 400}}}
        self.assertEqual(periodic.plan(ledger, {"v": list(ledger["v"])}, "seed"), [("v", ["first", "small"])])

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
    def test_diagnostics_only_upload_needs_a_complete_retry(self):
        job, = periodic.tests.matrix([("20.2.6", [periodic.tests.job(["A"], "rotation", "20.2.6")])])
        rows = [{"name": title, "run_attempt": n, "started_at": f"start {n}", "completed_at": f"end {n}"}
                for title, n in [("Plan", 1), (job["title"], 1), (job["title"], 2)]]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first, retry = [root / f"attempt-{n}-{job['artifact']}" for n in (1, 2)]
            uploads = [{"artifacts": [{"name": path.name} for path in (first, retry)]}]
            checkpoint = {}

            def collect():
                return periodic.unrecorded(root, "123", checkpoint, [job], [{"jobs": rows}], uploads)

            for path in (first, retry):
                path.mkdir()
                (path / "fixture.log").write_text("interrupted")
            report = {**job, "finished": "2027-01-01T12:00:00Z", "results": {"A": {"result": "pass", "seconds": 5}}}
            (first / "results.json").write_text(json.dumps(report))
            with self.assertRaisesRegex(ValueError, "attempt-2-20.2.6 rotation"):
                collect()
            (retry / "results.json").write_text(json.dumps(report))
            (first / "results.json").write_text("{")
            with self.assertRaises(json.JSONDecodeError):
                collect()
            (first / "results.json").unlink()
            (first / "fixture.log").unlink()
            with self.assertRaisesRegex(ValueError, "attempt-1-20.2.6 rotation"):
                collect()
            (first / "fixture.log").write_text("interrupted")
            self.assertEqual(checkpoint, {})
            self.assertEqual(collect(), [report])
            self.assertEqual(checkpoint, {"123": 2})
            self.assertEqual(collect(), [])

    def test_record_only_retry_and_partial_native_reruns(self):
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(periodic, "automatic", return_value=RELEASES):
            root = Path(directory)
            ledger, table = root / "periodic.json", root / "README.md"

            def rotation(release):
                job = periodic.tests.job(["Test00"], "rotation", release)
                return periodic.tests.matrix([(release, [job])])[0]

            plan = [rotation("18.2.4"), rotation("19.2.8")]
            latest = {"Plan": 1, **{job["title"]: 1 for job in plan}}
            retained = []
            earlier = []

            def save(attempt, release, result, finished):
                path = root / "results" / ("attempt-%d-%s rotation" % (attempt, release))
                path.mkdir(parents=True, exist_ok=True)
                retained.append({"name": path.name})
                job = {**rotation(release), "finished": finished, "results": {"Test00": {"result": result, "seconds": 10}}}
                (path / "results.json").write_text(json.dumps(job))

            def retry(run="123"):
                jobs = root / "jobs.json"
                rows = [{"name": title, "run_attempt": number, "started_at": f"start {number}",
                         "completed_at": f"end {number}"} for title, number in latest.items()]
                # The API also lists reused jobs under the new attempt.
                copies = [{**row, "run_attempt": max(latest.values())} for row in rows
                          if row["run_attempt"] < max(latest.values())]
                jobs.write_text(json.dumps([{"jobs": copies}, {"jobs": rows + earlier}]))
                uploads = root / "uploads.json"
                uploads.write_text(json.dumps([{"artifacts": retained[:2]}, {"artifacts": retained[2:]}]))
                periodic.main(["record", "--ledger", str(ledger), "--table", str(table),
                               "--run-id", run, "--artifacts", str(root / "results"),
                               "--plan", json.dumps(plan), "--jobs", str(jobs), "--uploads", str(uploads)])
                return json.loads(ledger.read_text())

            # Record failed before publishing. Attempt 2 has no native jobs.
            with self.assertRaisesRegex(ValueError, "no native results"):
                retry()
            self.assertFalse(ledger.exists())
            save(1, "18.2.4", "fail", "2026-12-29T12:00:00Z")
            with self.assertRaisesRegex(ValueError, "attempt-1-19.2.8 rotation"):
                retry()
            self.assertFalse((root / "attempts.json").exists())
            save(1, "19.2.8", "pass", "2026-12-29T12:10:00Z")
            first = retry()
            self.assertEqual(first["18.2.4"]["Test00"]["last"], "2026-12-29")
            patch, cases = periodic.plan(first, RELEASES, "retry", jobs=1)[0]
            self.assertEqual((patch, cases[0]), ("18.2.4", "Test00"))
            self.assertEqual(retry(), first, "retry after push must not count the same jobs twice")
            # An already published pass cannot stand in for a new execution.
            latest[plan[1]["title"]] = 2
            with self.assertRaisesRegex(ValueError, "attempt-2-19.2.8 rotation"):
                retry()
            latest[plan[1]["title"]] = 1
            # Two native attempts accumulated since publication. A numerical
            # sort must put attempt 10 after 3, and neither reran the other patch.
            save(3, "18.2.4", "fail", "2026-12-30T12:00:00Z")
            earlier.append({"name": plan[0]["title"], "run_attempt": 3, "started_at": "start 3", "completed_at": "end 3"})
            latest[plan[0]["title"]] = 10
            # The unpublished failure cannot fill a missing retry.
            with self.assertRaisesRegex(ValueError, "attempt-10-18.2.4 rotation"):
                retry()
            self.assertEqual(json.loads((root / "attempts.json").read_text()), {"123": 1})
            save(10, "18.2.4", "pass", "2026-12-31T12:00:00Z")
            # A later pass cannot hide the loss of an unpublished failure.
            failure = root / "results" / "attempt-3-18.2.4 rotation"
            failure.rename(root / "missing")
            with self.assertRaisesRegex(ValueError, "attempt-3-18.2.4 rotation"):
                retry()
            self.assertEqual(json.loads(ledger.read_text()), first)
            self.assertEqual(json.loads((root / "attempts.json").read_text()), {"123": 1})
            (root / "missing").rename(failure)
            damaged = root / "results" / "attempt-10-18.2.4 rotation" / "results.json"
            original = damaged.read_bytes()
            damaged.write_bytes(b"{")
            with self.assertRaises(json.JSONDecodeError):
                retry()
            self.assertEqual(json.loads(ledger.read_text()), first)
            for change in ({"results": {}}, {"cases": ["Other"]}, {"release": "19.2.8"}):
                damaged.write_text(json.dumps({**json.loads(original), **change}))
                with self.assertRaises(ValueError):
                    retry()
                self.assertEqual(json.loads(ledger.read_text()), first)
                self.assertEqual(json.loads((root / "attempts.json").read_text()), {"123": 1})
            damaged.write_bytes(original)
            # The API can list attempt 3 again under an intervening Record-only
            # retry. A report for that copy would count the same failure twice.
            earlier.append({**earlier[0], "run_attempt": 4})
            save(4, "18.2.4", "fail", "2026-12-30T12:00:00Z")
            with self.assertRaisesRegex(ValueError, "no execution for attempt-4"):
                retry()
            self.assertEqual(json.loads(ledger.read_text()), first)
            self.assertEqual(json.loads((root / "attempts.json").read_text()), {"123": 1})
            (root / "results" / retained.pop()["name"] / "results.json").unlink()
            published = retry()
            self.assertEqual(published["18.2.4"]["Test00"]["runs"], 3)
            self.assertEqual(published["18.2.4"]["Test00"]["result"], "pass")
            self.assertEqual(published["19.2.8"], first["19.2.8"])
            self.assertEqual(retry(), published)
            # Another run has its own attempt 1. Its delayed result must
            # count without restoring a failure from before the latest pass.
            for path in (root / "results").glob("*/results.json"):
                path.unlink()
            retained.clear()
            earlier.clear()
            plan.pop()
            latest = {"Plan": 1, plan[0]["title"]: 1}
            save(1, "18.2.4", "fail", "2026-12-31T11:00:00Z")
            delayed = retry("124")["18.2.4"]["Test00"]
            self.assertEqual(delayed, {**published["18.2.4"]["Test00"], "runs": 4})

    def test_a_new_plan_preserves_the_previous_selection(self):
        self.check_new_plan("20.2.6", "A", "B")

    def test_a_new_plan_keeps_the_previous_mixed_rotation(self):
        release = periodic.tests.DEFAULT
        cases = periodic.automatic()[release]
        mixed = next(name for name in cases if " rgw_ceph=" in name)
        single = next(name for name in cases if name.split()[0] == mixed.split()[0] and "_ceph=" not in name)
        self.check_new_plan(release, mixed, single)

    def check_new_plan(self, release, first, second):
        def rotation(name):
            job = periodic.tests.job([name], "rotation", release)
            return periodic.tests.matrix([(release, [job])])[0]

        before, after = rotation(first), rotation(second)
        jobs = [{"name": title, "run_attempt": n, "started_at": f"start {n}", "completed_at": f"end {n}"}
                for n, job in enumerate([before, after], 1) for title in ("Plan", job["title"])]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for n, job in enumerate([before, after], 1):
                path = root / ("attempt-%d-%s" % (n, job["artifact"]))
                path.mkdir()
                result = {job["cases"][0]: {"result": "fail" if n == 1 else "pass", "seconds": 5}}
                (path / "results.json").write_text(json.dumps({**job, "finished": "2027-01-01T12:00:00Z", "results": result}))
            with self.assertRaisesRegex(ValueError, "missing job"):
                periodic.unrecorded(root, "123", {}, [after], [{"jobs": jobs[:-1]}], [])
            saved = periodic.unrecorded(root, "123", {}, [after], [{"jobs": jobs}], [])
            self.assertEqual([row["cases"] for row in saved], [[first], [second]])
            self.assertEqual(saved[0]["results"][first]["result"], "fail")

    def test_previous_job_must_be_a_rotation_with_its_own_peers(self):
        release = "20.2.6"
        case = "A rgw_ceph=19.2.9"
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, "results.json")
            for name in ("rgw with 19.2.9", "rotation", "rotation with 19.2.8"):
                with self.subTest(name=name):
                    job, = periodic.tests.matrix([(release, [periodic.tests.job([], name, release)])])
                    report = {**job, "cases": [case], "finished": "2027-01-01T12:00:00Z",
                              "results": {case: {"result": "pass", "seconds": 5}}}
                    path.write_text(json.dumps(report))
                    with self.assertRaisesRegex(ValueError, "unexpected Periodic artifact"):
                        periodic.previous_rotation(path, job["artifact"])

    def test_replanning_keeps_a_failure_across_an_interrupted_retry(self):
        release = "21.2.2"
        cases = ["B mgr_ceph=20.2.6", "A osd_ceph=19.2.9"]
        before, after = periodic.tests.matrix([(release, [
            periodic.tests.job(cases, "rotation", release),
            periodic.tests.job(["C"], "rotation", release),
        ])])
        # Plan keeps the chosen order even when the peers in the title are sorted.
        before["cases"] = cases
        jobs = [{"name": title, "run_attempt": n, "started_at": f"start {n}", "completed_at": f"end {n}"}
                for n, title in [(1, "Plan"), (1, before["title"]), (2, before["title"]), (3, "Plan"), (3, after["title"])]]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first, interrupted, last = [root / f"attempt-{n}-{job['artifact']}"
                                        for n, job in enumerate([before, before, after], 1)]
            uploads = [{"artifacts": [{"name": path.name} for path in (first, interrupted, last)]}]
            attempts = {}

            def collect():
                return periodic.unrecorded(root, "123", attempts, [after], [{"jobs": jobs}], uploads)

            last.mkdir()
            (last / "results.json").write_text(json.dumps({
                **after, "finished": "2027-01-03T12:00:00Z", "results": {"C": {"result": "pass", "seconds": 5}}}))
            interrupted.mkdir()
            (interrupted / "fixture.log").write_text("interrupted")
            with self.assertRaisesRegex(ValueError, "missing download for attempt-1"):
                collect()
            first.mkdir()
            report = {**before, "finished": "2027-01-01T12:00:00Z",
                      "results": {name: {"result": "fail", "seconds": 5} for name in cases}}
            (first / "results.json").write_text(json.dumps({**report, "results": {}}))
            with self.assertRaisesRegex(ValueError, "exactly one result"):
                collect()
            self.assertEqual(attempts, {})
            (first / "results.json").write_text(json.dumps(report))
            ledger = periodic.record({}, collect(), "today")
            self.assertEqual({name: (row["runs"], row["result"]) for name, row in ledger[release].items()},
                             {cases[0]: (1, "fail"), cases[1]: (1, "fail"), "C": (1, "pass")})
            self.assertEqual(attempts, {"123": 3})
            self.assertEqual(collect(), [])

    def test_the_last_result_counts_with_the_earlier_runs(self):
        ledger = {"20.2.6": {"TestA": {"runs": 1, "last": "a", "result": "pass", "seconds": 90}}}
        periodic.record(ledger, [{"release": "20.2.6", "results": {"TestA": {"result": "fail", "seconds": 7}}}], "b")
        self.assertEqual(ledger, {"20.2.6": {"TestA": {"runs": 2, "last": "b", "result": "fail", "seconds": 7}}})

    def test_the_table_names_what_fails(self):
        names = {"20.2.6": ["Test01", "Test02", "Test03"]}
        ledger = {"20.2.6": {"Test01": {"runs": 1, "result": "fail", "last": "2026-12-29"},
                            "Test02": {"runs": 1, "result": "pass", "last": "2027-01-01"},
                            "removed": {"runs": 2, "result": "fail", "last": "2026-01-01"}}}
        self.assertIn("| 20.2.6 | 2 of 3 | 0 | 1 | 2027-01-01 | 4 days (some never run) | Test01 |",
                      periodic.table(ledger, names, "2027-01-02"))
        self.assertIn("| 1 day (some never run) |",
                      periodic.table({"20.2.6": {"Test02": ledger["20.2.6"]["Test02"]}}, names, "2027-01-02"))

    def test_the_commands_read_and_write_the_ledger(self):
        with tempfile.TemporaryDirectory() as directory, registry(), \
                mock.patch.object(periodic.tests, "write_output") as write:
            ledger, table = Path(directory, "periodic.json"), Path(directory, "README.md")
            cases, others = periodic.tests.find_cases()
            periodic.main(["plan", "--ledger", str(ledger)])
            jobs = json.loads(write.call_args[0][1])
            self.assertEqual(len(jobs), periodic.JOBS)
            active = periodic.automatic()
            for job in jobs:
                self.assertLessEqual(set(job["cases"]), set(active[job["release"]]))
            job, name = jobs[0], jobs[0]["cases"][0]
            result = Path(directory, "results.json")
            result.write_text(json.dumps({**job, "results": {name: {"result": "pass", "seconds": 9}}}))
            periodic.main(["record", "--ledger", str(ledger), "--table", str(table), str(result)])
            self.assertEqual(json.loads(ledger.read_text())[job["release"]][name]["runs"], 1)
            self.assertIn("| %s | 1 of " % job["release"], table.read_text())
            self.assertRegex(table.read_text(), r"\| 21\.2\.2 \| \d of %d \|" % len(periodic.tests.select(["all"], cases, others, "21.2.2")))

    def test_only_reviewed_patches_rotate_even_if_the_registry_is_down(self):
        tests = periodic.tests
        cases, others = tests.find_cases()
        for registry_state in (registry("19.2.10"), registry(error="offline")):
            with registry_state:
                names = periodic.automatic()
            self.assertEqual(set(names), set(tests.RELEASES) | set(tests.PROBES))
            for release in tests.RELEASES:
                self.assertEqual(set(names[release]), set(tests.select(["all"], cases, others, release)))
            for release in tests.PROBES:
                self.assertEqual(names[release], tests.probe_cases(cases))


if __name__ == "__main__":
    unittest.main()

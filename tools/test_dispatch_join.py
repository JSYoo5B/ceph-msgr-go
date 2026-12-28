import unittest

import dispatch_join as join
import periodic_plan


SHA = "a" * 40
SID = "mon-mgr.aes256k.ip4.crc.host"


def job(**changes):
    record = dict(id=1, run_id=7, run_attempt=2, run_url="https://api.github.com/repos/example/client/actions/runs/7",
                  created_at="2026-12-22T01:00:00Z", started_at="2026-12-22T01:00:01Z",
                  name="ceph (0) / 0 " + SID, labels=["ubuntu-24.04"], conclusion="success")
    return dict(record, **changes)


def plan(*rows):
    return dict(batch_ids=[0], batches=[dict(batch=0, include=list(rows))])


class DispatchTest(unittest.TestCase):
    def report(self, jobs, selection=None, **options):
        return join.reconcile("example/client", 7, 2, selection or plan(dict(scenario=SID)), jobs, **options)

    def test_historical_allocator_is_not_a_scenario(self):
        for prefix in ("ceph", "Native"):
            name = prefix + " (0) / capacity / allocate"
            report = self.report([job(), job(id=2, name=name), job(id=3, name=name + " extra")])
            self.assertEqual([j["state"] for j in report["jobs"]], ["observed", "out_of_scope", "unexpected"])

    def test_display_names_and_frozen_names(self):
        row = dict(scenario="mds.aes256k.ip4.t-suite-abcdef", test_run="^TestCephMDS(Sessions|Commands)Integration$")
        actual = job(name="Native (0) / MDS sessions +1 test")
        self.assertEqual(self.report([actual], plan(row))["planned"][0]["state"], "observed")
        frozen = dict(batches=[dict(batch=0, include=[row], names=["Frozen"])])
        for workflow, name, state in (("qualification", "Frozen", "observed"),
                                      ("qualification", "MDS sessions +1 test", "missing"),
                                      ("periodic", "Frozen", "observed")):
            report = self.report([job(name="Native (0) / " + name)], frozen, workflow=workflow)
            self.assertEqual(report["planned"][0]["state"], state)
        frozen["batches"][0]["names"] = ["Frozen", "Extra"]
        self.assertEqual(self.report([actual], frozen)["planned"][0]["state"], "malformed")

    def test_accounting(self):
        jobs = [job(), job(id=2), job(id=3, name="Plan"), None, job(id=True),
                job(id=5, run_url="https://api.github.com/repos/other/client/actions/runs/7"),
                job(id=6, run_id=8), job(id=7, run_attempt=3), job(id=8, labels=["ubuntu-24.04-arm"]),
                job(id=9, name="ceph (3) / 0 " + SID)]
        report = self.report({"jobs": jobs}, plan(dict(scenario=SID), dict(scenario="other"), {}, None))
        self.assertEqual([j["state"] for j in report["planned"]], ["duplicate", "missing", "malformed", "malformed"])
        self.assertEqual([j["state"] for j in report["jobs"]],
                         ["duplicate", "duplicate", "out_of_scope", "malformed", "malformed",
                          "foreign", "foreign", "foreign", "wrong_arch", "unexpected"])

    def test_ambiguous_release_and_repetition(self):
        row = dict(scenario=SID, arch="arm64")
        actual = job(name="Native (0) / " + SID, labels=["ubuntu-24.04-arm"])
        report = self.report([actual], plan(row, row), workflow="qualification")
        self.assertEqual([j["state"] for j in report["planned"] + report["jobs"]], ["ambiguous"] * 3)
        selection = dict(batches=[dict(batch=i, include=[row]) for i in range(2)])
        report = self.report([actual], selection, workflow="qualification")
        self.assertEqual([j["state"] for j in report["planned"]], ["observed", "missing"])

    def test_partial_page_and_inconsistent_plan(self):
        with self.assertRaisesRegex(ValueError, "incomplete listing"):
            self.report({"total_count": 2, "jobs": [job()]})
        with self.assertRaisesRegex(ValueError, "batch_ids"):
            self.report([], dict(plan(dict(scenario=SID)), batch_ids=[]))

    def test_sequence_and_duplicate_id(self):
        selection = plan(dict(scenario=SID, scenarios=SID + " other", sequence_rows="2"))
        actual = job(name=job()["name"] + " (2 rows)")
        entry = self.report([actual], selection)["planned"][0]
        self.assertEqual(entry["profiles"], [SID, "other"])
        self.assertEqual((entry["state"], entry["checkout"], entry["test_result"]), ("observed", "unknown", "unknown"))
        self.assertEqual(self.report([actual, job(name="Plan")], selection)["planned"][0]["state"], "duplicate")

    def test_rerun_timestamps(self):
        selection = plan(dict(scenario=SID))
        copied = job(run_attempt=3, started_at="2026-12-22T00:59:00Z")
        report = join.reconcile("example/client", 7, 3, selection, [copied])
        self.assertEqual(report["planned"][0]["state"], "carried")
        self.assertEqual(report["jobs"][0]["attempt"], "unknown")
        self.assertEqual(report["jobs"][0]["listed_attempt"], 3)
        self.assertEqual(report["planned"][0]["test_result"], "unknown")
        earlier = self.report([job(run_attempt=1)])["jobs"][0]
        self.assertEqual((earlier["state"], earlier["attempt"]), ("carried", 1))
        for start in (None, "invalid"):
            entry = self.report([job(started_at=start)])["jobs"][0]
            self.assertEqual((entry["state"], entry["attempt"]), ("unknown_attempt", "unknown"))
        same = self.report([job(started_at=job()["created_at"])])["jobs"][0]
        self.assertEqual((same["state"], same["attempt"]), ("observed", 2))

    def test_history_belongs_to_original_attempt(self):
        selection = periodic_plan.record(7, SHA, b'{"batches":[{"batch":0,"include":[{"scenario":"test"}]}],"batch_ids":[0]}\n')
        record = dict(schema=join.scenario_history.SCHEMA, run_id=7, attempt=1, job="native", profiles=["test"],
                      source=dict(commit=SHA), identity=dict(profiles=["test"], arch="amd64", kind="native"),
                      phases=dict(prepare_checkout="success", prepare_bind_batch="success", prepare_bind_commit="success",
                                  test_result="failed", test_evidence="partial"))

        def entry(*history):
            actual = job(id=27, run_attempt=2, name="ceph (0) / 0 test",
                         started_at="2026-12-21T23:00:00Z", completed_at="2026-12-21T23:05:00Z")
            return self.report([actual], selection, history=history)["planned"][0]

        observed = entry(record)
        self.assertEqual((observed["state"], observed["checkout"], observed["test_result"], observed["test_evidence"]),
                         ("carried", SHA, "failed", "partial"))
        for rows in ([], [record, record], [dict(record, attempt=2)], [dict(record, source={})],
                     [dict(record, phases={"test_result": "passed"})], [dict(record, identity=None)]):
            self.assertEqual(entry(*rows)["test_result"], "unknown")
        with self.assertRaises(ValueError):
            self.report([], dict(selection, run=8))

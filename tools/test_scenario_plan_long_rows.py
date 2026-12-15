"""The long rows: a budget of their own, planned only by identifier.

scenario_plan.py LONG_ROW_MINUTES lists the row parameter values whose
measured interval does not fit an ordinary job (the 60-minute soak rows).
These checks keep such a row out of `all` and `group:`, alone in its job, with
the planner's job_minutes that native-scenarios.yml honors, and keep a row
from setting that budget itself.
"""
import re
import unittest

import native_env
import scenario_plan as plan

WORKFLOW = plan.ROOT / ".github" / "workflows" / "native-scenarios.yml"


class LongRowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scenarios = plan.load_catalog()
        cls.long = [entry for entry in cls.scenarios if plan.long_row_minutes(entry["params"])]

    def test_the_soak_rows_of_an_hour_are_the_long_rows(self):
        self.assertEqual(sorted(entry["id"] for entry in self.long), [
            "osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.osd-soak-60m.t-osdsoak",
            "osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.osd-soak-60m.t-osdsoakfailover"])
        # The four-minute pair keeps the ordinary job and the default coverage.
        self.assertIsNone(plan.long_row_minutes({"osd_soak": "4m"}))

    def test_broad_selectors_leave_long_rows_out_and_name_them(self):
        for selector in ("all", "group:osd"):
            with self.subTest(selector=selector):
                chosen, explanation = plan.select(self.scenarios, [selector])
                ids = {entry["id"] for entry in chosen}
                self.assertFalse(ids & {entry["id"] for entry in self.long})
                for entry in self.long:
                    self.assertIn("long row %s is planned only by its identifier" % entry["id"], explanation[0])
        chosen, _ = plan.select(self.scenarios, ["all"] + [entry["id"] for entry in self.long])
        self.assertEqual(len(chosen), len(self.scenarios))

    def test_a_named_long_row_runs_alone_with_its_budget(self):
        planned = plan.matrix(self.long, plan.plan_sources())["include"]
        self.assertEqual(len(planned), len(self.long))
        for job, entry in zip(planned, self.long):
            self.assertEqual(job, dict(entry["params"], scenario=entry["id"], job_minutes="90"))
            self.assertNotIn("test_sequence", job)
        # The steady row is shareable; even beside another shareable row of
        # its configuration it would not join a fixture sequence.
        twin = dict(self.long[0], id=self.long[0]["id"] + "-twin")
        self.assertEqual([len(job) for job in plan.jobs([self.long[0], twin], plan.plan_sources())], [1, 1])

    def test_ordinary_jobs_carry_no_budget(self):
        ordinary = [entry for entry in self.scenarios if entry["params"].get("osd_soak") == "4m"]
        self.assertEqual(len(ordinary), 1)
        self.assertNotIn(plan.JOB_MINUTES, plan.job_parameters(ordinary))

    def test_a_row_cannot_set_its_own_budget(self):
        row = dict(self.scenarios[0], params=dict(self.scenarios[0]["params"], job_minutes="300"))
        problems = plan.validate_catalog([row])
        self.assertTrue(any("job_minutes" in problem for problem in problems), problems)
        self.assertIn(plan.JOB_MINUTES, native_env.PLANNER_KEYS)
        self.assertNotIn("CEPH_MSGR_TEST_JOB_MINUTES", native_env.environment(plan.job_parameters(self.long)))

    def test_the_workflow_honors_exactly_the_listed_budgets(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        job = re.findall(r"(?m)^    timeout-minutes: (.+)$", text)
        self.assertEqual(len(job), 1)
        retry, ordinary = job[0].split(")) || ", 1)
        self.assertTrue(retry.startswith("${{ inputs.release_retry && ("))
        pattern = r"matrix\.job_minutes == '(\d+)' && (\d+)"
        honored = re.findall(pattern, ordinary)
        self.assertEqual(re.findall(pattern, retry), [(quoted, str(2 * int(bare))) for quoted, bare in honored])
        self.assertTrue(all(quoted == bare for quoted, bare in honored), honored)
        self.assertEqual(sorted(quoted for quoted, _ in honored), sorted(set(plan.LONG_ROW_MINUTES.values())))
        for minutes in plan.LONG_ROW_MINUTES.values():
            # #305: at most 90 minutes per workload; GitHub's own job limit is 360.
            self.assertLessEqual(int(minutes), 180)


if __name__ == "__main__":
    unittest.main()

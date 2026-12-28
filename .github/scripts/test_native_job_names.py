"""Display names must identify every native job of a run without hiding its scenario."""
from pathlib import Path
import re
import sys
import unittest

import native_job_names as display

ROOT = Path(__file__).resolve().parents[2]
sys.path.append(str(ROOT / "tools"))
import automatic_native
import release
import scenario_plan

CRC = ".aes.ip4.crc.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-"
SECURE = ".aes256k.ip4.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-"


class DisplayNames(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = scenario_plan.load_catalog_document()
        cls.jobs = {row["id"]: dict(row["params"], scenario=row["id"]) for row in cls.catalog["scenarios"]}

    def test_every_declared_row_has_its_own_readable_name(self):
        names = {}
        for sid, job in self.jobs.items():
            name = display.label(job)
            with self.subTest(scenario=sid):
                self.assertNotIn(name, names, "same name as " + names.get(name, ""))
                self.assertNotRegex(name, r"suite-[0-9a-f]{6}|\.t-|legacy|  |^\W|\W$")
                # A long test name may use the space. The settings may not.
                self.assertLessEqual(len(name.partition(" \u00b7 ")[2]), 80)
                words = name.partition(" \u00b7 ")[0].split()
                self.assertFalse([word for word, after in zip(words, words[1:]) if word.lower() == after.lower()])
            names[name] = sid

    def test_failed_pairs_and_required_settings(self):
        split = "mds-cephfs-heldflock-split-cut.%s.osd-replicas-1.osd-profile-legacy-v6.t-mdscephfsheldflocksplitcut"
        for sid, name in (
            (split % "aes.ip4.crc.host.osd-store-bluestore", "CephFS held flock split cut \u00b7 CRC IPv4 host"),
            (split % "aes256k.ip6.container.osd-store-memstore",
             "CephFS held flock split cut \u00b7 secure IPv6 container \u00b7 MemStore"),
            ("mds-role" + CRC + "mdsrolestockclient", "MDS role stock client \u00b7 CRC IPv4 container \u00b7 MemStore"),
            ("mds-role" + SECURE + "mdsrolestockclient", "MDS role stock client \u00b7 MemStore"),
            ("mgr-report" + CRC + "mgrdaemonreport", "MGR daemon report \u00b7 CRC IPv4 container \u00b7 MemStore"),
            ("mgr-report" + SECURE + "mgrdaemonreport", "MGR daemon report \u00b7 MemStore"),
            ("mon-mgr.aes.ip4.release-20.2.3", "MON\u2013MGR \u00b7 Ceph 20.2.3 \u00b7 AES"),
            ("mon-mgr.aes256k.ip4", "MON\u2013MGR"),
        ):
            self.assertEqual(display.label(self.jobs[sid]), name)

    def test_automatic_arm64_checks_state_the_architecture_once(self):
        plan = automatic_native.build("arm64", self.catalog["scenarios"])
        jobs = plan["batches"][0]["include"]
        self.assertEqual(display.batch_names(jobs, arch=False),
                         ["CephFS +2 tests \u00b7 CRC IPv4 host", "MON\u2013MGR", "OSD \u00b7 BlueStore"])
        self.assertTrue(all(" \u00b7 ARM64" in name for name in display.batch_names(jobs)))
        source = (ROOT / ".github/workflows/native-arm64.yml").read_text()
        # GitHub joins the workflow, the calling job and the called job.
        self.assertEqual(re.findall(r"(?m)^(?:    )?name: (.+)$", source),
                         ["ARM64 advisory", "Changed paths", "Plan", "Native", "Verdict"])

    def test_every_qualification_job_keeps_its_scenario(self):
        plan = release.build("a" * 40, self.catalog, "qualify")
        jobs = release.native_jobs(plan)
        planned = [(batch["batch"], index, job) for batch in plan["batches"]
                   for index, job in enumerate(batch["include"])]
        self.assertEqual(list(jobs.values()), planned)
        # The batch number alone never tells two jobs of the run apart.
        self.assertEqual(len({name.partition(" / ")[2] for name in jobs}), len(planned))
        self.assertFalse([name for name, (_, _, job) in jobs.items() if job["scenario"] in name])
        # Plans frozen under the previous names still match their own jobs.
        old = dict(plan, batches=[{k: v for k, v in batch.items() if k != "names"} for batch in plan["batches"]])
        self.assertEqual(release.native_jobs(old), {f"Native ({batch}) / {job['scenario']}": (batch, index, job)
                                                    for batch, index, job in planned})

    def test_equal_labels_sequences_and_unknown_rows(self):
        jobs = [dict(scenario="osd.aes256k.ip4.t-write", test_run="^TestCephOSDWriteIntegration$"),
                dict(scenario="osd.aes256k.ip4.container.t-write", test_run="^TestCephOSDWriteIntegration$"),
                dict(scenario="new-area.aes256k.ip4.new-setting-2.t-suite-abcdef", sequence_rows="3")]
        self.assertEqual(display.batch_names(jobs), [
            "OSD write \u00b7 osd.aes256k.ip4.t-write", "OSD write \u00b7 osd.aes256k.ip4.container.t-write",
            "new area suite-abcdef \u00b7 new setting 2 (3 rows)"])

    def test_each_job_shows_its_exact_rows(self):
        source = (ROOT / ".github/workflows/native-scenarios.yml").read_text()
        self.assertIn("    name: ${{ fromJSON(inputs.matrix).names[strategy.job-index] || matrix.scenario }}\n", source)
        self.assertIn("      - name: Scenario ${{ matrix.scenario }}\n        id: scenario_rows\n        env:\n"
                      "          SCENARIOS: ${{ matrix.scenarios || matrix.scenario }}\n", source)


if __name__ == "__main__":
    unittest.main()

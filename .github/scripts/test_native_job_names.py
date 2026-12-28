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
        areas = {}
        for job in self.jobs.values():
            areas.setdefault(display.area(job), []).append(job)
        self.assertEqual(set(areas), {"CephFS", "MON and MGR", "OSD", "RBD", "RGW"})
        for area, jobs in areas.items():
            names = display.batch_names(jobs, title=area)
            self.assertEqual(len(set(names)), len(jobs))
            for name, job in zip(names, jobs):
                with self.subTest(area=area, name=name):
                    self.assertNotIn(job["scenario"], name)
                    self.assertNotRegex(name, r"suite-[0-9a-f]{6}|\.t-|legacy|  |^[^A-Z]|\(\)")
                    self.assertFalse(name.startswith(area + " "))
                    self.assertLessEqual(len(area + " / " + name), 80)

    def test_only_settings_that_tell_siblings_apart(self):
        split = "mds-cephfs-heldflock-split-cut.%s.osd-replicas-1.osd-profile-legacy-v6.t-mdscephfsheldflocksplitcut"
        pair = [self.jobs[split % "aes.ip4.crc.host.osd-store-bluestore"],
                self.jobs[split % "aes256k.ip6.container.osd-store-memstore"]]
        self.assertEqual(display.batch_names(pair, title="CephFS"), [
            "Held flock split cut (CRC IPv4 host)", "Held flock split cut (secure IPv6 container, MemStore)"])
        self.assertEqual(display.batch_names(pair[1:]), ["CephFS held flock split cut"])
        # Both of these use MemStore, so it tells them nothing.
        pair = [self.jobs["mds-role" + kind + "mdsrolestockclient"] for kind in (CRC, SECURE)]
        self.assertEqual(display.batch_names(pair), ["MDS role stock client (CRC IPv4 container)", "MDS role stock client"])

    def test_automatic_arm64_checks_state_the_architecture_once(self):
        plan = automatic_native.build("arm64", self.catalog["scenarios"])
        jobs = plan["batches"][0]["include"]
        self.assertEqual(display.batch_names(jobs),
                         ["CephFS +2 tests", "MON\u2013MGR", "OSD"])
        source = (ROOT / ".github/workflows/native-arm64.yml").read_text()
        # GitHub joins the workflow, the calling job and the called job.
        self.assertEqual(re.findall(r"(?m)^(?:    )?name: (.+)$", source),
                         ["ARM64", "Changed paths", "Plan", "Tests", "Verdict"])

    def test_every_qualification_job_keeps_its_scenario(self):
        plan = release.build("a" * 40, self.catalog, "qualify")
        jobs = release.native_jobs(plan)
        planned = [(batch["batch"], index, job) for batch in plan["batches"]
                   for index, job in enumerate(batch["include"])]
        self.assertEqual(list(jobs.values()), planned)
        self.assertEqual([batch["title"] for batch in plan["batches"]],
                         ["CephFS", "MON and MGR", "OSD", "RBD", "RGW", "ARM64"])
        crowded = release.area_batches([dict(scenario="osd.%d" % n) for n in range(300)])
        self.assertEqual([(batch["title"], len(batch["include"])) for batch in crowded], [("OSD", 256), ("OSD 2", 44)])
        self.assertFalse([name for name, (_, _, job) in jobs.items() if job["scenario"] in name])

    def test_equal_labels_sequences_and_unknown_rows(self):
        jobs = [dict(scenario="osd.aes256k.ip4.t-write", test_run="^TestCephOSDWriteIntegration$"),
                dict(scenario="osd.aes256k.ip4.container.t-write", test_run="^TestCephOSDWriteIntegration$"),
                dict(scenario="new-area.aes256k.ip4.new-setting-2.t-suite-abcdef", sequence_rows="3")]
        self.assertEqual(display.batch_names(jobs), [
            "OSD write osd.aes256k.ip4.t-write", "OSD write osd.aes256k.ip4.container.t-write",
            "New area suite-abcdef (3 rows)"])

    def test_each_job_shows_its_exact_rows(self):
        source = (ROOT / ".github/workflows/native-scenarios.yml").read_text()
        self.assertIn("    name: ${{ fromJSON(inputs.matrix).names[strategy.job-index] || matrix.scenario }}\n", source)
        self.assertIn("      - name: Scenario ${{ matrix.scenario }}\n        id: scenario_rows\n        env:\n"
                      "          SCENARIOS: ${{ matrix.scenarios || matrix.scenario }}\n", source)


def words(level):
    # Expressions vary by event. The words around them do not.
    text = re.sub(r"\$\{\{.*?\}\}", "", level)
    return {word.lower().removesuffix("s") for word in re.findall(r"[A-Za-z][A-Za-z0-9]+", text)} - {"and"}


def workflow_jobs(name):
    """The display names of a workflow's jobs. A reusable workflow adds a level."""
    body = (ROOT / ".github/workflows" / name).read_text().split("\njobs:\n")[1]
    for job in re.finditer(r"(?m)^  ([\w-]+):\n((?:    .*\n|  +#.*\n|\n)*)", body):
        title = re.search(r"(?m)^    name: (?:>-\n((?:      .*\n)+)|(.*))", job[2])
        title = " ".join((title[1] or title[2]).split()) if title else job[1]
        call = re.search(r"(?m)^    uses: \./\.github/workflows/(.*)$", job[2])
        for below in workflow_jobs(call[1]) if call else [()]:
            yield (title, *below)


class FullNames(unittest.TestCase):
    """Check names as GitHub joins them: workflow / calling job / job."""

    def check(self, *levels):
        for index, level in enumerate(levels):
            for below in levels[index + 1:]:
                with self.subTest(name=" / ".join(levels)):
                    self.assertFalse(words(level) & words(below))

    def test_no_level_repeats_a_word(self):
        # The ruleset fixes this name, and it says what the job decides.
        verdict = "Release candidate validated"
        for path in sorted((ROOT / ".github/workflows").glob("*.yml")):
            source = path.read_text()
            if re.search(r"(?m)^  workflow_call:", source):
                continue
            title = re.search(r"(?m)^name: (.*)", source)[1]
            for levels in workflow_jobs(path.name):
                if verdict not in levels[0]:
                    self.check(title, *levels)

    def test_no_native_check_repeats_its_group(self):
        catalog = scenario_plan.load_catalog_document()
        plan = release.build("a" * 40, catalog, "qualify")
        for batch in plan["batches"]:
            for name in batch["names"]:
                with self.subTest(name=batch["title"] + " / " + name):
                    # A test about the OSD maps of a MON, or a count of OSDs, says more than the group.
                    group = re.findall(r"\w+", batch["title"].replace(" and ", " "))
                    self.assertNotEqual(re.findall(r"\w+", name)[:len(group)], group)
        for title, source in (("PR checks", "native-baseline"), ("Extended native", "native-extended"), ("ARM64", "native-arm64")):
            self.assertIn(f"name: {title}\n", (ROOT / f".github/workflows/{source}.yml").read_text())
            requested = tuple(automatic_native.EXTENDED.values()) if source == "native-extended" else ()
            jobs = automatic_native.build(source.removeprefix("native-"), catalog["scenarios"], requested)["batches"][0]["include"]
            for name in display.batch_names(jobs, title="Tests"):
                self.check(title, "Tests", name.replace(" tests", ""))


if __name__ == "__main__":
    unittest.main()

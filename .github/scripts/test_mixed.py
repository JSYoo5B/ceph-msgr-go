"""Cross-check the common planner, the release evidence and the PR selection."""

import re
import unittest
from unittest import mock

import git_flow
import periodic
import tests


class Mixed(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.cases, cls.others = tests.find_cases()

    def test_base_comment_planner_can_only_see_single_release_cases(self):
        # The comment planner reads the PR files with the base branch's
        # grammar. It cannot resolve a mixed pin or filter by MON patch.
        visible = {}
        for path in {case.path for case in self.cases.values()}:
            source = (tests.ROOT / path).read_text(encoding="utf-8")
            visible[path] = re.findall(r"^//ceph:cluster((?: \w+=\S+)*)$", source, re.MULTILINE)
            for words in visible[path]:
                self.assertFalse(tests.mixed_patches(dict(word.split("=", 1) for word in words.split())), path)
        for release in ("17.2.8", "20.2.6"):
            selected = tests.select(["TestCephOSDEnforceSnapContextIntegration"], self.cases, self.others, release)
            secure = [self.cases[name] for name in selected if self.cases[name].words.get("connection_mode") != "crc"]
            self.assertTrue(secure)
            for case in secure:
                self.assertIn(" " + case.name.split(" ", 1)[1], visible[case.path])
                self.assertFalse(case.mixed)

    def test_refuse_wrong_direction_gap_missing_pin_and_empty_selection(self):
        for patch in ("17.2.8", "21.2.2", "19.2.0", "20.2.6"):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                tests.mixed_patches({"ceph": "20.2.6", "osd_ceph": patch})
        with self.assertRaises(ValueError):
            tests.select(["mixed"], self.cases, self.others, "18.2.7")

    def test_site_and_upgrade_constraints(self):
        for roles in ({"destination_ceph": "19.2.8"}, {"rgw_ceph": "19.2.8"},
                      {"upgrade_ceph": "19.2.8"}, {"upgrade_ceph": "21.2.2"}):
            with self.subTest(roles=roles), self.assertRaises(ValueError):
                tests.mixed_patches({"ceph": "20.2.6", **roles})

    def test_each_row_has_one_primary_and_an_exact_manual_selector(self):
        for name, case in self.cases.items():
            if not case.mixed:
                continue
            release = case.words["ceph"]
            self.assertEqual(set(tests.select([name], self.cases, self.others, release)), {name})
            self.assertEqual({p for p in tests.RELEASES if case.runs_on(p)}, {release} & set(tests.RELEASES))
            wrong = next(p for p in tests.RELEASES if p != release)
            with self.assertRaises(ValueError):
                tests.select([name], self.cases, self.others, wrong)
            with mock.patch.object(tests, "pull") as pull, self.assertRaises(ValueError):
                tests.pull_images(tests.job([name], "old plan", wrong), self.cases)
            pull.assert_not_called()
            entry = tests.job([name], "least run tests", release)
            for peer in set(case.mixed.values()) - {release}:
                self.assertIn(peer, entry["name"])

    def test_changed_cluster_or_fixture_only(self):
        def mixed(path):
            groups = tests.changed_plan([path], self.cases, self.others, [tests.DEFAULT])
            return {name for group in groups.values() for name in group if self.cases[name].mixed}

        self.assertFalse(mixed("client/control/client.go"))
        self.assertFalse(mixed("integration/fixture/README.md"))
        self.assertEqual(mixed("integration/fixture/mixed_release.go"),
                         {name for name, case in self.cases.items() if case.mixed and not case.manual})
        for name in mixed("integration/fixture/mixed_release.go"):
            self.assertIn(name, mixed(self.cases[name].path))

    def test_release_jobs_cover_each_pair_and_pull_both_images(self):
        titles = set(git_flow.release_jobs())
        for release in tests.RELEASES:
            rows = {name for name, case in self.cases.items() if case.mixed and not case.manual and case.words["ceph"] == release}
            if not rows:
                continue
            chosen = tests.select(["mixed"], self.cases, self.others, release)
            self.assertEqual(set(chosen), rows)
            self.assertFalse(rows.intersection(tests.select(["smoke"], self.cases, self.others, release)))
            for job in tests.jobs_of(tests.plan({release: chosen}, self.cases)):
                self.assertIn(job["title"], titles)
                for name in job["cases"]:
                    case = self.cases[name]
                    self.assertEqual(len(set(case.mixed.values())), 2)
                    for patch in case.mixed.values():
                        self.assertIn(patch, job["title"])
                with mock.patch.object(tests, "pull") as pull:
                    tests.pull_images(job, self.cases)
                self.assertEqual({call.args[0] for call in pull.call_args_list},
                                 {tests.IMAGES[p] for p in case.mixed.values()})

    def test_ledger_keeps_homogeneous_and_mixed_results_separate(self):
        mixed = next(c for c in self.cases.values() if c.mixed and not c.manual)
        plain = next(c for c in self.cases.values() if c.test == mixed.test and not c.mixed)
        release = mixed.words["ceph"]
        ledger = periodic.record({}, [{"release": release, "results": {plain.name: {"result": "pass", "seconds": 5}}}], "today")
        self.assertEqual(periodic.plan(ledger, {release: [plain.name, mixed.name]}, "seed")[0][1][0], mixed.name)

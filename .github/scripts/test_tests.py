import contextlib
import fnmatch
import http.client
import io
import itertools
import itertools
import json
import os
from pathlib import Path
import re
import shlex
import stat
import subprocess
import tempfile
import unittest
from unittest import mock
import urllib.error

import tests


def registry(*patches, error=None):
    """The Ceph registry has the pinned patches and these, or cannot be read."""
    def published(major):
        if error:
            raise ValueError("the Ceph registry could not be read (%s)" % error)
        return {patch for patch in (*tests.RELEASES, *patches) if tests.number(patch) == major}
    return mock.patch.object(tests, "published", published)


# Pages that are JSON but not a list of tags. None of them tells what is published.
MALFORMED = ({"tags": [{"name": None}], "has_additional": False}, {"tags": [], "has_additional": None},
             {"tags": {}, "has_additional": False}, {"tags": [None], "has_additional": False})


@contextlib.contextmanager
def registry_page(page):
    """The Ceph registry answers every request with this page."""
    tests.published.cache_clear()
    try:
        with mock.patch.object(tests.urllib.request, "urlopen", lambda url, timeout: io.BytesIO(json.dumps(page).encode())):
            yield
    finally:
        tests.published.cache_clear()


class Evidence(unittest.TestCase):
    def test_native_references_have_a_matching_selection(self):
        # CI scripts also runs on documentation-only changes to the area table.
        index = subprocess.check_output(
            ["go", "-C", "tools/quality", "run", "./testdecls", "-evidence"], cwd=tests.ROOT, text=True)
        cases, others = tests.find_cases()
        for line in index.splitlines():
            area, kind, name, location = line.split("\t")
            if kind not in ("live", "reference"):
                continue
            with self.subTest(area=area, kind=kind, test=name, location=location):
                self.assertTrue(self.reachable(name, location.rsplit(":", 1)[0], cases, others),
                                "no native selection for this test and source file")

    @staticmethod
    def reachable(name, path, cases, others):
        for release in tests.RELEASES:
            try:
                selected = tests.select([name], cases, others, release)
            except ValueError:
                continue
            for key in selected:
                case = cases[key]
                pattern = tests.case_environment(case, release).get("CEPH_MSGR_TEST_RUN", "")
                if not re.search(pattern, name):
                    continue
                if case.test == name and case.path == path:
                    return True
                # An explicit run= can also serve another test outside a suite.
                if name in others and others[name].path == path and (
                        not case.suite or name in tests.tests_served(case, cases, others, release)):
                    return True
        return False

    def test_native_reference_must_match_the_file_and_release(self):
        name, path = "TestCephExampleIntegration", "integration/mon_test.go"
        case = tests.Case(name, path, False, [])
        cases = {case.name: case}
        self.assertTrue(self.reachable(name, path, cases, {}))
        self.assertFalse(self.reachable(name, "other_test.go", cases, {}))
        self.assertFalse(self.reachable("TestOffline", path, cases, {}))
        case.words["run"] = "^TestCephOtherIntegration$"
        self.assertFalse(self.reachable(name, path, cases, {}))
        self.assertTrue(self.reachable("TestCephOtherIntegration", path, cases,
                                       {"TestCephOtherIntegration": tests.Other(path)}))
        case.words.clear()
        case.needs = 999
        self.assertFalse(self.reachable(name, path, cases, {}))


class Selection(unittest.TestCase):
    """Uses the tests of this repository, so it also checks their declarations."""

    @classmethod
    def setUpClass(cls):
        # These tests compare single-release inventories across patches.
        # Mixed rows have a separate, pair-specific inventory.
        cases, others = tests.find_cases()
        cls.found = ({name: case for name, case in cases.items() if not case.mixed}, others)
        cls.cases, cls.others = cls.found

    TENTACLE = ("TestCephRBDGroupSnapshotIntegration", "TestCephRBDMigrationIntegration")
    SQUID = ("TestCephRBDMigrationSourcesIntegration", "TestCephRBDMirrorPathRecoveryIntegration")

    def select(self, *words, **options):
        return set(tests.select(words, *self.found, **options))

    def changed(self, *paths, **options):
        return set(tests.select_changed(paths, *self.found, **options))

    def area(self, name):
        return {case.name for case in self.cases.values() if case.area == name and not case.manual}

    def test_smoke_covers_every_area_with_short_tests(self):
        smoke = [self.cases[name] for name in self.select("smoke")]
        self.assertEqual({case.area for case in smoke}, set(tests.AREAS))
        self.assertFalse([case.name for case in smoke if case.suite or case.manual])

    def test_every_test_of_the_smoke_pattern_exists(self):
        prefix, names, rest = re.fullmatch(r"(\w+)\(([\w|]+)\)\?(\w+)\|\w+", tests.SMOKE.pattern).groups()
        smoke = {self.cases[name].test for name in self.select("smoke")}
        self.assertLessEqual({prefix + name + rest for name in ["", *names.split("|")]}, smoke)

    def test_all_is_every_area_and_no_manual_test(self):
        chosen = self.select("all")
        self.assertEqual(chosen, set().union(*map(self.area, tests.AREAS)))
        self.assertFalse([name for name in chosen if self.cases[name].manual])

    def test_a_name_reaches_manual_tests(self):
        manual = next(case for case in self.cases.values() if case.manual)
        self.assertIn(manual.name, self.select(manual.test))

    def test_an_unknown_word_is_refused(self):
        with self.assertRaisesRegex(ValueError, "no test matches 'TestNothing"):
            self.select("smoke", "TestNothing*")

    def test_a_name_reaches_the_cases_that_run_a_test_without_its_own(self):
        named = self.select("TestCephNamedManagerTellIntegration")
        self.assertTrue(named)
        for name in named:
            self.assertRegex("TestCephNamedManagerTellIntegration", self.cases[name].words["run"])
        self.assertEqual({self.cases[name].test for name in self.select("TestCephRBDCloneIntegration")}, {"TestCephRBDBaseIntegration"})
        name = next(name for name, other in self.others.items() if tests.area_of(other.path) == "osd")
        self.assertEqual(self.select(name), {name for name in self.area("osd") if self.cases[name].suite})
        self.assertEqual(self.select("TestCephOSD*") & self.select(name), self.select(name))

    def test_go_assertions_run_even_without_the_cpp_clients(self):
        compared = [test for test in set(self.others).union(c.test for c in self.cases.values()) if tests.WITH_NATIVE_CLIENT.fullmatch(test)]
        self.assertEqual(len(compared), 5)
        for test in compared:
            for release in tests.RELEASES:
                with self.subTest(test=test, release=release):
                    self.assertTrue(self.select(test, release=release))

    def test_paired_osd_clusters_keep_their_transports_and_topologies(self):
        for operation in (
            "Resubmit", "ResubmitSnapshot", "ResubmitAfterTrim", "PoolSnapshot",
            "CrossPoolAndNamespaceCopyFrom", "IOAcrossMonLeaderStop", "ReplicaRead", "ReplicaReadBounce",
            "ReplicaReadPrimaryFailover", "WatchFailover", "WatchFailoverRedelivery", "WatchIntervalChange",
            "WatchNotify", "WatchOverflow", "ListWatchers", "U64Xattr",
            "WriteSame", "TierOpGo",
        ):
            test = "TestCephOSD" + operation + "Integration"
            with self.subTest(test):
                selected = [self.cases[name] for name in self.select(test)]
                self.assertEqual({case.words.get("osd_profile", "legacy-v6") for case in selected},
                                 {"legacy-v6", "replicated-pg-v8"})
                for case in selected:
                    if "run" in case.words:
                        self.assertRegex(test, case.words["run"])
                    if operation.startswith(("ReplicaRead", "WatchFailover", "WatchInterval")):
                        self.assertEqual(case.words["osd_replicas"], "3")
                        self.assertEqual(case.words["osd_store"], "bluestore")

    def test_umbrella_runs_what_tentacle_runs(self):
        for word in ("all", "smoke", *tests.AREAS):
            self.assertEqual(self.select(word, release="21.2.2"), self.select(word))

    def test_an_area_or_a_test_that_the_release_does_not_run_is_refused(self):
        self.enterContext(mock.patch.dict(tests.RELEASES, {"18.2.7": ("mon", "mgr", "mds", "rbd")}))
        case = next(case for case in self.cases.values() if case.area == "osd")
        for word in ("osd", case.name, case.test, case.test[:-1] + "*"):
            for words in ([word], ["rbd", word], [word, "all"]):
                with self.subTest(words), self.assertRaisesRegex(ValueError, " needs osd, and 18.2.7 runs only mon, mgr, mds, rbd"):
                    self.select(*words, release="18.2.7")
        with self.assertRaisesRegex(ValueError, "needs .*osd.*, and"):
            self.select("Test*", release="18.2.7")  # it would leave out most of them
        for test in self.others:  # in the clusters of others
            if tests.area_of(self.others[test].path) == "osd":
                with self.subTest(test), self.assertRaises(ValueError):
                    self.select(test, release="18.2.7")

    def test_a_release_leaves_out_the_tests_that_start_later(self):
        areas = tests.AREAS
        self.assertEqual(tests.areas_on("19.2.8"), areas)
        late = {name for name, case in self.cases.items() if case.since > 19}
        self.assertEqual({self.cases[name].test for name in late & (self.area("rbd") | self.area("rgw"))}, set(self.TENTACLE))
        own = set().union(*map(self.area, areas))
        self.assertEqual(self.select("all", release="19.2.8"), own - late)
        for area in areas:
            self.assertEqual(self.select(area, release="19.2.8"), self.area(area) - late)
        self.assertEqual(self.select("smoke", release="19.2.8"), self.select("smoke") & own - late)
        self.assertEqual({self.cases[name].area for name in self.select("smoke", release="19.2.8")}, {"mon", "mgr", "osd", "mds", "rgw"})
        self.assertEqual(self.changed("integration/rbd_group_test.go", "integration/rbd_mirror_long_test.go", release="19.2.8"),
                         self.select("smoke", "TestCephRBDMirrorPathRecoveryIntegration", release="19.2.8"))
        for release in ("20.2.6", "20.2.4", "21.2.2"):
            self.assertLessEqual(late & set().union(*map(self.area, tests.areas_on(release))), self.select("all", release=release))

    def test_the_tests_of_a_daemon_role_start_with_tentacle_and_those_of_clients_do_not(self):
        # Compares the rule of the imports with what the tests say about themselves.
        declared, claims = {}, {}
        for case in self.cases.values():
            declared.setdefault(case.test, set()).add(case.since)
        for path in {case.path for case in self.cases.values()} | {other.path for other in self.others.values()}:
            source = (tests.ROOT / path).read_text(encoding="utf-8")
            claims.update({test: doc for doc, test in re.findall(r"((?:^//.*\n)*)^func (Test\w+)\(", source, re.MULTILINE)})
        roles = {test for test in [*declared, *self.others]
                 if re.search(r"^//spec:live (?:.* daemon .*|MGR acceptor|MGR to OSD)$", claims[test], re.MULTILINE)}
        self.assertEqual({tests.area_of(self.cases[name].path) for name in self.cases if self.cases[name].test in roles}, {"mon", "mgr", "osd", "mds"})
        self.assertEqual({test: declared.get(test) for test in roles}, {test: {20} for test in roles})
        late = {case.test for case in self.cases.values() if case.since == tests.DAEMON_ROLES_SINCE and "since" not in case.words
                and "ErasureOptimized" not in case.test}
        self.assertEqual([test for test in late if "//scenario:covers Daemon-to-daemon\n" not in claims[test]], [])

    def test_the_tests_of_optimized_erasure_coded_pools_start_with_tentacle(self):
        cases = [case for case in self.cases.values() if "ErasureOptimized" in case.test]
        self.assertTrue(cases)
        self.assertEqual({case.since for case in cases}, {20})
        self.assertFalse([case.name for case in cases if "since" in case.words])  # the name says it
        others = {test: other.needs for test, other in self.others.items() if "ErasureOptimized" in test}
        self.assertTrue(others)
        self.assertEqual(set(others.values()), {20})  # suites of every release start these
        for test in (cases[0].test, *others):
            with self.subTest(test), self.assertRaisesRegex(ValueError, "needs a later release than 19.2.8 for " + test):
                self.select(test, release="19.2.8")
        self.assertTrue(self.select("TestCephOSDErasureK2M2Integration", release="19.2.8"))

    def test_reef_runs_its_areas_without_the_tests_that_start_later(self):
        areas = tests.AREAS
        self.assertEqual(tests.areas_on("18.2.7"), areas)
        late = {name for name, case in self.cases.items() if case.since > 18}
        self.assertEqual({self.cases[name].test for name in late & self.area("rbd")}, {*self.TENTACLE, *self.SQUID})
        # Without the daemon roles.
        self.assertEqual({name for name in late & (self.area("mon") | self.area("mgr")) if self.cases[name].since < 20},
                         {"TestCephIntegration suite key_type=aes service_cipher=aes256k since=19", "TestCephIntegration suite service_cipher=aes since=19",
                          "TestCephServiceKeyEpochIntegration suite key_type=aes auth_epoch=1 since=19",
                          "TestCephServiceKeyEpochIntegration suite ip_family=6 auth_epoch=1 since=19"})
        self.assertEqual({self.cases[name].test for name in late & self.area("mds") if self.cases[name].since < 20},
                         {"TestCephMDSCephFSCharmapIntegration", "TestCephMDSCephFSConsumerRequestsIntegration", "TestCephCephFSMirrorPathRecoveryIntegration"})
        self.assertLessEqual(self.area("rgw"), late)
        with self.assertRaisesRegex(ValueError, "rgw has no test that runs on 18.2.7"):
            self.select("rgw", release="18.2.7")
        for area in set(areas) - {"rgw"}:
            self.assertEqual(self.select(area, release="18.2.7"), self.area(area) - late)
        own = set().union(*map(self.area, areas))
        self.assertEqual(self.select("all", release="18.2.7"), own - late)
        self.assertEqual(self.select("smoke", release="18.2.7"), self.select("smoke") & own - late)
        self.assertEqual({self.cases[name].area for name in self.select("smoke", release="18.2.7")}, {"mon", "mgr", "osd", "mds"})
        with self.assertRaisesRegex(ValueError, "needs a later release than 18.2.7 for TestCephManagerModulePolicyIntegration"):
            self.select("TestCephManagerModulePolicyIntegration", release="18.2.7")  # the suites leave it out

    def test_a_name_leaves_out_only_the_clusters_that_start_later(self):
        own = {name for name, case in self.cases.items() if case.test == "TestCephIntegration"}
        late = {name for name in own if self.cases[name].since > 18}
        self.assertTrue(late and own - late)
        for word in ("TestCephIntegration", "TestCephIntegratio*"):
            self.assertEqual(self.select(word, release="18.2.7"), own - late)
            self.assertEqual(self.select(word, release="19.2.8"), own)
        for name in late:  # a cluster that is named itself
            with self.subTest(name), self.assertRaisesRegex(ValueError, "needs a later release than 18.2.7 for TestCephIntegration"):
                self.select(name, release="18.2.7")
        for test in (*self.SQUID, "TestCephRBDCloneIntegration"):  # the last one is in the cluster of another test
            self.assertTrue(self.select(test, release="19.2.8"))
            for words in ([test], ["rbd", test], [test[:-1] + "*", "all"]):
                with self.subTest(words), self.assertRaisesRegex(ValueError, "needs a later release than 18.2.7 for .*" + test):
                    self.select(*words, release="18.2.7")
        for test in {case.test for case in self.cases.values() if case.area == "rgw"}:
            with self.subTest(test), self.assertRaisesRegex(ValueError, "needs a later release than 18.2.7 for " + test):
                self.select(test, release="18.2.7")

    def test_the_clusters_with_v9_requests_start_with_squid(self):
        v9 = {name for name in self.area("osd") if "request-v9" in self.cases[name].words.get("osd_profile", "")}
        # This one checks on Reef that Dial refuses the profile.
        refusal = self.select("TestCephOSDRequestV9Integration") - {name for name in v9 if "run" in self.cases[name].words}
        self.assertEqual(len(refusal), 1)
        self.assertEqual(v9 & self.select("osd", release="18.2.7"), refusal)
        self.assertLessEqual(v9, self.select("osd", release="19.2.8"))
        # The other clusters of such a test can be named.
        for test in {self.cases[name].test for name in v9 - refusal}:
            self.assertEqual(self.select(test, release="18.2.7"), {name for name in self.select(test) if name not in v9})

    def test_the_suites_serve_a_test_whose_named_clusters_start_later(self):
        # On Reef no cluster is left whose run= names these.
        moved = {test for test, other in self.others.items() if tests.area_of(other.path) == "osd"
                 and not any(case.since <= 18 for case in tests.cases_running(test, other.path, self.cases))}
        self.assertIn("TestCephOSDWatchPermissionsIntegration", moved)
        suites = {name for name in self.select("osd", release="18.2.7") if self.cases[name].suite}
        suite = next(self.cases[name] for name in sorted(suites) if "partial" not in self.cases[name].words)
        for test in moved:
            with self.subTest(test):
                self.assertEqual(self.select(test, release="18.2.7"), suites)
                self.assertFalse(self.select(test, release="19.2.8") & suites)
                lines = ["Ceph test suite integration selects 2 top-level tests: TestCephOSDIOIntegration " + test,
                         "--- PASS: TestCephOSDIOIntegration (1.00s)", "--- SKIP: %s (0.00s)" % test]
                for release, problems in {"18.2.7": [test + ": skip"], "19.2.8": []}.items():
                    served = tests.tests_served(suite, self.cases, self.others, release)
                    self.assertEqual(tests.read_results(lines, suite, False, served)[0], problems)

    def test_the_msr_admission_test_starts_with_squid(self):
        test = "TestCephOSDErasureMSRRuleAdmissionIntegration"
        self.assertFalse(self.select(test) & self.select("osd", release="18.2.7"))
        with self.assertRaisesRegex(ValueError, "needs a later release than 18.2.7 for " + test):
            self.select(test, release="18.2.7")
        self.assertEqual(self.select(test, release="19.2.8"), self.select(test))

    def test_quincy_runs_the_tests_of_reef_without_those_that_start_there(self):
        self.assertEqual(tests.RELEASES["17.2.8"], tests.AREAS)
        late = {name for name, case in self.cases.items() if case.since == 18}
        self.assertEqual({self.cases[name].test for name in late}, {"TestCephFullFSMapIntegration", "TestCephMonServiceMapBindingIntegration",
                                                                     "TestCephClientPrimaryOverrideIntegration",
                                                                     "TestCephMonServiceMapLifecycleFailureReportIntegration",
                                                                     "TestCephMDSStandbyCommandIntegration",
                                                                     "TestCephOSDMapDeliveryIntegration", "TestCephOSDCopyFromClassificationIntegration",
                                                                     "TestCephOSDCopyFromCloneIDIntegration", "TestCephOSDCopyFromSnapTruncateIntegration",
                                                                     "TestCephOSDCopyFromSnapshotEdgesIntegration", "TestCephOSDCopyFromDestinationHistoryIntegration",
                                                                     "TestCephOSDCopyFromLostReplyPrimaryChangeIntegration", "TestCephOSDReplicatedDupHistoryIntegration"})
        for word in ("mon", "mgr", "osd", "mds", "rbd", "all", "smoke", "TestCephMDSCephFS*Flock*", "TestCephRBDJournal*"):
            self.assertEqual(self.select(word, release="17.2.8"), self.select(word, release="18.2.7") - late)
        for test in ("TestCephMonOSDMapsIntegration", "TestCephMonOSDMapsRecoveryIntegration"):
            with self.subTest(test):
                self.assertTrue(self.select(test, release="17.2.8"))
        for test in (*self.TENTACLE, *self.SQUID, "TestCephRBDCloneIntegration", "TestCephManagerModulePolicyIntegration", "TestCephFullFSMapIntegration",
                     "TestCephMDSStandbyCommandIntegration", "TestCephOSDMapDeliveryIntegration",
                     "TestCephOSDAllocationHintIntegration", "TestCephOSDCopyFromInFlightPrimaryChangeIntegration",
                     "TestCephOSDCopyFromStagedDestinationLossIntegration"):
            with self.subTest(test), self.assertRaisesRegex(ValueError, "needs a later release than 17.2.8 for .*" + test):
                self.select(test, release="17.2.8")
        with self.assertRaisesRegex(ValueError, "rgw has no test that runs on 17.2.8"):
            self.select("rgw", release="17.2.8")

    def test_a_release_without_a_smoke_test_refuses_smoke_and_runs_the_changed_tests(self):
        # As a new release is while it has only the area rbd.
        self.enterContext(mock.patch.dict(tests.RELEASES, {"18.2.7": ("rbd",)}))
        for words in (["smoke"], ["rbd", "smoke"]):
            with self.subTest(words), self.assertRaisesRegex(ValueError, "smoke has no test that runs on 18.2.7"):
                self.select(*words, release="18.2.7")
        path = "integration/rbd_lock_owner_loss_test.go"
        own = {case.name for case in self.cases.values() if case.path == path}
        self.assertTrue(own)
        self.assertEqual(self.changed(path, "client/osd/client.go", release="18.2.7"), own)
        for paths in (["client/osd/client.go"], ["integration/osd_upmap_test.go"], ["integration/rbd_mirror_long_test.go"], ["README.md"]):
            self.assertEqual(self.changed(*paths, release="18.2.7"), set(), paths)

    def test_a_name_that_reaches_a_test_that_starts_later_is_refused(self):
        for test in self.TENTACLE:
            case = next(case for case in self.cases.values() if case.test == test)
            for word in (test, case.name, test[:-1] + "*", "TestCephRBD*"):
                for words in ([word], ["rbd", word], [word, "all"]):
                    with self.subTest(words), self.assertRaisesRegex(ValueError, "needs a later release than 19.2.8 for .*" + test):
                        self.select(*words, release="19.2.8")

    def test_a_later_published_patch_runs_what_the_pinned_one_before_it_runs(self):
        with registry("18.2.8", "19.2.9", "19.2.10", "20.2.5", "20.2.7", "21.2.3"):
            for release, pinned in {"19.2.9": "19.2.8", "19.2.10": "19.2.8", "20.2.5": "20.2.4", "20.2.7": "20.2.4", "21.2.3": "21.2.2"}.items():
                for words in (["all"], ["smoke"], ["rbd", "rgw"], ["TestCephRBDMirror*"]):
                    with self.subTest(release=release, words=words):
                        self.assertEqual(self.select(*words, release=release), self.select(*words, release=pinned))
                self.assertEqual(self.changed("integration/rbd_mirror_long_test.go", release=release),
                                 self.changed("integration/rbd_mirror_long_test.go", release=pinned))
            self.assertEqual(self.select("osd", release="21.2.3"), self.select("osd", release="21.2.2"))
            self.assertEqual(self.select("osd", release="19.2.9"), self.select("osd", release="19.2.8"))
            self.assertEqual(self.select("osd", release="18.2.8"), self.select("osd", release="18.2.7"))
            with self.assertRaisesRegex(ValueError, "needs a later release than 19.2.9"):
                self.select(self.TENTACLE[0], release="19.2.9")

    def test_the_areas_are_those_of_the_last_pinned_patch_before(self):
        with mock.patch.object(tests, "RELEASES", {"20.2.10": ("mon", "osd"), "20.2.4": ("mon",), "19.2.8": ("rbd",)}):
            self.assertEqual({release: tests.areas_on(release) for release in ("20.2.4", "20.2.9", "20.2.10", "20.2.11", "19.2.9")},
                             {"20.2.4": ("mon",), "20.2.9": ("mon",), "20.2.10": ("mon", "osd"), "20.2.11": ("mon", "osd"), "19.2.9": ("rbd",)})

    def test_a_document_does_not_hide_a_wrong_release(self):
        with registry(), self.assertRaisesRegex(ValueError, "not on '19.2.7'"):
            self.changed("README.md", release="19.2.7")

    def test_the_order_of_the_words_changes_nothing(self):
        for release in ("20.2.6", "20.2.4"):
            both = [tests.plan({release: tests.select(words, *self.found, release)}, self.cases)
                    for words in (["osd", "TestCephOSDIOIntegration"], ["TestCephOSDIOIntegration", "osd"])]
            self.assertEqual(*both)
            named = tests.select(["TestCephOSDIOIntegration"], *self.found, release)
            self.assertLessEqual(set(named), {name for job in tests.jobs_of(both[0]) for name in job["cases"]})

    def test_documents_run_nothing(self):
        self.assertEqual(self.changed("README.md", "docs/a/b.md", "LICENSE"), set())

    def test_tooling_and_unit_tests_run_smoke(self):
        self.assertEqual(self.changed(".github/workflows/x.yml", "Makefile", "tools/test_x.py", "tools/quality/x/main.go",
                                      "client/osd/x_test.go", "internal/auth/x_test.go", "docs/a.md"), self.select("smoke"))

    def test_a_test_file_runs_its_own_tests(self):
        path = "integration/osd_upmap_test.go"
        own = {case.name for case in self.cases.values() if case.path == path}
        self.assertTrue(own)
        self.assertEqual(self.changed(path), own | self.select("smoke"))

    def test_a_file_whose_tests_only_run_in_suites_runs_those(self):
        path = next(other.path for other in self.others.values() if tests.area_of(other.path) == "osd"
                    and not any(case.path == other.path for case in self.cases.values()))
        suites = {name for name in self.area("osd") if self.cases[name].suite}
        self.assertEqual(self.changed(path), suites | self.select("smoke"))

    def test_a_test_runs_where_another_file_names_it(self):
        # "run=" of a mon file runs it, and its area mgr has no suite.
        path = "integration/named_mgr_test.go"
        self.assertEqual(self.others["TestCephNamedManagerTellIntegration"].path, path)
        named = self.changed(path) - self.select("smoke")
        self.assertTrue(named)
        for name in named:
            self.assertRegex("TestCephNamedManagerTellIntegration", self.cases[name].words["run"])

    def test_a_mon_test_that_needs_an_osd_gets_one(self):
        # The suites of its area have none, and Squid does not run the area osd.
        self.assertFalse([name for name in self.area("mon") if self.cases[name].suite and "osd" in self.cases[name].words])
        for test in ("TestCephMonPoolOpIntegration", "TestCephMonPoolOpConnectedStopIntegration", "TestCephMonPoolOp*",
                     "TestCephMonStatfsIntegration", "TestCephMonServiceMapIntegration", "TestCephMonMapVersionConnectedStopIntegration"):
            for release in ("20.2.6", "19.2.8"):
                with self.subTest(test, release=release):
                    self.assertEqual({self.cases[name].words.get("osd") for name in self.select(test, release=release)}, {"1"})
        for path in ("integration/mon_statfs_test.go", "integration/mon_connected_stall_long_test.go"):
            self.assertEqual({self.cases[name].words.get("osd") for name in self.changed(path) - self.select("smoke")}, {"1"}, path)

    def test_every_test_without_a_line_has_a_suite_that_may_not_skip_it(self):
        served = set().union(*(tests.tests_served(case, self.cases, self.others) for case in self.cases.values()))
        for test, other in self.others.items():
            running = tests.cases_running(test, other.path, self.cases)
            self.assertTrue(test in served or any(not case.suite for case in running), test)

    def test_a_file_with_both_kinds_of_tests_runs_both(self):
        path = "integration/osd_erasure_failover_long_test.go"
        own = {case.name for case in self.cases.values() if case.path == path and not case.manual}
        others = {case.name for test, other in self.others.items() if other.path == path
                  for case in tests.cases_running(test, path, self.cases)}
        self.assertTrue(own and others - own)
        self.assertEqual(self.changed(path), own | others | self.select("smoke"))

    def test_other_code_runs_smoke(self):
        self.assertEqual(self.changed("client/osd/client.go", "internal/proto/mds/x.go", "go.mod", "integration/fixture/main.go"),
                         self.select("smoke"))

    def test_many_files_add_one_repeatable_case_in_a_job_outside_smoke(self):
        paths = sorted({case.path for case in self.cases.values() if case.area == "osd"})
        smoke = self.select("smoke")
        with contextlib.redirect_stderr(io.StringIO()) as said:
            chosen = self.changed(*paths)
            self.assertEqual(chosen, self.changed(*reversed(paths)))
        self.assertIn("::notice::Sampled 1 of ", said.getvalue())
        self.assertLess(smoke, chosen)
        name, = chosen - smoke
        self.assertIn(self.cases[name].path, paths)
        self.assertFalse(self.cases[name].suite or self.cases[name].manual)
        jobs = tests.split(chosen, self.cases, tests.DEFAULT)
        self.assertIn([name], [job["cases"] for job in jobs])

    def test_cap_counts_only_eligible_changes_and_can_sample_a_suite(self):
        cases = [tests.Case("TestCephOSD%dIntegration" % i, "integration/osd_test.go", True, words)
                 for i, words in enumerate([[], ["key_type=aes"], ["manual=1"], ["since=21"]])]
        by_name = {case.name: case for case in cases}

        def choose(cap):
            with mock.patch.object(tests, "CHANGED_CASES", cap), contextlib.redirect_stderr(io.StringIO()):
                return tests.select_changed([cases[0].path], by_name, {})

        self.assertEqual(set(choose(2)), {cases[0].name, cases[1].name})
        sampled = choose(1)
        self.assertEqual(len(sampled), 1)
        self.assertLess(sampled.keys(), choose(2).keys())

    def test_areas_of_packages_and_shared_helpers(self):
        product = set(tests.AREAS) - {"rgw"}
        for path, areas in (
                ("client/osd/client.go", {"mon", "osd", "mds", "rbd"}),
                ("daemon/mon/osd.go", {"mon"}),
                ("internal/proto/mds/session.go", {"mds"}),
                ("client/mgrservice/service.go", {"mgr"}),
                ("ceph/mgr/configure.go", {"mon", "mgr", "osd", "mds"}),
                ("internal/transport/frame.go", product),
                ("messenger/session.go", product),
                ("integration/helpers_test.go", product),
                ("integration/mon_pinned_helpers_test.go", product),
                ("integration/mgr_handshake_helpers_test.go", product),
                ("integration/osd_test.go", product),
                ("internal/testcluster/control.go", product),
                ("integration/fixture/cluster.go", set(tests.AREAS)),
                ("integration/fixture/control_mds.go", set(tests.AREAS)),
                ("client/control/integration_service_map_holder_helpers_test.go", {"mon"}),
                ("tools/osd_checksum_oracle.py", {"osd"}),
                ("tools/test_x.py", set())):
            with self.subTest(path):
                self.assertEqual(tests.affected_areas([path], *self.found, tests.DEFAULT), areas)

    def test_native_area_follows_run_even_when_the_file_also_has_helpers(self):
        native = tests.native_areas(*self.found, tests.DEFAULT)
        self.assertEqual(native["integration/named_mgr_test.go"], {"mon"})
        self.assertLessEqual({"mon", "mgr"}, tests.affected_areas(["integration/named_mgr_test.go"], *self.found, tests.DEFAULT))

    def test_plan_reports_incomplete_areas_without_requesting_them(self):
        smoke = self.select("smoke")
        paths = ["internal/proto/mds/session.go", "tools/osd_checksum_oracle.py"]
        with tempfile.TemporaryDirectory() as directory:
            summary = Path(directory, "summary")
            summary.write_text("earlier\n")
            with mock.patch.object(tests, "changed_paths", return_value=paths), \
                    mock.patch.dict(os.environ, {"GITHUB_STEP_SUMMARY": str(summary), "GITHUB_OUTPUT": ""}), \
                    contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(tests.main(["plan", "--changed", "base"]), 0)
            jobs = tests.jobs_of(json.loads(output.getvalue()))
            self.assertEqual({name for job in jobs for name in job["cases"]}, smoke)
            text = summary.read_text()
            self.assertTrue(text.startswith("earlier\n"))
            self.assertCountEqual(re.findall(r"`/ci require (\w+)`", text), ["mds", "osd"])
            for area in ("mds", "osd"):
                eligible = self.area(area)
                self.assertIn("%s: %d of %d" % (area, len(eligible - smoke), len(eligible)), text)

    def test_no_suggestion_for_complete_or_unavailable_areas(self):
        with mock.patch.dict(tests.RELEASES, {"18.2.7": ("mds", "osd")}):
            chosen = self.select("mds", release="18.2.7")
            lines = tests.plan_summary(["integration/fixture/main.go"], self.cases, self.others, chosen, "18.2.7")
            self.assertEqual(re.findall(r"`/ci require (.*?)`", lines), ["osd on 18.2.7"])

    def test_one_test_file_is_never_too_many(self):
        for path in {case.path for case in self.cases.values()} | {other.path for other in self.others.values()}:
            with contextlib.redirect_stderr(io.StringIO()) as said:
                self.changed(path)
            self.assertEqual(said.getvalue(), "", path)

    def test_every_test_says_which_part_of_the_specification_it_covers(self):
        paths = set(re.findall(r"^\| ([^|]+?) \|", (tests.ROOT / "SPEC.md").read_text(encoding="utf-8"), re.MULTILINE))
        for package in tests.PACKAGES:
            for source in (tests.ROOT / package).glob("*_test.go"):
                covered = re.findall(r"^//scenario:covers (.+)$", source.read_text(encoding="utf-8"), re.MULTILINE)
                self.assertLessEqual(set(covered), paths, source.name)


class FirstReleases(unittest.TestCase):
    """Tests of rbd that start with Tentacle by their cluster or by themselves."""

    def setUp(self):
        self.cases = {case.name: case for case in (
            tests.Case("TestCephSuiteIntegration", "integration/rbd_a_test.go", True, []),
            tests.Case("TestCephSuiteIntegration", "integration/rbd_a_test.go", True, ["osd=1", "since=20"]),
            tests.Case("TestCephOwnIntegration", "integration/rbd_b_test.go", False, ["since=20", "run=Own|Beside"]),
            tests.Case("TestCephFirstIntegration", "integration/rbd_c_test.go", True, ["osd=2"], needs=20))}
        self.others = {"TestCephEarlyIntegration": tests.Other("integration/rbd_a_test.go"),
                       "TestCephLateIntegration": tests.Other("integration/rbd_a_test.go", 20),
                       "TestCephBesideIntegration": tests.Other("integration/rbd_a_test.go")}

    def select(self, *words, release="19.2.8"):
        return set(tests.select(words, self.cases, self.others, release))

    def test_a_test_of_a_suite_is_refused_by_name_before_its_release(self):
        for words in (["TestCephLateIntegration"], ["rbd", "TestCephLateIntegration"], ["TestCephLateIntegration", "TestCephEarlyIntegration"],
                      ["TestCeph[EL]a*"]):
            with self.subTest(words), self.assertRaisesRegex(ValueError, "needs a later release than 19.2.8 for TestCephLateIntegration$"):
                self.select(*words)
            self.assertTrue(self.select(*words, release="20.2.4"))

    def test_the_suites_run_a_test_that_only_later_clusters_name(self):
        self.assertEqual(self.select("TestCephBesideIntegration"), self.select("TestCephEarlyIntegration"))
        self.assertEqual(self.select("TestCephBesideIntegration", release="20.2.4"), {"TestCephOwnIntegration since=20 run=Own|Beside"})

    def test_a_test_that_only_later_clusters_run_is_refused_also_in_a_pattern(self):
        self.cases = {name: case for name, case in self.cases.items() if not case.suite}
        for word in ("TestCephBesideIntegration", "TestCeph[BE][ea]*"):
            with self.subTest(word), self.assertRaisesRegex(ValueError, "for TestCephBesideIntegration"):
                self.select(word)

    def test_a_suite_runs_without_the_test_that_declares_it(self):
        early = {"TestCephSuiteIntegration suite", "TestCephFirstIntegration suite osd=2"}
        self.assertEqual(self.select("rbd"), early)
        self.assertEqual(self.select("TestCephEarlyIntegration"), early)
        self.assertEqual(self.select("TestCephFirstIntegration suite osd=2"), {"TestCephFirstIntegration suite osd=2"})
        with self.assertRaisesRegex(ValueError, "for TestCephFirstIntegration$"):
            self.select("TestCephFirstIntegration")

    def test_a_selection_that_leaves_nothing_is_refused(self):
        self.cases = {name: case for name, case in self.cases.items() if case.since}
        for word in ("all", "rbd"):
            with self.subTest(word), self.assertRaisesRegex(ValueError, word + " has no test that runs on 19.2.8"):
                self.select(word)


class Jobs(unittest.TestCase):
    def setUp(self):
        self.cases = {case.name: case for case in (
            tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, []),
            tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, ["key_type=aes", "service_cipher=aes"]),
            tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, ["osd_replicas=3"]),
            tests.Case("TestCephBIntegration", "integration/mds_b_test.go", False, []),
            tests.Case("TestCephCIntegration", "integration/x_test.go", True, []))}

    def test_a_job_is_named_after_the_topic_of_its_files_and_the_connection_mode(self):
        def case(test, path, *words, suite=False):
            return tests.Case("TestCeph%sIntegration" % test, path, suite, list(words))
        cases = {case.name: case for case in (
            case("Pairs", "integration/osd_erasure_copyfrom_pairs_test.go"), case("Loss", "integration/osd_erasure_copyfrom_loss_test.go"),
            case("Chunks", "integration/osd_erasure_copyfrom_chunks_test.go", "connection_mode=crc"),
            case("Append", "integration/osd_erasure_append_test.go"), case("Upmap", "integration/osd_upmap_test.go"),
            case("Mirror", "integration/cephfs_mirror_test.go"), case("OSDIO", "integration/osd_test.go", suite=True),
            *(case("Service" + name, "client/control/integration_service_map_%s_test.go" % name) for name in ("large", "binding", "lifecycle")))}
        jobs = tests.split(dict.fromkeys(cases, "all"), cases, "20.2.6")
        self.assertEqual({job["name"]: len(job["cases"]) for job in jobs}, {
            "mds (secure)": 1, "mon service map (secure)": 3, "osd (secure)": 1, "osd erasure (secure)": 1,
            "osd erasure copyfrom (crc)": 1, "osd erasure copyfrom (secure)": 2, "osd suites (secure)": 1})

    def test_the_suites_of_each_kind_of_cluster_are_one_job(self):
        parts = [["key_type=aes", "race=1", "osd=1", "osd_replicas=3", "suite_part=" + part] for part in ("failures", "operations")]
        lines = [*parts, ["osd=1"], ["osd=1", "osd_store=bluestore"], ["runtime=host", "osd=1"], ["key_type=aes", "service_cipher=aes256k"],
                 ["ip_family=6", "connection_mode=crc"], ["osd_replicas=3", "osd_soak=4m"]]
        cases = {case.name: case for case in (tests.Case("TestCephAIntegration", "integration/osd_a_test.go", True, words) for words in lines)}
        jobs = tests.split(dict.fromkeys(cases, "all"), cases, "20.2.6")
        self.assertEqual({job["name"]: len(job["cases"]) for job in jobs}, {
            "osd suites (secure)": 2, "osd suites aes race replicated failures (secure)": 1, "osd suites aes race replicated operations (secure)": 1,
            "osd suites host (secure)": 1, "osd suites aes mixed ciphers (secure)": 1, "osd suites ipv6 (crc)": 1, "osd suites replicated soak (secure)": 1})

    def test_the_soak_shares_no_job_with_other_suites(self):
        # It is the last case of its area and works for a fixed time, so it was cut off when the suites before it were slow.
        cases, others = tests.find_cases()
        soak = {name for name, case in cases.items() if case.suite and "osd_soak" in case.words}
        self.assertTrue(soak)
        jobs = tests.split(tests.select(["osd"], cases, others), cases, tests.DEFAULT)
        self.assertEqual([set(job["cases"]) for job in jobs if soak & set(job["cases"])], [soak])

    def test_no_job_runs_two_long_suites(self):
        # Each of these runs all the tests of its area that its cluster can serve, for 10 to 23 minutes.
        cases, others = tests.find_cases()
        long = {name for name, case in cases.items() if case.suite and case.test in ("TestCephIntegration", "TestCephOSDIOIntegration")}
        self.assertGreater(len(long), 20)
        for job in tests.split(tests.select(["all"], cases, others), cases, tests.DEFAULT):
            self.assertLessEqual(len(long & set(job["cases"])), 1, job["name"])

    def test_the_groups_of_a_run_share_the_runners(self):
        cases = {case.name: case for case in (tests.Case("TestCephAIntegration", "integration/osd_a%d_long_test.go" % n, False, ["x=%d" % n])
                                              for n in range(300))}
        def shares(*sizes):
            groups = tests.divide([("g%d" % n, list(cases)[:size], "20.2.6") for n, size in enumerate(sizes)], cases)
            self.assertEqual([len(group["jobs"]) for group in groups], [size for size in sizes if size])
            return [group["parallel"] for group in groups]
        self.assertEqual(shares(5), [tests.RUNNERS])
        self.assertEqual(shares(0), [])
        self.assertEqual(shares(150, 0, 150, 20), [15, 15, 2])  # a run of any size keeps its short jobs
        self.assertEqual(sum(shares(150, *[1] * 20)), tests.RUNNERS)
        self.assertEqual(shares(*[2] * 40), [1] * 40)  # max-parallel of the groups is the limit here

    def test_the_name_of_a_file_can_make_it_a_job_of_its_own(self):
        cases = {case.name: case for case in (
            tests.Case("TestCephIntegration%d" % n, "integration/%s_test.go" % name, False, [])
            for n, name in enumerate(("osd_role_map_long", "osd_role_scrub", "osd_role_peer", "osd_role_network", "osd_long_tickets", "osd_long")))}
        self.assertEqual({job["name"]: len(job["cases"]) for job in tests.split(dict.fromkeys(cases, "all"), cases, "20.2.6")},
                         {"osd role map (secure)": 1, "osd role (secure)": 3, "osd (secure)": 2})

    def test_the_evidence_of_a_case_is_named_after_it(self):
        self.assertEqual(sorted(tests.evidence_names(self.cases, self.cases).values()), [
            "TestCephAIntegration", "TestCephAIntegration key_type=aes service_cipher=aes",
            "TestCephAIntegration osd_replicas=3", "TestCephBIntegration", "TestCephCIntegration"])

    def test_no_two_cases_save_their_evidence_in_one_place(self):
        # Periodic and a desk put any cases in one job. The fixture writes over what is there.
        cases, others = tests.find_cases()
        for words in (["TestCephIntegration"], ["mon"], ["all"], ["Test*"]):
            chosen = tests.select(words, cases, others)
            with self.subTest(words):
                self.assertEqual(len(set(tests.evidence_names(chosen, cases).values())), len(chosen))
        pair = ["TestCephIntegration", "TestCephIntegration suite"]
        self.assertEqual(list(tests.evidence_names(pair, cases).values()), pair)

    def test_the_fixture_gets_the_words_of_a_case(self):
        case = tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, ["osd=1", "since=20", "manual=1"])
        self.assertEqual(tests.case_environment(case, "20.2.6"), {
            "CEPH_MSGR_TEST_CEPH": "20.2.6", "CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RUN": "^TestCephAIntegration$"})

    def test_a_job_shows_its_group_and_saves_its_own_artifact(self):
        jobs = tests.split({"TestCephCIntegration suite": "mon"}, self.cases, "20.2.6")
        found = tests.matrix([("mon on 20.2.6", jobs), ("TestCephC* on 20.2.6", jobs)])
        self.assertEqual([(job["title"], job["artifact"]) for job in found],
                         [("mon on 20.2.6 / mon suites (secure)", "mon on 20.2.6 mon suites (secure)"),
                          ("TestCephC* on 20.2.6 / mon suites (secure)", "TestCephC%2A on 20.2.6 mon suites (secure)")])

    def test_no_two_jobs_of_a_run_have_one_artifact(self):
        # The patterns of a comment differ in characters that an artifact may not have.
        words = ["TestCeph" + end for end in ("*", "?", "**", "??", "*?", "%2A", "_", "[*]", "[A:]", "[A/]", "<", ">", "|", '"', "\\", "[!*]")]
        names = [tests.artifact_name(word + " on 20.2.6 osd (crc)") for word in words]
        self.assertEqual(len(set(names)), len(words))
        self.assertFalse([name for name in names if re.search(r'["<>|*?:/\\]', name)])

    def test_any_two_cases_of_a_test_have_their_own_evidence(self):
        # A comment can choose any of them for one job.
        cases, _ = tests.find_cases()
        same = {}
        for name, case in cases.items():
            same.setdefault(case.test, []).append(name)
        for names in same.values():
            for pair in itertools.combinations(names, 2):
                self.assertEqual(len(set(tests.evidence_names(pair, cases).values())), 2, pair)

    def test_more_jobs_than_github_accepts_are_refused(self):
        with self.assertRaisesRegex(ValueError, "257 jobs"):
            tests.matrix([("x", [tests.job(["TestA"], "x", "20.2.6")] * 257)])

    def test_every_case_runs_on_every_release(self):
        cases, others = tests.find_cases()
        groups = tests.plan({release: tests.select(["all"], cases, others, release) for release in tests.RELEASES}, cases)
        jobs = tests.jobs_of(groups)
        self.assertEqual([group["name"] for group in groups], list(tests.RELEASES))
        self.assertLessEqual(sum(group["parallel"] for group in groups), tests.RUNNERS)
        for release, areas in tests.RELEASES.items():
            alone = tests.jobs_of(tests.plan({release: tests.select(["all"], cases, others, release)}, cases))
            self.assertEqual([job["title"] for job in alone], [job["title"] for job in jobs if job["release"] == release])
            self.assertEqual(sorted(name for job in alone for name in job["cases"]), sorted(name for job in jobs if job["release"] == release for name in job["cases"]))
            self.assertEqual(len({job["artifact"] for job in alone}), len(alone))
            self.assertEqual(sorted(name for job in jobs if job["release"] == release for name in job["cases"]),
                             sorted(name for name, case in cases.items() if not case.manual and case.area in areas
                                    and case.since <= tests.number(release) and case.words.get("ceph", release) == release))
        self.assertFalse([job["name"] for job in jobs if not re.fullmatch(r"[a-z][a-z0-9]*( [a-z][a-z0-9]*)*( with \d+\.2\.\d+)? \((secure|crc)\)", job["name"])])
        self.assertEqual(len({job["artifact"] for job in jobs}), len(jobs))
        for job in jobs:
            self.assertEqual(len(set(tests.evidence_names(job["cases"], cases).values())), len(job["cases"]), job["title"])


class Commands(unittest.TestCase):
    def plan(self, *words, command="plan"):
        """The jobs of the plan, or the message that refuses it."""
        printed = io.StringIO()
        with mock.patch.dict(os.environ, {"GITHUB_OUTPUT": ""}), contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            try:
                self.assertEqual(tests.main([command, *words]), 0)
            except SystemExit as stopped:
                self.assertEqual(stopped.code, 2)
                return printed.getvalue()
        return tests.jobs_of(json.loads(printed.getvalue()))

    def test_ci_images_match_the_release_and_have_distinct_sources(self):
        versions, commits, digests = set(), set(), set()
        for key in ("releases", "ci", "probes"):
            for family, pin in tests.PINNED[key].items():
                version = pin["version"]
                number = tests.PINNED["releases"][family]["number"]
                self.assertEqual(pin["number"], number)
                self.assertRegex(version, r"^%d\.2\.[0-9]+$" % number)
                self.assertRegex(pin["commit"], r"^[0-9a-f]{40}$")
                self.assertRegex(pin["image"], r"^quay\.io/ceph/ceph:v%s@sha256:[0-9a-f]{64}$" % re.escape(version))
                for value, seen in ((version, versions), (pin["commit"], commits), (pin["image"].split("@")[1], digests)):
                    self.assertNotIn(value, seen)
                    seen.add(value)

    def test_release_and_pre_change_jobs_are_disjoint(self):
        with registry(error="offline"):
            full = self.plan("all", "--release", "all")
            self.assertEqual({job["release"] for job in full}, {"17.2.8", "18.2.8", "19.2.9", "20.2.6", "21.2.2"})
            self.assertEqual({job["release"] for job in full if " role " in job["name"]}, {"20.2.6", "21.2.2"})
            with mock.patch.dict(os.environ, {"GITHUB_OUTPUT": ""}), contextlib.redirect_stdout(io.StringIO()) as out:
                self.assertEqual(tests.main(["probes"]), 0)
        probes = json.loads(out.getvalue())
        self.assertEqual([entry["release"] for entry in probes], ["17.2.6", "18.2.2", "19.2.2", "20.2.3"])
        cases, _ = tests.find_cases()
        for entry in probes:
            names = entry["cases"]
            self.assertEqual([cases[name].test for name in names], [
                "TestCephIntegration", "TestCephMDSSessionsIntegration", "TestCephMapWaitIntegration", "TestCephOSDReplicatedPGIntegration"])
            self.assertTrue(all(not cases[name].suite and "run" not in cases[name].words for name in names))
            self.assertEqual(cases[names[-1]].words["osd_profile"], "replicated-pg-v8")
            self.assertIn(entry["release"], tests.IMAGES)
            for name in names:
                self.assertEqual(tests.case_environment(cases[name], entry["release"])["CEPH_MSGR_TEST_KEY_TYPE"], "aes")
            self.assertIn("not on", self.plan("all", "--release", entry["release"]))
        del cases[names[0]]
        with self.assertRaisesRegex(ValueError, "expected exactly one"):
            tests.probe_cases(cases)

    def test_a_probe_failure_replays_only_that_case(self):
        entry = tests.job(["TestA", "TestB"], "client upgrade", tests.PROBES[0])
        failed = {"problems": ["failed"], "seconds": 1, "result": "fail", "output": [], "late": {}, "skipped": []}
        with mock.patch.object(tests, "write_summary") as summary:
            tests.report(entry, {"TestA": failed}, [])
        command = re.search(r"Run it again: `(.*?)`", summary.call_args.args[0])[1]
        args = shlex.split(command)
        self.assertEqual(args[:3], ["python3", ".github/scripts/tests.py", "job"])
        self.assertEqual(json.loads(args[3]), {**entry, "cases": ["TestA"]})

    def test_a_run_by_hand_that_tests_nothing_is_an_error(self):
        self.enterContext(mock.patch.dict(tests.RELEASES, {"18.2.8": ("mon", "mgr", "mds", "rbd")}))
        self.assertIn("name the tests", self.plan())
        self.assertIn("no test matches", self.plan("smoke", "TestNothing"))
        with registry("19.2.9"):  # all means the pinned ones
            self.assertEqual({job["release"] for job in self.plan("rbd", "--release", "all")}, set(tests.RELEASES))
        # Discover valid pairs before narrowing the simulated areas. The
        # selection must fail even when the real catalog has mixed MDS cases.
        self.enterContext(mock.patch.object(tests, "find_cases", return_value=tests.find_cases()))
        # No release is left out without a word.
        for command in ("plan", "list"):
            with mock.patch.dict(tests.RELEASES, {"18.2.8": ("rbd",)}):
                self.assertIn("smoke has no test that runs on 18.2.8", self.plan("smoke", "--release", "all", command=command))
            for words in (["rgw"], ["rbd", "rgw"]):
                for release in ("18.2.8", "all"):
                    with self.subTest(command=command, words=words, release=release):
                        self.assertIn("rgw needs rgw, and 18.2.8 runs only mon, mgr, mds, rbd", self.plan(*words, "--release", release, command=command))

    def test_a_run_by_hand_takes_a_later_published_patch_and_no_other(self):
        # The workflow Tests hands its release to plan as it is.
        found = tests.find_cases()
        self.enterContext(mock.patch.object(tests, "find_cases", return_value=found))
        # A release that is let through by mistake must not start a cluster here.
        self.enterContext(mock.patch.object(tests, "run", side_effect=AssertionError("it ran")))
        case = next(name for name, case in found[0].items() if case.area == "rgw")
        with registry("18.2.6", "18.2.8", "19.2.7", "19.2.9", "20.2.3"):
            self.assertEqual({job["release"] for job in self.plan("smoke", "--release", "19.2.9")}, {"19.2.9"})
            self.assertEqual([job["cases"] for job in self.plan("rbd", "--release", "18.2.8")],
                             [job["cases"] for job in self.plan("rbd", "--release", "18.2.7")])
            for command, word in (("plan", "smoke"), ("list", "smoke"), ("run", "smoke"), ("env", case)):
                for release in ("20.2.3", "19.2.7", "18.2.6", "17.2.7", "21.2.0", "22.2.0", "20.3.7", "19.2", "19.2.9-1", "19.2.9\n", "v19.2.9",
                                "$(id)", "", "19.2.9 20.2.6"):
                    with self.subTest(command=command, release=release):
                        self.assertIn("and later patches of these releases, not on %r" % release,
                                      self.plan(word, "--release", release, command=command))
                for release in ("19.2.10", "19.2.09"):
                    with self.subTest(command=command, release=release):
                        self.assertIn("the Ceph registry has no " + release, self.plan(word, "--release", release, command=command))

    def test_a_run_by_hand_without_the_registry(self):
        with registry(error="timed out"):
            for release in tests.RELEASES:
                self.assertEqual({job["release"] for job in self.plan("rbd", "--release", release)}, {release})
            self.assertIn("could not be read (timed out)", self.plan("smoke", "--release", "19.2.10"))
            self.assertIn("not on '19.2.7'", self.plan("smoke", "--release", "19.2.7"))

    def test_a_run_by_hand_refuses_what_the_release_does_not_run(self):
        self.enterContext(mock.patch.dict(tests.RELEASES, {"18.2.8": ("mon", "mgr", "mds", "rbd")}))
        # The workflow Tests calls plan. A desk uses the other commands too.
        found = tests.find_cases()
        case = next(name for name, case in found[0].items() if case.area == "osd")
        self.enterContext(mock.patch.object(tests, "find_cases", return_value=found))  # reading them takes most of the time
        for command in ("plan", "list", "run"):
            for words in (["osd"], ["rbd", "rgw", "osd"], [case]):
                for release in ("18.2.8", "all"):
                    with self.subTest(command=command, words=words, release=release):
                        self.assertIn("18.2.8 runs only mon, mgr, mds, rbd", self.plan(*words, "--release", release, command=command))
        self.assertIn("18.2.8 runs only mon, mgr, mds, rbd", self.plan(case, "--release", "18.2.8", command="env"))
        # A matching OSD test runs its Go assertions on every OSD release.
        pattern = "TestCeph*DWrit*eIntegration"
        self.assertEqual({test for test in found[1] if fnmatch.fnmatchcase(test, pattern)},
                         {"TestCephOSDWriteSameIntegration", "TestCephRBDWriteIntegration"})
        for word in (pattern, "TestCephOSDWriteSameIntegration"):
            self.assertIn(word + " needs osd, and 18.2.8 runs only mon, mgr, mds, rbd", self.plan(word, "--release", "18.2.8"))
        self.assertEqual(self.plan(pattern, "--release", "20.2.4"), self.plan("TestCephOSDWriteSameIntegration", "TestCephRBDWriteIntegration", "--release", "20.2.4"))
        self.assertEqual(self.plan(*tests.AREAS, "--release", "19.2.8"), self.plan("all", "--release", "19.2.8"))

    def test_a_run_by_hand_refuses_a_test_that_starts_later(self):
        found = tests.find_cases()
        self.enterContext(mock.patch.object(tests, "find_cases", return_value=found))
        for test in Selection.TENTACLE:
            for command in ("plan", "list", "run"):
                for words in ([test], ["rbd", test], ["rgw", test[:-1] + "*"]):
                    for release in ("19.2.9", "all"):
                        with self.subTest(command=command, words=words, release=release):
                            self.assertIn("needs a later release than 19.2.9 for " + test, self.plan(*words, "--release", release, command=command))
            case = next(name for name, case in found[0].items() if case.test == test)
            self.assertIn("needs a later release than 19.2.9", self.plan(case, "--release", "19.2.9", command="env"))

    def test_the_list_shows_each_release(self):
        found = tests.find_cases()
        self.enterContext(mock.patch.object(tests, "find_cases", return_value=found))
        for releases in (["21.2.2", "20.2.6"], ["20.2.6", "21.2.2"]):
            printed, expected = io.StringIO(), []
            with contextlib.redirect_stdout(printed):
                tests.main(["list", "all", *(word for release in releases for word in ("--release", release))])
            for release in releases:
                chosen = tests.select(["all"], *found, release)
                expected += sorted(chosen, key=lambda name: (found[0][name].area, name)) + ["%d tests on %s" % (len(chosen), release)]
            self.assertEqual([re.sub(r"^\w+ +(Test.*)   \(all\)$", r"\1", line) for line in printed.getvalue().splitlines()], expected)

    def test_the_workflow_hands_the_release_over_as_one_word(self):
        workflow = (tests.ROOT / ".github/workflows/tests.yml").read_text(encoding="utf-8")
        self.assertRegex(workflow, r"      release:\n        description: .*\n        default: '%s'\n" % re.escape(tests.DEFAULT))
        # Anybody who can start it writes this text, so the shell sees it only as a quoted variable.
        self.assertEqual(re.findall(r".*inputs\.release.*", workflow), [
            "          RELEASE: ${{ inputs.release }}",
            "          (github.event_name == 'workflow_dispatch' && inputs.tests == 'all' && inputs.release == 'all')"])
        self.assertEqual(re.findall(r"\S*\$\{?RELEASE\S*", workflow), ['"$RELEASE"'])
        # Without a default, a run started without a runner gets an empty one, and no job starts.
        self.assertIn("ubuntu-24.04-arm]\n        default: %s\n" % tests.RUNNER, workflow)


class Registry(unittest.TestCase):
    def setUp(self):
        tests.published.cache_clear()
        self.addCleanup(tests.published.cache_clear)

    def answer(self, *replies):
        """The registry gives these replies, one for each page."""
        replies, self.asked = iter(replies), []

        def urlopen(url, timeout):
            self.asked.append(url)
            reply = next(replies)
            if isinstance(reply, Exception):
                raise reply
            return io.BytesIO(reply if isinstance(reply, bytes) else json.dumps(reply).encode())
        self.enterContext(mock.patch.object(tests.urllib.request, "urlopen", urlopen))

    def test_every_page_is_read_once(self):
        self.answer({"tags": [{"name": "v19.2.9"}, {"name": "v19.2.9-20261201"}], "has_additional": True},
                    {"tags": [{"name": "v19.2.10"}], "has_additional": False})
        for _ in range(2):
            self.assertEqual(tests.published(19), {"19.2.9", "19.2.9-20261201", "19.2.10"})
        self.assertEqual([re.search(r"&page=(\d+)&filter_tag_name=like:(.*)", url).groups() for url in self.asked],
                         [("1", "v19.2."), ("2", "v19.2.")])

    def test_what_cannot_be_read_is_not_absent(self):
        more = {"tags": [{"name": "v19.2.9"}], "has_additional": True}
        for replies, reason in (([urllib.error.URLError("no route")], "no route"), ([TimeoutError("timed out")], "timed out"),
                                ([urllib.error.HTTPError("", 502, "Bad Gateway", {}, None)], "Bad Gateway"),
                                ([http.client.IncompleteRead(b"")], "IncompleteRead"), ([b"<html>"], "Expecting value"),
                                ([{"error": "x"}], "tags"), ([[]], "indices"), ([more, TimeoutError("timed out")], "timed out"),
                                ([more] * 9, "too many pages")):
            with self.subTest(reason):
                self.answer(*replies)
                with self.assertRaisesRegex(ValueError, r"registry could not be read \(.*%s.*so only 20\.2\.6, .* can run now" % reason):
                    tests.select(["rgw"], *tests.find_cases(), "19.2.10")

    def test_a_malformed_page_is_not_an_empty_one(self):
        for page in MALFORMED:
            with self.subTest(page), registry_page(page), self.assertRaisesRegex(ValueError, "registry could not be read"):
                tests.select(["rgw"], *tests.find_cases(), "19.2.10")
        with registry_page({"tags": [], "has_additional": False}), self.assertRaisesRegex(ValueError, "registry has no 19.2.10"):
            tests.select(["rgw"], *tests.find_cases(), "19.2.10")

    def test_a_pinned_patch_needs_no_registry(self):
        self.answer()
        found = tests.find_cases()
        for release in tests.RELEASES:
            self.assertTrue(tests.select(["all"], *found, release))
        self.assertEqual(self.asked, [])


class Declarations(unittest.TestCase):
    def find(self, source, path="integration/osd_x_test.go"):
        with tempfile.TemporaryDirectory() as root, mock.patch.object(tests, "ROOT", Path(root)):
            for package in tests.PACKAGES:
                (Path(root) / package).mkdir(parents=True)
            (Path(root) / path).write_text(source)
            return tests.find_cases()

    def test_mixed_declarations_are_separate_from_single_release_clusters(self):
        pair = " ceph=19.2.8 peers_ceph=17.2.8"
        test = "\nfunc TestCephXIntegration(t *testing.T) {\n}\n"
        cases, _ = self.find("//ceph:cluster\n//mixed:cluster" + pair + test)
        self.assertEqual(sorted(bool(case.mixed) for case in cases.values()), [False, True])
        for line in ("//ceph:cluster" + pair, "//mixed:cluster", "//mixed:suite" + pair, "//mixed:cluster osd",
                     "//mixed:cluster" + pair + "\n"):
            with self.subTest(line), self.assertRaises(ValueError):
                self.find(line + test)

    def test_each_line_is_one_case(self):
        cases, others = self.find("// TestCephXIntegration does x.\n//\n//ceph:cluster\n//ceph:suite osd=1\n"
                                  "func TestCephXIntegration(t *testing.T) {\n}\n\nfunc TestCephYIntegration(t *testing.T) { y(t) }\n")
        self.assertEqual(list(cases), ["TestCephXIntegration", "TestCephXIntegration suite osd=1"])
        self.assertEqual(others, {"TestCephYIntegration": ("integration/osd_x_test.go", 0)})

    def test_the_first_release_of_a_cluster_and_of_a_test(self):
        cases, others = self.find("//ceph:suite since=20\n//ceph:suite osd=1\nfunc TestCephXIntegration(t *testing.T) {\n"
                                  "\t// Squid has no x.\n\ttestcluster.NeedsCeph(t, 21)\n}\n\n"
                                  "func TestCephYIntegration(t *testing.T) {\n\ttestcluster.NeedsCeph(t, 19) // Reef has no y\n\ty(t)\n}\n\n"
                                  "func TestCephZIntegration(t *testing.T) { z(t) }\n")
        self.assertEqual({name: (case.since, case.needs) for name, case in cases.items()},
                         {"TestCephXIntegration suite since=20": (20, 21), "TestCephXIntegration suite osd=1": (0, 21)})
        self.assertEqual({test: other.needs for test, other in others.items()}, {"TestCephYIntegration": 19, "TestCephZIntegration": 0})

    def test_the_clusters_of_a_file_that_uses_a_daemon_role_start_with_tentacle(self):
        test = "\n//ceph:cluster\n//ceph:cluster since=21\nfunc TestCephXIntegration(t *testing.T) {\n"
        role = '"github.com/JSYoo5B/ceph-msgr-go/daemon/mgr"'
        for source, since in {'import (\n\t"testing"\n\n\t%s\n)\n' % role: 20, "import (\n\tstock %s\n)\n" % role: 20, "import %s\n" % role: 20,
                              "// It needs no %s.\n" % role: 0, 'import "github.com/JSYoo5B/ceph-msgr-go/client/osd"\n': 0}.items():
            with self.subTest(source):
                cases, _ = self.find(source + test)
                self.assertEqual([case.since for case in cases.values()], [since, 21])
        cases, _ = self.find(test, "daemon/mgr/x_test.go")
        self.assertEqual([case.since for case in cases.values()], [20, 21])

    def test_a_first_release_that_this_script_cannot_read_is_refused(self):
        head = "func TestCephXIntegration(t *testing.T) {\n"
        for source in (head + "\tsetup()\n\ttestcluster.NeedsCeph(t, 20)\n}\n", head + "\ttestcluster.NeedsCeph(t, tentacle)\n}\n",
                       "func helper(t *testing.T) {\n\ttestcluster.NeedsCeph(t, 20)\n}\n",
                       "func TestX(t *testing.T) {\n\ttestcluster.NeedsCeph(t, 20)\n}\n",
                       head + '\tt.Run("x", func(t *testing.T) {\n\t\ttestcluster.NeedsCeph(t, 20)\n\t})\n}\n'):
            with self.subTest(source), self.assertRaisesRegex(ValueError, "NeedsCeph must be the first statement of a native test"):
                self.find(source)
        for source in ("//ceph:cluster since=16\n" + head, "//ceph:cluster since=tentacle\n" + head, head + "\ttestcluster.NeedsCeph(t, 22)\n}\n"):
            with self.subTest(source), self.assertRaisesRegex(ValueError, "is no Ceph release"):
                self.find(source)

    def test_a_line_outside_the_comment_of_a_test_is_refused(self):
        # What a job is follows from the names of the files, so nothing else has a line.
        test = "//ceph:cluster\nfunc TestCephXIntegration(t *testing.T) {\n"
        for wrong in ("//ceph:job\n\n", "//ceph:cluster osd=1\n\n"):
            with self.subTest(wrong), self.assertRaisesRegex(ValueError, "a cluster or suite declaration belongs to no native test"):
                self.find(wrong + test)

    def test_a_wrong_line_is_refused(self):
        test = "func TestCephXIntegration(t *testing.T) {\n"
        for reason, source in {"wrong cluster or suite declaration": "//ceph:cluster osd\n" + test, "twice": "//ceph:cluster osd=1\n//ceph:cluster osd=1\n" + test,
                               "TestX has a wrong": "//ceph:cluster\nfunc TestX(t *testing.T) {\n"}.items():
            with self.subTest(reason), self.assertRaisesRegex(ValueError, reason):
                self.find(source)


class Running(unittest.TestCase):
    """Runs a job with small programs in place of docker and the fixture."""

    PASSED = "Ceph test suite osd selects 1 top-level tests: TestCephAIntegration\n--- PASS: TestCephAIntegration (1.00s)\n"

    def run_job(self, output, code=0, left="", suite=False, words=(), others=None, release="20.2.6"):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "output").write_text(output)
            (root / "left").write_text(left)
            for name, body in {"sh": 'env > %s/environment; cat %s/output; exit %d' % (root, root, code), "docker": """
case "$1 $2" in
  "container ls") if [ -e %s/environment ]; then cat %s/left; fi ;;
esac""" % (root, root)}.items():
                (root / name).write_text("#!/bin/bash\n" + body + "\n")
                (root / name).chmod(stat.S_IRWXU)
            case = tests.Case("TestCephAIntegration", "integration/osd_a_test.go", suite, list(words))
            printed, results, summary = io.StringIO(), root / "out/results.json", root / "summary.md"
            environment = {"PATH": "%s:%s" % (root, os.environ["PATH"]), "CI": "true", "GITHUB_STEP_SUMMARY": str(summary),
                           "CEPH_MSGR_TEST_OSD": "inherited"}
            leftovers = tests.leftovers
            with mock.patch.dict(os.environ, environment), contextlib.redirect_stdout(printed), \
                    mock.patch.object(tests, "native_clients", lambda: {"CEPH_MSGR_TEST_MAPEXT_ORACLE": "/client"}), \
                    mock.patch.object(tests, "leftovers", lambda before: leftovers(before, seconds=0)):
                problems = tests.run(tests.job([case.name], "osd", release), {case.name: case}, others or {}, results)
            self.environment = dict(line.split("=", 1) for line in (root / "environment").read_text().splitlines() if line.startswith("CEPH_"))
            saved = json.loads(results.read_text())
            self.results, self.finished = saved["results"], saved["finished"]
            self.summary, self.printed = summary.read_text(), printed.getvalue()
            return [problem.removeprefix(case.name + ": ") for problem in problems]

    def test_a_pass_records_the_case(self):
        with mock.patch.object(tests.time, "monotonic", side_effect=itertools.count(1000, 95)):  # not the speed of this machine
            self.assertEqual(self.run_job(self.PASSED), [])
        self.assertEqual(self.results, {"TestCephAIntegration": {"result": "pass", "seconds": 95}})
        self.assertRegex(self.finished, r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
        self.assertEqual(self.environment["CEPH_MSGR_TEST_RUN"], "^TestCephAIntegration$")
        self.assertNotIn("CEPH_MSGR_TEST_OSD", self.environment, "nothing is inherited")

    def test_only_a_soak_inherits_the_exported_revision(self):
        key = "CEPH_MSGR_TEST_SOURCE_SHA"
        with mock.patch.dict(os.environ, {key: "a" * 40}):
            self.assertEqual(self.run_job(self.PASSED, words=["osd_soak=4m"]), [])
            self.assertEqual(self.environment[key], "a" * 40)
            self.assertNotIn("CEPH_MSGR_TEST_OSD", self.environment)
            self.assertEqual(self.run_job(self.PASSED), [])
            self.assertNotIn(key, self.environment)

    def test_a_failure_says_how_to_run_it_again(self):
        problems = self.run_job(self.PASSED.replace("--- PASS", "    --- FAIL: TestCephAIntegration/sub (0.10s)\n--- FAIL"), code=1)
        self.assertEqual(problems, ["TestCephAIntegration/sub: fail", "TestCephAIntegration: fail"])
        self.assertIn("tests.py run 'TestCephAIntegration' --release 20.2.6", self.summary)
        self.assertIn("::error title=20.2.6 osd::TestCephAIntegration: TestCephAIntegration/sub: fail", self.printed)

    def test_an_earlier_probe_can_be_repeated_without_a_supported_release(self):
        self.run_job(self.PASSED.replace("--- PASS", "--- FAIL"), code=1, release="20.2.3")
        command = self.summary.split("Run it again: `")[1].split("`")[0]
        python, script, action, entry = shlex.split(command)
        self.assertEqual((python, script, action), ("python3", ".github/scripts/tests.py", "job"))
        self.assertEqual(json.loads(entry), tests.job(["TestCephAIntegration"], "osd", "20.2.3"))

    def test_a_test_that_never_reported_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED.splitlines()[0]), ["TestCephAIntegration: no result"])
        self.assertEqual(self.run_job(self.PASSED.replace("1 top-level tests: ", "2 top-level tests: TestCephBIntegration ")),
                         ["TestCephBIntegration: no result"])

    def test_only_a_suite_may_skip_a_test(self):
        output = self.PASSED.replace("tests: ", "tests: TestCephBIntegration ") + "--- SKIP: TestCephBIntegration (0.00s)\n"
        self.assertEqual(self.run_job(output), ["TestCephBIntegration: skip"])
        self.assertEqual(self.run_job(output, suite=True), [])
        self.assertIn("1 skipped", self.summary)

    def test_a_suite_may_not_skip_a_test_that_runs_only_in_suites(self):
        output = self.PASSED.replace("tests: ", "tests: TestCephBIntegration ") + "--- SKIP: TestCephBIntegration (0.00s)\n"
        others = {"TestCephBIntegration": tests.Other("integration/osd_b_test.go")}
        self.assertEqual(self.run_job(output, suite=True, others=others), ["TestCephBIntegration: skip"])
        self.assertEqual(self.run_job(output, suite=True, words=["partial=1"], others=others), [])
        self.assertNotIn("CEPH_MSGR_TEST_PARTIAL", self.environment)
        # Its area has other suites, or a run= names it elsewhere.
        others = {"TestCephBIntegration": tests.Other("integration/mon_b_test.go")}
        self.assertEqual(self.run_job(output, suite=True, others=others), [])
        late = output.replace("--- SKIP", "    b_test.go:12: TestCephBIntegration needs Ceph 21, and the cluster runs 20.2.6\n--- SKIP")
        self.assertEqual(self.run_job(late, suite=True, others={"TestCephBIntegration": tests.Other("integration/osd_b_test.go")}), [])

    def test_a_suite_without_the_native_clients_must_run_their_tests(self):
        test = "TestCephOSDSparseReadIntegration"
        output = self.PASSED.replace("tests: ", "tests: %s " % test) + "--- SKIP: %s (0.00s)\n" % test
        self.assertEqual(self.run_job(output, suite=True, others={test: tests.Other("integration/osd_b_test.go")}), [test + ": skip"])
        omitted = self.PASSED + "C++ comparison omitted: no matching client\n"
        self.assertEqual(self.run_job(omitted, suite=True), [])
        self.assertEqual(self.run_job(omitted, suite=True, words=["osd_native_clients=1"]),
                         ["C++ comparison omitted: no matching client"])

    def test_a_test_that_needs_a_later_release_is_left_out_by_name(self):
        reason = "    b_test.go:12: TestCephBIntegration needs Ceph 20, and the cluster runs 19.2.8\n"
        skipped = "--- SKIP: TestCephBIntegration (0.00s)\n"
        output = self.PASSED.replace("tests: ", "tests: TestCephBIntegration ")
        for suite in (False, True):
            self.assertEqual(self.run_job(output + reason + skipped, suite=suite), [])
            self.assertIn("without TestCephBIntegration, which needs Ceph 20", self.summary)
            self.assertNotIn("skipped", self.summary)
        # The reason of one test excuses no other one, and no failure.
        other = output.replace("tests: ", "tests: TestCephCIntegration ") + reason + skipped + "--- SKIP: TestCephCIntegration (0.00s)\n"
        self.assertEqual(self.run_job(other), ["TestCephCIntegration: skip"])
        self.assertEqual(self.run_job(output + reason + skipped.replace("SKIP", "FAIL")), ["TestCephBIntegration: fail"])
        self.assertEqual(self.run_job(output + "    b_test.go:12: requires Ceph 20\n" + skipped), ["TestCephBIntegration: skip"])

    def test_a_cluster_that_is_too_early_for_its_only_test_is_a_problem(self):
        self.assertEqual(self.run_job("Ceph test suite osd selects 1 top-level tests: TestCephAIntegration\n"
                                      "    a_test.go:12: TestCephAIntegration needs Ceph 20, and the cluster runs 19.2.8\n"
                                      "--- SKIP: TestCephAIntegration (0.00s)\n"), ["no test passed"])

    def test_a_suite_with_the_native_clients_may_not_skip_their_tests(self):
        output = self.PASSED.replace("tests: ", "tests: TestCephOSDSparseReadIntegration ") + "--- SKIP: TestCephOSDSparseReadIntegration (0.00s)\n"
        self.assertEqual(self.run_job(output, suite=True, words=["osd_native_clients=1"]), ["TestCephOSDSparseReadIntegration: skip"])
        self.assertEqual(self.environment["CEPH_MSGR_TEST_MAPEXT_ORACLE"], "/client")
        self.assertNotIn("CEPH_MSGR_TEST_OSD_NATIVE_CLIENTS", self.environment)

    def test_a_suite_that_skips_everything_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED.replace("PASS", "SKIP"), suite=True), ["no test passed"])

    def test_a_failure_outside_a_test_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED, code=1), ["the fixture exited with 1"])

    def test_only_ci_caps_later_cases_at_the_job_deadline(self):
        cases = {case.name: case for case in (
            tests.Case("TestCeph" + letter + "Integration", "integration/osd_a_test.go", False, [])
            for letter in "AB")}
        cap = tests.JOB_MINUTES * 60
        limit = tests.CASE_MINUTES * 60
        for local, want in ((True, cap + limit), (False, cap)):
            clock = mock.Mock(return_value=0)
            deadlines = []

            def observe(case, release, directory, ends, served):
                deadlines.append(ends)
                clock.return_value = cap
                return {"problems": []}

            with self.subTest(local=local), tempfile.TemporaryDirectory() as root, mock.patch.multiple(
                    tests, ROOT=Path(root), run_case=observe, pull=lambda image: None, docker_resources=set,
                    report=mock.Mock(), leftovers=lambda before: []), mock.patch.object(tests.time, "time", clock):
                tests.run(tests.job(list(cases), "osd", tests.DEFAULT), cases, {}, local=local)
                self.assertEqual(deadlines, [limit, want])

    def test_every_run_on_a_desk_saves_its_files_in_a_new_directory(self):
        # The fixture does not write over the files of an earlier run.
        case, used = tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, []), []

        def run_case(case, release, directory, ends, served):
            (directory / "stream.jsonl").open("x").close()
            used.append((release, directory))
            return {"result": "pass", "seconds": 0, "problems": [], "skipped": [], "late": {}, "output": []}
        with tempfile.TemporaryDirectory() as root, mock.patch.multiple(
                tests, ROOT=Path(root), run_case=run_case, pull=lambda image: None, docker_resources=set), \
                mock.patch.dict(os.environ, {"CI": "", "GITHUB_STEP_SUMMARY": ""}), contextlib.redirect_stdout(io.StringIO()):
            for release in ("20.2.6", "20.2.4", "20.2.6"):
                self.assertEqual(tests.run(tests.job([case.name], "osd", release), {case.name: case}, {}), [])
        self.assertEqual(len({directory for _, directory in used}), 3)
        for release, directory in used:
            self.assertEqual(directory.parents[1], Path(root) / "artifacts")
            self.assertIn(release, directory.parent.name)

    def test_a_leftover_container_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED, left="abc\n"), ["left behind: container abc"])


if __name__ == "__main__":
    unittest.main()

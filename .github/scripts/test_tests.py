import contextlib
import io
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import unittest
from unittest import mock

import tests


class Selection(unittest.TestCase):
    """Uses the tests of this repository, so it also checks their declarations."""

    @classmethod
    def setUpClass(cls):
        cls.found = tests.find_cases()
        cls.cases, cls.others = cls.found

    def select(self, *words, **options):
        return set(tests.select(words, *self.found, **options))

    def changed(self, *paths):
        return set(tests.select_changed(paths, *self.found))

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

    def test_a_test_that_would_skip_is_refused(self):
        # Its case runs on Reef, and passes without this test.
        self.assertTrue(self.select("TestCephRBDCloneIntegration", release="19.2.8"))
        with self.assertRaisesRegex(ValueError, "TestCephRBDCloneIntegration has no test that runs on 18.2.7"):
            self.select("TestCephRBDCloneIntegration", release="18.2.7")
        self.assertTrue(self.select("TestCephRBD*", release="18.2.7"))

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
        path = next(path for path, _ in self.others.values() if tests.area_of(path) == "osd"
                    and not any(case.path == path for case in self.cases.values()))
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

    def test_a_file_with_both_kinds_of_tests_runs_both(self):
        path = "integration/osd_erasure_failover_test.go"
        own = {case.name for case in self.cases.values() if case.path == path and not case.manual}
        others = {case.name for test, (place, _) in self.others.items() if place == path
                  for case in tests.cases_running(test, path, self.cases)}
        self.assertTrue(own and others - own)
        self.assertEqual(self.changed(path), own | others | self.select("smoke"))

    def test_other_code_runs_its_area(self):
        for path, area in (("client/osd/client.go", "osd"), ("client/mds/session.go", "mds"), ("internal/proto/mds/x.go", "mds"),
                           ("client/control/client.go", "mon"), ("go.mod", "mon"), ("wire/x.go", "mon"),
                           ("integration/fixture/osd_topology.go", "osd"), ("integration/fixture/main.go", "mon")):
            with self.subTest(path):
                self.assertEqual(self.changed(path), self.area(area) | self.select("smoke"))

    def test_a_test_waits_for_the_release_that_its_role_needs(self):
        for case in self.cases.values():
            source = (tests.ROOT / case.path).read_text(encoding="utf-8")
            if re.search(r'"github.com/JSYoo5B/ceph-msgr-go/daemon/(?!mon"|presence")', source):  # Dial of these roles refuses Squid
                self.assertGreaterEqual(case.since, 20, case.name)
            elif "Optimized" in case.test:  # allow_ec_optimizations of a pool
                self.assertGreaterEqual(case.since, 20, case.name)
            elif "request-v9" in case.words.get("osd_profile", ""):   # and that of the v9 profile Reef
                self.assertGreaterEqual(case.since, 19, case.name)

    def test_every_test_says_which_part_of_the_specification_it_covers(self):
        paths = set(re.findall(r"^\| ([^|]+?) \|", (tests.ROOT / "SPEC.md").read_text(encoding="utf-8"), re.MULTILINE))
        for package in tests.PACKAGES:
            for source in (tests.ROOT / package).glob("*_test.go"):
                covered = re.findall(r"^//scenario:covers (.+)$", source.read_text(encoding="utf-8"), re.MULTILINE)
                self.assertLessEqual(set(covered), paths, source.name)


class Jobs(unittest.TestCase):
    def setUp(self):
        self.cases = {case.name: case for case in (
            tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, []),
            tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, ["key_type=aes", "service_cipher=aes"]),
            tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, ["osd_replicas=3"]),
            tests.Case("TestCephBIntegration", "integration/mds_b_test.go", False, ["since=20"]),
            tests.Case("TestCephCIntegration", "integration/x_test.go", True, []))}

    def names(self, release, why):
        return tests.runnable(dict.fromkeys(self.cases, why), self.cases, release)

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

    def test_the_evidence_of_a_case_is_named_after_it(self):
        self.assertEqual(sorted(tests.evidence_names(self.cases, self.cases).values()), [
            "TestCephAIntegration", "TestCephAIntegration key_type=aes service_cipher=aes",
            "TestCephAIntegration osd_replicas=3", "TestCephBIntegration", "TestCephCIntegration"])

    def test_every_cluster_runs_on_the_default_release_and_each_size_on_the_others(self):
        self.assertEqual(len(self.names("20.2.6", "all")), 5)
        self.assertEqual(self.names("21.2.2", "all"), ["TestCephAIntegration", "TestCephAIntegration osd_replicas=3",
                                                       "TestCephBIntegration since=20", "TestCephCIntegration suite"])
        self.assertEqual(len(self.names("21.2.2", "TestCeph*")), 5)

    def test_a_release_leaves_out_what_it_cannot_run(self):
        self.assertNotIn("TestCephBIntegration since=20", self.names("19.2.8", "TestCeph*"))

    def test_a_case_ends_with_its_last_release(self):
        case = tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, ["since=19", "until=20"])
        self.assertEqual([release for release in ("18.2.7", "19.2.8", "20.2.6", "21.2.2") if case.runs_on(release)], ["19.2.8", "20.2.6"])
        self.assertNotIn("CEPH_MSGR_TEST_UNTIL", tests.case_environment(case, "20.2.6"))

    def test_a_patch_without_an_authentication_epoch_leaves_out_what_needs_it(self):
        case = tests.Case("TestCephAIntegration", "integration/mon_a_test.go", True, ["needs=auth_epoch"])
        self.assertEqual([release for release in ("18.2.8", "19.2.5", "19.2.8", "20.2.3", "20.2.6", "21.2.0") if case.runs_on(release)],
                         ["19.2.8", "20.2.6", "21.2.0"])
        self.assertNotIn("CEPH_MSGR_TEST_NEEDS", tests.case_environment(case, "20.2.6"))
        with self.assertRaisesRegex(ValueError, "needs an unknown luck"):
            tests.Case("TestCephAIntegration", "integration/mon_a_test.go", True, ["needs=luck"])

    def test_a_patch_without_aes256k_runs_a_cluster_once(self):
        self.assertEqual(self.names("20.2.3", "TestCephA*")[:2], ["TestCephAIntegration", "TestCephAIntegration osd_replicas=3"])

    def test_a_supported_release_and_its_later_patches_can_be_chosen(self):
        tags = {18: ["v18.2.6", "v18.2.7", "v18.2.8", "v18.2.10", "v18.2.8-20260101"], 19: ["v19.2.7", "v19.2.8"],
                20: ["v20.2.5", "v20.2.6", "v20.2"], 21: ["v21.2.2", "v21.2.0"]}

        def registry(url, timeout):
            release = int(re.search(r"like:v(\d+)", url)[1])
            return io.BytesIO(json.dumps({"tags": [{"name": tag} for tag in tags[release]], "has_additional": False}).encode())

        tests.published_releases.cache_clear()
        self.addCleanup(tests.published_releases.cache_clear)
        with mock.patch.object(tests.urllib.request, "urlopen", registry):
            self.assertEqual(tests.published_releases(), ["18.2.7", "18.2.8", "18.2.10", "19.2.8", "20.2.6", "21.2.2"])

    def test_aes256k_starts_with_these_patches(self):
        self.assertEqual({release: tests.has_aes256k(release) for release in ("18.2.8", "19.2.5", "19.2.6", "20.2.3", "20.2.4", "21.2.0")},
                         {"18.2.8": False, "19.2.5": False, "19.2.6": True, "20.2.3": False, "20.2.4": True, "21.2.0": True})

    def test_the_fixture_gets_the_words_of_a_case(self):
        case = tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, ["osd=1", "manual=1"])
        self.assertEqual(tests.case_environment(case, "20.2.6"), {
            "CEPH_MSGR_TEST_CEPH": "20.2.6", "CEPH_MSGR_TEST_OSD": "1", "CEPH_MSGR_TEST_RUN": "^TestCephAIntegration$"})
        self.assertEqual(tests.case_environment(case, "18.2.7")["CEPH_MSGR_TEST_KEY_TYPE"], "aes")

    def test_a_job_shows_its_group_and_saves_its_own_artifact(self):
        jobs = tests.split({"TestCephCIntegration suite": "mon"}, self.cases, "20.2.6")
        found = tests.matrix([("mon on 20.2.6", jobs), ("TestCephC* on 20.2.6", jobs)])
        self.assertEqual([(job["title"], job["artifact"]) for job in found],
                         [("mon on 20.2.6 / mon suites (secure)", "mon on 20.2.6 mon suites (secure)"),
                          ("TestCephC* on 20.2.6 / mon suites (secure)", "TestCephC_ on 20.2.6 mon suites (secure)")])

    def test_more_jobs_than_github_accepts_are_refused(self):
        with self.assertRaisesRegex(ValueError, "257 jobs"):
            tests.matrix([("x", [tests.job(["TestA"], "x", "20.2.6")] * 257)])

    def test_every_supported_release_fits_one_run(self):
        cases, others = tests.find_cases()
        jobs = tests.plan(dict.fromkeys(tests.RELEASES, tests.select(["all"], cases, others)), cases)
        self.assertEqual({job["release"] for job in jobs}, set(tests.RELEASES))
        self.assertFalse([job["name"] for job in jobs if not re.fullmatch(r"[a-z ]+ \((secure|crc)\)", job["name"])])
        self.assertEqual(len({job["artifact"] for job in jobs}), len(jobs))
        for job in jobs:
            self.assertEqual(len(set(tests.evidence_names(job["cases"], cases).values())), len(job["cases"]), job["title"])


class Declarations(unittest.TestCase):
    def find(self, source):
        with tempfile.TemporaryDirectory() as root, mock.patch.object(tests, "ROOT", Path(root)):
            for package in tests.PACKAGES:
                (Path(root) / package).mkdir(parents=True)
            (Path(root) / "integration/osd_x_test.go").write_text(source)
            return tests.find_cases()

    def test_each_line_is_one_case(self):
        cases, others = self.find("// TestCephXIntegration does x.\n//\n//ceph:cluster\n//ceph:suite osd=1\n"
                                  "func TestCephXIntegration(t *testing.T) {\n}\n\nfunc TestCephYIntegration(t *testing.T) { y(t) }\n\n"
                                  "func TestCephZIntegration(t *testing.T) {\n\tsetup()\n\n\ttestcluster.NeedsCeph(t, 20)\n}\n")
        self.assertEqual(list(cases), ["TestCephXIntegration", "TestCephXIntegration suite osd=1"])
        self.assertEqual(others, {"TestCephYIntegration": ("integration/osd_x_test.go", tests.OLDEST),
                                  "TestCephZIntegration": ("integration/osd_x_test.go", 20)})

    def test_a_wrong_line_is_refused(self):
        test = "func TestCephXIntegration(t *testing.T) {\n"
        for reason, source in {"wrong //ceph: line": "//ceph:cluster osd\n" + test, "twice": "//ceph:cluster osd=1\n//ceph:cluster osd=1\n" + test,
                               "TestX has a wrong": "//ceph:cluster\nfunc TestX(t *testing.T) {\n"}.items():
            with self.subTest(reason), self.assertRaisesRegex(ValueError, reason):
                self.find(source)


class Running(unittest.TestCase):
    """Runs a job with small programs in place of docker and the fixture."""

    PASSED = "Ceph test suite osd selects 1 top-level tests: TestCephAIntegration\n--- PASS: TestCephAIntegration (1.00s)\n"

    def run_job(self, output, code=0, left="", suite=False, words=()):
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
                problems = tests.run(tests.job([case.name], "osd", "20.2.6"), {case.name: case}, results)
            self.environment = dict(line.split("=", 1) for line in (root / "environment").read_text().splitlines() if line.startswith("CEPH_"))
            self.results = json.loads(results.read_text())["results"]
            self.summary, self.printed = summary.read_text(), printed.getvalue()
            return [problem.removeprefix(case.name + ": ") for problem in problems]

    def test_a_pass_records_the_case(self):
        self.assertEqual(self.run_job(self.PASSED), [])
        self.assertEqual(self.results, {"TestCephAIntegration": {"result": "pass", "seconds": 0}})
        self.assertEqual(self.environment["CEPH_MSGR_TEST_RUN"], "^TestCephAIntegration$")
        self.assertNotIn("CEPH_MSGR_TEST_OSD", self.environment, "nothing is inherited")

    def test_a_failure_says_how_to_run_it_again(self):
        problems = self.run_job(self.PASSED.replace("--- PASS", "    --- FAIL: TestCephAIntegration/sub (0.10s)\n--- FAIL"), code=1)
        self.assertEqual(problems, ["TestCephAIntegration/sub: fail", "TestCephAIntegration: fail"])
        self.assertIn("tests.py run 'TestCephAIntegration' --release 20.2.6", self.summary)
        self.assertIn("::error title=20.2.6 osd::TestCephAIntegration: TestCephAIntegration/sub: fail", self.printed)

    def test_a_test_that_never_reported_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED.splitlines()[0]), ["TestCephAIntegration: no result"])
        self.assertEqual(self.run_job(self.PASSED.replace("1 top-level tests: ", "2 top-level tests: TestCephBIntegration ")),
                         ["TestCephBIntegration: no result"])

    def test_only_a_suite_may_skip_a_test(self):
        output = self.PASSED.replace("tests: ", "tests: TestCephBIntegration ") + "--- SKIP: TestCephBIntegration (0.00s)\n"
        self.assertEqual(self.run_job(output), ["TestCephBIntegration: skip"])
        self.assertEqual(self.run_job(output, suite=True), [])
        self.assertIn("1 skipped", self.summary)

    def test_a_test_may_skip_a_release_that_is_too_early(self):
        needs = "=== RUN   %s\n    a_test.go:7: needs Ceph 21; the cluster runs 20.2.6\n"
        early = self.PASSED.replace("tests: ", "tests: TestCephBIntegration ") + needs % "TestCephBIntegration" + "--- SKIP: TestCephBIntegration (0.00s)\n"
        self.assertEqual(self.run_job(early), [])
        self.assertIn("1 skipped", self.summary)
        sub = "    --- SKIP: TestCephAIntegration/%s (0.00s)\n"
        self.assertEqual(self.run_job(needs % "TestCephAIntegration/early" + self.PASSED + sub % "early"), [])
        self.assertEqual(self.run_job(needs % "TestCephAIntegration/early" + self.PASSED + sub % "early" + sub % "other"),
                         ["TestCephAIntegration/other: skip"])
        self.assertEqual(self.run_job(needs % "TestCephAIntegration" + self.PASSED.replace("PASS", "SKIP")), ["no test passed"])

    def test_a_suite_with_the_native_clients_may_not_skip_their_tests(self):
        output = self.PASSED.replace("tests: ", "tests: TestCephOSDSparseReadIntegration ") + "--- SKIP: TestCephOSDSparseReadIntegration (0.00s)\n"
        self.assertEqual(self.run_job(output, suite=True, words=["osd_native_clients=1"]), ["TestCephOSDSparseReadIntegration: skip"])
        self.assertEqual(self.environment["CEPH_MSGR_TEST_MAPEXT_ORACLE"], "/client")
        self.assertNotIn("CEPH_MSGR_TEST_OSD_NATIVE_CLIENTS", self.environment)

    def test_a_suite_that_skips_everything_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED.replace("PASS", "SKIP"), suite=True), ["no test passed"])

    def test_a_failure_outside_a_test_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED, code=1), ["the fixture exited with 1"])

    def test_every_run_on_a_desk_saves_its_files_in_a_new_directory(self):
        # The fixture does not write over the files of an earlier run.
        case, used = tests.Case("TestCephAIntegration", "integration/osd_a_test.go", False, []), []

        def run_case(case, release, directory, ends):
            (directory / "stream.jsonl").open("x").close()
            used.append((release, directory))
            return {"result": "pass", "seconds": 0, "problems": [], "skipped": [], "output": []}
        with tempfile.TemporaryDirectory() as root, mock.patch.multiple(
                tests, ROOT=Path(root), run_case=run_case, pull=lambda image: None, docker_resources=set), \
                mock.patch.dict(os.environ, {"CI": "", "GITHUB_STEP_SUMMARY": ""}), contextlib.redirect_stdout(io.StringIO()):
            for release in ("20.2.6", "19.2.8", "20.2.6"):
                self.assertEqual(tests.run(tests.job([case.name], "osd", release), {case.name: case}), [])
        self.assertEqual(len({directory for _, directory in used}), 3)
        for release, directory in used:
            self.assertEqual(directory.parents[1], Path(root) / "artifacts")
            self.assertIn(release, directory.parent.name)

    def test_a_leftover_container_is_a_problem(self):
        self.assertEqual(self.run_job(self.PASSED, left="abc\n"), ["left behind: container abc"])


if __name__ == "__main__":
    unittest.main()

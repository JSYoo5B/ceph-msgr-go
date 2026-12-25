"""One release family per row, and no result of one family for another."""
import copy
import json
from pathlib import Path
import tempfile
import unittest

import native_env
import native_terminal
import native_verdict
import scenario_plan

SHA = "a" * 40
DOCUMENT = json.loads(Path(native_env.__file__).with_name(native_env.RELEASES_FILE).read_text())
UMBRELLA = native_env.RELEASES["umbrella"]
BASE = {"key": "aes", "service": "aes", "family": "4", "test_run": "^TestCephIntegration$"}


class ReleaseTests(unittest.TestCase):
    def test_an_inconsistent_definition_is_refused(self):
        self.assertEqual(native_env.release_problems(DOCUMENT), [])
        for field, value in (("number", 20), ("version", "21.2"), ("version", "21.3.0"), ("commit", "8d78"),
                             ("image", "quay.io/ceph/ceph:v21.2.2"), ("image", UMBRELLA["image"].replace("v21.2.2", "v21.2.1"))):
            document = copy.deepcopy(DOCUMENT)
            document["releases"]["umbrella"][field] = value
            with self.subTest(field=field, value=value):
                self.assertTrue(native_env.release_problems(document))
        self.assertTrue(native_env.release_problems(dict(DOCUMENT, reference="quincy")))

    def test_a_row_names_one_declared_family(self):
        def problems(sid="mon-mgr.aes.ip4.ceph-umbrella.t-x", **changes):
            return scenario_plan.validate_catalog([{"id": sid, "group": "mon-mgr", "params": dict(BASE, **changes)}])
        self.assertEqual(problems(ceph="umbrella"), [])
        for changes in ({"ceph": "tentacle"}, {"ceph": "quincy"}, {"ceph": ""}, {"ceph": "squid"},
                        {"ceph": "umbrella", "image": UMBRELLA["image"]}, {"ceph": "umbrella", "release": "20.2.4"},
                        {"ceph": "umbrella", "osd_native_clients": "1"}, {"ceph": "umbrella", "sid": "mon-mgr.aes.ip4.t-x"}):
            with self.subTest(changes=changes):
                self.assertTrue(problems(**changes))

    def test_oracles_require_the_version_and_commit_of_the_selected_build(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "ceph-release.json"
            path.write_text(json.dumps(UMBRELLA))
            version = "ceph version {version} ({commit}) umbrella (stable)"
            self.assertEqual(native_env.run_release(directory, version.format(**UMBRELLA)), UMBRELLA)
            for change in (dict(version="21.2.20"), dict(commit="0" * 40)):
                with self.assertRaises(ValueError):
                    native_env.run_release(directory, version.format(**(UMBRELLA | change)))
            path.write_text(json.dumps(UMBRELLA | {"family": "squid"}))
            with self.assertRaises(ValueError):
                native_env.run_release(directory, version.format(**UMBRELLA))

    def test_other_families_are_explicit_only(self):
        catalog = scenario_plan.load_catalog()
        for selector in ("all", "group:mon-mgr"):
            chosen, reasons = scenario_plan.select(catalog, [selector])
            self.assertTrue(all("ceph" not in entry["params"] for entry in chosen))
            for name in ("umbrella", "squid"):
                self.assertIn("ceph-" + name, str(reasons))
        self.assertTrue(scenario_plan.release_problems("mon-mgr.aes.ip4", dict(BASE, image="quay.io/ceph/ceph:v21.2.2")))
        with self.assertRaises(native_env.ForwardingError):
            native_env.environment(dict(BASE, image=UMBRELLA["image"]))

    def check(self, planned, daemon, image):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / native_terminal.FIXTURE_MANIFEST
            path.parent.mkdir()
            path.write_text(json.dumps({"image": image, "daemon_version": "ceph version %s (%s) %s (stable)" % (
                daemon["version"], daemon["commit"], daemon["family"])}))
            return native_terminal.ceph_release({"PLANNED_CEPH": planned, "IMAGE": image}, directory)["ceph_check"]

    def test_the_running_daemon_decides_the_recorded_family(self):
        tentacle = native_env.RELEASES["tentacle"]
        self.assertEqual(self.check("umbrella", UMBRELLA, UMBRELLA["image"]), "matched")
        self.assertEqual(self.check("", tentacle, tentacle["image"]), "matched")
        self.assertEqual(self.check("", dict(tentacle, version="20.2.3", commit="b" * 40), "other"), "matched")
        for planned, daemon, image in (("umbrella", tentacle, UMBRELLA["image"]), ("", UMBRELLA, tentacle["image"]),
                                       ("umbrella", dict(UMBRELLA, commit="b" * 40), UMBRELLA["image"]),
                                       ("", dict(tentacle, version="20.2.3"), tentacle["image"])):
            self.assertEqual(self.check(planned, daemon, image), "mismatched")

    def test_a_result_of_another_family_fails_the_verdict(self):
        def verdict(job, **recorded):
            record = dict({"scenarios": ["x.y"], "commit": SHA, "run_id": 1, "run_attempt": 1, "result": "success",
                           "accepted": True, "image": native_env.IMAGE}, **recorded)
            plan = scenario_plan.dispatch({"include": [dict(job, scenario="x.y")], "fixed": []})
            return native_verdict.verdict(plan, [("r", record)], SHA, 1, 1)[0]
        self.assertEqual(verdict({}), [])
        self.assertEqual(verdict({"ceph": "umbrella"}, planned_ceph="umbrella", observed_ceph="umbrella", image=UMBRELLA["image"], ceph_check="matched"), [])
        for job, recorded in (({"ceph": "umbrella"}, {}), ({"ceph": "umbrella"}, {"planned_ceph": "squid", "ceph_check": "matched"}),
                              ({"ceph": "umbrella"}, {"planned_ceph": "umbrella", "ceph_check": "unobserved"}),
                              ({}, {"planned_ceph": "umbrella", "ceph_check": "matched"})):
            self.assertTrue(verdict(job, **recorded))


if __name__ == "__main__":
    unittest.main()

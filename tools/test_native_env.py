import ast
import copy
import json
from pathlib import Path
import tempfile
import unittest

import native_env

PINS = json.loads(Path(native_env.__file__).with_name(native_env.RELEASES_FILE).read_text())


class DeclaredReleasesTest(unittest.TestCase):
    def test_fixture_scripts_parse_on_python_39(self):
        tools = Path(__file__).parent
        for pattern in ("*_oracle.py", "*_native.py", "native_env.py", "native_features.py", "librados_stat2.py"):
            for path in tools.glob(pattern):
                if not path.name.startswith("test_"):
                    with self.subTest(path=path.name):
                        ast.parse(path.read_bytes(), filename=path.name, feature_version=(3, 9))

    def test_the_declared_releases_are_consistent(self):
        self.assertEqual(native_env.release_problems(PINS), [])
        self.assertEqual(native_env.IMAGE, native_env.RELEASES[native_env.REFERENCE]["image"])

    def test_an_inconsistent_declaration_is_refused(self):
        for name, change in {
            "number": lambda pins: pins["releases"]["reef"].update(number=19),
            "commit": lambda pins: pins["releases"]["reef"].update(commit="abc"),
            "image": lambda pins: pins["releases"]["reef"].update(image="quay.io/ceph/ceph:v18.2.7"),
            "shared commit": lambda pins: pins["releases"]["reef"].update(commit=pins["releases"]["squid"]["commit"]),
            "field": lambda pins: pins["releases"]["reef"].update(note="x"),
            "reference": lambda pins: pins.update(reference="pacific"),
        }.items():
            with self.subTest(name):
                pins = copy.deepcopy(PINS)
                change(pins)
                self.assertNotEqual(native_env.release_problems(pins), [])


class SelectedReleaseTest(unittest.TestCase):
    def select(self, pin):
        with tempfile.TemporaryDirectory() as out:
            (Path(out) / "ceph-release.json").write_text(json.dumps(pin))
            return native_env.selected_release(out)

    def test_a_fixture_runs_a_declared_patch_or_another_one(self):
        for pin in native_env.RELEASES.values():
            self.assertEqual(self.select(pin), pin)
            other = dict(pin, version="%d.2.0" % pin["number"], commit="0" * 40, image="quay.io/ceph/ceph:v%d.2.0" % pin["number"])
            self.assertEqual(self.select(other), other)

    def test_an_inconsistent_release_is_refused(self):
        pin = native_env.RELEASES["reef"]
        for change in ({"family": "pacific"}, {"number": 19}, {"version": "19.2.0"}, {"version": 18}, {"commit": ""},
                       {"image": ""}, {"commit": "0" * 40}, {"note": "x"}):
            with self.subTest(change), self.assertRaises(ValueError):
                self.select(dict(pin, **change))
        with self.assertRaises(ValueError):
            self.select([])

    def test_observed_release_requires_one_build_per_role(self):
        old, new = (native_env.RELEASES[name] for name in ("quincy", "squid"))
        with tempfile.TemporaryDirectory() as out:
            path = Path(out) / "daemon-releases.json"
            with self.assertRaises(FileNotFoundError):
                native_env.observed_release("osd", out)
            path.write_text(json.dumps({"oracle": new, "daemons": {"osd.0": old, "osd.1": new}}))
            self.assertEqual(native_env.observed_release("oracle", out), new)
            self.assertEqual(native_env.observed_release("osd.0", out), old)
            for role in ("mds", "osd"):
                with self.assertRaises(ValueError):
                    native_env.observed_release(role, out)

    def test_the_daemon_must_run_the_selected_release(self):
        pin = native_env.RELEASES["squid"]
        with tempfile.TemporaryDirectory() as out:
            (Path(out) / "ceph-release.json").write_text(json.dumps(pin))
            version = native_env.daemon_version(pin)
            (Path(out) / "daemon-version").write_text(version + "\n")
            self.assertEqual(native_env.run_release(out), pin)
            # Some patches also name the build type.
            self.assertEqual(native_env.run_release(out, version.replace("(stable)", "(stable - RelWithDebInfo)")), pin)
            for other in (version.replace(pin["version"], "19.2.0"), version.replace(pin["commit"], "0" * 40), version + " x"):
                with self.subTest(other), self.assertRaises(ValueError):
                    native_env.run_release(out, other)


if __name__ == "__main__":
    unittest.main()

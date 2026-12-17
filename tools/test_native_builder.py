"""Source pins and version-specific behavior of the offline encoders."""
import json
from pathlib import Path
import tempfile
import unittest

import native_builder
import native_env
import native_features


class NativeBuilderTests(unittest.TestCase):
    def test_shared_build_inputs_match_the_reviewed_revision(self):
        tools = Path(__file__).parent
        shared = {name: native_builder.digest(tools / name) for name in
                  ("native_builder.py", "native_env.py", "native_features.h", "native_features.py")}
        wrappers = set(tools.glob("*_native_encoder.cc"))
        seen = set()
        for path in (tools.parent / "internal").glob("**/testdata/**/*.json"):
            proof = json.loads(path.read_text())
            if not isinstance(proof, dict) or "wrapper_sha256" not in proof:
                continue
            with self.subTest(receipt=path):
                self.assertEqual(proof["ceph_commit"], native_env.COMMIT)
                self.assertEqual(proof["image"], native_env.IMAGE)
                self.assertEqual(proof["bootstrap_sources_sha256"], shared)
                stem = path.name.split("-native")[0].replace("-", "_")
                if path.name == "provenance.json":
                    stem = "osd_request_v9"
                elif path.parent.parent.name == "osd" and not stem.startswith("osd_"):
                    stem = "osd_" + stem
                wrapper = tools / (stem + "_native_encoder.cc")
                self.assertEqual(proof["wrapper_sha256"], native_builder.digest(wrapper))
                self.assertNotIn(wrapper, seen)
                seen.add(wrapper)
                driver = wrapper.with_suffix(".py")
                if "launcher_sha256" in proof:
                    self.assertEqual(proof["launcher_sha256"], native_builder.digest(driver))
                if "from osd_alloc_hint_native_encoder import" in driver.read_text():
                    base = tools / "osd_alloc_hint_native_encoder.py"
                    if driver.name == "osd_copy_from_native_encoder.py":
                        self.assertEqual(proof["bootstrap_driver_sha256"], native_builder.digest(base))
                    else:
                        self.assertIn("launcher_sha256", proof)
                        driver = base
                self.assertEqual(proof["build_driver_sha256"], native_builder.digest(driver))
        self.assertEqual(seen, wrappers)

    def test_cached_target_binds_all_native_sources(self):
        with tempfile.TemporaryDirectory() as directory:
            cmake = Path(directory) / "CMakeLists.txt"
            cmake.touch()
            args = cmake, "encoder", Path("/tmp/encoder.cc")
            native_builder.register_target(*args, ("src/auth.cc",))
            native_builder.register_target(*args, ("src/auth.cc",))
            self.assertEqual(cmake.read_text().count("add_executable"), 1)
            with self.assertRaisesRegex(RuntimeError, "cached wrapper target differs"):
                native_builder.register_target(*args, ())

    def test_cache_feature_is_opt_in_for_each_version(self):
        self.assertEqual(set(native_features.FEATURES), {6, 8, 9})
        for version, features in native_features.FEATURES.items():
            self.assertEqual(native_features.CACHE_FEATURES[version] ^ features, 1 << 35)
            self.assertFalse(features & (1 << 35))

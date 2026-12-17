"""Source pins and version-specific behavior of the offline encoders."""
import hashlib
import json
from pathlib import Path
import unittest

import native_builder
import native_env
import native_features


class NativeBuilderTests(unittest.TestCase):
    def test_shared_build_inputs_match_the_reviewed_revision(self):
        tools = Path(__file__).parent
        pins = json.loads((tools / "encoder_sources.json").read_text())
        for name, pin in pins.items():
            with self.subTest(file=name):
                self.assertEqual(hashlib.sha256((tools / name).read_bytes()).hexdigest(), pin["current"])
                if "original" in pin:
                    self.assertNotEqual(pin["original"], pin["current"])
        self.assertEqual(native_builder.IMAGE, native_env.IMAGE)
        self.assertEqual(native_builder.COMMIT, native_env.COMMIT)

    def test_cache_feature_is_opt_in_for_each_version(self):
        self.assertEqual(set(native_features.FEATURES), {6, 8, 9})
        for version, features in native_features.FEATURES.items():
            self.assertEqual(native_features.CACHE_FEATURES[version] ^ features, 1 << 35)
            self.assertFalse(features & (1 << 35))

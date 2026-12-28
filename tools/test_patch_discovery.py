"""Bounded discovery, runtime identity and the separate support pin."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import build_sparse_read_oracle
import native_env
import native_evidence
import native_terminal
import patch_discovery
import rgw_native_gate
import scenario_plan
import windows_interop

ROOT = Path(__file__).resolve().parents[1]
CONFIG = json.loads(patch_discovery.CONFIG.read_text())
WORKFLOWS = ROOT / ".github/workflows"


class DiscoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = scenario_plan.load_catalog()

    def test_each_cell_uses_a_distinct_identity_and_preserves_the_catalog(self):
        result = patch_discovery.plan(CONFIG, self.catalog)
        jobs = result["include"]
        self.assertEqual(len(jobs), len(CONFIG["images"]) * len(patch_discovery.ROWS))
        self.assertEqual(len(jobs), len({job["scenario"] for job in jobs}))
        for job in jobs:
            self.assertIn(job["image"], CONFIG["images"])
            self.assertNotEqual(job["image"], native_env.IMAGE)
            self.assertIn(":v%s@" % job["release"], job["image"])
            row = job["scenario"].removeprefix("discovery.%s." % job["release"])
            original = next(entry["params"] for entry in self.catalog if entry["id"] == row)
            self.assertEqual({key: value for key, value in job.items() if key not in {"scenario", "release", "image"}},
                             original)
            self.assertEqual(native_env.environment(job)["CEPH_MSGR_TEST_IMAGE"], job["image"])
        self.assertEqual(len(set(result["names"])), len(jobs))
        for name, job in zip(result["names"], jobs):
            self.assertIn("Ceph " + job["release"], name)
        workflow = (WORKFLOWS / "patch-discovery.yml").read_text()
        self.assertIn("campaign: discovery", workflow)
        self.assertIn("uses: ./.github/workflows/native-scenarios.yml", workflow)
        self.assertNotIn("release_retry:", workflow)

    def test_rejects_fallback_mutable_tags_and_other_families(self):
        image = CONFIG["images"][0]
        for config in (dict(CONFIG, scope="support"), dict(CONFIG, images=[]),
                       dict(CONFIG, images=[image] * 3), dict(CONFIG, images=[image, image]),
                       dict(CONFIG, images=[native_env.IMAGE]), dict(CONFIG, images=[image.split("@")[0]]),
                       dict(CONFIG, images=[image.replace("v20.2.", "v19.2.")])):
            with self.subTest(config=config), self.assertRaises(ValueError):
                patch_discovery.plan(config, self.catalog)

    def test_observations_must_match_the_daemon_manifest(self):
        image = CONFIG["images"][0]
        patch = patch_discovery.IMAGE.fullmatch(image)[1]
        env = {"DISCOVERY_PATCH": patch, "IMAGE": image, "PULLED_IMAGE_ID": "sha256:" + "a" * 64}
        manifest = {"daemon_version": "ceph version %s (%s) tentacle (stable)" % (patch, "b" * 40),
                    "image": image, "image_id": env["PULLED_IMAGE_ID"]}
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            def observe(*failed):
                return native_terminal.discovery_status(env, root, {"failed_preparation": list(failed)})
            self.assertEqual(observe("image_pull"), "artifact_unavailable")
            self.assertEqual(observe("modules"), "unobserved")
            target = root / native_terminal.FIXTURE_MANIFEST
            target.parent.mkdir()
            target.write_text(json.dumps(manifest))
            self.assertEqual(observe(), "matched")
            for key in manifest:
                target.write_text(json.dumps(dict(manifest, **{key: "other"})))
                self.assertEqual(observe(), "mismatched")

    def test_runtime_pins_match_across_standalone_consumers(self):
        pin = native_env.IMAGE
        self.assertRegex(pin, patch_discovery.IMAGE)
        self.assertEqual(subprocess.check_output([sys.executable, str(ROOT / "tools/native_env.py"), "image"],
                                                 text=True).strip(), pin)
        self.assertEqual(windows_interop.IMAGE, pin)
        self.assertEqual(native_evidence.IMAGE, pin)
        self.assertEqual(build_sparse_read_oracle.IMAGE, pin)
        self.assertEqual(rgw_native_gate.IMAGE_DIGEST, pin.split("@sha256:")[1])
        fixture = ROOT / "integration/fixture"
        self.assertEqual((fixture / "ceph_releases.json").read_bytes(), (ROOT / "tools/ceph_releases.json").read_bytes())
        self.assertIn("var profileDefaultImage = cephReleases.reference().Image", (fixture / "profile.go").read_text())
        self.assertIn("var rgwNativeImage = profileDefaultImage", (fixture / "rgw_native_integration_test.go").read_text())
        self.assertIn('image=$(python3 "$project_root/tools/native_env.py" image)',
                      (ROOT / "integration/windows-fixture.sh").read_text())
        for name in ("rgw-native.yml", "native-scenarios.yml", "msgr-capture-poc.yml"):
            workflow = (WORKFLOWS / name).read_text()
            self.assertNotIn("quay.io/ceph/ceph:", workflow)
            self.assertRegex(workflow, r'python3 (?:tools/|"\$RUNNER_TEMP/)native_env.py"? image')
        trusted = (WORKFLOWS / "native-scenarios.yml").read_text()
        self.assertIn("IMAGE: ${{ steps.preserve_tools.outputs.image }}", trusted)
        self.assertIn("DISCOVERY_PATCH: ${{ inputs.campaign == 'discovery' && matrix.release || '' }}", trusted)

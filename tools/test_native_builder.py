"""Source pins and version-specific behavior of the offline encoders."""
import hashlib
import io
import json
from pathlib import Path
import struct
import tarfile
import tempfile
import unittest
from unittest import mock
from urllib.error import HTTPError

import native_builder
import native_env
import native_features
import mds_rank_native_encoder
import mon_service_native_encoder
import mon_session_native_encoder
import osd_role_native_encoder
import osd_role_peer_native_encoder


class NativeBuilderTests(unittest.TestCase):
    def test_shared_build_inputs_match_the_reviewed_revision(self):
        tools = Path(__file__).parent
        shared = {name: native_builder.digest(tools / name) for name in
                  ("native_builder.py", "native_env.py", "native_features.h", "native_features.py")}
        # MDS request, MON session, and recent OSD receipts use the previous builder. Earlier receipts
        # predate local gitlink pins and named receipt masks.
        pins = json.loads((tools / "native_builder_digests.json").read_text())
        retained = dict(shared, **{name: pins[name]["multirelease"] for name in ("native_builder.py", "native_env.py")})
        current_shared = dict(shared, **{"native_builder.py": pins["native_builder.py"]["previous"],
                                         "native_env.py": pins["native_env.py"]["original"]})
        self.assertEqual(set(pins), {"mgr_acceptor_native_encoder.cc", "osd_role_native_encoder.cc",
                                     "mon_role_native_encoder.cc", "mds_request_native_encoder.cc",
                                     "mds_request_native_encoder.py",
                                     "mds_caps_native_encoder.cc", "mds_caps_native_encoder.py",
                                     "mds_map_native_encoder.cc",
                                     "mds_session_native_encoder.cc", "mds_session_native_encoder.py",
                                     "native_builder.py", "native_env.py", "native_features.py",
                                     "mgr_daemon_native_encoder.py",
                                     "mgr_report_native_encoder.py",
                                     "osd_role_peer_native_encoder.py"})
        for name, pin in pins.items():
            self.assertEqual(native_builder.digest(tools / name), pin["current"], name)
            self.assertNotEqual(pin["original"], pin["current"])
            if name in shared:
                shared[name] = pin["original"]
        self.assertEqual(set(native_builder.GITLINKS_BY_COMMIT), {p["commit"] for p in native_env.RELEASES.values()})
        # The original, unqualified testdata paths retain Tentacle receipts
        # even when the default for new builds changes.
        original_family = "tentacle"
        wrappers = set(tools.glob("*_native_encoder.cc"))
        seen = set()
        for path in (tools.parent / "internal").glob("**/testdata/**/*.json"):
            proof = json.loads(path.read_text())
            if not isinstance(proof, dict) or "wrapper_sha256" not in proof:
                continue
            with self.subTest(receipt=path):
                reference = path.parent.name == "testdata" or path.parent.name == "request-v9-native"
                family = original_family if reference else path.parent.name
                pin = native_env.RELEASES[family]
                self.assertEqual(proof.get("ceph_release", original_family), family)
                # Stored reference receipts predate the current Tentacle pin.
                # Both tags use identical SDK gitlinks.
                # The OSD structure versions were encoded again from the current pins.
                renewed = path.name == "osd-versions-native-provenance.json"
                if reference and not renewed:
                    self.assertEqual(proof["ceph_commit"], "7f793731f1b39eb4f465e960113d2363c311b964")
                    self.assertEqual(proof["image"], "quay.io/ceph/ceph:v20.2.4@sha256:6bb1c8a42fbc0bf87938946990b65174466997bc11c31eb5a323225a779fd8f9")
                else:
                    self.assertEqual(proof["ceph_commit"], pin["commit"])
                    self.assertEqual(proof["image"], pin["image"])
                current = {"osd-objecter-native-provenance.json",
                           "mds-request-native-provenance.json",
                           "mgr-osd-native-provenance.json",
                           "mon-session-native-provenance.json",
                           "daemon-log-native-provenance.json",
                           "osd-role-native-provenance.json",
                           "osd-role-recovery-native-provenance.json"}
                regenerated = {"control-maps", "mds-map", "mds-peer", "mds-rank", "mon-service", "mgr-messages", "osd-role-scrub", "osd-role-peering"}
                expected_inputs = current_shared if path.name in current else shared
                if not reference or path.name.removesuffix("-native-provenance.json") in regenerated:
                    expected_inputs = retained
                if family == "umbrella" and path.name == "alloc-hint-native-provenance.json":
                    expected_inputs = dict(retained, **{"native_builder.py": pins["native_builder.py"]["release_selection"]})
                if family == "quincy":
                    expected_inputs = {name: native_builder.digest(tools / name) for name in shared}
                if renewed:
                    expected_inputs = {name: native_builder.digest(tools / name) for name in shared}
                    expected_inputs["native_builder.py"] = pins["native_builder.py"]["osd_versions"]
                self.assertEqual(proof["bootstrap_sources_sha256"], expected_inputs)
                modules = proof["pinned_submodules"]
                self.assertEqual(native_builder.GITLINKS_BY_COMMIT[pin["commit"]], {
                    name: (entry["repository"], entry["commit"]) for name, entry in modules.items()
                })
                stem = path.name.split("-native")[0].replace("-", "_")
                if path.name == "provenance.json":
                    stem = "osd_request_v9"
                elif (path.parent.parent if reference else path.parent.parent.parent).name == "osd" and not stem.startswith("osd_"):
                    stem = "osd_" + stem
                wrapper = tools / (stem + "_native_encoder.cc")

                def producer(source):
                    # The Reef and Umbrella vectors predate the Quincy layouts of the MDS encoders.
                    generation = "original" if reference else "current" if family == "quincy" else "multirelease"
                    return pins.get(source.name, {}).get(generation) or native_builder.digest(source)

                self.assertEqual(proof["wrapper_sha256"], producer(wrapper))
                self.assertNotIn((family, wrapper), seen)
                seen.add((family, wrapper))
                driver = wrapper.with_suffix(".py")
                if "launcher_sha256" in proof:
                    expected_launcher = producer(driver) if driver.name.startswith("mds_") else native_builder.digest(driver)
                    self.assertEqual(proof["launcher_sha256"], expected_launcher)
                if "from osd_alloc_hint_native_encoder import" in driver.read_text():
                    base = tools / "osd_alloc_hint_native_encoder.py"
                    if driver.name == "osd_copy_from_native_encoder.py":
                        self.assertEqual(proof["bootstrap_driver_sha256"], native_builder.digest(base))
                    else:
                        self.assertIn("launcher_sha256", proof)
                        driver = base
                self.assertEqual(proof["build_driver_sha256"], producer(driver))
        self.assertEqual({w for f, w in seen if f == original_family}, wrappers)

    def test_umbrella_allocation_hint_provenance_and_segments(self):
        # This checks only the native producer and its retained bytes.
        root = Path(__file__).resolve().parents[1] / "internal/proto/osd/testdata/umbrella"
        proof = json.loads((root / "alloc-hint-native-provenance.json").read_bytes())
        pin = native_env.RELEASES["umbrella"]
        self.assertEqual(proof["ceph_release"], pin["family"])
        self.assertEqual(proof["ceph_commit"], pin["commit"])
        self.assertEqual(proof["image"], pin["image"])
        self.assertEqual(proof["source_archive_url"], "https://codeload.github.com/ceph/ceph/tar.gz/" + pin["commit"])
        self.assertEqual(proof["source_archive_sha256"], "c368a3d408167f3112b22046956efd610154d9127c035ed45e67b3039f6f9bc9")
        for field in ("builder_termination_completed", "native_message_header_verified",
                      "native_payload_encoder_verified", "native_payload_decoder_verified"):
            self.assertIs(proof[field], True)
        names = {"alloc-hint-native-" + part for part in (
            "request-v6-all", "reply-v6-success", "reply-v6-failok-refused", "reply-v6-enospc", "reply-v6-max")}
        self.assertEqual(set(proof["fixtures"]), names)
        for name, fixture in proof["fixtures"].items():
            for segment in ("header", "front", "data"):
                path = root / f"{name}.{segment}.hex"
                data = bytes.fromhex(path.read_text())
                self.assertEqual(len(data), fixture[segment + "_bytes"], path)
                self.assertEqual(hashlib.sha256(data).hexdigest(), fixture[segment + "_sha256"], path)

    @mock.patch("native_builder.urllib.request.urlopen")
    def test_cold_sdk_fetches_only_pinned_archives(self, fetch):
        def archive(url, timeout):
            revision = url.rsplit("/", 1)[1]
            stream = io.BytesIO()
            with tarfile.open(fileobj=stream, mode="w:gz") as out:
                out.addfile(tarfile.TarInfo(f"ceph-{revision}/src/CMakeLists.txt"))
            stream.seek(0)
            return stream

        fetch.side_effect = archive
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            real_file = Path.is_file

            def available(path):
                return path.as_posix() in ("/.dockerenv", "/opt/rh/gcc-toolset-14/root/usr/bin/g++") or real_file(path)

            with mock.patch.object(Path, "is_file", available), mock.patch.object(
                    native_builder, "register_target", side_effect=StopIteration):
                for _ in range(2):
                    with self.assertRaises(StopIteration):
                        native_builder.build_sdk(root, root / "wrapper.cc", "target", "output", run=mock.Mock())
            for path in native_builder.GITLINKS:
                self.assertTrue((root / ("ceph-" + native_env.COMMIT) / path / "src/CMakeLists.txt").is_file())
        pins = [("ceph/ceph", native_env.COMMIT), *native_builder.GITLINKS.values()]
        self.assertEqual(fetch.call_args_list, [
            mock.call(f"https://codeload.github.com/{repo}/tar.gz/{sha}", timeout=60) for repo, sha in pins
        ])

    def test_rank_receipt_reads_header_and_front_pairs(self):
        tools = Path(__file__).parent
        proof = tools.parent / "internal/proto/mds/testdata/mds-rank-native-provenance.json"
        fixtures = json.loads(proof.read_text())["fixtures"]
        driver = mds_rank_native_encoder
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            for name, fixture in fixtures.items():
                for part in ("header", "front"):
                    (output / (name + "." + part)).write_bytes(bytes.fromhex(fixture[part + "_hex"]))

            def collect():
                with mock.patch.object(driver, "build_role", return_value=({}, output)), \
                     mock.patch.object(driver, "digest", return_value=""), \
                     mock.patch("sys.stdout", new_callable=io.StringIO) as out:
                    driver.build(output, tools / "mds_rank_native_encoder.cc")
                    return json.loads(out.getvalue())["fixtures"]

            self.assertEqual(collect(), fixtures)
            (output / "ack.header").write_bytes(b"short")
            with self.assertRaises(struct.error):
                collect()
            (output / "ack.front").unlink()
            with self.assertRaises(FileNotFoundError):
                collect()

    def test_role_receipt_masks_match_retained_proofs(self):
        proto = Path(__file__).parent.parent / "internal/proto"
        for driver, role, field in (
            (mon_service_native_encoder, "mon", "session_features"),
            (mon_session_native_encoder, "mon", "session_features"),
            (osd_role_native_encoder, "osd", "osd_mon_session_features"),
            (osd_role_peer_native_encoder, "osd", "osd_public_session_features"),
        ):
            with self.subTest(driver=driver.__name__), tempfile.TemporaryDirectory() as directory:
                name = driver.__name__.removesuffix("_native_encoder").replace("_", "-")
                proof = json.loads((proto / role / "testdata" / (name + "-native-provenance.json")).read_text())
                output = Path(directory)
                if driver is mon_session_native_encoder:
                    # The wrapper records the mask used for MGR publications in decimal.
                    (output / "features").write_text(str(0x2F050E90F2A5AA36))
                with mock.patch.object(driver, "build_role", return_value=({}, output)), \
                     mock.patch.object(driver, "digest", return_value=""), \
                     mock.patch.object(driver, "collect", return_value={}), \
                     mock.patch("sys.stdout", new_callable=io.StringIO) as out:
                    driver.build(Path("."), None)
                self.assertEqual(json.loads(out.getvalue())[field], proof[field])

    @mock.patch("native_builder.time.time", return_value=100)
    @mock.patch("native_builder.time.sleep")
    @mock.patch("native_builder.urllib.request.urlopen")
    def test_cold_archive_retries_then_reuses_cache(self, fetch, sleep, now):
        fetch.side_effect = [
            HTTPError("", 403, "", {"X-RateLimit-Remaining": "0", "X-RateLimit-Reset": "105"}, io.BytesIO()),
            HTTPError("", 429, "", {"Retry-After": "9"}, io.BytesIO()),
            io.BytesIO(b"archive"),
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.tar.gz"
            for _ in range(2):
                native_builder.fetch_archive(path, "ceph/ceph", native_env.COMMIT)
            self.assertEqual(path.read_bytes(), b"archive")
        url = "https://codeload.github.com/ceph/ceph/tar.gz/" + native_env.COMMIT
        self.assertEqual(fetch.call_args_list, [mock.call(url, timeout=60)] * 3)
        self.assertEqual(sleep.call_args_list, [mock.call(6), mock.call(9)])

    @mock.patch("native_builder.time.sleep")
    @mock.patch("native_builder.urllib.request.urlopen")
    def test_archive_failure_never_populates_cache(self, fetch, sleep):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "module.tar.gz"
            for code, headers, attempts in [
                (403, {}, 1), (404, {"Retry-After": "2"}, 1),
                (429, {"Retry-After": "31"}, 1), (429, {"Retry-After": "bad"}, 1),
                (429, {}, 3),
            ]:
                with self.subTest(code=code, headers=headers):
                    fetch.reset_mock()
                    fetch.side_effect = HTTPError("", code, "", headers, io.BytesIO())
                    with self.assertRaises(HTTPError):
                        native_builder.fetch_archive(path, "ceph/fmt", "revision")
                    self.assertEqual(fetch.call_count, attempts)
                    self.assertFalse(path.exists())
            self.assertEqual(sleep.call_args_list, [mock.call(1), mock.call(2)])
            stream = io.BytesIO(b"partial")
            stream.read = mock.Mock(side_effect=[b"partial", OSError("interrupted")])
            fetch.side_effect = [stream]
            with self.assertRaisesRegex(OSError, "interrupted"):
                native_builder.fetch_archive(path, "ceph/fmt", "revision")
            self.assertEqual(list(path.parent.iterdir()), [])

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


if __name__ == "__main__":
    unittest.main()

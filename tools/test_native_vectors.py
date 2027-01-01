"""Receipt closure, replay and wire declarations."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import native_vectors as vectors
import wire_layouts as wire


class NativeVectorsTest(unittest.TestCase):
    def test_nested_client_layouts(self):
        rows = json.loads(wire.TABLE.read_text())["structures"]
        for name, versions in (("SnapRealmInfoNew", [1, 1, 1, 1, 1, 2]), ("mon_info_t", [5, 5, 6, 6, 6, 6])):
            self.assertEqual(rows[name]["versions"], versions)
        snap = b"void SnapRealmInfoNew::encode() { ENCODE_START(2, 1, bl); }"
        mon = b"void mon_info_t::encode() { uint8_t v = 6; if (old) v = 2; ENCODE_START(v, min_v, bl); }"
        self.assertEqual(wire.structure("SnapRealmInfoNew", lambda _: snap), 2)
        self.assertEqual(wire.structure("mon_info_t", lambda _: mon), 6)

    def test_inventory(self):
        suites = vectors.inventory()
        for wrapper in vectors.TOOLS.glob("*_native_encoder.cc"):
            self.assertIn(wrapper.stem.removesuffix("_native_encoder"), {name for name, _ in suites})
        wrappers = wire.wrappers()
        table = json.loads(wire.TABLE.read_text())
        self.assertEqual(set(wrappers), {name for row in table["headers"] for name in row["messages"]})
        for row in table["structures"].values():
            self.assertEqual(set(row["vectors"]), set(map(str, row["versions"])))
            self.assertEqual(len(row["versions"]), len(table["families"][row["scope"]]))
            for source in row["vectors"].values():
                self.assertIn(tuple(source.split("/")), suites)
        for row in table["profiles"]:
            path = suites[tuple(row["vector"].split("/"))]
            if row["name"].startswith("CephX"):
                self.assertIn(row["fixture"], json.loads(path.read_text())["fixtures"])
        for row in table["headers"]:
            self.assertIn((row["suite"], row["producer"]), suites)
            for family in table["families"][row["scope"]]:
                if family in row:
                    self.assertIn(tuple(row["alternates"][row[family]].split("/")), suites)
            self.assertTrue(all(row["suite"] in wrappers[name] for name in row["messages"]))
            for name in row["messages"]:
                self.assertEqual(row["scope"], "client" if name in wire.CLIENT else "daemon")

    def test_missing_or_modified_vector(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            directory = root / "testdata"
            directory.mkdir()
            path = directory / "capture.json"
            pin = vectors.sdk.RETAINED
            proof = dict(suite="test", kind="capture", producer=pin["version"], ceph_release=pin["family"],
                         image=pin["image"], ceph_commit=pin["commit"], fixtures={}, files=["sample.bin"],
                         segments_sha256={"sample.bin": vectors.digest(b"x")})
            sample = directory / "sample.bin"
            proof["receipt_sha256"] = vectors.receipt_digest(proof)
            path.write_text(json.dumps(proof))
            sample.write_bytes(b"x")
            self.assertTrue(vectors.inventory(root))
            sample.write_bytes(b"y")
            with self.assertRaisesRegex(ValueError, "digest"):
                vectors.inventory(root)
            sample.write_bytes(b"x")
            for key in ("ceph_release", "image", "ceph_commit", "segments_sha256"):
                with self.subTest(key=key), self.assertRaises((KeyError, ValueError)):
                    path.write_text(json.dumps({k: v for k, v in proof.items() if k != key}))
                    vectors.inventory(root)
            for change in (dict(segments_sha256={"sample.bin": "0" * 64}), dict(producer="reef"),
                           dict(binary_sha256="0" * 64)):
                with self.assertRaises(ValueError):
                    path.write_text(json.dumps(dict(proof, **change)))
                    vectors.inventory(root)
            path.write_text(json.dumps(proof))
            (directory / "extra.hex").write_text("00")
            with self.assertRaisesRegex(ValueError, "unclaimed"):
                vectors.inventory(root)

    def test_missing_pair_is_not_rebuilt(self):
        run = subprocess.run([sys.executable, vectors.TOOLS / "native_vectors.py", "compare",
                              "osd_alloc_hint", "undeclared"], text=True, capture_output=True)
        self.assertNotEqual(run.returncode, 0)
        self.assertIn("missing vectors", run.stderr)
        self.assertNotIn("Rebuilding", run.stdout)

    def test_message_parts_match_external_bytes(self):
        parts = ["01", "0203", "", "04"]
        proof = {"fixtures": {"messages": {"request": parts}}}
        self.assertEqual(list(vectors.segments(proof)),
                         [("messages/request." + key, bytes.fromhex(raw), None)
                          for key, raw in zip(("header", "front", "middle", "data"), parts)])

    def test_first_difference_and_missing(self):
        for data, error in (({}, "missing"), ({"a": b"ab"}, "byte 2"), ({"a": b"acb"}, "byte 1")):
            with self.assertRaisesRegex(ValueError, error):
                vectors.compare({"a": b"abc"}, data)

    def test_randomized_exchange_preserves_verdict_and_keys(self):
        suites = vectors.inventory()
        for suite in ("mon_role", "mgr_acceptor", "osd_role"):
            path = suites[suite, "20.2.4"]
            proof = json.loads(path.read_text())
            expected = vectors.stable_segments(proof, path.parent)
            if suite == "mon_role":
                fields = proof["fixtures"]["refusals"]["caps-encoding-aes256k"][0]
                random, fixed, changed = "answer", "native", "accepted"
            else:
                fields = proof["fixtures"]["exchange-aes"]
                random, fixed, changed = "nonce", "session_key", "00"
            fields[random] = "different"
            vectors.compare(expected, vectors.stable_segments(proof, path.parent))
            fields[fixed] = changed
            with self.assertRaisesRegex(ValueError, "byte"):
                vectors.compare(expected, vectors.stable_segments(proof, path.parent))

    def test_known_change_requires_both_values(self):
        old = b"static constexpr int HEAD_VERSION = 4;\n ENCODE_START(2, 1, bl);"
        new = b"static constexpr int HEAD_VERSION = 5;\n ENCODE_START(3, 1, bl);\nDEFINE_CEPH_FEATURE(53, 4, SAMPLE)"
        known = [dict(path="file", field="HEAD_VERSION", before=["4"], after=["5"], issue=1)]
        rows = list(wire.differences("file", old, new, known))
        self.assertEqual({x["field"]: x["issue"] for x in rows},
                         {"HEAD_VERSION": 1, "inline encode": None, "feature SAMPLE": None})
        self.assertFalse(any(x["issue"] for x in wire.differences("file", new, old, known)))


if __name__ == "__main__":
    unittest.main()

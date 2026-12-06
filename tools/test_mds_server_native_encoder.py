"""Receipt rejection tests; synthetic artifacts never establish native parity."""
import json
from pathlib import Path
import tempfile
import unittest

import mds_server_native_encoder as oracle


class MDSServerReceiptTests(unittest.TestCase):
    def model(self, root):
        for name, (typ, version, compat, priority, tid, segments) in oracle.SHAPES.items():
            header = oracle.HEADER.pack(1, tid, typ, priority, version, 0, 0, 3, 1, compat, 0)
            parts = {"header": header, "front": b"" if name == "reconnect-v3" else b"synthetic-rejection-model",
                     "middle": b"m" if "middle" in segments else b"",
                     "data": b"d" if "data" in segments else b""}
            for part, value in parts.items():
                (root / (name + "." + part + ".bin")).write_bytes(value)
            (root / (name + ".decoded.json")).write_text(json.dumps({"synthetic": True}))
            (root / (name + ".features.txt")).write_text("123\n")

    def test_closed_artifact_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            fixtures = oracle.collect(root)
            self.assertEqual(len(fixtures), len(oracle.SHAPES))
            self.assertEqual(fixtures["metrics"]["features"], 123)
            extra = root / "foreign.front.bin"
            extra.write_bytes(b"foreign")
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)
            extra.unlink()
            (root / "metrics.features.txt").unlink()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)

    def test_foreign_headers_and_segments_rejected(self):
        cases = [("request-head-v1", "header", offset) for offset in (0, 8, 16, 18, 20, 30, 37)]
        cases += [("request-head-v2", "data", None), ("reconnect-v3", "front", None),
                  ("metrics", "middle", None), ("reclaim-reply", "front", None)]
        for name, part, offset in cases:
            with self.subTest(name=name, part=part, offset=offset), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                path = root / (name + "." + part + ".bin")
                value = bytearray(path.read_bytes())
                if offset is not None:
                    value[offset] ^= 1
                elif value:
                    value = b""
                else:
                    value = b"foreign"
                path.write_bytes(value)
                with self.assertRaisesRegex(RuntimeError, "envelope"):
                    oracle.collect(root)

    def test_features_must_be_a_number(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            (root / "caps-grant-no-inline.features.txt").write_text("all\n")
            with self.assertRaisesRegex(RuntimeError, "features"):
                oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

"""Receipt rejection tests; synthetic artifacts never establish native parity."""
import json
from pathlib import Path
import tempfile
import unittest

import mds_role_native_encoder as oracle


class MDSRoleReceiptTests(unittest.TestCase):
    def model(self, root):
        for name, (typ, version, compat, priority) in oracle.SHAPES.items():
            header = oracle.HEADER.pack(1, 0, typ, priority, version, 0, 0, 3, 1, compat, 0)
            front = b"snaps" if name.startswith("remove-snaps") else b"synthetic-rejection-model"
            for part, value in {"header": header, "front": front, "middle": b"", "data": b""}.items():
                (root / (name + "." + part + ".bin")).write_bytes(value)
            (root / (name + ".decoded.json")).write_text(json.dumps({"synthetic": True}))

    def test_closed_artifact_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            self.assertEqual(len(oracle.collect(root)), 8)
            extra = root / "foreign.front.bin"
            extra.write_bytes(b"foreign")
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)
            extra.unlink()
            (root / "mdsmap-null.front.bin").unlink()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)

    def test_foreign_headers_and_segments_rejected(self):
        for name, part, offset in (("beacon-boot", "header", 8), ("beacon-boot", "header", 16),
                                   ("beacon-boot", "header", 18), ("beacon-boot", "header", 20),
                                   ("beacon-boot", "header", 37), ("beacon-boot", "middle", None),
                                   ("mdsmap-null", "data", None), ("load-targets", "front", None)):
            with self.subTest(name=name, part=part, offset=offset), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                path = root / (name + "." + part + ".bin")
                value = bytearray(path.read_bytes())
                if offset is not None:
                    value[offset] ^= 1
                elif part == "front":
                    value = b""
                else:
                    value = b"foreign"
                path.write_bytes(value)
                with self.assertRaisesRegex(RuntimeError, "envelope"):
                    oracle.collect(root)

    def test_remove_snaps_reply_must_repeat_the_request(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            (root / "remove-snaps-reply.front.bin").write_bytes(b"other")
            with self.assertRaisesRegex(RuntimeError, "reply differs"):
                oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

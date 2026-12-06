"""Receipt rejection tests; synthetic artifacts never establish native parity."""
import json
from pathlib import Path
import tempfile
import unittest

import mds_role_osd_native_encoder as oracle


class MDSRoleOSDReceiptTests(unittest.TestCase):
    def model(self, root):
        for name, (tid, codes) in oracle.SHAPES.items():
            header = oracle.HEADER.pack(1, tid, oracle.TYPE, oracle.PRIORITY, oracle.VERSION, 0, 0, 3, 1, oracle.COMPAT, 0)
            for part, value in {"header": header, "front": b"synthetic-rejection-model", "middle": b"", "data": b"d"}.items():
                (root / (name + "." + part + ".bin")).write_bytes(value)
            decoded = {"reqid": "mds.1.7:%d" % tid, "tid": tid, "client_inc": 7, "ops": codes}
            (root / (name + ".decoded.json")).write_text(json.dumps(decoded))

    def test_closed_artifact_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            self.assertEqual(len(oracle.collect(root)), 4)
            extra = root / "foreign.front.bin"
            extra.write_bytes(b"foreign")
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)
            extra.unlink()
            (root / "mds-osd-dirfrag-fetch.data.bin").unlink()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)

    def test_foreign_headers_and_segments_rejected(self):
        for name, part, offset in (("mds-osd-journal-write", "header", 8), ("mds-osd-journal-write", "header", 16),
                                   ("mds-osd-journal-write", "header", 18), ("mds-osd-journal-write", "header", 20),
                                   ("mds-osd-journal-write", "header", 37), ("mds-osd-dirfrag-commit", "middle", None),
                                   ("mds-osd-backtrace-store", "front", None)):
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

    def test_request_identity_must_be_the_mds_source(self):
        for field, value in (("reqid", "client.1.7:1"), ("reqid", "mds.1.0:1"), ("tid", 9), ("client_inc", 0), ("ops", [0x2202])):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                path = root / "mds-osd-journal-write.decoded.json"
                decoded = json.loads(path.read_text())
                decoded[field] = value
                path.write_text(json.dumps(decoded))
                with self.assertRaisesRegex(RuntimeError, "identity"):
                    oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

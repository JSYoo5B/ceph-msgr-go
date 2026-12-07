"""Receipt rejection tests; synthetic artifacts never establish native parity."""
import json
from pathlib import Path
import tempfile
import unittest

import mds_peer_native_encoder as oracle


class MDSPeerReceiptTests(unittest.TestCase):
    def model(self, root):
        for name, (typ, version, compat, priority, tid) in oracle.SHAPES.items():
            header = oracle.HEADER.pack(1, tid, typ, priority, version, 0, 0, 3, 1, compat, 0)
            for part, value in {"header": header, "front": b"synthetic-rejection-model",
                                "middle": b"", "data": b""}.items():
                (root / (name + "." + part + ".bin")).write_bytes(value)
            decoded = {"synthetic": True} if name == "mdsmap-peer" else {"TID": tid}
            (root / (name + ".decoded.json")).write_text(json.dumps(decoded))

    def test_closed_artifact_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            self.assertEqual(len(oracle.collect(root)), 31)
            extra = root / "foreign.front.bin"
            extra.write_bytes(b"foreign")
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)
            extra.unlink()
            (root / "gather-caps.decoded.json").unlink()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)

    def test_foreign_headers_and_segments_rejected(self):
        # Offsets: 8 tid, 16 type, 18 priority, 20 version, 37 compat.
        for name, part, offset in (("discover", "header", 8), ("resolve", "header", 8),
                                   ("export-dir", "header", 16), ("cache-rejoin-ack", "header", 18),
                                   ("discover-reply", "header", 20), ("export-caps", "header", 37),
                                   ("resolve", "middle", None), ("mdsmap-peer", "data", None),
                                   ("open-ino", "front", None)):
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

    def test_decoded_transaction_must_match_the_header(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            (root / "snap-update.decoded.json").write_text(json.dumps({"TID": 45}))
            with self.assertRaisesRegex(RuntimeError, "decoded TID"):
                oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

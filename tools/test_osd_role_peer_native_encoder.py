"""Receipt rejection tests; synthetic artifacts never establish native parity."""
from pathlib import Path
import tempfile
import unittest

import osd_role_peer_native_encoder as oracle


class OSDRolePeerReceiptTests(unittest.TestCase):
    def model(self, root):
        for name, (typ, version, compat, tid) in oracle.SHAPES.items():
            header = oracle.HEADER.pack(1, tid, typ, 127, version, 0, 0, 3, 1, compat, 0)
            for part, value in {"header": header, "front": b"synthetic-rejection-model", "data": b""}.items():
                (root / (name + "." + part + ".bin")).write_bytes(value)

    def test_closed_artifact_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            self.assertEqual(len(oracle.collect(root)), len(oracle.SHAPES))
            extra = root / "foreign.front.bin"
            extra.write_bytes(b"foreign")
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)
            extra.unlink()
            (root / "op-v9.data.bin").unlink()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)

    def test_foreign_headers_and_empty_fronts_rejected(self):
        for name, offset in (("op-v9", 8), ("reply-v8", 16), ("backoff-block", 18), ("osdmap", 20), ("command", 37), ("watch-notify", None)):
            with self.subTest(name=name, offset=offset), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                if offset is None:
                    (root / (name + ".front.bin")).write_bytes(b"")
                else:
                    path = root / (name + ".header.bin")
                    header = bytearray(path.read_bytes())
                    header[offset] ^= 1
                    path.write_bytes(bytes(header))
                with self.assertRaisesRegex(RuntimeError, "envelope differs"):
                    oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

"""Exercise rejection paths with synthetic files, independently of native parity."""
from pathlib import Path
import tempfile
import unittest

import mgr_osd_native_encoder as oracle


class ManagerCommandTests(unittest.TestCase):
    def test_reject_changed_identity_or_segments(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "ident.bin").write_bytes(b"ident")
            for name, (tid, kind, data) in oracle.SHAPES.items():
                header = oracle.HEADER.pack(1, tid, kind, 127, 1, 0, 0, 3, 1, 1, 0)
                for part, value in zip(oracle.PARTS, (header, b"front", b"", data)):
                    (root / f"{name}.{part}.bin").write_bytes(value)
            self.assertEqual(len(oracle.collect(root)["messages"]), 4)
            for path in root.iterdir():
                with self.subTest(path=path.name):
                    before = path.read_bytes()
                    if path.name.endswith("header.bin"):
                        path.write_bytes(before[:8] + b"\x00" + before[9:])
                    else:
                        path.write_bytes(b"" if before else b"extra")
                    with self.assertRaises(RuntimeError):
                        oracle.collect(root)
                    path.write_bytes(before)
            (root / "extra").touch()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

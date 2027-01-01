"""Check the MON session collector against the retained artifacts and corruptions."""
import json
from pathlib import Path
import tempfile
import unittest

import mon_session_native_encoder as oracle


class MonSessionReceiptTests(unittest.TestCase):
    def test_inventory_and_headers(self):
        data = Path(__file__).parent.parent / "internal/proto/mon/testdata"
        fixtures = json.loads((data / "mon-session-native-provenance.json").read_text())["fixtures"]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name, fixture in fixtures.items():
                for segment in ("header", "front", "middle", "data"):
                    value = bytes.fromhex(fixture.get(segment + "_hex", ""))
                    (root / f"{name}.{segment}.bin").write_bytes(value)
            for kind in ("full", "incremental"):
                (root / (kind + ".bin")).write_bytes(bytes.fromhex(fixtures["osdmap-mgr"][kind + "_hex"]))
            self.assertEqual(oracle.collect(root), fixtures)
            for name, offset in (("kv-full", 16), ("command-osd", 20), ("get-version-reply-mds", 37)):
                with self.subTest(name=name):
                    path = root / f"{name}.header.bin"
                    original = path.read_bytes()
                    header = bytearray(original)
                    header[offset] ^= 1
                    path.write_bytes(header)
                    with self.assertRaisesRegex(RuntimeError, name):
                        oracle.collect(root)
                    path.write_bytes(original)
            (root / "kv-empty.data.bin").unlink()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

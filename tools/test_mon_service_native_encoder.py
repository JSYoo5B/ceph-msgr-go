"""Receipt rejection tests; synthetic artifacts never establish native parity."""
from pathlib import Path
import tempfile
import unittest

import mon_service_native_encoder as oracle


class MonServiceReceiptTests(unittest.TestCase):
    def model(self, root):
        for name, (typ, version, compat) in oracle.SHAPES.items():
            header = oracle.HEADER.pack(1, 7, typ, 127, version, 0, 0, 3, 1, compat, 0)
            for part, value in {"header": header, "front": b"synthetic-rejection-model", "middle": b"",
                                "data": b""}.items():
                (root / (name + "." + part + ".bin")).write_bytes(value)
        for name in oracle.OLDER:
            typ, version, compat = next(shape for key, shape in oracle.SHAPES.items()
                                        if key == name or key.startswith(name + "-"))
            header = oracle.HEADER.pack(1, 7, typ, 127, compat, 0, 0, 3, 1, compat, 0)
            (root / (name + "-older.header.bin")).write_bytes(header)
            (root / (name + "-older.front.bin")).write_bytes(b"synthetic")
            (root / (name + "-older.native")).write_text("admitted")
        for name in oracle.STRUCTURES:
            (root / (name + ".structure.bin")).write_bytes(b"synthetic")

    def test_model_is_accepted(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            fixtures = oracle.collect(root)
            self.assertEqual(len(fixtures), len(oracle.SHAPES) + len(oracle.OLDER))
            self.assertTrue(all("structure_hex" in fixtures[name] for name in oracle.STRUCTURES))

    def test_closed_artifact_inventory(self):
        for change in ("extra", "missing-segment", "missing-older", "missing-structure"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                if change == "extra":
                    (root / "foreign.front.bin").write_bytes(b"foreign")
                elif change == "missing-segment":
                    (root / "route-statfs.middle.bin").unlink()
                elif change == "missing-older":
                    (root / "paxos-older.native").unlink()
                else:
                    (root / "monmap.structure.bin").unlink()
                with self.assertRaisesRegex(RuntimeError, "artifact set"):
                    oracle.collect(root)

    def test_foreign_envelopes_rejected(self):
        # Offsets of the type (16), version (20) and compat (37) fields.
        for name, offset in (("probe-1", 16), ("get-version-reply", 20), ("osdmap", 37), ("mgr-beacon", 20)):
            with self.subTest(name=name, offset=offset), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                path = root / (name + ".header.bin")
                header = bytearray(path.read_bytes())
                header[offset] ^= 1
                path.write_bytes(bytes(header))
                with self.assertRaisesRegex(RuntimeError, "envelope differs"):
                    oracle.collect(root)

    def test_every_envelope_difference_is_reported(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            for name in ("join", "statfs"):
                path = root / (name + ".header.bin")
                header = bytearray(path.read_bytes())
                header[20] ^= 1
                path.write_bytes(bytes(header))
            with self.assertRaisesRegex(RuntimeError, "join .*statfs"):
                oracle.collect(root)

    def test_older_vectors_rejected(self):
        for change in ("head-version", "foreign-type", "verdict"):
            with self.subTest(change=change), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                path = root / "election-older.header.bin"
                header = bytearray(path.read_bytes())
                if change == "head-version":
                    header[20:22] = (9).to_bytes(2, "little")
                elif change == "foreign-type":
                    header[16] ^= 1
                path.write_bytes(bytes(header))
                if change == "verdict":
                    (root / "election-older.native").write_text("maybe")
                with self.assertRaisesRegex(RuntimeError, "older"):
                    oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

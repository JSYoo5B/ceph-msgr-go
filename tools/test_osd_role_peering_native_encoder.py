"""Receipt rejection tests; synthetic artifacts never establish native parity."""
from pathlib import Path
import tempfile
import unittest

import osd_role_peering_native_encoder as oracle


class OSDRolePeeringReceiptTests(unittest.TestCase):
    def model(self, root):
        for name, (typ, version, compat, tid, priority, middle, data) in oracle.SHAPES.items():
            header = oracle.HEADER.pack(1, tid, typ, priority, version, 0, 0, 3, 1, compat, 0)
            for part, value in {"header": header, "front": b"synthetic-rejection-model",
                                "middle": b"m" if middle else b"", "data": b"d" if data else b""}.items():
                (root / (name + "." + part + ".bin")).write_bytes(value)
        for name in oracle.STRUCTURES:
            (root / (name + ".structure.bin")).write_bytes(b"structure")

    def test_closed_artifact_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            fixtures, structures = oracle.collect(root)
            self.assertEqual((len(fixtures), len(structures)), (len(oracle.SHAPES), len(oracle.STRUCTURES)))
            extra = root / "foreign.front.bin"
            extra.write_bytes(b"foreign")
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)
            extra.unlink()
            (root / "repop-middle.middle.bin").unlink()
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)

    def test_foreign_headers_and_segments_rejected(self):
        for name, part, offset in (("repop-middle", "header", 8), ("repop-middle", "header", 16),
                                   ("repop-reply", "header", 18), ("trim", "header", 20),
                                   ("ec-read", "header", 37), ("repop-middle", "middle", None),
                                   ("ec-write", "data", None), ("trim", "data", None), ("notify2", "front", None)):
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

    def test_empty_structure_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            (root / "info-ec.structure.bin").write_bytes(b"")
            with self.assertRaisesRegex(RuntimeError, "structure is empty"):
                oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

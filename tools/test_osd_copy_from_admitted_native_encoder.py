"""Collector checks on the retained native output; temporary copies are not new native evidence."""
import json
from pathlib import Path
import struct
import tempfile
import unittest

import osd_copy_from_admitted_native_encoder as oracle


class CopyFromAdmittedCollectorTests(unittest.TestCase):
    def setUp(self):
        proof = Path(__file__).resolve().parents[1] / "internal/proto/osd/testdata/copy-from-admitted-native-provenance.json"
        self.fixtures = json.loads(proof.read_bytes())["fixtures"]
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.output = Path(self.temp.name)
        for name, fixture in self.fixtures.items():
            for part in ("header", "front", "middle", "data"):
                (self.output / (name + "." + part + ".bin")).write_bytes(bytes.fromhex(fixture[part + "_hex"]))
            (self.output / (name + ".decoded.json")).write_text(json.dumps(fixture["decoded"]))

    def test_retained_output_is_the_closed_inventory(self):
        self.assertEqual(set(oracle.names()), set(self.fixtures))
        self.assertEqual(len(oracle.names()), 21)
        self.assertEqual(oracle.collect(self.output), self.fixtures)

    def test_v6_covers_only_shapes_without_an_earlier_v6_vector(self):
        # copy-from-native.json holds head, flagless COPY_FROM2, truncate and
        # both snapshot shapes at v6.
        earlier = {"copy-head", "copy2-head", "copy2-truncate", "copy-snapshot", "copy2-snapshot"}
        self.assertFalse(earlier & set(oracle.LEGACY))
        self.assertEqual(set(oracle.MODERN) - earlier - {"copy-shard"}, set(oracle.LEGACY))

    def test_builder_indata_keeps_the_flagless_truncate_pair(self):
        # Objecter copy_from2 appends the pair unconditionally; the Go client
        # omits it without TRUNCATE_SEQ, which the Go test checks separately.
        self.assertEqual(oracle.copy_indata("copy2-head")[-12:], bytes(12))
        self.assertEqual(len(oracle.copy_indata("copy2-head")), len(oracle.copy_indata("copy-head")) + 12)
        self.assertEqual(oracle.copy_indata("copy2-truncate")[-12:], struct.pack("<IQ", 9, 0xfedcba98))

    def test_changed_bytes_or_inventory_are_refused(self):
        name = "copy-from-native-v8-copy-read-flags"
        data = self.output / (name + ".data.bin")
        original = data.read_bytes()
        data.write_bytes(original[:-1] + bytes([original[-1] ^ 1]))
        with self.assertRaises(RuntimeError):
            oracle.collect(self.output)
        data.write_bytes(original)
        decoded = self.output / (name + ".decoded.json")
        receipt = json.loads(decoded.read_text())
        receipt["copy_from"]["flags"] = oracle.IGNORE_OVERLAY
        decoded.write_text(json.dumps(receipt))
        with self.assertRaises(RuntimeError):
            oracle.collect(self.output)
        receipt["copy_from"]["flags"] = oracle.READ_FLAGS
        decoded.write_text(json.dumps(receipt))
        (self.output / "copy-from-native-v6-copy-head.front.bin").write_bytes(b"")
        with self.assertRaises(RuntimeError):
            oracle.collect(self.output)

    def test_json_types_are_part_of_the_receipt(self):
        self.assertFalse(oracle.exact(True, 1))
        self.assertFalse(oracle.exact({"a": 1}, {"a": 1, "b": 2}))
        self.assertTrue(oracle.exact([1, {"a": "x"}], [1, {"a": "x"}]))


if __name__ == "__main__":
    unittest.main()

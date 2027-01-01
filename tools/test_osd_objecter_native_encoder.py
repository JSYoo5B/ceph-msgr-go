"""Recheck the objecter proof against the native facts used by the Go tests."""
import json
from pathlib import Path
import tempfile
import unittest

import osd_objecter_native_encoder as encoder


class ObjecterProofTest(unittest.TestCase):
    def test_native_segments_and_identity(self):
        proof = Path(__file__).parents[1] / "internal/proto/osd/testdata/osd-objecter-native-provenance.json"
        fixtures = json.loads(proof.read_text())["fixtures"]
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            for name, fixture in fixtures.items():
                if name in encoder.BLOBS:
                    (output / (name + ".bin")).write_bytes(bytes.fromhex(fixture["data_hex"]))
                    continue
                for part in ("front", "middle", "data", "header"):
                    (output / (name + "." + part + ".bin")).write_bytes(bytes.fromhex(fixture[part + "_hex"]))
                (output / (name + ".decoded.json")).write_text(json.dumps(fixture["decoded"]))
            self.assertEqual(encoder.collect(output), fixtures)
            (output / "get.decoded.json").write_text("{}")
            with self.assertRaisesRegex(RuntimeError, "identity"):
                encoder.collect(output)


if __name__ == "__main__":
    unittest.main()

"""Receipt rejection tests; synthetic artifacts never establish native parity."""
import json
from pathlib import Path
import tempfile
import unittest

import mon_role_native_encoder as oracle


class MonRoleReceiptTests(unittest.TestCase):
    def model(self, root):
        data = {
            "exchanges": {name: [{"request": "r", "answer": "ok", "native": verdict}]
                          for name, verdict in oracle.EXCHANGES.items()},
            "refusals": {name: [{"request": "r", "answer": "err code:-13", "native": "refused -13"}]
                         for name in oracle.REFUSALS},
            "frames": {name: "00" for name in oracle.FRAMES},
        }
        (root / "mon-role.json").write_text(json.dumps(data))
        return data

    def rewrite(self, root, mutate):
        path = root / "mon-role.json"
        data = json.loads(path.read_text())
        mutate(data)
        path.write_text(json.dumps(data))

    def test_closed_artifact_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.model(root)
            self.assertEqual(sorted(oracle.collect(root)), ["exchanges", "frames", "refusals"])
            (root / "foreign.json").write_text("{}")
            with self.assertRaisesRegex(RuntimeError, "artifact set"):
                oracle.collect(root)

    def test_exchange_verdicts_are_checked(self):
        mutations = (
            lambda d: d["exchanges"]["auth-mode-mon-aes"][-1].update(native="session key opened"),
            lambda d: d["exchanges"]["go-peer-authorizer-aes-crc"][-1].update(answer="err integrity"),
            lambda d: d["exchanges"]["native-peer-authorizer-aes-crc"].clear(),
        )
        for mutate in mutations:
            with tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                self.rewrite(root, mutate)
                with self.assertRaisesRegex(RuntimeError, "exchange differs"):
                    oracle.collect(root)

    def test_refusals_must_be_refused_on_both_sides(self):
        for field, value in (("native", "accepted"), ("answer", "ok 0 -")):
            with self.subTest(field=field), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                self.rewrite(root, lambda d: d["refusals"]["truncated-request"][-1].update({field: value}))
                with self.assertRaisesRegex(RuntimeError, "refusal differs"):
                    oracle.collect(root)

    def test_missing_entries_are_rejected(self):
        for section in ("exchanges", "refusals", "frames"):
            with self.subTest(section=section), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                self.model(root)
                self.rewrite(root, lambda d: d[section].pop(sorted(d[section])[0]))
                with self.assertRaisesRegex(RuntimeError, "set differs"):
                    oracle.collect(root)


if __name__ == "__main__":
    unittest.main()

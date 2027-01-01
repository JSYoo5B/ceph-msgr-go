import pathlib
import subprocess
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import osd_pool_oracle  # noqa: F401  (registers the mode modules)
import osd_pool_mode_osdpeering_oracle as osdpeering


class OSDPeeringInputs(unittest.TestCase):
    def test_request_shape_is_closed_before_any_native_call(self):
        osdpeering.check_request({"action": "templates"})
        good = {"action": "io", "pool": "p", "object": "o", "data": ["a", "b"]}
        osdpeering.check_request(good)
        payload = "x" * (16 << 10)
        osdpeering.check_request(dict(good, data=[payload]))
        with self.assertRaisesRegex(ValueError, "invalid osdpeering data"):
            osdpeering.check_request(dict(good, data=[payload + "x"]))
        for bad in ({}, {"action": "templates", "pool": "p"}, dict(good, extra=1), dict(good, action="other"),
                    dict(good, pool=""), dict(good, object="o" * 65), dict(good, data=[]), dict(good, data="a"),
                    dict(good, data=["a"] * 9), dict(good, data=[""])):
            with self.assertRaises(ValueError):
                osdpeering.mode_osdpeering(None, None, bad, None)

    def test_templates_run_the_pinned_dencoder(self):
        calls = []

        def run(args, **kwargs):
            calls.append(args)
            pathlib.Path(args[-1]).write_bytes(b"\x01\x02" + args[2].encode())
            return subprocess.CompletedProcess(args, 0, b"", b"")

        result = osdpeering.mode_osdpeering(None, None, {"action": "templates"}, None, run=run)
        self.assertEqual([[word for word in c if "/" not in word] for c in calls],
                         [["ceph-dencoder", "type", "pg_info_t", "select_test", "1", "encode", "export"],
                          ["ceph-dencoder", "type", "PastIntervals", "import", "decode", "encode", "export"]])
        self.assertEqual(result, {"osd_peering": {"pg_info": "AQJwZ19pbmZvX3Q=", "past_intervals": "AQJQYXN0SW50ZXJ2YWxz"}})

    def test_template_failure_is_reported(self):
        def run(args, **kwargs):
            return subprocess.CompletedProcess(args, 1, b"", b"unknown type")

        with self.assertRaises(RuntimeError):
            osdpeering.template("pg_info_t", run=run)

    def test_mode_is_registered(self):
        self.assertIs(osd_pool_oracle.HANDLERS["osdpeering"], osdpeering.mode_osdpeering)


if __name__ == "__main__":
    unittest.main()

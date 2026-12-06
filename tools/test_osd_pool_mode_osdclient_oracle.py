import pathlib
import struct
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import osd_pool_oracle  # noqa: F401  (registers the mode modules)
import osd_pool_mode_osdclient_oracle as osdclient


class OSDClientInputs(unittest.TestCase):
    def test_map_lines_count_only_the_named_osd(self):
        log = ("2026-12-06T01:00:00.000+0000 7f 1 -- 10.0.0.1:0/1 <== osd.3 v2:10.0.0.9:6800/7 5 ==== osd_map(80..81 src has 1..81) v4 ==== 900+0+0 (crc 0 0 0) 0x1 con 0x2\n"
               "2026-12-06T01:00:00.001+0000 7f 1 -- 10.0.0.1:0/1 <== mon.0 v2:10.0.0.2:3300/0 9 ==== osd_map(82..82 src has 1..82) v4 ==== 900+0+0 (crc 0 0 0) 0x3 con 0x4\n"
               "2026-12-06T01:00:00.002+0000 7f 1 -- 10.0.0.1:0/1 <== osd.3 v2:10.0.0.9:6800/7 6 ==== osd_map(83..83) v4 ==== 900+0+0 (crc 0 0 0) 0x5 con 0x2\n"
               "2026-12-06T01:00:00.003+0000 7f 1 -- 10.0.0.1:0/1 --> osd.3 v2:10.0.0.9:6800/7 -- osd_map(1..1) -- 0x6\n")
        self.assertEqual(osdclient.map_lines(log, 3), (2, [[80, 81], [83, 83]]))
        self.assertEqual(osdclient.map_lines(log, 4), (0, []))

    def test_notify_replies_decode_and_bound(self):
        raw = struct.pack("<IQQI", 1, 4100, 7, 4) + b"pong" + struct.pack("<IQQ", 1, 4200, 9)
        self.assertEqual(osdclient.notify_replies(raw), ([{"gid": 4100, "cookie": 7, "data": "pong"}], [{"gid": 4200, "cookie": 9}]))
        for bad in (raw[:-1], raw + b"\x00", struct.pack("<I", 65), struct.pack("<IQQI", 1, 1, 1, 10) + b"x"):
            with self.assertRaises(ValueError):
                osdclient.notify_replies(bad)

    def test_request_shape_is_closed_before_any_native_call(self):
        good = {k: "x" for k in osdclient.KEYS}
        good.update(osd=3, patch_offset=6)
        osdclient.check_request(good)
        for bad in ({}, dict(good, extra=1), dict(good, osd=-1), dict(good, pool=""), dict(good, object="o" * 65), dict(good, patch_offset="6")):
            with self.assertRaises(ValueError):
                osdclient.mode_osdclient(None, None, bad, None)

    def test_mode_is_registered(self):
        self.assertIs(osd_pool_oracle.HANDLERS["osdclient"], osdclient.mode_osdclient)


if __name__ == "__main__":
    unittest.main()

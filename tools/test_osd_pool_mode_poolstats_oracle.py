import ctypes as C
import json
import unittest
from unittest.mock import Mock

from oracle_fakes import FakeRados
from osd_pool_mode_poolstats_oracle import PoolStat, mode_poolstats


class PoolStats(unittest.TestCase):
    def setUp(self):
        self.rados = FakeRados()
        lib = self.rados.lib
        lib.rados_ioctx_get_id = Mock(return_value=2**33)

        def read(io, stat):
            # num_objects is the third uint64 in rados_pool_stat_t.
            C.cast(stat, C.POINTER(C.c_uint64))[2] = 2**32 + 1
            return 0

        lib.rados_ioctx_pool_stat = Mock(side_effect=read)
        self.entry = {"poolid": 2**33, "stat_sum": {"num_objects": 3}}
        self.rados.mgr = Mock(return_value=(0, json.dumps({"pool_stats": [{"poolid": 0}, self.entry]})))

    def test_matches_the_pool_by_64_bit_id(self):
        self.assertEqual(mode_poolstats(self.rados, None, {}, None),
                         {"pool": "ceph-msgr-owned-pool-1", "num_objects": 2**32 + 1, "pool_stats": self.entry})
        lib = self.rados.lib
        self.assertEqual(C.sizeof(PoolStat), 16 * 8)
        self.assertEqual(lib.rados_ioctx_pool_stat.argtypes, [C.c_void_p, C.POINTER(PoolStat)])
        self.assertIs(lib.rados_ioctx_pool_stat.restype, C.c_int)
        self.assertEqual(lib.rados_ioctx_get_id.argtypes, [C.c_void_p])
        self.assertIs(lib.rados_ioctx_get_id.restype, C.c_int64)
        lib.rados_ioctx_get_id.return_value = 9
        self.assertIsNone(mode_poolstats(self.rados, None, {}, None)["pool_stats"])
        self.assertEqual(lib.destroyed, ["io-1", "io-2"])

    def test_refuses_arguments_and_propagates_native_errors(self):
        with self.assertRaisesRegex(ValueError, "no arguments"):
            mode_poolstats(self.rados, None, {"slot": 2}, None)
        self.assertFalse(self.rados.opened)
        self.rados.mgr.return_value = -1, b""
        with self.assertRaises(RuntimeError):
            mode_poolstats(self.rados, None, {}, None)
        self.rados.lib.rados_ioctx_pool_stat.side_effect = lambda *_: -5
        with self.assertRaises(RuntimeError):
            mode_poolstats(self.rados, None, {}, None)
        self.assertEqual(self.rados.lib.destroyed, ["io-1", "io-2"])


if __name__ == "__main__":
    unittest.main()

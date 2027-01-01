import base64
import unittest
from unittest.mock import Mock

from oracle_fakes import FakeRados
from osd_pool_mode_primarywrite_oracle import mode_primarywrite


class PrimaryWrite(unittest.TestCase):
    stripe = bytes(range(256)) * 32
    request = {"pool": "ceph-msgr-primary-0123abcd", "data": base64.b64encode(stripe).decode()}

    def test_submits_one_stripe_even_on_native_failure(self):
        for pool, code in ((self.request["pool"], 0), ("ceph-msgr-ec-cdef0000", -5)):
            rados = FakeRados()
            write = rados.lib.rados_write_full = Mock(return_value=code)
            self.assertEqual(mode_primarywrite(rados, None, dict(self.request, pool=pool), None),
                             {"primary_write": code})
            self.assertEqual(rados.opened, [(None, pool, "")])
            write.assert_called_once_with("io-1", b"primary-write", self.stripe, 8192)
            self.assertEqual(rados.lib.destroyed, ["io-1"])

    def test_rejects_invalid_request_before_opening(self):
        rados = FakeRados()
        for request in (None, {}, dict(self.request, extra=True), dict(self.request, pool="other"),
                        dict(self.request, data=""), dict(self.request, data="!" * 10924),
                        dict(self.request, data="A" * 10924)):
            with self.assertRaises(ValueError):
                mode_primarywrite(rados, None, request, None)
        self.assertFalse(rados.opened)


if __name__ == "__main__":
    unittest.main()

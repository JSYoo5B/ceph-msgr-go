import ctypes as C
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import osd_compound_oracle as compound


class CompoundObservation(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name)
        self.result = self.out / "osd-compound-result.json"
        (self.out / "osd-oracle.json").write_text('{"pool":"test","object":"o"}')
        self.lib = Mock()
        for function in ("create2", "conf_read_file", "conf_set", "connect", "ioctx_create"):
            getattr(self.lib, "rados_" + function).return_value = 0
        self.length, self.seconds, self.nanos = 3, 4, 5

        def stat(io, name, length, mtime):
            C.cast(length, C.POINTER(C.c_uint64))[0] = self.length
            C.cast(mtime, C.POINTER(compound.Timespec))[0] = compound.Timespec(self.seconds, self.nanos)
            return 0

        def read(io, name, buffer, size, offset):
            buffer.raw = b"a\x00b"
            return 3

        self.lib.rados_stat2.side_effect = stat
        self.lib.rados_read.side_effect = read
        self.lib.rados_get_last_version.return_value = 7

    def collect(self, label="after"):
        (self.out / "osd-compound-input.json").write_text(json.dumps({"label": label}))
        with patch.object(compound.librados_stat2, "load", return_value=self.lib):
            compound.collect(self.out, self.out)
        return json.loads(self.result.read_text())

    def test_existing_and_absent_objects(self):
        self.assertEqual(self.collect(), {"label": "after", "snapshot": {
            "code": 0, "data": "YQBi", "version": 7, "seconds": 4, "nanos": 5}})
        self.lib.rados_stat2.side_effect = lambda *_: -2
        self.assertEqual(self.collect("before"), {"label": "before", "snapshot": {
            "code": -2, "data": "", "version": 0}})
        self.lib.rados_read.assert_called_once()

    def test_refuses_invalid_phase_and_bounds(self):
        with self.assertRaisesRegex(ValueError, "phase"):
            self.collect("during")
        for self.length, self.seconds, self.nanos in ((1048577, 0, 0), (0, -1, 0), (0, 2**32, 0),
                                                     (0, 0, -1), (0, 0, 10**9)):
            with self.assertRaisesRegex(ValueError, "bounds"):
                self.collect()
        self.lib.rados_read.assert_not_called()
        self.assertFalse(self.result.exists())

    def test_short_changed_and_failed_observations_publish_nothing(self):
        self.lib.rados_get_last_version.side_effect = [7, 8, 9, 9]
        for count in (3, 2):
            self.lib.rados_read.side_effect = lambda *_: count
            with self.assertRaisesRegex(ValueError, "changed"):
                self.collect()
        self.lib.rados_read.side_effect = None
        self.lib.rados_read.return_value = -5
        with self.assertRaisesRegex(RuntimeError, "-5"):
            self.collect()
        self.lib.rados_stat2.side_effect = lambda *_: -1
        with self.assertRaisesRegex(RuntimeError, "-1"):
            self.collect()
        self.assertFalse(self.result.exists())
        self.assertEqual(self.lib.rados_ioctx_destroy.call_count, 4)
        self.assertEqual(self.lib.rados_shutdown.call_count, 4)


if __name__ == "__main__":
    unittest.main()

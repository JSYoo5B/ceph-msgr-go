"""The rows that measure client I/O against stock OSDs."""
import re
from ci_row_catalog import RowsTestCase


class LoadRowsTest(RowsTestCase):
    def test_the_rows_differ_in_the_connection_mode_alone(self):
        rows = [dict(row) for row in self.rows if "osd_load" in row]
        # A comparison of the modes holds only when nothing else differs.
        self.assertEqual(sorted(row.pop("mode", "secure") for row in rows), ["crc", "secure"])
        self.assertEqual(rows[0], rows[1])
        self.assertEqual((rows[0]["osd_replicas"], rows[0]["osd_store"], rows[0]["osd_load"]), ("3", "bluestore", "1"))
        self.assertNotIn("race", rows[0], "the race detector would distort the measurement")
        selector = re.compile(rows[0]["test_run"])
        self.assertEqual({name for name in self.declared if selector.search(name)}, {"TestCephOSDLoadIntegration"})

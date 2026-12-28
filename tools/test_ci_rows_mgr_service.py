"""Admission checks for the MGR service rows of the native CI matrix.

Shared loading lives in ci_row_catalog; these tests check only the rows of
the mgr_service opt-in.
"""
import re
import sys
import unittest

import ci_row_catalog

sys.path.append(str(ci_row_catalog.ROOT / ".github/scripts"))
import native_job_names


class MgrServiceRowsTest(ci_row_catalog.RowsTestCase):
    def test_mgr_service_rows_require_explicit_opt_in_and_only_the_declared_test(self):
        self.assert_forwarded("mgr_service", "CEPH_MSGR_TEST_MGR_SERVICE", "0")
        for entry in self.entries:
            if entry["params"].get("mgr_service") == "1":
                self.assertTrue(native_job_names.describe(dict(entry["params"], scenario=entry["id"]))[0].startswith("MGR service "), entry["id"])
        rows = [row for row in self.rows if row.get("mgr_service") == "1"]
        common = {
            "stress": "", "osd": "1", "osd_store": "memstore", "osd_replicas": "1",
            "osd_profile": "legacy-v6", "mgr_service": "1",
            "test_run": "^TestCephMgrServiceRegistrationIntegration$",
        }
        self.assertCountEqual([row for row in rows if "ceph" in row], [
            dict(key="aes", service="aes", family="4", ceph=family, mode="crc", runtime="host",
                 osd="1", osd_store="bluestore", osd_replicas="1", osd_profile="legacy-v6",
                 mgr_service="1", test_run=common["test_run"])
            for family in ("reef", "squid", "umbrella")
        ])
        self.assertEqual([row for row in rows if "ceph" not in row], [
            dict(common, key="aes", service="aes", mode="crc", family="4", runtime="host"),
            dict(common, key="aes256k", service="aes256k", family="6", runtime="container"),
            dict(key="aes256k", service="aes256k", family="4", runtime="container", managers="0",
                 mgr_service="1", test_run="^TestCephMgrServiceColdBootstrapIntegration$"),
        ])
        for row in rows:
            expected = ("TestCephMgrServiceColdBootstrapIntegration" if row.get("managers") == "0"
                        else "TestCephMgrServiceRegistrationIntegration")
            self.assertIn(expected, self.declared)
            selector = re.compile(row["test_run"])
            self.assertEqual({name for name in self.declared if selector.search(name)}, {expected})
            for unrelated in (expected + "Extended", "Prefix" + expected, "TestCephMonServiceMapIntegration"):
                self.assertIsNone(selector.search(unrelated))


if __name__ == "__main__":
    unittest.main()

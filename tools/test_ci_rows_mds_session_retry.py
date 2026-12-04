"""Admission checks for the rows of the MDS session retry acceptance.

The acceptance runs alone on the owned mds-fresh fixture, admitted by its
exclusive capability, in the two profiles of the plain fresh MDS rows
(test_ci_rows_mds).
"""
import re
import unittest

import ci_row_catalog
from ci_row_catalog import ROOT


SELECTOR = "^TestCephMDSSessionRetryIntegration$"


class MDSSessionRetryRowsTest(ci_row_catalog.RowsTestCase):
    def test_session_retry_rows_reuse_the_fresh_fixture_with_their_own_test(self):
        fresh = [{name: value for name, value in row.items() if name != "test_run"}
                 for row in self.rows if row.get("test_run") == "^TestCephMDSFreshIntegration$"]
        retry = [{name: value for name, value in row.items() if name not in ("test_run", "capabilities")}
                 for row in self.rows if row.get("test_run") == SELECTOR]
        self.assertEqual(len(retry), 2)
        self.assertEqual(sorted(retry, key=repr), sorted(fresh, key=repr))
        for row in self.rows:
            if row.get("test_run") == SELECTOR:
                self.assertEqual(row["capabilities"], "mds-session-retry")
        compiled = re.compile(SELECTOR)
        self.assertEqual({name for name in self.declared if compiled.search(name)}, {"TestCephMDSSessionRetryIntegration"})
        # The fixture admits the test, and the log control, by that capability.
        profile = (ROOT / "integration" / "fixture" / "profile.go").read_text(encoding="utf-8")
        control = (ROOT / "integration" / "fixture" / "mds_fresh_messenger_log.go").read_text(encoding="utf-8")
        self.assertIn("admitted := p.admitsExclusive(fixtureMDSFresh)", profile)
        self.assertIn('var capMDSSessionRetry = defineExclusiveCapability(fixtureMDSFresh, "mds-session-retry",', control)
        self.assertIn("receipt.Admitted = c.profile.admits(capMDSSessionRetry)", control)


if __name__ == "__main__":
    unittest.main()

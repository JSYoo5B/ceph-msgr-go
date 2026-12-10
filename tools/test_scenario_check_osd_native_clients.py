"""Tests of the native OSD client check (tools/scenario_checks/osd_native_clients.py)."""
import unittest

import native_test_results
from scenario_checks import osd_native_clients as check

WRITESAME = "TestCephOSDWriteSameIntegration"
BROAD = "^TestCeph(OSD|MonOSDMaps).*Integration$"
LISTING = {"integration": {WRITESAME: 1, "TestCephOSDIOIntegration": 1, "TestCephMonPingIntegration": 1},
           "client/control": {"TestCephOSDClientIntegration": 1}}


def row(sid, **params):
    return {"id": sid, "group": sid.split(".")[0], "params": dict({"key": "aes", "service": "aes", "family": "4"}, **params)}


class OSDNativeClientCheckTest(unittest.TestCase):
    def test_the_rows_that_select_a_staged_client_test_stage_the_clients(self):
        scenarios = [row("osd.broad", osd="1", osd_native_clients="1"),
                     row("osd.part-1", osd="1", suite_part="1/3", osd_native_clients="1"),
                     row("mon-ping.one", test_run="^TestCephMonPingIntegration$"),
                     # Without an OSD fixture every OSD test skips.
                     row("mon-mgr.broad")]
        selectors = {"osd.broad": (False, BROAD), "osd.part-1": (False, BROAD),
                     "mon-ping.one": (False, "^TestCephMonPingIntegration$"), "mon-mgr.broad": (False, "^Test")}
        self.assertEqual(check.problems(scenarios, selectors, LISTING), [])

    def test_a_selecting_row_without_the_parameter_is_refused(self):
        found = check.problems([row("osd.broad", osd="1")], {"osd.broad": (False, BROAD)}, LISTING)
        self.assertEqual(found, ["osd.broad selects %s, which need staged native clients, without "
                                 "osd_native_clients=1" % WRITESAME])
        exact = check.problems([row("osd.t-writesame", osd="1", test_run="^%s$" % WRITESAME)],
                               {"osd.t-writesame": (False, "^%s$" % WRITESAME)}, LISTING)
        self.assertEqual(len(exact), 1)

    def test_a_row_that_runs_none_stages_nothing(self):
        for selector, routed, osd in (("^TestCephMonPingIntegration$", False, "1"),
                                      ("^TestRGWNativeCheckpointIntegration$", True, "1"),
                                      ("^%s$" % WRITESAME, True, "1"), (BROAD, False, "0")):
            with self.subTest(selector=selector, routed=routed, osd=osd):
                found = check.problems([row("x.one", osd=osd, osd_native_clients="1")], {"x.one": (routed, selector)}, LISTING)
                self.assertEqual(len(found), 1)
                self.assertIn("sets osd_native_clients=1 but runs none", found[0])

    def test_only_the_value_one_and_only_listed_tests_count(self):
        found = check.problems([row("osd.broad", osd="1", osd_native_clients="0")], {"osd.broad": (False, BROAD)}, LISTING)
        self.assertEqual(found, ["osd.broad: osd_native_clients='0'; the only value is 1"])
        self.assertEqual(check.staged_tests(BROAD, {"integration": {"TestCephOSDIOIntegration": 1}}), [])
        self.assertEqual(check.staged_tests(BROAD, {"integration": dict.fromkeys(native_test_results.STAGED_CLIENT_TESTS, 1)}),
                         sorted(native_test_results.STAGED_CLIENT_TESTS))
        # A row the fixture did not admit has no selector; admission reports it.
        self.assertEqual(check.problems([row("osd.refused", osd_native_clients="1")], {}, LISTING), [])


if __name__ == "__main__":
    unittest.main()

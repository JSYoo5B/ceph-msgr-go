"""Reference reports must preserve the independent change plan."""
import unittest

import go_impact

HELPER = "integration/shared_test.go"
TEST = "integration/osd_test.go"
OLD = "package integration_test\nfunc shared() { println(1) }\n"
TESTS = """package integration_test
func indirect() { shared() }
//scenario:row osd.aes key=aes
//fixture:shareable x
func TestCephExampleIntegration(t *testing.T) { indirect() }
func TestUnrelated(t *testing.T) {}
"""


class ImpactTests(unittest.TestCase):
    def test_chain_and_row(self):
        result = go_impact.analyze({HELPER: OLD}, {HELPER: OLD.replace("1", "2"), TEST: TESTS})
        self.assertEqual(result["unresolved"], [])
        self.assertEqual(result["recommendations"], [
            dict(scenario="osd.aes", chain=("shared", "indirect", "TestCephExampleIntegration"))])

    def test_uncertain_edits(self):
        for new, extra, reason in (
            ("package integration_test\n", {}, "deleted"),
            ("package integration_test\n", {"integration/moved_test.go": OLD}, "moved"),
            ("//go:build linux\n" + OLD, {}, "build constraints"),
            (OLD.replace("println", "missing"), {}, "unresolved call missing"),
        ):
            with self.subTest(reason=reason):
                result = go_impact.analyze({HELPER: OLD}, {HELPER: new, TEST: TESTS, **extra})
                self.assertIn(reason, str(result["unresolved"]))

    def test_methods_do_not_connect_unrelated_receivers(self):
        source = TESTS + """
type first struct{}
type second struct{}
func (first) observe() { shared() }
func (second) observe() {}
//scenario:row mds.aes key=aes
//fixture:shareable x
func TestCephOtherIntegration(t *testing.T) { second{}.observe() }
"""
        result = go_impact.analyze({HELPER: OLD}, {HELPER: OLD.replace("1", "2"), TEST: source})
        self.assertEqual([r["scenario"] for r in result["recommendations"]], ["osd.aes"])
        self.assertEqual(result["unresolved"], ["shared: callers of method observe not traced"])

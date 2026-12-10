import unittest

import ci_row_catalog as rows
from test_go_test_list import SHAPES, empty_package, module, tests_file


class DeclaredTestsTests(unittest.TestCase):
    def test_row_admission_reads_the_tests_go_lists_per_suite(self):
        root = module(self, SHAPES)
        empty_package(root, "daemon/mgr")
        client = root / "client" / "control"
        client.mkdir(parents=True)
        (client / "client_test.go").write_text(tests_file("func TestClient(t *testing.T) {}", package="control"),
                                               encoding="utf-8")
        # Literal expectation: TestMain, the method, the lowercase helper and
        # the build-constrained test are not tests of the API suite.
        self.assertEqual(rows.declared_tests("integration", root), {"Test", "TestAlias", "TestX"})
        self.assertEqual(rows.declared_tests("client/control", root), {"TestClient"})


if __name__ == "__main__":
    unittest.main()

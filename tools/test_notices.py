"""Check the product dependency notices against Go's module parser."""
import json
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]


class ProductNoticesTest(unittest.TestCase):
    def test_required_modules_and_versions(self):
        module = json.loads(subprocess.check_output(
            ["go", "mod", "edit", "-json"], cwd=ROOT, timeout=30))
        required = [(dep["Path"], dep["Version"]) for dep in module["Require"] or []]
        text = (ROOT / "THIRD_PARTY_NOTICES.md").read_text(encoding="utf-8")
        # Other headings describe development tools and their provenance.
        notices = re.findall(r"^## (\S+) (v\S+)$", text, re.MULTILINE)
        self.assertCountEqual(required, notices)


if __name__ == "__main__":
    unittest.main()

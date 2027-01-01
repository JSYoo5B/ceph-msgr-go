import io
import json
import unittest
from unittest.mock import patch

import tool_versions


class ToolVersions(unittest.TestCase):
    def test_weekly_check_names_each_outdated_tool(self):
        pins = json.loads(tool_versions.PINS.read_text())
        pins["golangci-lint"] = "v" + pins["golangci-lint"]["version"]

        def current(url, timeout):
            name = next(tool for tool, module in tool_versions.MODULES.items() if url.endswith(module + "/@latest"))
            return io.BytesIO(json.dumps({"Version": pins[name]}).encode())

        with patch.object(tool_versions, "urlopen", side_effect=current):
            self.assertEqual(tool_versions.check(pins), [])
            stale = dict(pins, actionlint="v0.0.0", govulncheck="v0.0.1")
            self.assertEqual({line.split()[0] for line in tool_versions.check(stale)}, {"actionlint", "govulncheck"})


if __name__ == "__main__":
    unittest.main()

"""Read a pinned tool version for make or check all pins in Weekly."""
import json
from pathlib import Path
import sys
from urllib.request import urlopen

PINS = Path(__file__).resolve().parents[2] / "tools/quality/lintcalibration/tools.json"
MODULES = {"actionlint": "github.com/rhysd/actionlint", "govulncheck": "golang.org/x/vuln",
           "golangci-lint": "github.com/golangci/golangci-lint/v2"}


def check(pins):
    outdated = []
    for tool, module in MODULES.items():
        with urlopen(f"https://proxy.golang.org/{module}/@latest", timeout=15) as response:
            latest = json.load(response)["Version"]
        if pins[tool] != latest:
            outdated.append(f"{tool} is pinned at {pins[tool]}, latest is {latest}")
    return outdated


if __name__ == "__main__":
    pins = json.loads(PINS.read_text())
    pins["golangci-lint"] = "v" + pins["golangci-lint"]["version"]
    if len(sys.argv) == 2:
        print(pins[sys.argv[1]])
    else:
        problems = check(pins)
        if problems:
            raise SystemExit("\n".join(problems))

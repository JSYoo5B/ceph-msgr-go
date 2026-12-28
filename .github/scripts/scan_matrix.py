"""Run the literal Code checks scan matrix locally with the same Go lines."""
import os
from pathlib import Path
import re
import subprocess

WORKFLOW = Path(__file__).resolve().parents[1] / "workflows/code.yml"


def scans(source):
    """Require simple, complete include entries. Refuse an unrecognized format."""
    matrix = source.split("\n  vulnerabilities:\n", 1)[1].split("\n        include:\n", 1)[1].split("\n    steps:", 1)[0]
    rows = []
    for line in matrix.splitlines():
        match = re.fullmatch(r"          (- |  )(module|id|name|target|go|policy): ('[^']+'|\S+)", line)
        if not match:
            raise ValueError("unexpected scan entry: " + line)
        marker, key, value = match.groups()
        if marker == "- ":
            rows.append({})
        if not rows or key in rows[-1]:
            raise ValueError("unexpected scan field: " + line)
        rows[-1][key] = value.strip("'")
    if not rows or any(not {"module", "id", "name", "go", "target"} <= row.keys() for row in rows):
        raise ValueError("incomplete vulnerability matrix")
    return rows


def main():
    for row in scans(WORKFLOW.read_text()):
        line = row["go"].removesuffix(".x")
        version = os.getenv("CHECK_GO_" + line.replace(".", "_"), "local")
        env = dict(os.environ, GOTOOLCHAIN=version)
        active = subprocess.check_output(["go", "env", "GOVERSION"], env=env, text=True).strip()
        if not active.startswith("go" + line + "."):
            raise SystemExit(f"scan {row['id']} needs Go {line}.x, got {active}")
        print(f"Scanning {row['id']} with {active}", flush=True)
        subprocess.run(["bash", "tools/check.sh", "scan", row["module"], row["target"], row.get("policy", "security")],
                       env=env, check=True)


if __name__ == "__main__":
    main()

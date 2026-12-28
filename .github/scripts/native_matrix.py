"""Add display names to the workflow output without changing the frozen plan."""
import json
from pathlib import Path
import sys

import native_job_names

# Automatic PR checks load the planner from the event base. The names above
# come from the tested commit and only label its own jobs.
sys.path.append(str(Path(__file__).resolve().parents[2] / "tools"))
import scenario_plan


def output(plan, selection=None):
    # A Markdown-only extended selection has no matrix.
    if plan == {}:
        return "matrix={}"
    for batch in plan["batches"]:
        # The ARM64 workflow's own name already states the architecture.
        batch["names"] = native_job_names.batch_names(batch["include"], arch=selection != "arm64")
    line = "matrix=" + json.dumps(plan, separators=(",", ":"))
    scenario_plan.check_output_size(line)
    return line


if __name__ == "__main__":
    print(output(json.load(sys.stdin), *sys.argv[1:]))

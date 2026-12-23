"""Add display names to the workflow output without changing the frozen plan."""
import json
from pathlib import Path
import sys

# Automatic PR checks load these modules from the event base.
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "tools"))
import native_job_names
import scenario_plan


def output(plan):
    # A Markdown-only extended selection has no matrix.
    if plan == {}:
        return "matrix={}"
    for batch in plan["batches"]:
        ids = [job["scenario"] for job in batch["include"]]
        names = native_job_names.batch_names(ids)
        batch["names"] = [names[sid] for sid in ids]
    line = "matrix=" + json.dumps(plan, separators=(",", ":"))
    scenario_plan.check_output_size(line)
    return line


if __name__ == "__main__":
    print(output(json.load(sys.stdin)))

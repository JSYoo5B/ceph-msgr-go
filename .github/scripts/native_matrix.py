"""Add display names to the workflow output without changing the frozen plan."""
import json
from pathlib import Path
import sys

import native_job_names

# Automatic PR checks load the planner from the event base. The names above
# come from the tested commit and only label its own jobs.
sys.path.append(str(Path(__file__).resolve().parents[2] / "tools"))
import scenario_plan


def named(plan):
    for batch in plan["batches"]:
        batch["title"] = native_job_names.call_name(batch)
        batch["names"] = native_job_names.batch_names(batch["include"], title=batch["title"])
    return plan


def output(plan):
    line = "matrix=" + json.dumps(named(plan), separators=(",", ":"))
    scenario_plan.check_output_size(line)
    return line


def group_output(plan, group, number):
    """One pull request group as a single batch, or an empty output without a selection."""
    if not plan:
        return group + "="
    batch, = named(plan)["batches"]
    line = group + "=" + json.dumps(dict(batch, batch=int(number)), separators=(",", ":"))
    scenario_plan.check_output_size(line)
    return line


if __name__ == "__main__":
    plan = json.load(sys.stdin)
    print(group_output(plan, *sys.argv[1:]) if sys.argv[1:] else output(plan))

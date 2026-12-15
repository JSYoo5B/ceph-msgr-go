"""Select one required PR test or the advisory Linux ARM64 cohort."""
import argparse
import json
import os
from pathlib import PurePosixPath
import re
import subprocess
import sys

import ci_change_plan
from release import ARM64
import scenario_plan

BASELINE = "mgr-service.aes256k.ip4.container.managers-0.t-mgrservicecoldbootstrap"
BASELINE_TEST = "^TestCephMgrServiceColdBootstrapIntegration$"

# Include new planner, runner, oracle and fixture sources by directory. Product
# packages can also add native rows, architecture constraints or code that
# depends on the host's word size or byte order.
PLATFORM_DIRS = (".github/workflows/", ".github/actions/", "tools/", "integration/", "internal/testcluster/")
PLATFORM_GO = re.compile(rb"//(?:go:build|scenario:(?:row|suite))|\b(?:GOOS|GOARCH|NativeEndian|unsafe\.)\b")


def platform_path(path):
    name = PurePosixPath(path).name
    return (path.startswith(PLATFORM_DIRS)
            or name in {"go.mod", "go.sum", "go.work", "go.work.sum", "Dockerfile"}
            or name.endswith((".sh", ".s", ".S", ".cc", ".h", ".c", ".py"))
            or re.search(r"_(?:arm64|amd64|linux)(?:_test)?\.go$", name) is not None)


def arm_selected(root, event, base, head):
    if event == "schedule":
        return True
    if event != "pull_request":
        raise ValueError("expected pull_request or schedule")
    try:
        checkout, entries = ci_change_plan.changes(root, base, head)
        for entry in entries:
            path = entry["path"]
            if platform_path(path):
                return True
            if path.endswith(".go"):
                # Compare both sides, so deleting the last platform-specific
                # line or renaming a file does not suppress the check.
                for sha, mode in ((base, entry["old_mode"]), (checkout, entry["new_mode"])):
                    if mode != "000000" and PLATFORM_GO.search(ci_change_plan.git(root, "show", sha + ":" + path)):
                        return True
    except (ValueError, OSError, subprocess.SubprocessError) as exc:
        print("Unproven change set, selecting ARM64: %s" % exc, file=sys.stderr)
        return True
    return False


def build(selection, rows):
    problems = scenario_plan.validate_catalog(rows)
    if selection == "arm64":
        ids = ARM64
        problems += scenario_plan.architecture_problems("arm64", ids, rows)
    elif selection == "baseline":
        ids = (BASELINE,)
    else:
        raise ValueError("unknown automatic selection")
    if problems:
        raise ValueError("; ".join(problems))
    selected, _ = scenario_plan.select(rows, ids)
    matrix = scenario_plan.matrix(selected)
    if selection == "arm64":
        matrix = scenario_plan.on_architecture(matrix, "arm64")
    elif len(selected) != 1 or selected[0]["params"].get("test_run") != BASELINE_TEST:
        raise ValueError("baseline requires its exact test selector")
    plan = scenario_plan.dispatch(matrix)
    problems = scenario_plan.batch_problems(plan, matrix["include"])
    if problems or plan["batch_ids"] != [0] or sorted(job["scenario"] for job in matrix["include"]) != sorted(ids):
        raise ValueError("expected exactly one batch with the requested rows: %s" % problems)
    scenario_plan.assign_slots(plan["batches"][0], advisory=selection == "arm64")
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("selection", choices=("baseline", "arm64", "changes"))
    args = parser.parse_args()
    if args.selection == "changes":
        selected = arm_selected(scenario_plan.ROOT, os.environ["GITHUB_EVENT_NAME"],
                                os.environ["BASE"], os.environ["HEAD_SHA"])
        print("selected=" + str(selected).lower())
    else:
        print(json.dumps(build(args.selection, scenario_plan.load_catalog()), separators=(",", ":")))


if __name__ == "__main__":
    main()

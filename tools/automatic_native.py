"""Select required baseline or advisory extended and ARM64 checks."""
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


EXTENDED = {
    "control": "mon-mgr.aes256k.ip4",
    "osd": "osd.aes256k.ip6.container.osd-store-bluestore.osd-replicas-3.osd-profile-replicated-pg-v8.t-osdobjectbackofffailover",
    "mds": "mds-sessions.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdssessions",
    "recovery": "mds-cephfs-fcntl-recovery.aes256k.ip6.container.osd-store-memstore.osd-replicas-1.osd-profile-legacy-v6.t-mdscephfsfcntlrangerecovery",
}


def extended(entries):
    """Union both sides of renames (changes disables rename detection)."""
    reasons = {}
    for entry in entries or [{"path": ""}]:
        path = entry["path"]
        if path.endswith(".md") and entry.get("status") == "M" and entry.get("old_mode") == entry.get("new_mode") == "100644":
            continue
        if path.startswith(("client/control/", "client/mgrservice/", "internal/proto/mon/", "internal/proto/mgr/")):
            areas = {"control"}
        elif path.startswith(("client/osd/", "internal/proto/osd/")):
            areas = {"osd"}
        elif path.startswith(("client/mds/", "internal/proto/mds/")):
            areas = {"mds"}
        else:
            reason = "shared fixture" if path.startswith("integration/fixture/") else "shared or unknown input"
            return {sid: reason + " or unproven diff, run all representatives" for sid in EXTENDED.values()}
        if any(word in path.lower() for word in ("recover", "reconnect", "failover", "backfill")):
            areas.add("recovery")
        for area in sorted(areas):
            reasons.setdefault(EXTENDED[area], area + " change in " + path)
    return reasons


def extended_plan(root, base, head):
    try:
        _, entries = ci_change_plan.changes(root, base, head)
    except (ValueError, OSError, subprocess.SubprocessError):
        entries = []
    reasons = extended(entries)
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
        print("## Advisory extended native selection", file=stream)
        for sid, reason in reasons.items():
            print("- `%s` — %s" % (sid, ci_change_plan.cell(reason[:200])), file=stream)
        if not reasons:
            print("Markdown content only. No extended evidence.", file=stream)
    return build("extended", scenario_plan.load_catalog(), tuple(reasons)) if reasons else {}


def build(selection, rows, requested=()):
    problems = scenario_plan.validate_catalog(rows)
    if selection == "arm64":
        ids = ARM64
        problems += scenario_plan.architecture_problems("arm64", ids, rows)
    elif selection == "extended" and requested and set(requested) <= set(EXTENDED.values()):
        ids = requested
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
    elif selection == "baseline" and (len(selected) != 1 or selected[0]["params"].get("test_run") != BASELINE_TEST):
        raise ValueError("baseline requires its exact test selector")
    plan = scenario_plan.dispatch(matrix)
    problems = scenario_plan.batch_problems(plan, matrix["include"])
    if problems or plan["batch_ids"] != [0] or sorted(job["scenario"] for job in matrix["include"]) != sorted(ids):
        raise ValueError("expected exactly one batch with the requested rows: %s" % problems)
    return plan


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("selection", choices=("baseline", "arm64", "changes", "extended"))
    args = parser.parse_args()
    if args.selection == "extended":
        print(json.dumps(extended_plan(scenario_plan.ROOT, os.environ["BASE"], os.environ["HEAD_SHA"]),
                         separators=(",", ":")))
    elif args.selection == "changes":
        selected = arm_selected(scenario_plan.ROOT, os.environ["GITHUB_EVENT_NAME"],
                                os.environ["BASE"], os.environ["HEAD_SHA"])
        print("selected=" + str(selected).lower())
    else:
        print(json.dumps(build(args.selection, scenario_plan.load_catalog()), separators=(",", ":")))


if __name__ == "__main__":
    main()

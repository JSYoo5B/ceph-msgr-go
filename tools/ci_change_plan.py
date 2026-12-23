#!/usr/bin/env python3
"""Recommend native tests without filtering the matrix or dispatching tests."""
import argparse
import html
import json
import os
from pathlib import Path
import re
import subprocess

import go_impact
import scenario_catalog

ROOT = Path(__file__).resolve().parent.parent
SHA = re.compile(r"[a-f0-9]{40}\Z")


def git(root, *args):
    return subprocess.check_output(["git", *args], cwd=root, stderr=subprocess.PIPE, timeout=30)


def changes(root, base, head):
    if not SHA.fullmatch(base) or not SHA.fullmatch(head):
        raise ValueError("full base and head commit IDs are required")
    checkout = git(root, "rev-parse", "HEAD").decode().strip()
    if checkout == head:
        # A direct head checkout must contain the event base. Otherwise its
        # diff could hide target-branch changes or come from unrelated history.
        git(root, "merge-base", "--is-ancestor", base, head)
    else:
        parents = git(root, "rev-list", "--parents", "-n", "1", checkout).decode().split()[1:]
        if len(parents) != 2 or parents[1] != head:
            raise ValueError("checkout is neither requested head nor its test merge")
        git(root, "merge-base", "--is-ancestor", base, parents[0])
    raw = git(root, "diff", "--raw", "--no-abbrev", "--no-renames", "-z", base, checkout).split(b"\0")
    if raw[-1] == b"":
        raw.pop()
    if len(raw) % 2:
        raise ValueError("invalid diff records")
    entries = []
    for meta, path in zip(raw[::2], raw[1::2]):
        fields = meta.decode().split()
        if len(fields) != 5 or not fields[0].startswith(":"):
            raise ValueError("invalid diff metadata")
        entries.append({"path": path.decode(), "old_mode": fields[0][1:], "new_mode": fields[1], "status": fields[4]})
    return checkout, entries


def recommend(entries, groups, fallback):
    reasons = {g: set() for g in groups}
    for entry in entries or [{"path": ""}]:
        path = entry["path"]
        if not fallback and path.startswith("internal/proto/mds/"):
            selected = {g for g in groups if g.startswith("mds-")}
            reason = "MDS implementation or test changed"
        elif not fallback and path.startswith("internal/proto/osd/"):
            selected = {g for g in groups if g.startswith(("osd", "mds-")) or g == "rbd"}
            reason = "OSD implementation or test changed; include coupled MDS/RBD I/O"
        else:
            selected = set(groups)
            reason = fallback or "Shared, fixture, contract, tooling or unclassified change: recommend all groups"
        for group in selected:
            reasons[group].add(reason)
    return reasons


def plan(root, event, fork, base, head, target):
    document = scenario_catalog.load(root)
    groups = sorted({row["group"] for row in document["scenarios"]})
    if not groups:
        raise ValueError("catalog has no native groups")
    checkout = git(root, "rev-parse", "HEAD").decode().strip()
    entries, fallback = [], ""
    if event != "pull_request" or fork:
        fallback = "Non-PR or fork event: run checks and recommend all groups"
    else:
        try:
            checkout, entries = changes(root, base, head)
            if not entries:
                fallback = "Empty diff: run checks and recommend all groups"
        except (ValueError, OSError, subprocess.SubprocessError, UnicodeError):
            fallback = "Unproven comparison: run checks and recommend all groups"
    reasons = recommend(entries, groups, fallback)
    return {"schema": "ci-change-plan/v1", "event": event, "base": base, "head": head,
            "target": target, "checkout": checkout, "changed": entries,
            "reason": fallback or "Checks run; recommendations are advisory",
            "go_impact": go_impact.report(root, entries, base, git),
            "groups": [{"group": group, "recommended": bool(reasons[group]), "reasons": sorted(reasons[group])} for group in groups]}


def cell(value):
    return re.sub(r"[|`*\[\]@\\]", lambda m: "&#%d;" % ord(m[0]), html.escape(str(value))).replace("\n", " ")


def summary(result):
    lines = ["## Change-based CI plan", "", result["reason"], "",
             "This plan does not execute or filter native tests. Recommendations are path heuristics, not a dependency proof.", "",
             "Base `%s`; requested head `%s`; checkout `%s`." % tuple(cell(result[k]) for k in ("base", "head", "checkout")), "",
             "| Native group | Recommended | Reason |", "| --- | --- | --- |"]
    for row in result["groups"]:
        reason = "; ".join(row["reasons"]) or "Outside the path heuristic; not proof of no impact"
        lines.append("| %s | %s | %s |" % (cell(row["group"]), "yes" if row["recommended"] else "no", cell(reason)))
    impact = result.get("go_impact")
    if impact:
        lines.extend(["", "### Advisory Go references", "",
                      "Keep path recommendations. Identifier chains do not prove complete coverage."])
        recommendations = impact["recommendations"]
        unresolved = impact["unresolved"]
        # Reserve half for each category, lending spare space to the other.
        shown = min(len(recommendations), 50 - min(25, len(unresolved)))
        for row in recommendations[:shown]:
            detail = row["scenario"] + " via " + " → ".join(row["chain"])
            lines.append("- " + cell(detail[:500]))
        reasons = unresolved[:50 - shown]
        lines.extend("- Unresolved — " + cell(reason[:500]) for reason in reasons)
        if shown < len(recommendations) or len(reasons) < len(unresolved):
            lines.append("See the change plan artifact for %d more recommendations and %d more unresolved entries."
                         % (len(recommendations) - shown, len(unresolved) - len(reasons)))
    return "\n".join(lines) + "\n"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--event", default="")
    parser.add_argument("--base", default="")
    parser.add_argument("--head", default="")
    parser.add_argument("--fork", choices=("true", "false"), default="true")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args(argv)
    result = plan(ROOT, args.event, args.fork == "true", args.base, args.head,
                  os.environ.get("GITHUB_BASE_REF", ""))
    args.output.write_text(json.dumps(result, indent=2) + "\n")
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as stream:
            stream.write(summary(result))
    print(result["reason"])
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

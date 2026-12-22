"""Advisory references within the integration test package."""
from collections import defaultdict, deque
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile

import scenario_declarations

GO_LISTING = (None, ("tools/quality",))
PARSER = Path(__file__).resolve().parent / "quality/goimpact/main.go"
CONSTRAINT = re.compile(r"(?m)^\s*//\s*(go:build|\+build)\b")
PLATFORM = re.compile(r"_(linux|darwin|windows|amd64|arm64|386)_test\.go$")


def index(sources):
    # Run just the event base's parser outside the PR module and workspace.
    with tempfile.TemporaryDirectory() as directory:
        output = subprocess.run(
            ["go", "run", str(PARSER)], input=json.dumps(sources), text=True,
            cwd=directory, check=True, capture_output=True, timeout=60,
            env=dict(os.environ, GO111MODULE="off", GOENV="off", GOWORK="off",
                     GOFLAGS="", GOTOOLCHAIN="local", CGO_ENABLED="0"))
    return json.loads(output.stdout)


def analyze(before, current):
    data = index({**current, **{"old/" + path: src for path, src in before.items()}})
    old = {path: data.pop("old/" + path) for path in before}
    unresolved = set()
    changed = set()
    for path, prior in old.items():
        if PLATFORM.search(path) or any(CONSTRAINT.search(src) for src in (before[path], current[path])):
            unresolved.add(path + " has build constraints")
        now = data[path]
        if prior["Other"] != now["Other"]:
            unresolved.add(path + " changed outside functions")
        previous = {f["Name"]: f["Digest"] for f in prior["Functions"]}
        if previous.keys() != {f["Name"] for f in now["Functions"]}:
            unresolved.add(path + " added, deleted or moved declarations")
        for fn in now["Functions"]:
            if previous.get(fn["Name"]) != fn["Digest"]:
                changed.add(fn["Name"])

    callers = defaultdict(set)
    names = set()
    functions = defaultdict(list)
    rows = defaultdict(set)
    constrained = set()
    for path, source in current.items():
        names.update(data[path]["Names"])
        for fn in data[path]["Functions"]:
            name = fn["Name"]
            functions[name].append(fn)
            if PLATFORM.search(path) or CONSTRAINT.search(source):
                constrained.add(name)
            for ref in fn["References"]:
                callers[ref].add(name)
        declarations, _, errors = scenario_declarations.parse_file(path, source)
        if errors:
            unresolved.add(path + " has invalid scenario declarations")
        for row, owner, _ in declarations:
            rows[owner].add(row["id"])

    recommendations = []
    for helper in sorted(changed):
        pending = deque([(helper,)])
        seen = set()
        found = False
        while pending:
            chain = pending.popleft()
            name = chain[-1]
            if name in seen:
                continue
            seen.add(name)
            if name in constrained:
                unresolved.add(name + " has build constraints")
            # A bare selector cannot distinguish receivers. Crossing this
            # boundary would join unrelated methods with the same name.
            if any(fn["Method"] for fn in functions[name]):
                unresolved.add(helper + ": callers of method " + name + " not traced")
                continue
            if len(functions[name]) != 1:
                unresolved.add(helper + ": ambiguous binding for " + name)
                continue
            for fn in functions[name]:
                for call in fn["Calls"] or ():
                    if call not in names and call not in functions:
                        unresolved.add(name + " has unresolved call " + call)
            if name.startswith("Test"):
                if not rows[name]:
                    unresolved.add(name + " has no directly declared scenario")
                for sid in sorted(rows[name]):
                    recommendations.append({"scenario": sid, "chain": chain})
                    found = True
            pending.extend(chain + (caller,) for caller in sorted(callers[name] - seen))
        if not found:
            unresolved.add(helper + " has no traced native test")
    if not changed:
        unresolved.add("No changed function body identified")
    return {"recommendations": recommendations, "unresolved": sorted(unresolved)}


def report(root, entries, base, git):
    tests = [e for e in entries if re.fullmatch(r"integration/[^/]+_test\.go", e["path"])]
    if not tests:
        return None
    if any(e["status"] != "M" or e["old_mode"] != "100644" or e["new_mode"] != "100644" for e in tests):
        return {"recommendations": [], "unresolved": ["Added, moved, deleted or nonregular test file"]}
    try:
        before = {e["path"]: git(root, "show", base + ":" + e["path"]).decode() for e in tests}
        current = {p.relative_to(root).as_posix(): p.read_text(encoding="utf-8")
                   for p in (root / "integration").glob("*_test.go") if not p.is_symlink()}
        return analyze(before, current)
    except (KeyError, ValueError, OSError, subprocess.SubprocessError):
        return {"recommendations": [], "unresolved": ["Go parser or source comparison unavailable"]}

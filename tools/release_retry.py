"""Run once, only after the release runner exited 1. No API credentials.

The first exit must be a normal Go test failure, with all selected parents
accounted for. Move the first evidence out of the runner's way and snapshot
only the failed parents for a fresh fixture. The normal terminal recorder
judges that second snapshot. Never combine log streams or edit test output.
"""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

import native_env
import native_inventory
import native_test_results


def failed_parents(gate, text):
    """Return (suite, test) pairs only for a complete, ordinary test failure."""
    verdicts = re.findall(r"(?m)^(FAIL|PASS)\r?$", text)
    if not verdicts or verdicts[-1] != "FAIL" or re.search(
            r"(?im)^\s*(?:panic:|fatal error:|signal:|SIG[A-Z]+:|--- SKIP:|fixture cleanup:)"
            r"|\[build failed\]|suite exit=(?!1:)|: signal:|exit status (?!1\b)", text):
        return []
    if gate.get("backend") or gate["passed"]:
        # A routed RGW failure also needs receipt and stream attribution.
        return []
    failed = [(row["suite"], row["test"]) for row in gate["observed"] if row["result"] == "FAIL"]
    allowed = {"a top-level native test failed", "no top-level native test passed"}
    allowed.update("%s/%s: FAIL" % parent for parent in failed)
    selected = set(map(tuple, gate["expected"] + gate["selected"]))
    if not set(failed).issubset(selected):
        return []
    if set(gate["problems"]) - allowed or any(row["result"] == "SKIP" for row in gate["observed"]):
        return []
    if not all(re.fullmatch(r"Test[A-Za-z0-9_]+", test) for _, test in failed):
        return []
    return failed


def output(key, value):
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as stream:
        print("%s=%s" % (key, value), file=stream)


def wait_for_removal(inventory, run=subprocess.run, sleep=time.sleep):
    """The inventory permits the reaper. A retry waits for that too."""
    pending = {item["id"] for item in inventory["reapers"]}
    for _ in range(30):
        if not pending:
            return
        current = run(["docker", "ps", "-aq", "--no-trunc"], text=True,
                      capture_output=True, check=True, timeout=5)
        pending = {c for c in pending if any(name.startswith(c) for name in current.stdout.splitlines())}
        if pending:
            sleep(2)
    if pending:
        raise ValueError("first run's reaper still present")


def execute(root, exited):
    if os.environ.get("RELEASE_RETRY") != "true":
        raise ValueError("retry disabled")
    log, tests, expected = (root / name for name in ("ceph-tests.log", "native-tests.json", "expected-tests.json"))
    request = json.loads(expected.read_text())
    text = log.read_text(errors="replace")
    gate = native_test_results.verify(request, text)
    tests.write_text(json.dumps(gate, indent=2))
    failed = failed_parents(gate, text)
    if not failed or request.get("sequence"):
        output("exited", exited)
        print("Not retrying an incomplete, skipped or abnormal result or a shared fixture.")
        return 1

    inventory = native_inventory.record(root, exited)
    if inventory["verdict"] != "verified":
        output("cleanup_recorded", "true")
        output("exited", exited)
        print("Not retrying without verified first cleanup.")
        return 1
    first = root / "first-failure"
    first.mkdir()
    wait_for_removal(inventory)
    matrix = json.loads(os.environ["MATRIX_JSON"])
    selector = "|".join("^%s$" % name for _, name in failed)
    matrix.pop("suite_part", None)
    matrix["test_run"] = selector
    retry = native_test_results.snapshot(Path.cwd(), selector, native_clients=request.get("native_clients", False))
    if sorted(map(tuple, retry["expected"])) != sorted(failed):
        raise ValueError("retry selector does not reproduce exactly the failed parents")
    output("retried", "true")
    for path in (root / native_inventory.RECORD, tests, log, expected, root / "ceph-diagnostics"):
        if path.exists():
            path.rename(first / path.name)
    expected.write_text(json.dumps(retry))
    report = {"failed": failed, "passed_on_retry": False}
    metadata = root / "release-retry.json"
    metadata.write_text(json.dumps(report))
    print("Retrying once on a fresh fixture:", failed, flush=True)
    env = native_env.runner_environment(dict(os.environ, CEPH_MSGR_JOB_DEADLINE=os.environ["RETRY_DEADLINE"]), matrix)
    with log.open("wb") as stream:
        status = subprocess.run(["sh", "integration/run.sh"], stdout=stream, stderr=subprocess.STDOUT, env=env)
    output("exited", int(time.time()))
    result = native_test_results.verify(retry, log.read_text(errors="replace"))
    tests.write_text(json.dumps(result, indent=2))
    print("Retry exit:", status.returncode, "gate:", result["problems"])
    if status.returncode or not result["passed"]:
        return 1
    report["passed_on_retry"] = True
    metadata.write_text(json.dumps(report))
    return 0


if __name__ == "__main__":
    sys.exit(execute(Path(os.environ["RUNNER_TEMP"]), int(sys.argv[1])))

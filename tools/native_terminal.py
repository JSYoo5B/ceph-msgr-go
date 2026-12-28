#!/usr/bin/env python3
"""Record one native attempt even when its test step was interrupted.

The trusted workflow runs this in an always() step. It re-evaluates the
original required-test snapshot against whatever log exists, including one
whose test command ended before writing native-tests.json, and writes
scenario-result/tests.json and result.json (tested and controller SHA,
scenarios, run ID and attempt, job and step outcomes):

- test_evidence is missing without a snapshot or log, partial when required
  results are missing, completed when every required parent has a terminal
  result; a completed FAIL or SKIP still fails the gate. The required tests
  are the snapshot's expected tests and the tests the fixture announced as
  selected (native_test_results.py), so a broad run cut off before its last
  announced test is partial.
- test_result=passed needs both the reconstructed gate and a successful test
  step, so a cancelled step can keep a completed PASS while its attempt stays
  unaccepted, and missing evidence never yields acceptance.
- evidence_collection and evidence_upload keep their own step outcomes; a
  requested bundle needs both.
- native_cleanup is the verdict of the trusted cleanup inventory
  (native_inventory.py record, cleanup-inventory.json, copied beside
  result.json): verified, leaked or inconclusive. Without that record it is
  inconclusive. A leaked job is never accepted; an inconclusive one keeps
  its other verdicts, and only verified establishes cleanup.
- architecture: planned_arch is the job's planned architecture
  (PLANNED_ARCH, scenario_plan.py ARCHITECTURES; amd64 by default),
  runner_arch the runner's own (RUNNER_ARCH), pulled_image_arch the
  architecture Docker pulled for the pinned image (PULLED_IMAGE_ARCH) and
  fixture_image_arch the architecture of the image the fixture's container
  actually ran (fixture-manifest.json in the diagnostics directory).
  architecture_check is mismatched when any observed value differs from the
  planned one, matched when all are observed and equal, and unobserved
  otherwise. A mismatched job is never accepted, and a job planned on an
  architecture other than the default is accepted only when matched; a
  default job without the fixture's manifest (a routed RGW checkpoint, for
  example) keeps its other verdicts.
- result_artifact_upload is unobserved: this result precedes its own upload,
  and only the Actions API or artifact listing establishes publication.

The recorder refuses an existing result directory and exits unsuccessfully
for an unaccepted attempt. always() cannot run when GitHub terminates the
runner or cancels before the trusted tools are copied; an absent result then
establishes nothing about whether the test ran or cleaned up, and a later
attempt's artifacts never fill it.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil

import native_env
import native_inventory
import native_test_results

DEFAULT_ARCHITECTURE = "amd64"
# GitHub's RUNNER_ARCH values in the image architecture names Docker reports.
RUNNER_ARCHITECTURES = {"X64": "amd64", "ARM64": "arm64"}
# The fixture's public manifest, saved in the diagnostics directory the run
# step gives the runner (CEPH_MSGR_TEST_DIAGNOSTICS).
FIXTURE_MANIFEST = Path("ceph-diagnostics") / "fixture-manifest.json"
MANIFEST_LIMIT = 1 << 20
ARCHITECTURE = re.compile(r"[a-z0-9]{1,16}")
UNOBSERVED = "unobserved"


def fixture_architecture(root):
    """The architecture the fixture's manifest records, or unobserved."""
    path = Path(root) / FIXTURE_MANIFEST
    try:
        if path.stat().st_size > MANIFEST_LIMIT:
            return UNOBSERVED
        value = json.loads(path.read_text(encoding="utf-8")).get("architecture")
    except (OSError, ValueError, AttributeError):
        return UNOBSERVED
    return value if isinstance(value, str) and ARCHITECTURE.fullmatch(value) else UNOBSERVED


def architectures(env, root):
    """{planned_arch, runner_arch, pulled_image_arch, fixture_image_arch,
    architecture_check} of one job."""
    planned = env.get("PLANNED_ARCH") or DEFAULT_ARCHITECTURE
    if not ARCHITECTURE.fullmatch(planned):
        raise ValueError("invalid planned architecture")
    pulled = env.get("PULLED_IMAGE_ARCH", "")
    observed = {
        "runner_arch": RUNNER_ARCHITECTURES.get(env.get("RUNNER_ARCH", ""), UNOBSERVED),
        "pulled_image_arch": pulled if ARCHITECTURE.fullmatch(pulled) else UNOBSERVED,
        "fixture_image_arch": fixture_architecture(root),
    }
    values = set(observed.values())
    if values - {planned, UNOBSERVED}:
        check = "mismatched"
    elif UNOBSERVED in values:
        check = UNOBSERVED
    else:
        check = "matched"
    return dict(planned_arch=planned, **observed, architecture_check=check)


def ceph_release(env, root):
    """{planned_ceph, observed_ceph, ceph_check}: the family the plan chose
    and the one the fixture's running daemon reported. On a family's pinned
    image the daemon's version, commit and image must be exactly the pin."""
    planned = env.get("PLANNED_CEPH") or native_env.REFERENCE
    if planned not in native_env.RELEASES:
        raise ValueError("undeclared planned release")
    pin = native_env.RELEASES[planned]
    observed, check = UNOBSERVED, UNOBSERVED
    path = Path(root) / FIXTURE_MANIFEST
    try:
        if path.stat().st_size <= MANIFEST_LIMIT:
            value = json.loads(path.read_text(encoding="utf-8"))
            match = re.fullmatch(r"ceph version (\S+) \(([a-f0-9]{40})\) ([a-z]+) \([a-z]+\)", value["daemon_version"])
            if "daemon_version" in value:
                check = "mismatched"
            if match:
                observed = match[3]
                exact = value["daemon_version"] == native_env.daemon_version(pin) and value["image"] == pin["image"]
                pinned = planned != native_env.REFERENCE or env["IMAGE"] == pin["image"]
                check = "matched" if (observed == planned and value["image"] == env["IMAGE"]
                                      and (exact or not pinned)) else "mismatched"
    except (OSError, ValueError, KeyError, TypeError):
        pass
    return {"planned_ceph": planned, "observed_ceph": observed, "ceph_check": check}


def preparation(env, root):
    phases = {}
    for row in env.get("PREPARATION", "").splitlines():
        if row.strip():
            name, outcome, conclusion = (row.split() + [UNOBSERVED, UNOBSERVED])[:3]
            phases[name] = {"outcome": outcome, "conclusion": conclusion}
    # Only the conclusion blocks execution. For example, docker load can
    # fail and the subsequent pull still install the correct image.
    failed = [name for name, phase in phases.items() if phase["conclusion"] == "failure"]
    pulls = {}
    for role in ("fixture", "reaper"):
        path = root / ("pull-" + role + ".json")
        if path.is_file():
            try:
                entries = json.loads(path.read_text())
                for index, entry in enumerate(entries, 1):
                    if (entry["attempt"] != index or index > 5
                            or entry["outcome"] not in ("started", "transport", "http_4xx", "http_5xx", "other", "success")):
                        raise ValueError("invalid image pull record")
                pulls[role] = entries
            except (ValueError, KeyError, TypeError):
                # A killed pull may leave an incomplete record.
                pulls[role] = [{"attempt": "unknown", "outcome": "interrupted"}]
    return {"preparation": phases, "failed_preparation": failed, "pulls": pulls}


def discovery_status(env, root, phases):
    """Check the running daemon independently of the discovery tag."""
    patch = env["DISCOVERY_PATCH"]
    if "image_pull" in phases["failed_preparation"]:
        return "artifact_unavailable"
    path = root / FIXTURE_MANIFEST
    try:
        if path.stat().st_size > MANIFEST_LIMIT:
            return UNOBSERVED
        value = json.loads(path.read_text(encoding="utf-8"))
        match = re.fullmatch(r"ceph version (20\.2\.\d+) \([a-f0-9]{40}\) tentacle \(stable\)",
                             value["daemon_version"])
        if (match and match[1] == patch and value["image"] == env["IMAGE"]
                and value["image_id"] == env["PULLED_IMAGE_ID"]):
            return "matched"
    except (OSError, ValueError, KeyError, TypeError):
        return UNOBSERVED
    return "mismatched"


def summary(path, result):
    with open(path, "a", encoding="utf-8") as out:
        print("### Native job phases\n\nPhase | Outcome | Conclusion\n--- | --- | ---", file=out)
        for name, phase in result["preparation"].items():
            print(name, phase["outcome"], phase["conclusion"], sep=" | ", file=out)
        print("native |", result["test_result"], "|", result["test_evidence"], file=out)
        print("cleanup |", result["cleanup_outcome"], "|", result["native_cleanup"], file=out)
        if "patch_discovery_not_support" in result:
            print("discovery image |", result["patch_discovery_not_support"], "| observation only", file=out)
        print(file=out)
        for role, attempts in result["pulls"].items():
            for item in attempts:
                print("- %s pull %s: %s" % (role, item["attempt"], item["outcome"]), file=out)


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def qualification_record(root, result):
    """Freeze the hashes of the result, logs and reports beside the result."""
    paths = ("ceph-tests.log", "scenario-result/result.json", "scenario-result/tests.json",
             "scenario-result/cleanup-inventory.json", "scenario-result/evidence-collection.json",
             "ceph-diagnostics/fixture-manifest.json", "release-retry.json",
             "first-failure/ceph-tests.log", "first-failure/native-tests.json",
             "first-failure/cleanup-inventory.json")
    hashes = {name: sha256(root / name) for name in paths if (root / name).is_file()}
    receipt = {"result": result, "sha256": hashes}
    retry = root / "release-retry.json"
    if retry.is_file():
        receipt["retry"] = json.loads(retry.read_text())
    (root / "scenario-result" / "qualification-record.json").write_text(json.dumps(receipt, indent=2) + "\n")


def record(env, directory):
    root = Path(directory)
    output = root / "scenario-result"
    output.mkdir(exist_ok=False)
    for key in ("TESTED_SHA", "CONTROLLER_SHA"):
        if not re.fullmatch(r"[0-9a-f]{40}", env[key]):
            raise ValueError("invalid commit identity")
    run_id, attempt = int(env["RUN_ID"]), int(env["RUN_ATTEMPT"])
    if run_id < 1 or attempt < 1:
        raise ValueError("invalid run identity")
    status = root / "evidence-status.json"
    if status.is_file():
        shutil.copyfile(status, output / "evidence-collection.json")
    gate = None
    expected = root / "expected-tests.json"
    log = root / "ceph-tests.log"
    if expected.is_file() and log.is_file():
        gate = native_test_results.verify(json.loads(expected.read_text()),
                                          log.read_text(errors="replace"))
        (output / "tests.json").write_text(json.dumps(gate, indent=2) + "\n")
    completeness = "missing"
    if gate is not None:
        required = set(map(tuple, gate["expected"])) | set(map(tuple, gate.get("selected", [])))
        observed = {(item["suite"], item["test"]) for item in gate["observed"]}
        completeness = "completed" if observed and required <= observed else "partial"
    outcome = env.get("TEST_OUTCOME", "")
    test_result = "unknown"
    if outcome in ("cancelled", "skipped"):
        test_result = outcome
    elif gate is not None and gate["passed"] and outcome == "success":
        test_result = "passed"
    elif outcome == "failure":
        test_result = "failed"
    pilot = env.get("EVIDENCE_PILOT") == "true"
    collection = env.get("EVIDENCE_COLLECTION", "") or "unobserved"
    upload = env.get("EVIDENCE_UPLOAD", "") or "unobserved"
    evidence = "not_requested"
    if pilot:
        evidence = "complete" if collection == upload == "success" else "incomplete"
    cleanup = "inconclusive"
    inventory = root / native_inventory.RECORD
    if inventory.is_file():
        try:
            verdict = json.loads(inventory.read_text())["verdict"]
        except (ValueError, KeyError, TypeError):
            verdict = None
        if verdict in ("verified", "leaked", "inconclusive"):
            cleanup = verdict
        shutil.copyfile(inventory, output / native_inventory.RECORD)
    arch = architectures(env, root)
    arch_accepted = (arch["architecture_check"] == "matched" if arch["planned_arch"] != DEFAULT_ARCHITECTURE
                     else arch["architecture_check"] != "mismatched")
    release = ceph_release(env, root)
    release_accepted = (release["ceph_check"] == "matched" if release["planned_ceph"] != native_env.REFERENCE
                        else release["ceph_check"] != "mismatched")
    phases = preparation(env, root)
    discovery = {}
    if env.get("DISCOVERY_PATCH"):
        discovery["patch_discovery_not_support"] = discovery_status(env, root, phases)
    accepted = (not phases["failed_preparation"] and (not discovery or discovery["patch_discovery_not_support"] == "matched")
                and env["RESULT"] == "success" and test_result == "passed"
                and evidence in ("complete", "not_requested") and cleanup != "leaked" and arch_accepted and release_accepted)
    result = {
        "schema_version": 1,
        "execution_source": env.get("EXECUTION_SOURCE", "github-actions"),
        "scenario": env["SCENARIO"],
        "scenarios": env.get("SCENARIOS", env["SCENARIO"]).split(),
        "commit": env["TESTED_SHA"],
        "controller_sha": env["CONTROLLER_SHA"],
        "run_id": run_id,
        "workflow_run": env.get("RUN_URL", ""),
        "run_attempt": attempt,
        "result": "failure" if env["RESULT"] == "success" and not accepted else env["RESULT"],
        "job_result_before_record": env["RESULT"],
        "go_version": env.get("GO_VERSION") or UNOBSERVED,
        "image": env["IMAGE"],
        "image_id": env.get("PULLED_IMAGE_ID") or UNOBSERVED,
        **phases,
        **discovery,
        "cleanup_outcome": env.get("CLEANUP_OUTCOME") or UNOBSERVED,
        "test_result": test_result,
        "test_evidence": completeness,
        "test_gate_passed": gate["passed"] if gate is not None else False,
        "evidence_result": evidence,
        "evidence_collection": collection,
        "evidence_upload": upload,
        # The independent inventory of what the job still owned after its
        # runner exited; the evidence family's own cleanup fields are not it.
        "native_cleanup": cleanup,
        # The planned, runner and image architectures and their check.
        **arch,
        # The planned release family and the running daemon's own.
        **release,
        "result_artifact_upload": "unobserved",
        "accepted": accepted,
    }
    (output / "result.json").write_text(json.dumps(result, indent=2) + "\n")
    if env.get("QUALIFICATION") == "true":
        qualification_record(root, result)
    if env.get("GITHUB_STEP_SUMMARY"):
        summary(env["GITHUB_STEP_SUMMARY"], result)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", required=True)
    args = parser.parse_args()
    result = record(os.environ, args.directory)
    if not result["accepted"]:
        raise SystemExit(1)


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Check one controlled native failure before upload and after download."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil

import native_env

SOURCE = Path(__file__).resolve().parent / "testdata/diagnostics_probe.go.txt"


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check(directory, binary, source, image, image_id):
    log = directory / "ceph-tests.log"
    body = log.read_text(errors="replace")
    expected = "controlled failure after MON reply binary=%s source=%s" % (digest(binary), digest(source))
    if body.count(expected) != 1 or not re.search(
            r"(?m)^--- FAIL: TestCephDiagnosticsProbe \([^)]+\)$", body):
        raise ValueError("missing controlled failure or wrong test binary or source")
    diagnostics = directory / "ceph-diagnostics"
    manifest = json.loads((diagnostics / "fixture-manifest.json").read_bytes())
    if (not re.fullmatch(r"sha256:[a-f0-9]{64}", image_id)
            or manifest["image_id"] != image_id or manifest["image"] != image):
        raise ValueError("fixture image mismatch")
    for name in ("provider-diagnostics.json", "crash-metadata.json"):
        report = json.loads((diagnostics / name).read_bytes())
        if not isinstance(report, dict) or not report:
            raise ValueError("empty " + name)
    if json.loads((diagnostics / "cleanup-inventory.json").read_bytes())["verdict"] != "verified":
        raise ValueError("cleanup was not verified")


def hashes(directory, mode):
    # The upload selects two paths from a shared runner directory. The
    # download directory belongs entirely to this one artifact.
    if mode == "write":
        files = [directory / "ceph-tests.log"]
        files.extend(p for p in (directory / "ceph-diagnostics").rglob("*") if p.is_file())
    else:
        files = (p for p in directory.rglob("*") if p.is_file())
    return {p.relative_to(directory).as_posix(): digest(p) for p in files}


def audit(root, mode, image, image_id):
    receipt = root / "diagnostics-hashes.json"
    directory = root if mode == "write" else root / "download"
    if mode == "write":
        shutil.copyfile(root / "cleanup-inventory.json", root / "ceph-diagnostics/cleanup-inventory.json")
    check(directory, root / "probe.test", SOURCE, image, image_id)
    entries = hashes(directory, mode)
    if mode == "write":
        receipt.write_text(json.dumps(entries, indent=2))
    elif entries != json.loads(receipt.read_text()):
        raise ValueError("downloaded entry list or content differs from the original")
    print("Verified %d diagnostics entries at %s" % (len(entries), mode))


def verdict(root):
    result = json.loads((root / "scenario-result/result.json").read_bytes())
    gate = json.loads((root / "scenario-result/tests.json").read_bytes())
    if (result["accepted"] is not False or result["result"] != "failure"
            or result["test_result"] != "failed" or result["test_evidence"] != "completed"
            or result["native_cleanup"] != "verified" or result["architecture_check"] != "matched"
            or result["failed_preparation"] or gate["passed"] is not False
            or gate["expected"] != [["api", "TestCephDiagnosticsProbe"]]
            or gate["observed"] != [{"suite": "api", "test": "TestCephDiagnosticsProbe", "result": "FAIL"}]):
        raise ValueError("expected one completed, deliberately failed test with verified cleanup")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["write", "download", "verdict"])
    args = parser.parse_args()
    root = Path(os.environ["RUNNER_TEMP"])
    if args.mode == "verdict":
        verdict(root)
        raise SystemExit(0)
    try:
        audit(root, args.mode, native_env.IMAGE, os.environ["IMAGE_ID"])
    except (OSError, ValueError, TypeError, KeyError) as error:
        kind = "diagnostics write failure" if args.mode == "write" else "corrupt diagnostics download"
        raise SystemExit("%s: %s" % (kind, error)) from None

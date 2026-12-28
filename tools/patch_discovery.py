#!/usr/bin/env python3
"""Plan a small Tentacle patch comparison, separate from acceptance plans."""
import json
from pathlib import Path
import re
import sys

import native_env
import scenario_plan

sys.path.append(str(scenario_plan.ROOT / ".github/scripts"))
import native_job_names

CONFIG = Path(__file__).resolve().parents[1] / ".github/scenarios/patches.json"
SCOPE = "patch_discovery_not_support"
IMAGE = re.compile(r"quay\.io/ceph/ceph:v(20\.2\.(?:0|[1-9][0-9]*))@sha256:[0-9a-f]{64}")
ROWS = ("mon-ping.aes256k.ip6.container.t-monping", "mon-ping.aes.ip4.crc.host.t-monping")


def plan(config, catalog):
    if config.get("scope") != SCOPE or not 1 <= len(config["images"]) <= 2:
        raise ValueError("expected one or two discovery images")
    entries = {entry["id"]: entry for entry in catalog}
    rows = scenario_plan.matrix([entries[name] for name in ROWS])["include"]
    if len(rows) != len(ROWS) or any(not row.get("test_run") for row in rows):
        raise ValueError("each discovery row must be a separate explicit selection")
    jobs = []
    releases = {IMAGE.fullmatch(native_env.IMAGE)[1]}
    for image in config["images"]:
        match = IMAGE.fullmatch(image)
        if not match or match[1] in releases:
            raise ValueError("expected distinct upstream Tentacle patches outside the supported pin")
        release = match[1]
        releases.add(release)
        for row in rows:
            jobs.append(dict(row, image=image, release=release,
                             scenario="discovery.%s.%s" % (release, row["scenario"])))
    batch = {"batch": 0, "include": jobs, "names": native_job_names.batch_names(jobs)}
    return batch


if __name__ == "__main__":
    print(json.dumps(plan(json.loads(CONFIG.read_text()), scenario_plan.load_catalog()), separators=(",", ":")))

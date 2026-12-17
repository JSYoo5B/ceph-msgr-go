"""Choose repository-wide concurrency permits before requesting native runners."""

import collections
import json
import os
import random
import re
import subprocess

ACCOUNT = 40
HEADROOM = 8
LIMIT = ACCOUNT - HEADROOM
MATRIX_WIDTH = 6
MARKER = re.compile(r"capacity-(scenario|platform|capture|rgw)-(\d+)-(\d+)-([0-9a-f]{8})")


def allocate(count, reservations, shuffle=random.SystemRandom().shuffle):
    """Prefer unused permits. Balance contention only after exhausting them."""
    if not 1 <= count <= 256:
        raise ValueError("invalid native job count")
    load = collections.Counter(p for claim in reservations for p in claim)
    candidates = list(range(LIMIT))
    shuffle(candidates)
    candidates.sort(key=load.__getitem__)
    width = min(count, MATRIX_WIDTH)
    return [candidates[i % width] for i in range(count)]


def pages(endpoint, key):
    path = "repos/" + os.environ["GITHUB_REPOSITORY"] + "/actions/" + endpoint
    path += ("&" if "?" in path else "?") + "per_page=100"
    data = subprocess.check_output(["gh", "api", "--paginate", "--slurp", path], timeout=60)
    return [item for page in json.loads(data) for item in page[key]]


def reservations(read=pages):
    # One batch at a time per run. Platform and scenarios can run together.
    # Never download artifacts or treat a snapshot as mutual exclusion.
    for run in read("runs?status=in_progress", "workflow_runs"):
        latest = {}
        for item in read("runs/%d/artifacts" % run["id"], "artifacts"):
            match = MARKER.fullmatch(item["name"])
            if match and int(match[2]) == run["run_attempt"]:
                latest[match[1]] = max(latest.get(match[1], (-1, 0)),
                                       (int(match[3]), int(match[4], 16)))
        for _, mask in latest.values():
            yield [p for p in range(LIMIT) if mask & (1 << p)]


def placement(family, demand, claims):
    if family == "platform":
        # Race and Windows use indexes 0 and 1. A single selected job
        # advertises one permit regardless of which check was requested.
        selected = {"race", "windows-ceph"}.intersection(demand)
        return (allocate(len(selected), claims) * 2)[:2]
    return allocate(len(demand), claims)


def main():
    family = os.environ["FAMILY"]
    batch = int(os.environ["BATCH"])
    permits = placement(family, json.loads(os.environ["DEMAND"]), reservations())
    mask = sum(1 << p for p in set(permits))
    print("permits=" + json.dumps(permits, separators=(",", ":")))
    print("marker=capacity-%s-%s-%d-%08x" % (family, os.environ["GITHUB_RUN_ATTEMPT"], batch, mask))


if __name__ == "__main__":
    main()

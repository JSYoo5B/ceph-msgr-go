"""Choose repository-wide concurrency permits before requesting native runners."""

import collections
from functools import partial
import json
import os
import random
import re
import subprocess
import sys
import time

ACCOUNT = 40
HEADROOM = 8
LIMIT = ACCOUNT - HEADROOM
MATRIX_WIDTH = 6
MARKER = re.compile(r"capacity-(scenario|platform|capture|rgw)-(\d+)-(\d+)-(\d{1,3})-([0-9]{1,2}(?:_[0-9]{1,2}){0,5})")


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


def pages(endpoint, key, deadline):
    path = "repos/" + os.environ["GITHUB_REPOSITORY"] + "/actions/" + endpoint
    path += ("&" if "?" in path else "?") + "per_page=100"
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("Actions snapshot expired")
    data = subprocess.check_output(["gh", "api", "--paginate", "--slurp", path], timeout=remaining)
    result = json.loads(data)
    if not isinstance(result, list) or not result or any(not isinstance(page[key], list) for page in result):
        raise ValueError("invalid Actions listing")
    return [item for page in result for item in page[key]]


def snapshot(read):
    # One batch at a time per run. Platform and scenarios can run together.
    # Never download artifacts or treat a snapshot as mutual exclusion.
    for run in read("runs?status=in_progress", "workflow_runs"):
        if type(run["id"]) is not int or type(run["run_attempt"]) is not int:
            raise ValueError("invalid workflow run")
        latest = {}
        for item in read("runs/%d/artifacts" % run["id"], "artifacts"):
            match = MARKER.fullmatch(item["name"])
            if not match or int(match[2]) != run["run_attempt"]:
                continue
            family, batch, count = match[1], int(match[3]), int(match[4])
            order = [int(p) for p in match[5].split("_")]
            if not (1 <= count <= 256 and len(order) == len(set(order)) == min(count, MATRIX_WIDTH)
                    and max(order) < LIMIT):
                continue
            if family not in latest or batch > latest[family][0]:
                latest[family] = (batch, count, order)
        for _, count, order in latest.values():
            yield [order[i % len(order)] for i in range(count)]


def reservations(read=None):
    # Bound the whole snapshot while holding the registration lock.
    deadline = time.monotonic() + 60
    try:
        return list(snapshot(read or partial(pages, deadline=deadline)))
    except (OSError, subprocess.SubprocessError, ValueError, TypeError, KeyError, OverflowError) as error:
        print("::warning::Native demand unavailable (%s). Using random placement within the limit."
              % type(error).__name__, file=sys.stderr)
        return []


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
    # Preserve order because the first count % width permits get an extra job.
    order = list(dict.fromkeys(permits))
    count = len(order) if family == "platform" else len(permits)
    print("permits=" + json.dumps(permits, separators=(",", ":")))
    print("marker=capacity-%s-%s-%d-%d-%s" % (
        family, os.environ["GITHUB_RUN_ATTEMPT"], batch, count, "_".join(map(str, order))))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Pre-pull a fixture image, keeping a bounded, endpoint-free attempt log."""
import argparse
from http import HTTPStatus
import json
from pathlib import Path
import re
import subprocess
import time

# Docker wraps registry errors in text. Give explicit client responses priority
# even if another layer reports a timeout or a 500 for the same request.
STATUS = re.compile(
    r"(?:\b(?:HTTP(?:/\d(?:\.\d)?)?|(?:unexpected )?status(?: code)?|response code)[ :=]+"
    r"|\bstatus from (?:HEAD|GET) request(?: to [^\n]+?)?:[ \t]+"
    r")([45][0-9]{2})\b", re.I)
# Without a status marker require the standard reason phrase, not a byte count.
STATUS_LINE = re.compile(
    r"(?:^|:[ \t]*)(" + "|".join(f"{s.value} {re.escape(s.phrase)}" for s in HTTPStatus if s.value >= 400)
    + r")\b", re.I | re.M)
TRANSPORT = re.compile(
    r"\b(?:i/o timeout|connection (?:reset by peer|refused|timed out)|"
    r"TLS handshake timeout|context deadline exceeded|temporary failure in name resolution|"
    r"network is unreachable|unexpected EOF|timeout awaiting response headers|"
    r"no such host|net/http: request canceled while waiting for connection)\b|"
    r"(?:Get|Head) [^\n]+: EOF\b", re.I)


def classify(message):
    codes = [int(code) for code in STATUS.findall(message)]
    codes.extend(int(line[:3]) for line in STATUS_LINE.findall(message))
    if any(code < 500 for code in codes):
        return "http_4xx"
    if codes:
        return "http_5xx"
    if TRANSPORT.search(message):
        return "transport"
    return "other"


def pull(command, role, attempts, directory):
    path = Path(directory) / ("pull-" + role + ".json")
    records = []
    for attempt in range(1, attempts + 1):
        # Retain an interrupted attempt even when the step timeout kills Docker.
        record = {"attempt": attempt, "outcome": "started"}
        records.append(record)
        path.write_text(json.dumps(records))
        result = subprocess.run(command, capture_output=True,
                                text=True, errors="replace")
        outcome = classify(result.stderr + "\n" + result.stdout) if result.returncode else "success"
        record.update(outcome=outcome, exit_code=result.returncode)
        path.write_text(json.dumps(records))
        print("%s image pull %d/%d: %s" % (role, attempt, attempts, outcome), flush=True)
        if outcome not in {"http_5xx", "transport"} or attempt == attempts:
            return result.returncode
        time.sleep(attempt * 10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("role", choices=["fixture", "reaper"])
    parser.add_argument("engine", choices=["docker"])
    parser.add_argument("operation", choices=["pull"])
    parser.add_argument("image")
    parser.add_argument("--directory", required=True)
    args = parser.parse_args()
    command = [args.engine, args.operation, args.image]
    raise SystemExit(pull(command, args.role, 3 if args.role == "fixture" else 5, args.directory))

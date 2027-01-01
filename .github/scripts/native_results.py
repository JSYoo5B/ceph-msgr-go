"""Check the downloaded results of one native job against its plan."""
import datetime
import json
from pathlib import Path
import sys


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate field in native results")
    return fields


def read(path, job, *, allow_failures=False):
    data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_fields)
    if not isinstance(data, dict) or any(data.get(key) != value for key, value in job.items()):
        raise ValueError(f"{path} does not match the planned job {job['title']}")
    cases = data.get("cases")
    results = data.get("results")
    if not isinstance(cases, list) or not cases or not all(isinstance(name, str) and name for name in cases):
        raise ValueError(f"{path} has no valid case list")
    if not isinstance(results, dict) or len(results) != len(cases) or set(results) != set(cases):
        raise ValueError(f"{path} must have exactly one result for each planned case")
    try:
        datetime.datetime.strptime(data.get("finished", ""), "%Y-%m-%dT%H:%M:%SZ")
    except (TypeError, ValueError) as error:
        raise ValueError(f"{path} has no valid finish time") from error
    accepted = ("pass", "fail") if allow_failures else ("pass",)
    for name, row in results.items():
        if not isinstance(row, dict) or row.get("result") not in accepted:
            raise ValueError(f"{path} has no acceptable result for {name}")
        if set(row) != {"seconds", "result"} or type(row["seconds"]) is not int or row["seconds"] < 0:
            raise ValueError(f"{path} has no valid duration for {name}")
    return data


if __name__ == "__main__":
    try:
        read(Path(sys.argv[2]), json.loads(sys.argv[1]))
    except (OSError, ValueError) as error:
        sys.exit(str(error))

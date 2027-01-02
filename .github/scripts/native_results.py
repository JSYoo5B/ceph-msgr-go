"""Check the downloaded results of one native job against its plan."""
import datetime
import hashlib
import json
from pathlib import Path
import sys
import zipfile


def unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("duplicate field in native results")
    return fields


def check_archive(directory, job, digest):
    """Verify the uploaded bytes and read the report without unpacking diagnostics."""
    files = list(directory.iterdir())
    if len(files) != 1 or not files[0].is_file():
        raise ValueError("expected one native result archive")
    with files[0].open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
            raise ValueError("native result archive differs from upload digest")
    with zipfile.ZipFile(files[0]) as archive:
        if archive.namelist().count("results.json") != 1 or archive.testzip() is not None:
            raise ValueError("invalid native result archive")
        read(zipfile.Path(archive, "results.json"), job)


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
        check_archive(Path(sys.argv[2]), json.loads(sys.argv[1]), sys.argv[3])
    except (OSError, ValueError, zipfile.BadZipFile) as error:
        sys.exit(str(error))

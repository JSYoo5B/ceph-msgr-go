"""Inspect one saved ceph-diagnostics ZIP or directory without extracting it."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PureWindowsPath
import re
import stat
import zipfile
import zlib

PREFIX = "ceph-diagnostics/"
REPORTS = {PREFIX + name for name in ("provider-diagnostics.json", "crash-metadata.json")}
CLEANUP = PREFIX + "cleanup-inventory.json"
MANIFEST = PREFIX + "fixture-manifest.json"
METADATA = REPORTS | {CLEANUP, MANIFEST}
READ_ERRORS = (OSError, EOFError, RuntimeError, zipfile.BadZipFile, zlib.error)


def safe(name):
    return (isinstance(name, str) and not PureWindowsPath(name).drive
            and "\\" not in name and "\0" not in name
            and all(part not in ("", ".", "..") for part in name.split("/")))


def unique(pairs):
    data = {}
    for key, value in pairs:
        if key in data:
            raise ValueError("duplicate JSON field")
        data[key] = value
    return data


def metadata(data):
    value = json.loads(data, object_pairs_hook=unique)
    if not isinstance(value, dict) or not value:
        raise ValueError("expected nonempty JSON object")
    return value


def directory_files(root, unreadable):
    def failed(error):
        unreadable.add(Path(error.filename).relative_to(root).as_posix())

    for parent, dirs, files in os.walk(root, onerror=failed):
        for item in dirs[:] + files:
            path = Path(parent) / item
            name = path.relative_to(root).as_posix()
            try:
                mode = path.lstat().st_mode
            except OSError:
                unreadable.add(name)
                if item in dirs:
                    dirs.remove(item)
                continue
            if not safe(name) or not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                raise ValueError("unsafe directory entry")
            if stat.S_ISREG(mode):
                yield name, lambda file=path: file.open("rb")


def zip_files(archive):
    seen = set()
    for info in archive.infolist():
        directory = info.is_dir()
        name = info.orig_filename.removesuffix("/")
        kind = stat.S_IFMT(info.external_attr >> 16)
        if (not safe(name) or name in seen or info.orig_filename != info.filename
                or kind not in (0, stat.S_IFDIR if directory else stat.S_IFREG)):
            raise ValueError("unsafe or duplicate ZIP entry")
        seen.add(name)
        if not directory:
            yield name, lambda member=info: archive.open(member)


def inspect_files(files, expected, unreadable):
    present, mismatched, reports, invalid = set(), set(), {}, set()
    for name, opener in files:
        present.add(name)
        try:
            with opener() as stream:
                digest = hashlib.sha256()
                data = bytearray()
                for chunk in iter(lambda: stream.read(65536), b""):
                    digest.update(chunk)
                    if name in METADATA:
                        data.extend(chunk)
        except (*READ_ERRORS, ValueError):
            unreadable.add(name)
            continue
        if expected is not None and name in expected and digest.hexdigest() != expected[name]:
            mismatched.add(name)
            continue
        if name in METADATA and (expected is None or name in expected):
            try:
                reports[name] = metadata(data)
            except (ValueError, RecursionError):
                invalid.add(name)
    return present, mismatched, reports, invalid


def audit(path, expected=None, result=None):
    if expected is not None and (not isinstance(expected, dict) or not expected or any(
            not safe(k) or not isinstance(v, str) or not re.fullmatch("[a-f0-9]{64}", v)
            for k, v in expected.items())):
        raise ValueError("invalid diagnostics hash list")
    unreadable = set()
    if path.is_symlink():
        raise ValueError("refusing symlink root")
    try:
        if path.is_dir():
            contents = inspect_files(directory_files(path, unreadable), expected, unreadable)
        elif path.is_file():
            with zipfile.ZipFile(path) as archive:
                contents = inspect_files(zip_files(archive), expected, unreadable)
        else:
            raise OSError("expected a directory or regular file")
    except READ_ERRORS:
        unreadable.add(".")
        contents = set(), set(), {}, set()
    present, mismatched, reports, invalid = contents
    missing = unexpected = None
    integrity = "unknown"
    if expected is not None and "." not in unreadable:
        missing = sorted(expected.keys() - present - unreadable)
        unexpected = sorted(present - expected.keys())
        integrity = "different" if missing or unexpected or mismatched else "matched"
    if unreadable:
        integrity = "unreadable"

    flags = [reports.get(name, {}).get("complete") for name in REPORTS]
    producer = "unknown"
    if any(value is False for value in flags):
        producer = "partial"
    elif all(value is True for value in flags):
        producer = "complete"

    result = result or {}
    cleanup = reports.get(CLEANUP, {}).get("verdict")
    test = result.get("test_result")
    return dict(integrity=integrity, entries=sorted(present), missing=missing, unexpected=unexpected,
                unreadable=sorted(unreadable), invalid_metadata=sorted(invalid),
                digest_mismatch=sorted(mismatched),
                producer=producer, cleanup=cleanup if cleanup in ("verified", "leaked", "inconclusive") else "unknown",
                result_cleanup=result.get("native_cleanup") if result.get("native_cleanup") in (
                    "verified", "leaked", "inconclusive") else "unknown",
                test_result=test if test in ("passed", "failed", "skipped", "cancelled") else "unknown")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("bundle", type=Path)
    parser.add_argument("--hashes", type=Path, help="separate diagnostics-hashes.json from before upload")
    parser.add_argument("--result", type=Path, help="separate scenario result.json for the same job")
    args = parser.parse_args()
    try:
        hashes = metadata(args.hashes.read_bytes()) if args.hashes else None
        result = metadata(args.result.read_bytes()) if args.result else None
        print(json.dumps(audit(args.bundle, hashes, result), indent=2))
    except (ValueError, OSError, RecursionError) as error:
        parser.error(str(error))

#!/usr/bin/env python3
"""The Ceph releases that the native tools build from and run on.

ceph_releases.json names one patch of every supported release, with its commit
and image. The native encoders and the C++ clients are built from these. A
fixture can run any other patch of a supported release; it writes the one it
runs to ceph-release.json, beside its copy of this file and of the oracles.

  native_env.py image      print the image of the reference release
"""
import json
from pathlib import Path
import re
import sys

# One patch per supported release. This file is the only definition; it is read from this module's own directory, so every
# copy of this module travels with its copy of the file.
RELEASES_FILE = "ceph_releases.json"
RELEASE_FIELDS = {"number", "version", "commit", "image"}


def load_releases(path):
    """(reference family, {family: release}) of a definition file."""
    document = json.loads(Path(path).read_text(encoding="utf-8"))
    problems = release_problems(document)
    if problems:
        raise ValueError("; ".join(problems))
    return document["reference"], {name: dict(entry, family=name) for name, entry in document["releases"].items()}


def release_problems(document):
    """Why a definition is not one consistent pin per family."""
    if not isinstance(document, dict) or set(document) != {"reference", "releases"} or not isinstance(document["releases"], dict):
        return ["the release definition has reference and releases"]
    problems = []
    if not isinstance(document["reference"], str) or document["reference"] not in document["releases"]:
        problems.append("the reference family %r is not declared" % document["reference"])
    for name, entry in document["releases"].items():
        if not re.fullmatch(r"[a-z]{1,32}", name) or not isinstance(entry, dict) or set(entry) != RELEASE_FIELDS:
            problems.append("release %r has not exactly the fields %s" % (name, ", ".join(sorted(RELEASE_FIELDS))))
            continue
        if type(entry["number"]) is not int or not 1 <= entry["number"] <= 255 or not re.fullmatch(r"%s\.2\.(0|[1-9][0-9]*)" % entry["number"], str(entry["version"])):
            problems.append("%s: version %r is not a stable patch of release %r" % (name, entry["version"], entry["number"]))
        if not isinstance(entry["commit"], str) or not re.fullmatch(r"[0-9a-f]{40}", entry["commit"]):
            problems.append("%s: commit %r is not a full SHA" % (name, entry["commit"]))
        if not re.fullmatch(r"quay\.io/ceph/ceph:v%s@sha256:[0-9a-f]{64}" % re.escape(str(entry["version"])), str(entry["image"])):
            problems.append("%s: image %r is not version %s by digest" % (name, entry["image"], entry["version"]))
    for field in ("number", "commit", "image"):
        values = [str(entry[field]).split("@")[-1] for entry in document["releases"].values() if isinstance(entry, dict) and field in entry]
        if len(values) != len(set(values)):
            problems.append("two families share one %s" % field)
    return problems


REFERENCE, RELEASES = load_releases(Path(__file__).with_name(RELEASES_FILE))
COMMIT = RELEASES[REFERENCE]["commit"]
IMAGE = RELEASES[REFERENCE]["image"]
REFERENCE_VERSION = RELEASES[REFERENCE]["version"]


def selected_release(out):
    """The release a fixture runs: a declared patch as it is declared, or
    another patch of a supported release."""
    pin = json.loads((Path(out) / "ceph-release.json").read_text())
    return checked_release(pin)


def observed_release(role, out=None):
    """Read an observed, unambiguous role. Offline parsers use their test pin."""
    directory = Path(out) if out is not None else Path(__file__).parent
    if out is None and not (directory / "ceph-release.json").exists():
        return ORACLE_RELEASE
    report = json.loads((directory / "daemon-releases.json").read_text())
    if role == "oracle":
        return checked_release(report["oracle"])
    peers = [checked_release(pin) for name, pin in report["daemons"].items()
             if name == role or name.startswith(role + ".")]
    if not peers or any(pin != peers[0] for pin in peers):
        raise ValueError("missing or ambiguous daemon release for " + role)
    return peers[0]


def checked_release(pin):
    declared = RELEASES.get(pin.get("family")) if isinstance(pin, dict) else None
    if (declared is None or pin.keys() != declared.keys() or pin["number"] != declared["number"]
            or not names_release(pin, pin["version"], pin["family"])
            or not isinstance(pin["commit"], str) or not re.fullmatch(r"[0-9a-f]{40}", pin["commit"])
            or not isinstance(pin["image"], str) or not pin["image"]
            or pin["image"] == declared["image"] and pin != declared):
        raise ValueError("ceph-release.json names no supported Ceph release")
    return pin


def daemon_version(pin):
    return "ceph version {version} ({commit}) {family} (stable)".format(**pin)


def reports_release(version, pin):
    """Whether a daemon's version line names exactly this build. Some
    patches, such as 20.2.4, add the build type: ``(stable - RelWithDebInfo)``."""
    return bool(re.fullmatch(re.escape("ceph version {version} ({commit}) {family} ".format(**pin))
                             + r"\(\w+(?: - \w+)?\)", version.strip()))


REFERENCE_DAEMON = daemon_version(RELEASES[REFERENCE])


def run_release(out, version=None):
    """Validate both daemon version and source before emitting a receipt."""
    pin = selected_release(out)
    if version is None:
        version = (Path(out) / "daemon-version").read_text()
    if len(version) > 512 or not reports_release(version, pin):
        raise ValueError("daemon version differs from the selected Ceph release")
    return pin


def names_release(pin, version, name):
    """Whether a version and a release name, as a daemon reports them, are of this release."""
    return (name == pin["family"] and isinstance(version, str)
            and bool(re.fullmatch(r"%d\.2\.[0-9]+(?:[-+][A-Za-z0-9.-]+)?" % pin["number"], version)))


# The fixture stages this file beside its release before it runs any oracle.
# Anything else uses the reference release.
ORACLE_RELEASE = (selected_release(Path(__file__).parent) if Path(__file__).with_name("ceph-release.json").exists()
                  else RELEASES[REFERENCE])


if __name__ == "__main__":
    if sys.argv[1:] != ["image"]:
        sys.exit(__doc__)
    print(IMAGE)

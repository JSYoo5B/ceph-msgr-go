#!/usr/bin/env python3
"""Refuse a native job whose tested revision pins another Ceph build.

A controller takes the daemon image from its own release definitions
(native_env.py). The fixture and its oracles use the tested revision's. A run
on two different pins proves nothing about either, so the planner refuses it
before dispatch (scenario_plan.py --revision) and the native workflow repeats
the check in every job before it pulls an image:

  MATRIX_JSON='<the job's matrix>' release_pins.py

compares the definitions of the working directory, the tested checkout, with
those beside this module and exits 1 with the difference.
"""
import json
import os
from pathlib import Path
import sys

import native_env

# The definition the tools read and the fixture's embedded copy of it.
TESTED_DEFINITIONS = ("tools/" + native_env.RELEASES_FILE, "integration/fixture/" + native_env.RELEASES_FILE)


def problem(params, read):
    """Why a revision cannot run this row or job on the image chosen here, or
    None. read(path) returns the revision's text of a definition and raises
    OSError when it has none."""
    pin = native_env.release(params)
    for path in TESTED_DEFINITIONS:
        try:
            document = json.loads(read(path))
            errors = native_env.release_problems(document)
        except OSError:
            return "the tested revision has no %s; merge the default branch" % path
        except ValueError as error:
            errors = [str(error)]
        if errors:
            return "%s of the tested revision is unusable: %s" % (path, "; ".join(errors))
        if native_env.RELEASE_PARAM not in params and document["reference"] != native_env.REFERENCE:
            return "%s of the tested revision has reference %s, this controller %s" % (
                path, document["reference"], native_env.REFERENCE)
        tested = document["releases"].get(pin["family"])
        if tested is None or dict(tested, family=pin["family"]) != pin:
            return "%s of the tested revision pins %s, this controller runs %s" % (
                path, "%(image)s at %(commit)s" % tested if tested else "no " + pin["family"],
                "%(image)s at %(commit)s" % pin)
    return None


def main():
    found = problem(json.loads(os.environ["MATRIX_JSON"]), lambda path: Path(path).read_text(encoding="utf-8"))
    if found:
        print("::error::" + found)
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())

"""Compact display names for one native scenario batch."""
import json
import os


def label(scenario):
    # Generated IDs put the distinguishing test after the fixture options.
    profile, _, test = scenario.partition(".t-")
    group = profile.partition(".")[0]
    if test:
        if group in ("osd-cache-pools", "mgr-service"):
            return group + " " + test.removeprefix(group.replace("-", ""))
        if test.startswith("suite-"):
            return group + " " + test
        return test
    part = profile.partition(".suite-part-")[2]
    if part:
        return group + " " + part
    return profile


def batch_names(scenarios):
    """Use the artifact index to distinguish profiles of the same test."""
    return {sid: "%d %s" % (index, label(sid)) for index, sid in enumerate(scenarios)}


if __name__ == "__main__":
    names = batch_names(json.loads(os.environ["DEMAND"]))
    print("names=" + json.dumps(names, separators=(",", ":")))

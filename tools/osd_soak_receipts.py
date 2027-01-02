#!/usr/bin/env python3
"""Validate workload-specific immutable soak receipts, never a common bundle.

The requested revision/image/duration are caller expectations. Native image
identity and the fixture manifest remain independently attributed observations.
Only closed workload filenames and the fixed fixture manifest are read.

The expected parent set (steady, failover or the pair) comes from the caller,
never from the receipts. For each parent, verify requires the started, setup,
four worker, workload, monitor and cleanup receipts, and for failover every
fault and recovery stage with offsets inside the recorded monotonic interval;
each worker receipt must match full expected and native bytes, xattrs, lengths
and digests; no original submission may remain unresolved; every owned object
must be removed or natively absent; fixture termination must be recorded.
Receipt hashes are emitted only after every check passes.

The monitor receipt (integration/osd_soak_monitor_test.go) must show, for each
of the four worker clients, at least one observed renewal of both its AUTH and
its OSD ticket, no sample with an expired or lost ticket, no renewal received
after the ticket it replaced had expired, and observations at most
TICKET_GAP_LIMIT_NS apart; and resource samples covering the workload with
gaps of at most SAMPLE_GAP_LIMIT_NS, at least half of the planned ones with the
native per-OSD usage, every OSD below the utilization limit and the host above
its memory and disk floors. Those limits are this validator's own constants,
compared with, never taken from, the receipt.

Bounds follow the configured duration, never a receipt: a failover cycle
starts at least FAULT_CYCLE_NS after the previous one (15 s wait, 12 s down),
so a workload has at most duration // FAULT_CYCLE_NS + 1 cycles, and the
receipt entries are bounded by the stage receipts plus three per cycle.
"""
import native_env
import argparse
import base64
import hashlib
import json
import re
from pathlib import Path

TESTS = {"steady": "TestCephOSDSoakIntegration",
         "failover": "TestCephOSDSoakFailoverIntegration"}
NAME = re.compile(r"osd-soak-v1-(fixture-termination|(steady|failover)-(started|setup|workload|monitor|cleanup|recovery-clean|worker-[0-3]|fault-[0-9]{3}-(kill|restart|clean)))\.json")
# The failover's fixed fault timing (TestCephOSDSoakFailoverIntegration): a
# cycle waits 15 s, kills its victim and restarts it 12 s later.
FAULT_CYCLE_NS = 27_000_000_000
# Stage receipts of one workload: started, setup, workload, monitor, cleanup,
# recovery-clean and four workers; plus the fixture termination.
STAGE_RECEIPTS = 10
# The monitor's fixed sampling and capacity limits (osd_soak_monitor_test.go).
SAMPLE_INTERVAL_NS = 30_000_000_000
TICKET_INTERVAL_NS = 1_000_000_000
# The longest admitted interval between two resource samples, and between
# two ticket observations of one worker, each stamped when actually read.
SAMPLE_GAP_LIMIT_NS = 2 * SAMPLE_INTERVAL_NS
TICKET_GAP_LIMIT_NS = 3 * TICKET_INTERVAL_NS
OSD_UTILIZATION_LIMIT = 70.0
HOST_MEMORY_FLOOR = 512 << 20
HOST_DISK_FLOOR = 2 << 30
OSD_IDS = {0, 1, 2}


def max_faults(duration_ns):
    """The most failover cycles a workload of this configured duration starts."""
    return duration_ns // FAULT_CYCLE_NS + 1


def receipt_limit(duration_ns, labels):
    """The most receipt entries one fixture of these workloads writes."""
    return 1 + STAGE_RECEIPTS * len(labels) + (3 * max_faults(duration_ns) if "failover" in labels else 0)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate_receipt_names(names, limit):
    """Check the closed filename vocabulary before touching receipt contents.

    Keep this boundary independent of filesystem filename restrictions so a
    platform cannot silently narrow which malformed names are rejected.
    """
    for index, name in enumerate(names):
        require(NAME.fullmatch(name) is not None, "invalid workload receipt entry")
        require(index < limit, "too many workload receipts")


def count(value, minimum=0):
    return type(value) is int and value >= minimum


def validate_monitor(monitor, run, duration_ns, label):
    """The monitor's renewal and resource oracle for one workload."""
    require(monitor.get("problems") == [] and monitor.get("capacity_verdict") == "", "monitor reported a problem: " + label)
    require(monitor.get("sample_interval_ns") == SAMPLE_INTERVAL_NS and monitor.get("ticket_interval_ns") == TICKET_INTERVAL_NS
            and monitor.get("sample_gap_limit_ns") == SAMPLE_GAP_LIMIT_NS and monitor.get("ticket_gap_limit_ns") == TICKET_GAP_LIMIT_NS
            and monitor.get("osd_utilization_limit") == OSD_UTILIZATION_LIMIT and monitor.get("host_memory_floor_bytes") == HOST_MEMORY_FLOOR
            and monitor.get("host_disk_floor_bytes") == HOST_DISK_FLOOR, "monitor limits differ: " + label)
    renewals = monitor.get("renewals")
    require(isinstance(renewals, list) and [r.get("worker") if isinstance(r, dict) else None for r in renewals] == [0, 1, 2, 3], "missing worker renewal records: " + label)
    for record in renewals:
        for ticket in ("auth", "osd"):
            k = record.get(ticket)
            require(isinstance(k, dict) and count(k.get("samples"), 1) and count(k.get("renewals"), 1)
                    and k.get("expired_samples") == 0 and k.get("empty_samples") == 0 and k.get("lapses") == 0,
                    "no observed %s renewal or a lapsed ticket: %s worker %s" % (ticket, label, record.get("worker")))
            # Observations no further apart than the limit: the monitor read
            # tickets on its own schedule, not behind a slow native read.
            require(count(k.get("max_observation_gap_ns"), 1) and k["max_observation_gap_ns"] <= TICKET_GAP_LIMIT_NS,
                    "%s ticket observation gap: %s worker %s" % (ticket, label, record.get("worker")))
            require(count(k.get("regressions")) and k["regressions"] == 0 and type(k.get("min_margin_ns")) is int and k["min_margin_ns"] > 0
                    and count(k.get("max_renewal_gap_ns")), "invalid %s renewal record: %s" % (ticket, label))
    samples = monitor.get("samples")
    # The monitor samples from the workload's start until the workload
    # receipt, which records that time, plus once at each end.
    end = run["after_workload_start_ns"]
    require(isinstance(samples, list) and 2 <= len(samples) <= end // SAMPLE_INTERVAL_NS + 2, "missing or excessive resource samples: " + label)
    # Coverage: from the start, through the end of the workload, with no
    # gap longer than the limit between samples stamped when read.
    require(isinstance(samples[0], dict) and count(samples[0].get("after_workload_start_ns")) and samples[0]["after_workload_start_ns"] <= SAMPLE_GAP_LIMIT_NS,
            "resource samples start late: " + label)
    require(isinstance(samples[-1], dict) and count(samples[-1].get("after_workload_start_ns")) and samples[-1]["after_workload_start_ns"] >= run["actual_workload_ns"],
            "resource samples end before the workload: " + label)
    previous, native = samples[0]["after_workload_start_ns"], 0
    for sample in samples:
        require(isinstance(sample, dict) and count(sample.get("after_workload_start_ns")) and previous <= sample["after_workload_start_ns"] <= end
                and sample["after_workload_start_ns"] - previous <= SAMPLE_GAP_LIMIT_NS, "resource sample order or gap: " + label)
        require(count(sample.get("read_elapsed_ns")) and sample["read_elapsed_ns"] <= sample["after_workload_start_ns"], "missing resource read interval: " + label)
        previous = sample["after_workload_start_ns"]
        require(sample.get("host_error") == "" and count(sample.get("host_memory_available_bytes"), HOST_MEMORY_FLOOR)
                and count(sample.get("host_disk_free_bytes"), HOST_DISK_FLOOR) and count(sample.get("host_disk_total_bytes"), sample["host_disk_free_bytes"]),
                "host headroom below floor or unread: " + label)
        require(count(sample.get("goroutines"), 1) and count(sample.get("heap_bytes"), 1), "missing client process sample: " + label)
        if sample.get("native_error") != "":
            require(isinstance(sample.get("native_error"), str) and sample.get("osds") is None, "invalid native sample: " + label)
            continue
        osds = sample.get("osds")
        require(isinstance(osds, list) and sorted(o.get("id") for o in osds if isinstance(o, dict)) == sorted(OSD_IDS), "native sample lacks an OSD: " + label)
        for osd in osds:
            require(all(count(osd.get(field)) for field in ("kb", "kb_used", "kb_used_data", "kb_used_omap", "kb_used_meta", "kb_avail"))
                    and osd["kb"] > 0 and isinstance(osd.get("utilization"), (int, float)) and 0 <= osd["utilization"] < OSD_UTILIZATION_LIMIT,
                    "OSD usage at or above the capacity limit or unread: " + label)
        native += 1
    require(native * 2 >= duration_ns // SAMPLE_INTERVAL_NS and native >= 1, "too few native resource samples: " + label)


def unique_object(pairs):
    out = {}
    for key, value in pairs:
        require(key not in out, "duplicate JSON field: " + key)
        out[key] = value
    return out


def binary(value, label):
    # An empty buffer may marshal as null in an interrupted Go test. Its
    # declared length and digest still have to match, as does the native view.
    if value is None:
        return b""
    require(isinstance(value, str), label + ": expected base64 bytes")
    try:
        decoded = base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as error:
        raise ValueError(label + ": malformed base64") from error
    require(len(decoded) <= 128 << 10, label + ": bytes exceed workload bound")
    return decoded


def verify(directory, revision, image, duration_ns, labels=("steady", "failover")):
    require(re.fullmatch(r"[0-9a-f]{40}", revision) is not None, "expected revision must be a full SHA")
    require(duration_ns >= 30_000_000_000, "expected duration below admitted workload minimum")
    require(labels and len(set(labels)) == len(labels) and all(label in TESTS for label in labels), "invalid expected workload selection")
    labels = list(labels)
    files = {}
    paths = sorted(directory.glob("osd-soak-v1-*"))
    validate_receipt_names((path.name for path in paths), receipt_limit(duration_ns, labels))
    for path in paths:
        require(not path.is_symlink() and path.is_file(), "invalid workload receipt entry")
        files[path.name] = path
    hashes = {}

    def read(name, label=None, kind=None):
        path = directory / name
        require(path.is_file() and not path.is_symlink(), "missing receipt: " + name)
        with path.open("rb") as stream:
            raw = stream.read((512 << 10) + 1)
        require(len(raw) <= 512 << 10, "oversized receipt: " + name)
        value = json.loads(raw, object_pairs_hook=unique_object)
        hashes[name] = hashlib.sha256(raw).hexdigest()
        if name.startswith("osd-soak-v1-"):
            require(value.get("schema_version") == 1, "wrong receipt version: " + name)
        if label:
            require(value.get("test") == TESTS[label], "wrong test identity: " + name)
        if kind:
            require(value.get("kind") == kind, "wrong stage identity: " + name)
        return value

    source = native_env.selected_release(directory)["commit"]
    manifest = read("fixture-manifest.json")
    manifest_hash = hashes["fixture-manifest.json"]
    end = read("osd-soak-v1-fixture-termination.json", kind="fixture_termination")
    require(end.get("configured_source_sha") == revision, "wrong tested revision")
    require(end.get("configured_image") == image and manifest.get("image") == image, "wrong image reference")
    require(end.get("fixture_manifest_sha256") == manifest_hash, "fixture manifest hash mismatch")
    require(bool(end.get("observed_image_id")) and end.get("observed_image_id") == manifest.get("image_id"), "missing or wrong observed image identity")
    require(end.get("architecture") in {"amd64", "arm64"} and end.get("architecture") == manifest.get("architecture"), "missing or wrong image architecture")
    require(end.get("configured_duration_ns") == duration_ns, "wrong configured duration")
    require(end.get("status") == "passed" and end.get("suite_exit_success") is True, "native suite did not succeed")
    require(end.get("termination_succeeded") is True, "missing successful fixture termination")
    require(end.get("termination_elapsed_ns", 0) > 0, "missing fixture termination interval")
    require(end.get("expected_tests") == labels, "wrong expected workload selection")
    seen = set()
    for label in labels:
        prefix = "osd-soak-v1-" + label + "-"
        started = read(prefix + "started.json", label, "started")
        require(started.get("configured_source_sha") == revision, "wrong started revision: " + label)
        require(started.get("configured_duration_ns") == duration_ns, "wrong started duration: " + label)
        require(started.get("fixture_manifest_sha256") == manifest_hash, "started manifest mismatch: " + label)
        setup = read(prefix + "setup.json", label, "setup")
        require(setup.get("elapsed_ns", 0) > 0, "missing setup interval: " + label)
        owned = setup.get("owned_objects")
        require(isinstance(owned, list) and len(owned) == 5 and all(isinstance(n, str) and n for n in owned), "missing complete owned set: " + label)
        require(len(set(owned)) == len(owned), "duplicate setup ownership: " + label)
        run = read(prefix + "workload.json", label, "workload")
        require(run.get("status") == "passed" and not run.get("first_error"), "workload failed: " + label)
        require(run.get("configured_duration_ns") == duration_ns, "workload duration configuration mismatch: " + label)
        require(type(run.get("actual_workload_ns")) is int and run["actual_workload_ns"] >= duration_ns, "shortened or missing monotonic workload: " + label)
        require(type(run.get("test_elapsed_ns")) is int and run["test_elapsed_ns"] >= run["actual_workload_ns"], "missing total test interval: " + label)
        interval = run.get("after_workload_start_ns")
        require(type(interval) is int and run["actual_workload_ns"] <= interval <= run["test_elapsed_ns"], "invalid workload-relative test interval: " + label)
        require(run.get("unresolved_outcomes") == [], "unresolved mutation outcomes: " + label)
        counters = run.get("counters", {})
        # Every successful run has complete counters, even when some are zero.
        required = {"appends", "reads", "unknowns", "resubmissions", "xattrs", "truncations"}
        required |= {"churns", "unsent"} if label == "steady" else {"faults", "replacements", "resent"}
        require(required <= set(counters), "missing workload counters: " + label)
        require(counters.get("appends", 0) >= 100 and counters.get("reads", 0) >= 10, "insufficient workload counters: " + label)
        require(all(type(v) is int and v >= 0 for v in counters.values()), "invalid workload counters: " + label)
        if label == "steady":
            require(counters.get("churns", 0) >= 10, "missing connection churn")
            require(counters["unknowns"] and counters["resubmissions"], "missing unknown append or resubmission")
        else:
            require(counters["unknowns"] or counters["resent"] or counters["replacements"], "missing failover exercise")
        validate_monitor(read(prefix + "monitor.json", label, "monitor"), run, duration_ns, label)
        cleanup = read(prefix + "cleanup.json", label, "cleanup")
        require(cleanup.get("removed") is True and cleanup.get("elapsed_ns", 0) > 0, "missing owned-object cleanup: " + label)
        entries = cleanup.get("objects")
        require(isinstance(entries, list), "missing native cleanup entries: " + label)
        removed = {}
        for entry in entries:
            require(isinstance(entry, dict) and entry.get("object") in owned, "unknown cleanup object: " + label)
            name, code = entry["object"], entry.get("code")
            require(name not in removed, "duplicate cleanup object: " + label)
            require(type(code) is int and code in {0, -2}, "native cleanup failed: " + label)
            removed[name] = code
        require(set(removed) == set(owned), "incomplete native cleanup coverage: " + label)
        objects = set()
        for worker in range(4):
            name = prefix + f"worker-{worker}.json"
            observation = read(name, label, f"worker-{worker}")
            require(observation.get("worker") == worker, "duplicate or wrong worker identity: " + name)
            require(observation.get("native_observation_elapsed_ns", 0) > 0, "missing native observation interval: " + name)
            require(observation.get("object") and observation["object"] not in objects, "duplicate object within workload: " + name)
            require(observation["object"] == owned[worker + 1], "wrong worker object binding: " + name)
            objects.add(observation["object"])
            require(observation["object"] in removed and removed[observation["object"]] in {0, -2}, "worker object lacks native cleanup verdict: " + name)
            require(observation.get("matched") is True and observation.get("independent_native_c_api") is True, "missing native match: " + name)
            require(observation.get("native_source_commit") == source and source in observation.get("native_daemon_version", ""), "wrong native source: " + name)
            expected = binary(observation.get("expected_data"), name)
            native = observation.get("native", {})
            require("expected_data" in observation and "data" in native, "truncated observation fields: " + name)
            actual = binary(native.get("data"), name)
            for field, data in [("expected", expected), ("native", actual)]:
                require(observation.get(field + "_length") == len(data) and observation.get(field + "_sha256") == hashlib.sha256(data).hexdigest(), "truncated or corrupt observation: " + name)
            require(native.get("code") == 0 and native.get("version", 0) > 0 and expected == actual, "native bytes/version mismatch: " + name)
            require(type(native.get("seconds")) is int and 0 <= native["seconds"] <= 0xFFFFFFFF, "missing or invalid native mtime seconds: " + name)
            require(type(native.get("nanos")) is int and 0 <= native["nanos"] < 1_000_000_000, "missing or invalid native mtime nanos: " + name)
            attrs = {binary(a["name"], name): binary(a["value"], name) for a in native.get("attributes", [])}
            require(isinstance(observation.get("expected_xattr"), str) and attrs.get(b"soak") == observation["expected_xattr"].encode(), "native xattr mismatch: " + name)
            seen.add((label, worker))
        if label == "failover":
            faults = counters.get("faults", 0)
            require(type(faults) is int and 1 <= faults <= max_faults(duration_ns), "missing or excessive fault cycles")
            require(read(prefix + "recovery-clean.json", label, "recovery-clean").get("passed") is True, "missing final clean-PG recovery")
            previous = 0
            for fault in range(1, faults + 1):
                victims = set()
                for phase in ["kill", "restart", "clean"]:
                    kind = f"fault-{fault:03d}-{phase}"
                    record = read(prefix + kind + ".json", label, kind)
                    require(record.get("passed") is True and record.get("elapsed_ns", 0) > 0, "failed or missing fault phase: " + kind)
                    when = record.get("after_workload_start_ns")
                    require(type(when) is int and 0 <= when <= interval, "fault outside recorded test interval: " + kind)
                    require(phase != "kill" or when <= run["actual_workload_ns"], "fault kill outside active workload: " + kind)
                    require(type(record.get("elapsed_ns")) is int and 0 < record["elapsed_ns"] <= when, "invalid fault phase interval: " + kind)
                    require(when >= previous, "fault phase order differs: " + kind)
                    previous = when
                    victims.add(record.get("victim"))
                require(len(victims) == 1 and next(iter(victims)) in {"0", "1", "2"}, "fault victim changed within cycle")
    require(len(seen) == 4 * len(labels), "missing final observations")
    require(set(files) == {name for name in hashes if name.startswith("osd-soak-v1-")}, "unexpected or duplicate workload receipt")
    return {"schema_version": 1, "status": "passed", "observations": len(seen), "configured_duration_ns": duration_ns, "tested_revision": revision, "receipt_sha256": hashes}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["verify"])
    parser.add_argument("--directory", type=Path, required=True)
    parser.add_argument("--revision", required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--duration-ns", type=int, required=True)
    parser.add_argument("--test", dest="tests", choices=TESTS, action="append", help="externally expected admitted workload; defaults to the pair")
    args = parser.parse_args()
    try:
        print(json.dumps(verify(args.directory, args.revision, args.image, args.duration_ns, args.tests or tuple(TESTS)), sort_keys=True))
    except OSError as error:
        print("soak evidence missing or unreadable: errno=" + str(error.errno))
        return 1
    except (ValueError, TypeError, KeyError) as error:
        print("soak evidence missing or invalid: " + str(error))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

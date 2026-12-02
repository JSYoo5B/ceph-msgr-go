"""Successful-evidence family of the OSD soak rows.

Every matrix with an osd_soak value claims this family, so an unadmitted soak
row fails closed in the collector instead of skipping retention. It admits
exactly three profiles: the four-minute pair (both workloads on one fixture,
the fixture's own selection) and the two 60-minute rows, each one workload
selected by its exact test on a fixture of its own. The bundle retains
soak.json (per workload timing, counters, worker observations, fault phases,
ticket renewals and resource samples), cleanup.json, and receipts.json, the
size and hash of every raw receipt. Raw receipts are
validated with osd_soak_receipts.py imported from this module's own
directory, which the workflow fills from the trusted controller; the tested
checkout's copy is never used. The expected workloads and duration of each
profile, the revision and the image are fixed here, never taken from a
receipt. Raw receipts can exceed
the bundle limit, so the bundle keeps a projection plus hashes: a reader can
match a raw receipt obtained elsewhere against them but cannot recompute the
native byte or xattr comparison, and retained times are the validator's
accepted values, not re-measured ones.
"""
import hashlib
from pathlib import Path

import native_evidence as evidence
from native_evidence import digest, integer, keys, need

KIND = "native-soak-success"
# The four-minute pair: the fixture's own selection runs both workloads.
SCENARIO = "osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.osd-soak-4m"
SELECTOR = "^TestCephOSDSoak(Failover)?Integration$"
DURATION_NS = 240_000_000_000
LABELS = ("steady", "failover")
TESTS = {"steady": "TestCephOSDSoakIntegration", "failover": "TestCephOSDSoakFailoverIntegration"}
FILES = {"tests.json", "soak.json", "cleanup.json", "receipts.json", "runtime.json"}
RECEIPT_LIMIT = 512 << 10
COUNTERS = {"steady": {"appends", "reads", "unknowns", "resubmissions", "xattrs", "truncations", "churns", "unsent"},
            "failover": {"appends", "reads", "unknowns", "resubmissions", "xattrs", "truncations", "faults", "replacements", "resent"}}
COMMON = dict(evidence.DEFAULTS, key="aes256k", service="aes256k", family="4", osd="1", osd_store="bluestore", osd_replicas="3")
PROFILE = dict(COMMON, osd_soak="4m")
# The 60-minute rows, one workload each (scenario_plan.py LONG_ROW_MINUTES).
LONG_DURATION_NS = 3_600_000_000_000
LONG = {label: dict(COMMON, osd_soak="60m", test_run="^%s$" % TESTS[label]) for label in LABELS}
LONG_SCENARIOS = {"steady": "osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.osd-soak-60m.t-osdsoak",
                  "failover": "osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.osd-soak-60m.t-osdsoakfailover"}
PROFILES = [PROFILE, LONG["steady"], LONG["failover"]]
CAPABILITIES = ""
RENEWAL_FIELDS = ("renewals", "min_margin_ns", "max_renewal_gap_ns", "max_observation_gap_ns")
RESOURCE_FIELDS = {"samples", "native_samples", "max_sample_gap_ns", "max_osd_utilization_centi", "osd_kb_used_first", "osd_kb_used_peak",
                   "osd_kb_used_last", "min_host_disk_free_bytes", "min_host_memory_available_bytes", "max_goroutines", "max_heap_bytes"}


def claims(matrix):
    return bool(matrix.get("osd_soak"))


def long_label(profile):
    """The workload of a 60-minute row, or None for the pair."""
    return next((label for label, item in LONG.items() if item == profile), None)


def labels(profile):
    label = long_label(profile)
    return (label,) if label else LABELS


def duration_ns(profile):
    return LONG_DURATION_NS if long_label(profile) else DURATION_NS


def scenario_id(profile):
    label = long_label(profile)
    return LONG_SCENARIOS[label] if label else SCENARIO


def selector(profile):
    label = long_label(profile)
    return LONG[label]["test_run"] if label else SELECTOR


def runtime_facts(raw, ctx):
    need(raw.get("mds_fresh") is False and raw.get("mds_cephfs_data") is False and raw.get("rbd_base") is False
         and raw.get("image") == ctx["configured_image"], "fixture-profile-mismatch")


def project(receipts, tests, ctx):
    soak, cleanup, inventory = soak_projection(receipts, ctx)
    retained = gate(evidence.document(tests, evidence.FILE_LIMIT))
    need(retained["selector"] == ("" if long_label(ctx["profile"]) is None else selector(ctx["profile"])), "required-test-not-passed")
    return {"tests.json": retained, "soak.json": soak, "cleanup.json": cleanup,
            "receipts.json": inventory, "runtime.json": evidence.runtime_projection(evidence.document(receipts / "fixture-manifest.json"), ctx)}


def validate(payloads, ctx):
    validate_tests(payloads["tests.json"], ctx["schema_version"], ctx["profile"])
    validate_soak(payloads["soak.json"], ctx)
    validate_cleanup(payloads["cleanup.json"], labels(ctx["profile"]))
    validate_receipts(payloads["receipts.json"], payloads["soak.json"], labels(ctx["profile"]))


def gate(value):
    """The result gate's record of a soak row.

    A 60-minute row selects its one parent explicitly, and the common
    single-test gate applies. The pair is the fixture's own selection, for
    which the job selects nothing, so pair_gate requires both parents."""
    selected = value.get("selector") if isinstance(value, dict) else None
    for label in LABELS:
        if selected == LONG[label]["test_run"]:
            return evidence.tests_projection(value, TESTS[label])
    return pair_gate(value)


def pair_gate(value):
    """The broad gate lists no expected tests for this row, so require both parents here.

    The fixture's announcement must name exactly both parents (in the order
    it announced them) as the whole selection, so the retained record shows
    that no other test was selected and left unreported.
    """
    keys(value, evidence.GATE_FIELDS)
    need(value["passed"] is True and value["selector"] == "" and value["expected"] == [] and value["problems"] == [], "required-test-not-passed")
    selected_tests(value["selected"])
    observed = value["observed"]
    need(isinstance(observed, list) and len(observed) == 2, "required-test-not-passed")
    for item in observed:
        keys(item, {"suite", "test", "result"})
    need(sorted((i["suite"], i["test"], i["result"]) for i in observed) ==
         sorted(("api", test, "PASS") for test in TESTS.values()), "required-test-not-passed")
    return {"selector": "", "fixture_selector": SELECTOR, "selected": value["selected"],
            "required": [{"suite": "api", "test": TESTS[label], "result": "PASS"} for label in LABELS], "passed": True}


def selected_tests(value):
    """An announced selection of exactly both parents, each once."""
    pairs = [["api", TESTS[label]] for label in LABELS]
    need(isinstance(value, list) and len(value) == len(pairs) and all(pair in value for pair in pairs), "required-test-not-passed")


def validate_tests(value, version, profile=PROFILE):
    """The retained record: version 1 predates the retained announced selection."""
    label = long_label(profile)
    if label:
        evidence.tests_projection(value, TESTS[label], version)
        return
    need(version in evidence.RETAINED_SCHEMA_VERSIONS, "schema-version")
    wanted = {"selector": "", "fixture_selector": SELECTOR, "passed": True,
              "required": [{"suite": "api", "test": TESTS[label], "result": "PASS"} for label in LABELS]}
    if version == 2:
        keys(value, set(wanted) | {"selected"})
        selected_tests(value["selected"])
        wanted["selected"] = value["selected"]
    keys(value, set(wanted))
    need(value == wanted, "required-test-not-passed")


def receipt_names(faults, workloads=LABELS):
    names = {"osd-soak-v1-fixture-termination.json"}
    for label in workloads:
        prefix = "osd-soak-v1-%s-" % label
        names |= {prefix + stage + ".json" for stage in ("started", "setup", "workload", "monitor", "cleanup")}
        names |= {prefix + "worker-%d.json" % worker for worker in range(4)}
    if "failover" in workloads:
        prefix = "osd-soak-v1-failover-"
        names.add(prefix + "recovery-clean.json")
        names |= {prefix + "fault-%03d-%s.json" % (cycle, phase) for cycle in range(1, faults + 1) for phase in ("kill", "restart", "clean")}
    return names


def trusted_soak_validator():
    try:
        import osd_soak_receipts as module
    except ImportError as error:
        raise evidence.EvidenceError("trusted-soak-validator-missing") from error
    # The workflow copies this module beside the collector before the tested
    # checkout exists; any other location would not be the trusted controller.
    need(Path(module.__file__).resolve().parent == Path(__file__).resolve().parent, "trusted-soak-validator-location")
    return module


def soak_projection(directory, ctx):
    directory = Path(directory)
    need(not directory.is_symlink() and directory.is_dir(), "unsafe-receipt-directory")
    validator = trusted_soak_validator()
    workloads, configured = labels(ctx["profile"]), duration_ns(ctx["profile"])
    try:
        result = validator.verify(directory, ctx["tested_sha"], ctx["configured_image"], configured, workloads)
    except (ValueError, TypeError, KeyError, OSError, RecursionError):
        raise evidence.EvidenceError("soak-receipts-invalid") from None
    hashes = result["receipt_sha256"]
    raw, files = {}, {}
    for name, expected in sorted(hashes.items()):
        data = evidence.read(directory / name, RECEIPT_LIMIT)
        need(hashlib.sha256(data).hexdigest() == expected, "receipt-hash-mismatch")
        files[name] = {"size": len(data), "sha256": expected}
        raw[name] = evidence.decode(data)
    projected, cleanups = {}, {}
    for label in workloads:
        prefix = "osd-soak-v1-%s-" % label
        setup, run, clean = raw[prefix + "setup.json"], raw[prefix + "workload.json"], raw[prefix + "cleanup.json"]
        owned = setup["owned_objects"]
        codes = {entry["object"]: entry["code"] for entry in clean["objects"]}
        workers = []
        for worker in range(4):
            item = raw[prefix + "worker-%d.json" % worker]
            native = item["native"]
            xattr = item["expected_xattr"].encode()
            workers.append({"worker": worker, "native_observation_elapsed_ns": item["native_observation_elapsed_ns"],
                            "version": native["version"], "mtime_seconds": native["seconds"], "mtime_nanos": native["nanos"],
                            "expected_length": item["expected_length"], "native_length": item["native_length"],
                            "data_sha256": item["native_sha256"], "xattr_length": len(xattr), "xattr_sha256": hashlib.sha256(xattr).hexdigest()})
        value = {"setup_elapsed_ns": setup["elapsed_ns"], "owned_object_count": len(owned),
                 "workload": {key: run[key] for key in ("actual_workload_ns", "after_workload_start_ns", "test_elapsed_ns")}
                 | {"counters": {key: run["counters"][key] for key in sorted(COUNTERS[label])}},
                 "workers": workers}
        if label == "failover":
            faults = []
            for cycle in range(1, run["counters"]["faults"] + 1):
                for phase in ("kill", "restart", "clean"):
                    item = raw[prefix + "fault-%03d-%s.json" % (cycle, phase)]
                    faults.append({"cycle": cycle, "phase": phase, "after_workload_start_ns": item["after_workload_start_ns"],
                                   "elapsed_ns": item["elapsed_ns"], "victim": int(item["victim"])})
            value["faults"] = faults
            value["recovery_clean"] = True
        value["renewal"], value["resources"] = monitor_projection(raw[prefix + "monitor.json"])
        projected[label] = value
        cleanups[label] = {"removed": True, "elapsed_ns": clean["elapsed_ns"], "codes": [codes[name] for name in owned]}
    end = raw["osd-soak-v1-fixture-termination.json"]
    soak = {"tested_revision": ctx["tested_sha"], "configured_duration_ns": configured, "observations": result["observations"], "workloads": projected}
    cleanup = {"fixture_termination": {"succeeded": True, "suite_exit_success": True, "elapsed_ns": end["termination_elapsed_ns"]}, "workloads": cleanups}
    receipts = {"fixture_manifest_sha256": hashes["fixture-manifest.json"], "files": files}
    validate_soak(soak, ctx)
    validate_cleanup(cleanup, workloads)
    validate_receipts(receipts, soak, workloads)
    return soak, cleanup, receipts


def monitor_projection(monitor):
    """Per-worker renewal counts and margins, and the extremes of the
    resource samples, from a monitor receipt the trusted validator accepted."""
    renewal = []
    for record in monitor["renewals"]:
        item = {"worker": record["worker"]}
        for ticket in ("auth", "osd"):
            item.update({"%s_%s" % (ticket, field): record[ticket][field] for field in RENEWAL_FIELDS})
        renewal.append(item)
    samples = monitor["samples"]
    native = [sample for sample in samples if sample["native_error"] == ""]

    def used(sample):
        return [next(osd["kb_used"] for osd in sample["osds"] if osd["id"] == osd_id) for osd_id in range(3)]
    times = [sample["after_workload_start_ns"] for sample in samples]
    resources = {"samples": len(samples), "native_samples": len(native), "max_sample_gap_ns": max(b - a for a, b in zip(times, times[1:])),
                 "max_osd_utilization_centi": max(round(osd["utilization"] * 100) for sample in native for osd in sample["osds"]),
                 "osd_kb_used_first": used(native[0]), "osd_kb_used_last": used(native[-1]),
                 "osd_kb_used_peak": [max(used(sample)[osd_id] for sample in native) for osd_id in range(3)],
                 "min_host_disk_free_bytes": min(sample["host_disk_free_bytes"] for sample in samples),
                 "min_host_memory_available_bytes": min(sample["host_memory_available_bytes"] for sample in samples),
                 "max_goroutines": max(sample["goroutines"] for sample in samples), "max_heap_bytes": max(sample["heap_bytes"] for sample in samples)}
    return renewal, resources


def validate_monitor(renewal, resources, duration):
    need(isinstance(renewal, list) and len(renewal) == 4, "renewal")
    for index, item in enumerate(renewal):
        keys(item, {"worker"} | {"%s_%s" % (ticket, field) for ticket in ("auth", "osd") for field in RENEWAL_FIELDS})
        need(item["worker"] == index, "renewal")
        for ticket in ("auth", "osd"):
            integer(item[ticket + "_renewals"], 1)
            integer(item[ticket + "_min_margin_ns"], 1)
            integer(item[ticket + "_max_renewal_gap_ns"])
            integer(item[ticket + "_max_observation_gap_ns"], 1)
            need(item[ticket + "_max_observation_gap_ns"] <= trusted_soak_validator().TICKET_GAP_LIMIT_NS, "renewal")
    keys(resources, RESOURCE_FIELDS)
    validator = trusted_soak_validator()
    integer(resources["samples"], 2)
    integer(resources["native_samples"], 1)
    need(resources["native_samples"] <= resources["samples"] and resources["native_samples"] * 2 >= duration // validator.SAMPLE_INTERVAL_NS, "resource-samples")
    integer(resources["max_sample_gap_ns"])
    need(resources["max_sample_gap_ns"] <= validator.SAMPLE_GAP_LIMIT_NS, "resource-samples")
    integer(resources["max_osd_utilization_centi"])
    need(resources["max_osd_utilization_centi"] < validator.OSD_UTILIZATION_LIMIT * 100, "resource-capacity")
    for field in ("osd_kb_used_first", "osd_kb_used_last", "osd_kb_used_peak"):
        need(isinstance(resources[field], list) and len(resources[field]) == 3, "resource-samples")
        for value in resources[field]:
            integer(value)
    need(all(peak >= max(first, last) for first, last, peak in zip(resources["osd_kb_used_first"], resources["osd_kb_used_last"], resources["osd_kb_used_peak"])), "resource-samples")
    integer(resources["min_host_disk_free_bytes"], validator.HOST_DISK_FLOOR)
    integer(resources["min_host_memory_available_bytes"], validator.HOST_MEMORY_FLOOR)
    integer(resources["max_goroutines"], 1)
    integer(resources["max_heap_bytes"], 1)


def validate_soak(value, ctx):
    workloads, duration = labels(ctx["profile"]), duration_ns(ctx["profile"])
    keys(value, {"tested_revision", "configured_duration_ns", "observations", "workloads"})
    need(value["tested_revision"] == ctx["tested_sha"] and value["configured_duration_ns"] == duration and value["observations"] == 4 * len(workloads), "soak-context")
    keys(value["workloads"], set(workloads))
    for label in workloads:
        item = value["workloads"][label]
        keys(item, {"setup_elapsed_ns", "owned_object_count", "workload", "workers", "renewal", "resources"}
             | ({"faults", "recovery_clean"} if label == "failover" else set()))
        validate_monitor(item["renewal"], item["resources"], duration)
        integer(item["setup_elapsed_ns"], 1)
        need(item["owned_object_count"] == 5, "owned-object-count")
        run = item["workload"]
        keys(run, {"actual_workload_ns", "after_workload_start_ns", "test_elapsed_ns", "counters"})
        for key in ("actual_workload_ns", "after_workload_start_ns", "test_elapsed_ns"):
            integer(run[key], 1)
        need(duration <= run["actual_workload_ns"] <= run["after_workload_start_ns"] <= run["test_elapsed_ns"], "workload-interval")
        keys(run["counters"], COUNTERS[label])
        for counter in run["counters"].values():
            integer(counter)
        need(run["counters"]["appends"] >= 100 and run["counters"]["reads"] >= 10 and (label != "steady" or run["counters"]["churns"] >= 10), "workload-counters")
        need(isinstance(item["workers"], list) and len(item["workers"]) == 4, "worker-count")
        for index, worker in enumerate(item["workers"]):
            keys(worker, {"worker", "native_observation_elapsed_ns", "version", "mtime_seconds", "mtime_nanos", "expected_length", "native_length",
                          "data_sha256", "xattr_length", "xattr_sha256"})
            need(worker["worker"] == index, "worker-identity")
            integer(worker["native_observation_elapsed_ns"], 1)
            integer(worker["version"], 1)
            need(type(worker["mtime_seconds"]) is int and 0 <= worker["mtime_seconds"] <= 0xFFFFFFFF, "native-mtime")
            need(type(worker["mtime_nanos"]) is int and 0 <= worker["mtime_nanos"] < 1_000_000_000, "native-mtime")
            integer(worker["xattr_length"])
            integer(worker["expected_length"])
            need(worker["expected_length"] == worker["native_length"] and worker["native_length"] <= 128 << 10, "worker-length")
            digest(worker["data_sha256"])
            digest(worker["xattr_sha256"])
        if label == "failover":
            faults = run["counters"]["faults"]
            need(1 <= faults <= trusted_soak_validator().max_faults(duration) and item["recovery_clean"] is True
                 and isinstance(item["faults"], list) and len(item["faults"]) == 3 * faults, "fault-cycles")
            previous, victims = 0, {}
            for index, fault in enumerate(item["faults"]):
                keys(fault, {"cycle", "phase", "after_workload_start_ns", "elapsed_ns", "victim"})
                cycle, phase = divmod(index, 3)
                need(fault["cycle"] == cycle + 1 and fault["phase"] == ("kill", "restart", "clean")[phase], "fault-order")
                when = fault["after_workload_start_ns"]
                need(type(when) is int and 0 <= when <= run["after_workload_start_ns"], "fault-outside-interval")
                need(phase != 0 or when <= run["actual_workload_ns"], "fault-outside-workload")
                need(type(fault["elapsed_ns"]) is int and 0 < fault["elapsed_ns"] <= when and when >= previous, "fault-interval")
                previous = when
                need(type(fault["victim"]) is int and fault["victim"] in (0, 1, 2), "fault-victim")
                need(victims.setdefault(fault["cycle"], fault["victim"]) == fault["victim"], "fault-victim")


def validate_cleanup(value, workloads=LABELS):
    keys(value, {"fixture_termination", "workloads"})
    keys(value["fixture_termination"], {"succeeded", "suite_exit_success", "elapsed_ns"})
    need(value["fixture_termination"]["succeeded"] is True and value["fixture_termination"]["suite_exit_success"] is True, "cleanup-incomplete")
    integer(value["fixture_termination"]["elapsed_ns"], 1)
    keys(value["workloads"], set(workloads))
    for item in value["workloads"].values():
        keys(item, {"removed", "elapsed_ns", "codes"})
        integer(item["elapsed_ns"], 1)
        need(item["removed"] is True and isinstance(item["codes"], list) and len(item["codes"]) == 5 and
             all(type(code) is int and code in (0, -2) for code in item["codes"]), "cleanup-incomplete")


def validate_receipts(value, soak, workloads=LABELS):
    keys(value, {"fixture_manifest_sha256", "files"})
    digest(value["fixture_manifest_sha256"])
    files = value["files"]
    need(isinstance(files, dict), "receipt-inventory")
    faults = 0
    if "failover" in workloads:
        faults = soak["workloads"]["failover"]["workload"]["counters"]["faults"]
        need(1 <= faults <= trusted_soak_validator().max_faults(soak["configured_duration_ns"]), "receipt-inventory")
    need(set(files) == receipt_names(faults, workloads) | {"fixture-manifest.json"}, "receipt-inventory")
    for record in files.values():
        keys(record, {"size", "sha256"})
        need(type(record["size"]) is int and 0 < record["size"] <= RECEIPT_LIMIT, "receipt-size")
        digest(record["sha256"])
    need(files["fixture-manifest.json"]["sha256"] == value["fixture_manifest_sha256"], "receipt-inventory")

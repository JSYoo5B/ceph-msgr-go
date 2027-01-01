import base64
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import native_env
import osd_soak_receipts as receipts


def healthy_monitor(duration):
    """A healthy monitor receipt: samples every interval through the
    configured duration, each worker renewing both tickets."""
    ticket = {"samples": 240, "empty_samples": 0, "expired_samples": 0, "renewals": 26, "lapses": 0, "regressions": 0, "min_margin_ns": 2_900_000_000,
              "max_renewal_gap_ns": 9_100_000_000, "max_observation_gap_ns": 1_050_000_000, "first_expiry_after_workload_start_ns": 11_000_000_000,
              "last_expiry_after_workload_start_ns": duration + 5_000_000_000}
    samples = []
    for index in range(duration // receipts.SAMPLE_INTERVAL_NS + 1):
        osds = [{"id": osd, "kb": 4 << 20, "kb_used": 100000 + 1000 * index + osd, "kb_used_data": 1000, "kb_used_omap": 10, "kb_used_meta": 90000,
                 "kb_avail": (4 << 20) - 100000, "utilization": 2.5 + index / 10} for osd in range(3)]
        samples.append({"after_workload_start_ns": index * receipts.SAMPLE_INTERVAL_NS + 2000, "read_elapsed_ns": 1000, "osds": osds, "native_error": "",
                        "host_disk_free_bytes": 40 << 30, "host_disk_total_bytes": 70 << 30, "host_memory_available_bytes": 10 << 30,
                        "host_error": "", "goroutines": 40 + index, "heap_bytes": 8 << 20})
    return {"sample_interval_ns": receipts.SAMPLE_INTERVAL_NS, "ticket_interval_ns": receipts.TICKET_INTERVAL_NS,
            "sample_gap_limit_ns": receipts.SAMPLE_GAP_LIMIT_NS, "ticket_gap_limit_ns": receipts.TICKET_GAP_LIMIT_NS,
            "osd_utilization_limit": receipts.OSD_UTILIZATION_LIMIT, "host_memory_floor_bytes": receipts.HOST_MEMORY_FLOOR,
            "host_disk_floor_bytes": receipts.HOST_DISK_FLOOR, "samples": samples, "capacity_verdict": "", "problems": [],
            "renewals": [{"worker": worker, "auth": dict(ticket), "osd": dict(ticket)} for worker in range(4)]}


class SoakReceiptsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.sha = "a" * 40
        self.image = "quay.io/ceph/ceph:v20.2.6@sha256:" + "b" * 64
        self.duration = 240_000_000_000
        self.put("ceph-release.json", native_env.RELEASES[native_env.REFERENCE])
        self.put("fixture-manifest.json", {"image": self.image, "image_id": "sha256:" + "c" * 64, "architecture": "amd64"})
        manifest = hashlib.sha256((self.root / "fixture-manifest.json").read_bytes()).hexdigest()
        self.put("osd-soak-v1-fixture-termination.json", {"schema_version": 1, "kind": "fixture_termination", "status": "passed", "configured_source_sha": self.sha, "configured_image": self.image, "observed_image_id": "sha256:" + "c" * 64, "architecture": "amd64", "fixture_manifest_sha256": manifest, "configured_duration_ns": self.duration, "suite_exit_success": True, "termination_succeeded": True, "termination_elapsed_ns": 1000, "expected_tests": list(receipts.TESTS)})
        for label, test in receipts.TESTS.items():
            self.put_stage(label, "started", {"configured_source_sha": self.sha, "configured_duration_ns": self.duration, "fixture_manifest_sha256": manifest})
            owned = ["owned-seed"] + [f"owned-{w}" for w in range(4)]
            self.put_stage(label, "setup", {"elapsed_ns": 1000, "owned_objects": owned})
            self.put_stage(label, "workload", {"configured_duration_ns": self.duration, "actual_workload_ns": self.duration + 1000, "after_workload_start_ns": self.duration + 2000, "test_elapsed_ns": self.duration + 5000, "status": "passed", "first_error": "", "unresolved_outcomes": [], "counters": {"appends": 1000, "reads": 100, "churns": 100, "unknowns": 10, "resubmissions": 10, "faults": 1, "xattrs": 100, "truncations": 10, "unsent": 0, "replacements": 10, "resent": 0}})
            self.put_stage(label, "monitor", healthy_monitor(self.duration))
            self.put_stage(label, "cleanup", {"removed": True, "elapsed_ns": 1000, "objects": [{"object": name, "code": 0} for name in owned]})
            for worker in range(4):
                data = bytes([worker, 255, 0])
                encoded = base64.b64encode(data).decode()
                digest = hashlib.sha256(data).hexdigest()
                self.put_stage(label, f"worker-{worker}", {"worker": worker, "native_observation_elapsed_ns": 1000, "object": f"owned-{worker}", "expected_data": encoded, "expected_xattr": "123", "expected_length": len(data), "expected_sha256": digest, "native_length": len(data), "native_sha256": digest, "matched": True, "native_source_commit": native_env.COMMIT, "native_daemon_version": "20.2.6 " + native_env.COMMIT, "independent_native_c_api": True, "native": {"code": 0, "version": 12, "seconds": 1750000000, "nanos": 123, "data": encoded, "attributes": [{"name": "c29haw==", "value": "MTIz"}]}})
            if label == "failover":
                self.put_stage(label, "recovery-clean", {"passed": True})
                for when, phase in enumerate(["kill", "restart", "clean"], 1):
                    self.put_stage(label, "fault-001-" + phase, {"passed": True, "elapsed_ns": 1000, "after_workload_start_ns": when * 1000, "victim": "1"})

    def put(self, name, value):
        (self.root / name).write_text(json.dumps(value, sort_keys=True))

    def put_stage(self, label, kind, value):
        self.put(f"osd-soak-v1-{label}-{kind}.json", dict(value, schema_version=1, test=receipts.TESTS[label], kind=kind))

    def change(self, name, change):
        path = self.root / name
        value = json.loads(path.read_text())
        change(value)
        self.put(name, value)

    def verify(self):
        return receipts.verify(self.root, self.sha, self.image, self.duration)

    def test_steady_needs_an_unknown_append(self):
        self.change("osd-soak-v1-steady-workload.json", lambda r: r["counters"].update(unknowns=0))
        with self.assertRaisesRegex(ValueError, "missing unknown append"):
            self.verify()

    def test_failover_needs_an_observed_effect(self):
        self.change("osd-soak-v1-failover-workload.json", lambda r: r["counters"].update(unknowns=0, replacements=0, resent=0))
        with self.assertRaisesRegex(ValueError, "missing failover exercise"):
            self.verify()

    def test_regressing_expiry_is_a_failure(self):
        self.change("osd-soak-v1-steady-monitor.json", lambda r: r["renewals"][0]["auth"].update(regressions=1))
        with self.assertRaisesRegex(ValueError, "invalid auth renewal"):
            self.verify()

    def test_complete_eight_observations(self):
        result = self.verify()
        self.assertEqual(result["observations"], 8)
        self.assertTrue(all(len(v) == 64 for v in result["receipt_sha256"].values()))

    def test_selected_steady_parent_requires_four_observations(self):
        for path in self.root.glob("osd-soak-v1-failover-*"):
            path.unlink()
        self.change("osd-soak-v1-fixture-termination.json", lambda x: x.update(expected_tests=["steady"]))
        self.assertEqual(receipts.verify(self.root, self.sha, self.image, self.duration, ["steady"])["observations"], 4)
        with self.assertRaisesRegex(ValueError, "expected workload selection"):
            self.verify()

    def test_selected_failover_parent_requires_its_four_observations(self):
        for path in self.root.glob("osd-soak-v1-steady-*"):
            path.unlink()
        self.change("osd-soak-v1-fixture-termination.json", lambda x: x.update(expected_tests=["failover"]))
        self.assertEqual(receipts.verify(self.root, self.sha, self.image, self.duration, ["failover"])["observations"], 4)

    def test_unselected_workload_cannot_be_smuggled_into_receipts(self):
        self.change("osd-soak-v1-fixture-termination.json", lambda x: x.update(expected_tests=["steady"]))
        # A steady-only fixture writes at most eleven entries, so the
        # duration-derived bound refuses the failover receipts first.
        with self.assertRaisesRegex(ValueError, "too many workload receipts"):
            receipts.verify(self.root, self.sha, self.image, self.duration, ["steady"])
        # One extra failover receipt within the bound is still not admitted.
        for path in self.root.glob("osd-soak-v1-failover-*"):
            if not path.name.endswith("-started.json"):
                path.unlink()
        with self.assertRaisesRegex(ValueError, "unexpected or duplicate workload"):
            receipts.verify(self.root, self.sha, self.image, self.duration, ["steady"])

    def test_bounds_follow_the_configured_duration(self):
        self.assertEqual([receipts.max_faults(d * 1_000_000_000) for d in (30, 240, 3600)], [2, 9, 134])
        self.assertEqual(receipts.receipt_limit(240_000_000_000, ["steady", "failover"]), 1 + 20 + 27)
        self.assertEqual(receipts.receipt_limit(3_600_000_000_000, ["steady"]), 11)
        self.change("osd-soak-v1-failover-workload.json", lambda x: x["counters"].update(faults=10))
        with self.assertRaisesRegex(ValueError, "excessive fault cycles"):
            self.verify()

    def test_missing_native_mtime_seconds(self):
        self.change("osd-soak-v1-steady-worker-0.json", lambda x: x["native"].pop("seconds"))
        with self.assertRaisesRegex(ValueError, "native mtime seconds"):
            self.verify()

    def test_missing_native_mtime_nanos(self):
        self.change("osd-soak-v1-steady-worker-0.json", lambda x: x["native"].pop("nanos"))
        with self.assertRaisesRegex(ValueError, "native mtime nanos"):
            self.verify()

    def test_invalid_native_mtime_types_and_ranges(self):
        for field, values in [("seconds", [None, True, "1", 1.0, -1, 1 << 32]),
                              ("nanos", [None, True, "1", 1.0, -1, 1_000_000_000])]:
            original = 1750000000 if field == "seconds" else 123
            for value in values:
                with self.subTest(field=field, value=value):
                    self.change("osd-soak-v1-steady-worker-0.json", lambda x: x["native"].update({field: value}))
                    with self.assertRaisesRegex(ValueError, "native mtime " + field):
                        self.verify()
            self.change("osd-soak-v1-steady-worker-0.json", lambda x: x["native"].update({field: original}))

    def test_native_mtime_wire_bounds_are_admitted(self):
        for seconds, nanos in [(0, 0), (0xFFFFFFFF, 999_999_999)]:
            self.change("osd-soak-v1-steady-worker-0.json", lambda x: x["native"].update(seconds=seconds, nanos=nanos))
            self.assertEqual(self.verify()["observations"], 8)

    def test_fault_times_must_be_strict_nonnegative_integers(self):
        for value in [None, True, "1", 1.0, -1]:
            with self.subTest(value=value):
                self.change("osd-soak-v1-failover-fault-001-kill.json", lambda x: x.update(after_workload_start_ns=value))
                with self.assertRaisesRegex(ValueError, "fault outside recorded test interval"):
                    self.verify()

    def test_ordered_fault_times_after_entire_test_are_rejected(self):
        for index, phase in enumerate(["kill", "restart", "clean"]):
            self.change("osd-soak-v1-failover-fault-001-" + phase + ".json", lambda x: x.update(after_workload_start_ns=10**18 + index))
        with self.assertRaisesRegex(ValueError, "fault outside recorded test interval"):
            self.verify()

    def test_kill_must_occur_before_workers_finish(self):
        self.change("osd-soak-v1-failover-fault-001-kill.json", lambda x: x.update(after_workload_start_ns=self.duration + 1500))
        with self.assertRaisesRegex(ValueError, "fault kill outside active workload"):
            self.verify()

    def test_recovery_phase_may_finish_after_workers_within_test(self):
        self.change("osd-soak-v1-failover-fault-001-clean.json", lambda x: x.update(after_workload_start_ns=self.duration + 1500))
        self.assertEqual(self.verify()["observations"], 8)

    def test_missing_workload_relative_interval(self):
        self.change("osd-soak-v1-failover-workload.json", lambda x: x.pop("after_workload_start_ns"))
        with self.assertRaisesRegex(ValueError, "workload-relative test interval"):
            self.verify()

    def test_missing_worker_is_not_a_pass(self):
        (self.root / "osd-soak-v1-steady-worker-3.json").unlink()
        with self.assertRaisesRegex(ValueError, "missing receipt"):
            self.verify()

    def test_duplicate_worker_identity_is_not_a_pass(self):
        self.change("osd-soak-v1-failover-worker-3.json", lambda x: x.update(worker=2))
        with self.assertRaisesRegex(ValueError, "worker identity"):
            self.verify()

    def test_truncated_native_bytes_is_not_a_pass(self):
        self.change("osd-soak-v1-steady-worker-2.json", lambda x: x["native"].update(data="AA=="))
        with self.assertRaisesRegex(ValueError, "truncated or corrupt"):
            self.verify()

    def test_wrong_revision(self):
        with self.assertRaisesRegex(ValueError, "wrong tested revision"):
            receipts.verify(self.root, "d" * 40, self.image, self.duration)

    def test_wrong_image(self):
        with self.assertRaisesRegex(ValueError, "wrong image"):
            receipts.verify(self.root, self.sha, self.image + "wrong", self.duration)

    def test_shortened_workload(self):
        self.change("osd-soak-v1-steady-workload.json", lambda x: x.update(actual_workload_ns=self.duration - 1))
        with self.assertRaisesRegex(ValueError, "shortened or missing"):
            self.verify()

    def test_unresolved_original_submission(self):
        self.change("osd-soak-v1-failover-workload.json", lambda x: x.update(unresolved_outcomes=[{"Transaction": 10}]))
        with self.assertRaisesRegex(ValueError, "unresolved mutation"):
            self.verify()

    def test_cleanup_cannot_be_implied_by_matching_bytes(self):
        self.change("osd-soak-v1-steady-cleanup.json", lambda x: x.update(removed=False))
        with self.assertRaisesRegex(ValueError, "owned-object cleanup"):
            self.verify()

    def test_fixture_termination_cannot_be_implied_by_matching_bytes(self):
        self.change("osd-soak-v1-fixture-termination.json", lambda x: x.update(termination_succeeded=False))
        with self.assertRaisesRegex(ValueError, "fixture termination"):
            self.verify()

    def test_missing_final_cleanup_verdict(self):
        (self.root / "osd-soak-v1-fixture-termination.json").unlink()
        with self.assertRaisesRegex(ValueError, "missing receipt"):
            self.verify()

    def test_missing_fault_phase(self):
        (self.root / "osd-soak-v1-failover-fault-001-restart.json").unlink()
        with self.assertRaisesRegex(ValueError, "missing receipt"):
            self.verify()

    def test_missing_recovery(self):
        self.change("osd-soak-v1-failover-recovery-clean.json", lambda x: x.update(passed=False))
        with self.assertRaisesRegex(ValueError, "clean-PG recovery"):
            self.verify()

    def test_native_mismatch_cannot_be_hidden_by_match_flag(self):
        self.change("osd-soak-v1-steady-worker-2.json", lambda x: x["native"]["attributes"][0].update(value="eA=="))
        with self.assertRaisesRegex(ValueError, "xattr mismatch"):
            self.verify()

    def test_manifest_change_is_not_accepted(self):
        self.put("fixture-manifest.json", {"image": self.image, "image_id": "changed", "architecture": "amd64"})
        with self.assertRaisesRegex(ValueError, "manifest hash mismatch"):
            self.verify()

    def test_symlink_receipt_is_not_read(self):
        path = self.root / "osd-soak-v1-steady-worker-3.json"
        saved = self.root / "unrelated.json"
        path.rename(saved)
        path.symlink_to(saved)
        with self.assertRaisesRegex(ValueError, "invalid workload receipt"):
            self.verify()

    def test_extra_worker_receipt_is_not_ignored(self):
        self.put("osd-soak-v1-steady-worker-4.json", {})
        with self.assertRaisesRegex(ValueError, "invalid workload receipt"):
            self.verify()

    def test_seed_cleanup_failure_is_not_hidden(self):
        self.change("osd-soak-v1-steady-cleanup.json", lambda x: x["objects"][0].update(code=-5))
        with self.assertRaisesRegex(ValueError, "native cleanup failed"):
            self.verify()

    def test_duplicate_failed_entry_is_not_overwritten_by_success(self):
        self.change("osd-soak-v1-steady-cleanup.json", lambda x: x["objects"].insert(0, {"object": "owned-0", "code": -5}))
        with self.assertRaisesRegex(ValueError, "native cleanup failed"):
            self.verify()

    def test_duplicate_successful_cleanup_entry_is_rejected(self):
        self.change("osd-soak-v1-steady-cleanup.json", lambda x: x["objects"].append({"object": "owned-0", "code": 0}))
        with self.assertRaisesRegex(ValueError, "duplicate cleanup object"):
            self.verify()

    def test_missing_seed_cleanup_is_rejected(self):
        self.change("osd-soak-v1-steady-cleanup.json", lambda x: x["objects"].pop(0))
        with self.assertRaisesRegex(ValueError, "cleanup coverage"):
            self.verify()

    def test_unknown_cleanup_object_is_rejected(self):
        self.change("osd-soak-v1-steady-cleanup.json", lambda x: x["objects"].append({"object": "unowned", "code": 0}))
        with self.assertRaisesRegex(ValueError, "unknown cleanup object"):
            self.verify()

    def test_seed_cannot_replace_worker_observation(self):
        self.change("osd-soak-v1-steady-worker-0.json", lambda x: x.update(object="owned-seed"))
        with self.assertRaisesRegex(ValueError, "worker object binding"):
            self.verify()

    def test_non_json_prefixed_receipt_is_not_ignored(self):
        self.put("osd-soak-v1-steady-worker-4.txt", {})
        with self.assertRaisesRegex(ValueError, "invalid workload receipt"):
            self.verify()

    def test_oversized_receipt_is_rejected_before_decoding(self):
        (self.root / "osd-soak-v1-steady-worker-0.json").write_bytes(b" " * ((512 << 10) + 1000))
        with self.assertRaisesRegex(ValueError, "oversized receipt"):
            self.verify()

    def test_validation_never_uses_unbounded_read_bytes(self):
        with mock.patch.object(Path, "read_bytes", side_effect=AssertionError("unbounded read")):
            self.assertEqual(self.verify()["observations"], 8)


if __name__ == "__main__":
    unittest.main()

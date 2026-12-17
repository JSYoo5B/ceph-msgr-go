from contextlib import redirect_stderr, redirect_stdout
import io
import json
import subprocess
import unittest
from unittest.mock import patch

import native_capacity as capacity


class NativeCapacityTest(unittest.TestCase):
    def test_independent_prs_below_limit(self):
        claims = []
        for _ in range(4):
            for jobs in (3, 1):
                claim = capacity.allocate(jobs, claims)
                self.assertFalse(set(claim) & set().union(*claims))
                claims.append(claim)
        self.assertEqual(len(set().union(*claims)), 16)

    def test_same_parity_registration_round_trip(self):
        markers = {}

        def read(path, key):
            if key == "workflow_runs":
                return [{"id": run, "run_attempt": 1} for run in markers]
            return [{"name": markers[int(path.split("/")[1])]}]

        admitted = set()
        for run in (43, 45, 49, 51):
            env = dict(GITHUB_RUN_ATTEMPT="1", GITHUB_RUN_NUMBER=str(run), FAMILY="scenario",
                       BATCH="0", DEMAND='["one","two","three"]')
            output = io.StringIO()
            claims = list(capacity.reservations(read))
            with patch.dict("os.environ", env), patch.object(capacity, "reservations", return_value=claims):
                with redirect_stdout(output):
                    capacity.main()
            values = dict(line.split("=", 1) for line in output.getvalue().splitlines())
            markers[run] = values["marker"]
            permits = json.loads(values["permits"])
            self.assertEqual(len(permits), 3)
            self.assertEqual(capacity.reservations(read)[-1], permits)
            admitted.update(permits)
        self.assertEqual(len(admitted), 12)

    def test_marker_preserves_order_and_counts_real_jobs(self):
        for family, demand in (("scenario", list(range(256))), ("platform", ["windows-ceph"])):
            env = dict(GITHUB_RUN_ATTEMPT="1", FAMILY=family, BATCH="0", DEMAND=json.dumps(demand))
            output = io.StringIO()
            with patch.dict("os.environ", env), patch.object(capacity, "reservations", return_value=[]):
                with redirect_stdout(output):
                    capacity.main()
            values = dict(line.split("=", 1) for line in output.getvalue().splitlines())
            pages = [[{"id": 1, "run_attempt": 1}], [{"name": values["marker"]}]]
            claims = capacity.reservations(lambda path, key: pages.pop(0))
            self.assertEqual(claims, [json.loads(values["permits"])[:len(demand)]])

    def test_saturation_and_reuse(self):
        self.assertEqual(capacity.LIMIT, 40 - 8)
        claims = [capacity.allocate(1, [[p] for p in range(n)], lambda _: None)
                  for n in range(capacity.LIMIT)]
        for count in (1, 3, 4, 256):
            waiting = capacity.allocate(count, claims)
            self.assertEqual(len(waiting), count)
            self.assertEqual(set(waiting).union(*claims), set(range(32)))
        claims.remove([12])
        self.assertEqual(capacity.allocate(1, claims), [12])

    def test_stale_snapshots_cannot_expand_the_group_namespace(self):
        for count in range(1, 257):
            claim = capacity.allocate(count, [])
            self.assertLessEqual(len(set(claim)), 6)
            self.assertLessEqual(set(claim), set(range(32)))
            self.assertLessEqual(max(claim.count(p) for p in claim), 43)

    def test_platform_claims_only_selected_native_checks(self):
        for name in ("race", "windows-ceph"):
            self.assertEqual(len(set(capacity.placement("platform", ["unit", name], []))), 1)
        self.assertEqual(len(set(capacity.placement("platform", ["race", "windows-ceph"], []))), 2)

    def test_saturation_prefers_fewer_entries_including_uneven_batches(self):
        def read(path, key):
            if key == "workflow_runs":
                return [{"id": 1, "run_attempt": 2}]
            return [{"name": "capacity-scenario-2-0-256-5_4_3_2_1_0"}]

        claims = capacity.reservations(read)
        self.assertEqual([claims[0].count(p) for p in range(6)], [42, 42, 43, 43, 43, 43])
        claims.extend([[p] for p in range(6, 32)])
        self.assertGreaterEqual(capacity.allocate(1, claims, lambda _: None)[0], 6)
        claims.extend([[p] * 42 for p in range(6, 32)])
        self.assertEqual(capacity.allocate(2, claims, lambda seq: seq.reverse()), [1, 0])

    def test_unavailable_snapshot_discards_partial_claims(self):
        for failure in (subprocess.CalledProcessError(1, "gh"), subprocess.TimeoutExpired("gh", 60),
                        ValueError("bad JSON"), KeyError("name"), TypeError("shape")):
            def read(path, key):
                if key == "workflow_runs":
                    return [{"id": i, "run_attempt": 1} for i in (1, 2)]
                if path == "runs/1/artifacts":
                    return [{"name": "capacity-scenario-1-0-1-7"}]
                raise failure

            warning = io.StringIO()
            with self.subTest(error=failure), redirect_stderr(warning):
                self.assertEqual(capacity.reservations(read), [])
                self.assertIn("::warning::", warning.getvalue())

    def test_malformed_pages_warn_and_allow_bounded_placement(self):
        for data in (b"invalid", b"{}", b"[{}]", b'[{"workflow_runs":{}}]'):
            with patch.dict("os.environ", GITHUB_REPOSITORY="test/repo"), redirect_stderr(io.StringIO()) as warning:
                with patch.object(subprocess, "check_output", return_value=data):
                    permits = capacity.allocate(256, capacity.reservations())
                self.assertIn("::warning::", warning.getvalue())
                self.assertLessEqual(set(permits), set(range(32)))

    def test_latest_batch_and_parallel_platform(self):
        def read(path, key):
            if key == "workflow_runs":
                return [{"id": 99, "run_attempt": 2}]
            self.assertEqual(path, "runs/99/artifacts")
            return [{"name": name} for name in [
                "capacity-scenario-2-1-2-0_31", "capacity-scenario-2-0-1-4",
                "capacity-platform-2-0-2-1_2", "capacity-platform-1-0-1-7",
                "unrelated"]]
        self.assertEqual(list(capacity.reservations(read)), [[0, 31], [1, 2]])

#!/usr/bin/env python3
"""Object-scope backoff recipe regressions; mocks do not establish daemon acceptance."""
import native_env
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import osd_object_backoff_oracle as oracle

FSID = "12345678-1234-1234-1234-123456789abc"
PREFIX = "fixture-native-omapw-"
MAIN = PREFIX + "main-" + "a" * 32
ABSENT = PREFIX + "absent-" + "b" * 32
METADATA = dict(pool="ceph-msgr-osd-fixture", pool_id=2, object="fixture", profile=oracle.PROFILES[0],
                replicas=3, min_size=2, pool_pg_num=8, osd_id=1)
MANIFEST = dict(osd_profile=oracle.PROFILES[0], osd_replicas="3", osd_store="bluestore", osd="1", fsid=FSID)
OWNERSHIP = dict(schema_version=1, source_commit=oracle.SOURCE_COMMIT, pool=METADATA["pool"], pool_id=2,
                 fixture_object="fixture", namespace="", objects=[MAIN, ABSENT])


def osd_dump(flags="sortbitwise", up=(1, 1, 1)):
    return dict(fsid=FSID, epoch=40, flags=flags, osds=[dict(osd=i, up=u, **{"in": 1}) for i, u in enumerate(up)])


class ObjectBackoffOracleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.out = Path(self.tmp.name)
        (self.out / "osd-oracle.json").write_text(json.dumps(METADATA))
        (self.out / "fixture-manifest.json").write_text(json.dumps(MANIFEST))
        (self.out / "ceph-release.json").write_text(json.dumps(native_env.ORACLE_RELEASE))
        (self.out / "daemon-version").write_text(native_env.REFERENCE_DAEMON)
        (self.out / (oracle.writes.OWNED + ".json")).write_text(json.dumps(OWNERSHIP))

    def tearDown(self):
        self.tmp.cleanup()

    def test_owned_requires_three_bluestore_replicas(self):
        self.assertEqual(oracle.owned(Path("/root"), self.out)[2], [MAIN, ABSENT])
        for field, value in (("osd_replicas", "1"), ("osd_store", "memstore"), ("osd_profile", "legacy-v6")):
            (self.out / "fixture-manifest.json").write_text(json.dumps(dict(MANIFEST, **{field: value})))
            with self.assertRaises(ValueError):
                oracle.owned(Path("/root"), self.out)

    def test_objects_and_osds_are_closed(self):
        self.assertEqual(oracle.owned_object([MAIN], MAIN), MAIN)
        with self.assertRaises(ValueError):
            oracle.owned_object([MAIN], "fixture")
        for value in (-1, 3, True, "1"):
            with self.assertRaises(ValueError):
                oracle.osd_id(value)
        with self.assertRaises(ValueError):
            oracle.payload("")

    def test_native_finish_waits_for_exit_code_before_retiring_append(self):
        status = self.out / "status"
        native = dict(status=str(status), log=str(self.out / "log"), stderr=str(self.out / "stderr"),
                      object=MAIN, label="append")
        for code in (0, 124):
            with self.subTest(code=code):
                oracle.save_state(self.out, dict(native=native))
                status.write_text("")
                with patch.object(oracle.time, "monotonic", side_effect=[0, 2]):
                    pending = oracle.native_finish(self.out, dict(wait_seconds=1))["native"]
                self.assertFalse(pending["finished"])
                self.assertIsNone(pending["exit_code"])
                self.assertIsNone(pending["completed"])
                self.assertEqual(oracle.load_state(self.out), dict(native=native))

                status.write_text(f"{code}\n")
                result = oracle.native_finish(self.out, dict(wait_seconds=1))["native"]
                self.assertTrue(result["finished"])
                self.assertEqual(result["exit_code"], code)
                self.assertEqual(result["completed"], status.stat().st_mtime)
                self.assertEqual(oracle.load_state(self.out), dict(native=None, native_history=["append"]))

    def test_parse_native_objecter_log(self):
        name = ABSENT
        for release, version in (("reef", " v1"), ("squid and later", "")):
            text = "\n".join([
                "2026-10-16T01:00:00.100+0000 ffff 15 client.4500.objecter _send_op 1 to 2.3 on osd.1",
                "2026-10-16T01:00:00.200+0000 ffff 10 client.4500.objecter handle_osd_backoff osd_backoff(2.3 block id 1 "
                "[2:c0000000:::%s:head,2:c0000000:::%s:head) e45)%s" % (name, name, version),
                "2026-10-16T01:00:06.000+0000 ffff 10 client.4500.objecter handle_osd_backoff osd_backoff(2.3 unblock id 1 "
                "[2:c0000000:::%s:head,2:c0000000:::%s:head) e45)%s" % (name, name, version),
                "2026-10-16T01:00:06.001+0000 ffff 15 client.4500.objecter _send_op 1 to 2.3 on osd.1",
                "unrelated line"])
            with self.subTest(release=release):
                parsed = oracle.parse_log(text, name)
                self.assertEqual([b["op"] for b in parsed["backoffs"]], ["block", "unblock"])
                self.assertTrue(all(b["single_object"] and b["begin_has_object"] and b["epoch"] == 45
                                    for b in parsed["backoffs"]))
                self.assertEqual([(s["tid"], s["osd"]) for s in parsed["sends"]], [(1, 1), (1, 1)])

    def test_ack_history_matches_only_object_bounds(self):
        bounds = "[2:c0000000:::%s:head,2:c0000000:::%s:head)" % (ABSENT, ABSENT)
        history = {"ops": [
            {"description": "osd_backoff(2.3 ack-block id 1 %s e45)" % bounds,
             "type_data": {"client_info": {"client": "client.42"}, "events": [{"event": "reached_pg"}]}},
            {"description": "osd_backoff(2.3 ack-block id 2 [2:00000000::::head,2:20000000::::head) e45)",
             "type_data": {"client_info": {"client": "client.42"}, "events": [{"event": "reached_pg"}]}},
            {"description": "osd_op(client.42.0:1 2.3 2:c0000000:::%s:head [append 0~3])" % ABSENT}]}
        found = oracle.parse_ack_history(history, "2.3", ABSENT)
        self.assertEqual(len(found), 1)
        self.assertEqual((found[0]["id"], found[0]["map_epoch"], found[0]["client"], found[0]["reached_pg"],
                          found[0]["single_object"]), (1, 45, "client.42", True, True))
        self.assertEqual(oracle.parse_ack_history(history, "2.4", ABSENT), [])

    def test_clean_pgs_do_not_excuse_flag_or_config_drift(self):
        state = dict(schema_version=1, source_commit=oracle.SOURCE_COMMIT, flags=["noout"],
                     config={}, restored=False, native=None)
        oracle.save_state(self.out, state)
        for flags, config in (([], {}), (["noout"], {"global/osd_heartbeat_grace": "30"})):
            with self.subTest(flags=flags), patch.object(oracle, "ceph"), \
                    patch.object(oracle, "wait", return_value={"topology": {"flags": flags}}), \
                    patch.object(oracle, "config_entries", return_value=config), \
                    self.assertRaisesRegex(RuntimeError, "restored flags/configuration differ"):
                oracle.restore(self.out, self.out, FSID)
            self.assertFalse(oracle.load_state(self.out)["restored"])

    def test_restore_reinstates_only_recorded_flags_and_configuration(self):
        state = dict(schema_version=1, source_commit=oracle.SOURCE_COMMIT, flags=["noout", "sortbitwise"],
                     config={"global/osd_heartbeat_grace": "30"}, restored=False, native=None)
        oracle.save_state(self.out, state)
        calls = []

        def ceph(root, args, json_output=True, timeout=0):
            calls.append(tuple(args))
            if args[:2] == ["osd", "dump"]:
                return osd_dump("noout,sortbitwise")
            if args[:2] == ["pg", "stat"]:
                return {"pg_summary": {"num_pg_by_state": [{"name": "active+clean", "num": 9}]}}
            if args[:2] == ["config", "dump"]:
                return [{"section": "global", "name": "osd_heartbeat_grace", "value": "30"}]
            return None
        with patch.object(oracle, "ceph", ceph):
            result = oracle.restore(Path("/root"), self.out, FSID)
        self.assertTrue(result["restored"])
        self.assertNotIn(("osd", "unset", "noout"), calls)
        self.assertIn(("osd", "unset", "norecover"), calls)
        self.assertIn(("osd", "unset", "nobackfill"), calls)
        self.assertIn(("config", "set", "global", "osd_heartbeat_grace", "30"), calls)
        self.assertIn(("config", "rm", "osd", "osd_backoff_on_degraded"), calls)
        self.assertTrue(oracle.load_state(self.out)["restored"])

    def test_prepare_refuses_unrestored_scope_and_down_osd(self):
        oracle.save_state(self.out, dict(restored=False))
        with self.assertRaises(ValueError):
            oracle.prepare(Path("/root"), self.out, METADATA, FSID, [MAIN], {"objects": [MAIN]})
        oracle.save_state(self.out, dict(restored=True))
        with patch.object(oracle, "ceph", lambda root, args, json_output=True, timeout=0: osd_dump(up=(1, 0, 1))):
            with self.assertRaises(ValueError):
                oracle.prepare(Path("/root"), self.out, METADATA, FSID, [MAIN], {"objects": [MAIN]})

    def test_down_wait_outlasts_heartbeat_and_still_requires_active_pg(self):
        now = [0.0]
        pg_queries = []

        def sleep(seconds):
            now[0] += seconds

        def topology(root, fsid):
            return dict(epoch=41, osds={i: dict(up=int(i != 0 or now[0] < 75), **{"in": 1})
                                        for i in range(3)})

        def pg(root, pgid):
            pg_queries.append(now[0])
            return dict(epoch=41, state="active+degraded" if now[0] >= 90 else "peering")

        with patch.object(oracle.time, "monotonic", lambda: now[0]), \
                patch.object(oracle.time, "sleep", sleep), patch.object(oracle, "dump", topology), \
                patch.object(oracle, "placement", lambda *args: dict(acting=[1, 2], pgid="2.0")), \
                patch.object(oracle, "pg_summary", pg):
            result = oracle.wait_osd(Path("/root"), METADATA, FSID, [MAIN],
                                     dict(osd=0, up=False, object=MAIN))
        self.assertGreater(now[0], 60)
        self.assertEqual(now[0], 90)
        self.assertEqual(min(pg_queries), 75)
        self.assertEqual(result["topology"]["osds"][0]["up"], 0)
        self.assertEqual(result["pg"]["state"], "active+degraded")

    def test_down_wait_remains_bounded_and_up_wait_keeps_its_bound(self):
        for up, budget in ((False, oracle.DOWN_WAIT_SECONDS), (True, oracle.WAIT_SECONDS)):
            with self.subTest(up=up):
                now = [0.0]

                def sleep(seconds):
                    now[0] += seconds

                topology = dict(epoch=41, osds={0: dict(up=int(not up), **{"in": 1})})
                with patch.object(oracle.time, "monotonic", lambda: now[0]), \
                        patch.object(oracle.time, "sleep", sleep), \
                        patch.object(oracle, "dump", lambda *args: topology), \
                        patch.object(oracle, "placement") as placement:
                    with self.assertRaisesRegex(TimeoutError, "OSD 0 up=%s" % up):
                        oracle.wait_osd(Path("/root"), METADATA, FSID, [MAIN],
                                        dict(osd=0, up=up, object=MAIN))
                placement.assert_not_called()
                self.assertGreater(now[0], budget)
                self.assertLessEqual(now[0], budget + .5)


if __name__ == "__main__":
    unittest.main()

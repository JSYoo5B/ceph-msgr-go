import copy
import json
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import osd_pool_oracle  # noqa: F401  (registers the mode modules)
import osd_pool_mode_pgrecovery_oracle as pgrecovery

# The shape of a held backfill of shard 1 of an erasure-coded PG, with the
# extra fields a native reply carries around the ones the mode reads.
QUERY = {"snap_trimq": "[]", "state": "active+undersized+degraded+remapped+backfilling", "epoch": 30,
         "up": [1, 2, 0], "acting": [1, 2147483647, 0], "acting_recovery_backfill": ["0(2)", "1(0)", "2(1)"],
         "info": {"pgid": "6.0s0", "last_update": "30'85", "last_complete": "30'85", "log_tail": "30'74",
                  "stats": {"stat_sum": {"num_bytes": 1, "num_objects": 85, "num_objects_recovered": 5, "num_objects_degraded": 85}}},
         "peer_info": [{"peer": "0(2)", "last_update": "30'85", "last_complete": "30'85", "last_backfill": "MAX"},
                       {"peer": "2(1)", "last_update": "30'85", "last_complete": "30'85", "last_backfill": "MIN"}],
         "recovery_state": [{"name": "Started/Primary/Active", "enter_time": "t",
                             "recovery_progress": {"backfill_targets": ["2(1)"], "waiting_on_backfill": []}},
                            {"name": "Started", "enter_time": "t"}]}


class FakeRados:
    """One owned replicated pool 5, one owned EC pool 6, and a pool 7 of the fixture."""

    def __init__(self, reply=None):
        self.reply = reply or (0, json.dumps(QUERY).encode(), "", None)
        self.commands = []

    def dump(self, cluster):
        return {"pools": [{"pool_name": "ceph-msgr-owned-pool-1", "pool": 5, "type": 1},
                          {"pool_name": "ceph-msgr-owned-pool-2", "pool": 6, "type": 3},
                          {"pool_name": "rbd", "pool": 7, "type": 1}]}

    def osd(self, cluster, osd, command, limit):
        self.commands.append((osd, command))
        return self.reply


class PGRecovery(unittest.TestCase):
    def test_reports_the_recovery_fields(self):
        rados = FakeRados()
        result = pgrecovery.mode_pgrecovery(rados, "cluster", {"pgid": "6.0", "osd": 1}, None)["pg_recovery"]
        self.assertEqual(result["state"], "active+undersized+degraded+remapped+backfilling")
        self.assertEqual((result["epoch"], result["up"], result["acting"]), (30, [1, 2, 0], [1, 2147483647, 0]))
        self.assertEqual(result["info"], {"pgid": "6.0s0", "last_update": "30'85", "last_complete": "30'85", "log_tail": "30'74"})
        self.assertEqual(result["stat_sum"], {"num_objects": 85, "num_objects_recovered": 5, "num_objects_degraded": 85})
        self.assertEqual(result["peers"][1], {"peer": "2(1)", "last_update": "30'85", "last_complete": "30'85", "last_backfill": "MIN"})
        self.assertEqual(result["backfill_targets"], ["2(1)"])
        self.assertEqual((result["pgid"], result["osd"], result["pool_type"]), ("6.0", 1, 3))
        self.assertEqual(rados.commands, [(1, {"prefix": "pg", "pgid": "6.0", "cmd": "query", "format": "json"})])

    def test_absent_and_empty_targets_differ(self):
        empty = copy.deepcopy(QUERY)
        empty["recovery_state"][0]["recovery_progress"]["backfill_targets"] = []
        self.assertEqual(pgrecovery.parse(json.dumps(empty).encode())["backfill_targets"], [])
        absent = copy.deepcopy(QUERY)
        del absent["recovery_state"][0]["recovery_progress"]
        self.assertIsNone(pgrecovery.parse(json.dumps(absent).encode())["backfill_targets"])

    def test_replicated_peers_are_osd_numbers(self):
        replicated = copy.deepcopy(QUERY)
        replicated["peer_info"] = [{"peer": "0", "last_update": "26'85", "last_complete": "26'85", "last_backfill": "MIN"}]
        replicated["recovery_state"][0]["recovery_progress"]["backfill_targets"] = ["0"]
        parsed = pgrecovery.parse(json.dumps(replicated).encode())
        self.assertEqual((parsed["peers"][0]["peer"], parsed["backfill_targets"]), ("0", ["0"]))
        result = pgrecovery.mode_pgrecovery(FakeRados((0, json.dumps(replicated).encode(), "", None)), "cluster", {"pgid": "5.0", "osd": 1}, None)
        self.assertEqual(result["pg_recovery"]["pool_type"], 1)

    def test_refuses_pgs_outside_the_owned_pools(self):
        for request in ({"pgid": "7.0", "osd": 0}, {"pgid": "9.0", "osd": 0}, {"pgid": "5.g", "osd": 0}, {"pgid": "6.0s0", "osd": 0},
                        {"pgid": "5.3"}, {"pgid": "5.3", "osd": -1}, {"pgid": "5.3", "osd": "1"}, {"pgid": "5.3", "osd": 0, "object": "o"}):
            rados = FakeRados()
            with self.assertRaises(ValueError, msg=request):
                pgrecovery.mode_pgrecovery(rados, "cluster", request, None)
            self.assertEqual(rados.commands, [], msg=request)

    def test_a_failed_or_oversized_query_fails(self):
        with self.assertRaises(RuntimeError):
            pgrecovery.mode_pgrecovery(FakeRados((-2, b"", "no such pg", None)), "cluster", {"pgid": "5.0", "osd": 0}, None)
        with self.assertRaises(ValueError):
            pgrecovery.mode_pgrecovery(FakeRados((0, b"", "", 5 << 20)), "cluster", {"pgid": "5.0", "osd": 0}, None)

    def test_refuses_another_document(self):
        def edited(edit):
            document = copy.deepcopy(QUERY)
            edit(document)
            return json.dumps(document).encode()

        for name, edit in {
            "no epoch": lambda d: d.pop("epoch"),
            "no recovery_state": lambda d: d.pop("recovery_state"),
            "string acting": lambda d: d.update(acting=["1"]),
            "empty state": lambda d: d.update(state=""),
            "no log tail": lambda d: d["info"].pop("log_tail"),
            "no info pgid": lambda d: d["info"].pop("pgid"),
            "malformed info pgid": lambda d: d["info"].update(pgid="6.0(0)"),
            "not an eversion": lambda d: d["info"].update(last_update="latest"),
            "no stat_sum": lambda d: d["info"].pop("stats"),
            "negative recovered": lambda d: d["info"]["stats"]["stat_sum"].update(num_objects_recovered=-1),
            "string recovered": lambda d: d["info"]["stats"]["stat_sum"].update(num_objects_recovered="5"),
            "no last_backfill": lambda d: d["peer_info"][0].pop("last_backfill"),
            "numeric peer": lambda d: d["peer_info"][0].update(peer=0),
            "malformed peer": lambda d: d["peer_info"][0].update(peer="osd.0"),
            "malformed target": lambda d: d["recovery_state"][0]["recovery_progress"].update(backfill_targets=["2[1]"]),
            "targets not a list": lambda d: d["recovery_state"][0]["recovery_progress"].update(backfill_targets="2(1)"),
            "progress not an object": lambda d: d["recovery_state"][0].update(recovery_progress=[]),
        }.items():
            with self.assertRaises(ValueError, msg=name):
                pgrecovery.parse(edited(edit))


if __name__ == "__main__":
    unittest.main()

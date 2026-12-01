import json
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import osd_pool_oracle  # noqa: F401  (registers the mode modules)
import osd_pool_mode_readfault_oracle as readfault

OP = "osd_op(client.4630.0:7 5.3s0 5:c4a0d5f3:::subject:head [read 0~8192] snapc 0=[] ondisk+read+known_if_redirected e40)"
EVENTS = [{"event": "initiated"}, {"event": "queued_for_pg"}, {"event": "reached_pg"},
          {"event": "waiting for missing object"}, {"event": "reached_pg"}, {"event": "started"}, {"event": "done"}]
SUBREAD = "MOSDECSubOpRead(5.3s2 40/38 ECSubRead(tid=9, to_read={5:c4a0d5f3:::subject:head=[0~4096]}, subchunks={}, attrs_to_read=))"
HISTORY = {"size": 20, "duration": 600, "ops": [
    {"description": OP, "type_data": {"events": EVENTS}},
    {"description": OP.replace("subject", "subject-2"), "type_data": {"events": EVENTS}},
    {"description": "osd_backoff(5.3s0 ack-block id 1 [x,y) e40)", "type_data": {"events": EVENTS}},
    {"description": SUBREAD, "type_data": {"events": EVENTS[:2]}},
    {"description": SUBREAD.replace("subject", "subject-2"), "type_data": {"events": EVENTS}},
]}
QUERY = {"state": "active+clean", "info": {"stats": {"stat_sum": {"num_objects_recovered": 1, "num_objects_repaired": 1}}}}


class FakeRados:
    """One owned EC pool 5 and a pool 7 of the fixture."""

    def __init__(self, replies=None, mon_code=0):
        self.replies, self.mon_code, self.osd_commands, self.mon_commands = list(replies or []), mon_code, [], []
        self.last_status = ""

    def dump(self, cluster):
        return {"pools": [{"pool_name": "ceph-msgr-owned-pool-1", "pool": 5, "type": 3},
                          {"pool_name": "rbd", "pool": 7, "type": 1}]}

    def mon(self, cluster, command):
        self.mon_commands.append(command)
        return self.mon_code, b""

    def osd(self, cluster, osd, command, limit):
        self.osd_commands.append((osd, command))
        return self.replies.pop(0)


def run(rados, request):
    return readfault.mode_readfault(rados, "cluster", request, None)["read_fault"]


class ReadFault(unittest.TestCase):
    def test_config_sets_or_removes_for_one_osd_and_reads_it_back(self):
        rados = FakeRados([(0, json.dumps({readfault.OPTION: "true"}).encode(), "", None)])
        self.assertEqual(run(rados, {"action": "config", "osd": 2, "value": "true"})["effective"], "true")
        self.assertEqual(rados.mon_commands, [{"prefix": "config set", "who": "osd.2", "name": readfault.OPTION, "value": "true"}])
        rados = FakeRados([(0, json.dumps({readfault.OPTION: "false"}).encode(), "", None)])
        self.assertEqual(run(rados, {"action": "config", "osd": 2, "value": None})["effective"], "false")
        self.assertEqual(rados.mon_commands, [{"prefix": "config rm", "who": "osd.2", "name": readfault.OPTION}])
        for request in ({"action": "config", "osd": 2, "value": "false"}, {"action": "config", "osd": -1, "value": "true"},
                        {"action": "config", "osd": 2, "value": "true", "name": "other"}):
            rados = FakeRados()
            with self.assertRaises(ValueError, msg=request):
                run(rados, request)
            self.assertEqual(rados.mon_commands, [], msg=request)
        with self.assertRaises(RuntimeError):
            run(FakeRados(mon_code=-22), {"action": "config", "osd": 2, "value": "true"})
        with self.assertRaises(ValueError):
            run(FakeRados([(0, b'{"other": "true"}', "", None)]), {"action": "config", "osd": 2, "value": "true"})

    def test_inject_sends_exactly_the_pinned_hook_fields(self):
        rados = FakeRados([(0, b"", "ok", None)])
        got = run(rados, {"action": "inject", "osd": 1, "command": "injectdataerr", "slot": 1, "object": "subject", "shard": 1})
        self.assertEqual(got["output"], "ok")
        self.assertEqual(rados.osd_commands, [(1, {"prefix": "injectdataerr", "pool": "ceph-msgr-owned-pool-1", "objname": "subject", "shardid": 1})])
        rados = FakeRados([(0, b"", "ok", None)])
        run(rados, {"action": "inject", "osd": 0, "command": "injectdataerr", "slot": 1, "object": "subject"})
        self.assertEqual(rados.osd_commands[0][1], {"prefix": "injectdataerr", "pool": "ceph-msgr-owned-pool-1", "objname": "subject"})
        for request in ({"action": "inject", "osd": 1, "command": "injectmdataerr", "slot": 1, "object": "o"},
                        {"action": "inject", "osd": 1, "command": "injectecreaderr", "slot": 1, "object": "o", "shard": 1},
                        {"action": "inject", "osd": 1, "command": "injectdataerr", "slot": 1, "object": "o", "shard": 256},
                        {"action": "inject", "osd": 1, "command": "injectdataerr", "slot": 1, "object": "o", "duration": 1},
                        {"action": "inject", "osd": 1, "command": "injectdataerr", "slot": 1, "object": "ns/o"},
                        {"action": "inject", "osd": 1, "command": "injectdataerr", "slot": 3, "object": "o"}):
            rados = FakeRados()
            with self.assertRaises(ValueError, msg=request):
                run(rados, request)
            self.assertEqual(rados.osd_commands, [], msg=request)

    def test_historic_reports_only_whole_client_ops_of_the_head(self):
        rados = FakeRados([(0, json.dumps(HISTORY).encode(), "", None)])
        got = run(rados, {"action": "historic", "osd": 3, "object": "subject"})
        self.assertEqual(got["ops"], [{"reqid": "client.4630.0:7", "description": OP, "events": [e["event"] for e in EVENTS]}])
        self.assertEqual(got["subreads"], [SUBREAD])
        for events in ([], EVENTS[:-1], [{"event": 3}]):
            broken = {"ops": [{"description": OP, "type_data": {"events": events}}]}
            with self.assertRaises(ValueError):
                run(FakeRados([(0, json.dumps(broken).encode(), "", None)]), {"action": "historic", "osd": 3, "object": "subject"})
        with self.assertRaises(RuntimeError):
            run(FakeRados([(0, b"", "", 5 << 20)]), {"action": "historic", "osd": 3, "object": "subject"})

    def test_pgstats_reads_the_repair_counter_of_owned_pgs_only(self):
        rados = FakeRados([(0, json.dumps(QUERY).encode(), "", None)])
        got = run(rados, {"action": "pgstats", "osd": 0, "pgid": "5.3"})
        self.assertEqual((got["state"], got["num_objects_recovered"], got["num_objects_repaired"]), ("active+clean", 1, 1))
        for pgid in ("7.0", "5.g", "9.1"):
            rados = FakeRados()
            with self.assertRaises(ValueError, msg=pgid):
                run(rados, {"action": "pgstats", "osd": 0, "pgid": pgid})
            self.assertEqual(rados.osd_commands, [], msg=pgid)
        missing = {"state": "active+clean", "info": {"stats": {"stat_sum": {"num_objects_recovered": 1}}}}
        with self.assertRaises(ValueError):
            run(FakeRados([(0, json.dumps(missing).encode(), "", None)]), {"action": "pgstats", "osd": 0, "pgid": "5.3"})

    def test_unknown_action_is_refused(self):
        with self.assertRaises(ValueError):
            run(FakeRados(), {"action": "clear"})


if __name__ == "__main__":
    unittest.main()

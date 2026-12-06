import io
import json
import pathlib
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).parent))
import service_map_mon_binding_oracle as oracle

TOKEN = "cd" * 16
DUMP = {"epoch": 3, "mons": [
    {"name": "a", "rank": 0, "public_addrs": {"addrvec": [{"type": "v2", "addr": "192.0.2.1:3300", "nonce": 0},
                                                           {"type": "v1", "addr": "192.0.2.1:6789", "nonce": 0}]}},
    {"name": "b", "rank": 1, "public_addrs": {"addrvec": [{"type": "v2", "addr": "192.0.2.2:3300", "nonce": 0}]}},
]}
# The fixture root in each host spelling, with the keyring path the oracle
# must bind under it. The oracle joins with the root's own path type, so the
# Windows spelling is exercised on every host, and a host Path root is
# checked against its own platform's literal.
ROOTS = ((pathlib.PurePosixPath("/root"), "/root/keyring"),
         (pathlib.PureWindowsPath("C:\\root"), "C:\\root\\keyring"),
         (pathlib.Path("/root"), "\\root\\keyring" if isinstance(pathlib.Path("/root"), pathlib.PureWindowsPath)
          else "/root/keyring"))
STATUS = {"fsid": "x", "health": {"status": "HEALTH_OK"}, "monmap": {"epoch": 3, "num_mons": 2},
          "servicemap": {"epoch": 9, "services": {}}}


class FakeNative:
    """librados-free stand-in: records each handle's configuration and the
    commands sent on it."""

    def __init__(self, root, dump=DUMP, status=STATUS, fail_open=()):
        self.root, self.dump, self.status, self.fail_open = root, dump, status, set(fail_open)
        self.opened, self.commands, self.closed, self.events = [], [], [], []

    def open(self, conf):
        kind = "bound" if "mon_client_target_rank" in conf else "reference" if "mon_host" in conf else "unbound"
        if kind in self.fail_open:
            raise OSError("connect timed out")
        self.opened.append((kind, dict(conf)))
        return kind

    def command(self, client, command):
        self.commands.append((client, command))
        self.events.append(client + " " + command["prefix"])
        if command["prefix"] == "mon dump":
            return 0, json.dumps(self.dump).encode(), ""
        if command["prefix"] == "mon getmap":
            return 0, b"\x01monmap", ""
        if command["prefix"] == "status":
            if client == "bound" and self.status is None:
                return -110, b"", "timed out"
            return 0, json.dumps(self.status).encode(), ""
        raise AssertionError("unexpected command " + command["prefix"])

    def close(self, client):
        self.closed.append(client)


class MonBindingOracleTest(unittest.TestCase):
    def assertConnectBounded(self, native, keyring):
        # Rados.connect ignores its timeout argument: a handle whose MON is
        # stopped is bounded only by client_mount_timeout (default 300 s).
        # keyring is the exact literal for the root's spelling.
        self.assertTrue(native.opened)
        for kind, conf in native.opened:
            self.assertEqual(conf.get("client_mount_timeout"), str(oracle.CONNECT_TIMEOUT), kind)
            self.assertEqual(conf.get("rados_mon_op_timeout"), str(oracle.OP_TIMEOUT), kind)
            self.assertEqual(conf.get("keyring"), keyring, kind)

    def test_connect_bound_check_rejects_a_wrong_keyring_or_timeout(self):
        good = oracle.unbound_conf(pathlib.PurePosixPath("/root"))
        native = FakeNative(pathlib.PurePosixPath("/root"))
        native.opened = [("unbound", dict(good))]
        self.assertConnectBounded(native, "/root/keyring")
        for change in ({"keyring": "/elsewhere/keyring"}, {"keyring": "/root/keyring.bak"},
                       {"keyring": "\\root\\keyring"}, {"client_mount_timeout": "300"},
                       {"client_mount_timeout": None}, {"rados_mon_op_timeout": None}):
            conf = dict(good, **change)
            conf = {key: value for key, value in conf.items() if value is not None}
            native.opened = [("unbound", dict(good)), ("bound", conf)]
            with self.subTest(change=change), self.assertRaises(AssertionError):
                self.assertConnectBounded(native, "/root/keyring")
        native.opened = []
        with self.assertRaises(AssertionError):
            self.assertConnectBounded(native, "/root/keyring")

    def test_bind_names_the_rank_and_addresses_of_one_epoch(self):
        self.assertEqual(oracle.bind(DUMP, "a"), (3, 0, "[v2:192.0.2.1:3300/0,v1:192.0.2.1:6789/0]"))
        self.assertEqual(oracle.bind(DUMP, "b"), (3, 1, "[v2:192.0.2.2:3300/0]"))
        for dump, name in ((DUMP, "c"), ({"mons": DUMP["mons"]}, "a"), ({"epoch": 3, "mons": DUMP["mons"] * 2}, "a"),
                           ({"epoch": 3, "mons": [{"name": "a", "rank": "0", "public_addrs": {"addrvec": []}}]}, "a")):
            with self.assertRaises(oracle.BindingError):
                oracle.bind(dump, name)

    def test_query_reads_status_over_a_handle_bound_to_the_rank(self):
        for root, keyring in ROOTS:
            with self.subTest(root=repr(root)):
                self.check_query_reads_status_over_a_handle_bound_to_the_rank(root, keyring)

    def check_query_reads_status_over_a_handle_bound_to_the_rank(self, root, keyring):
        with tempfile.TemporaryDirectory() as directory:
            native = FakeNative(root)
            result = oracle.query(native, "b", pathlib.Path(directory))
            kinds = [kind for kind, _ in native.opened]
            self.assertEqual(kinds, ["unbound", "bound"])
            bound = native.opened[1][1]
            self.assertEqual(bound["mon_client_target_rank"], "1")
            self.assertEqual(bound["monmap"], str(pathlib.Path(directory) / "monmap"))
            self.assertNotIn("mon_host", bound)
            self.assertEqual((pathlib.Path(directory) / "monmap").read_bytes(), b"\x01monmap")
            # The map is fetched at the dumped epoch, so the rank names b in it.
            self.assertIn(("unbound", {"prefix": "mon getmap", "epoch": 3}), native.commands)
        self.assertEqual(result["binding"]["monmap_epoch"], 3)
        self.assertEqual(result["binding"]["rank"], 1)
        # Only the two sections the caller decodes are kept.
        self.assertEqual(result["query"]["status"], {"monmap": STATUS["monmap"], "servicemap": STATUS["servicemap"]})
        self.assertEqual(native.closed, ["unbound", "bound"])
        self.assertConnectBounded(native, keyring)
        for record in (result["binding"], result["query"]):
            self.assertLessEqual(record["started"], record["ended"])

    def test_an_unbound_or_unreachable_mon_is_reported_not_read_elsewhere(self):
        with tempfile.TemporaryDirectory() as directory:
            native = FakeNative(pathlib.Path("/root"))
            result = oracle.query(native, "z", pathlib.Path(directory))
            self.assertIsNone(result["query"])
            self.assertIn("mon.z is not once", result["binding"]["error"])
            self.assertEqual([kind for kind, _ in native.opened], ["unbound"])
            native = FakeNative(pathlib.Path("/root"), fail_open={"bound"})
            result = oracle.query(native, "a", pathlib.Path(directory))
            self.assertIn("connect timed out", result["query"]["error"])
            self.assertNotIn("status", result["query"])

    def test_interrupt_reads_before_readiness_and_after_resume(self):
        for root, keyring in ROOTS:
            with self.subTest(root=repr(root)):
                self.check_interrupt_reads_before_readiness_and_after_resume(root, keyring)

    def check_interrupt_reads_before_readiness_and_after_resume(self, root, keyring):
        with tempfile.TemporaryDirectory() as directory:
            native = FakeNative(root)
            steps = []

            def ready():
                steps.append("ready")
                native.status = None  # the bound MON stops: bound reads time out

            def resume():
                steps.append("resume")
                return True

            result = oracle.interrupt(native, "a", pathlib.Path(directory), ready, resume)
        conf = dict(native.opened)
        self.assertEqual(conf["bound"]["mon_client_target_rank"], "0")
        self.assertEqual(conf["reference"]["mon_host"], "[v2:192.0.2.1:3300/0,v1:192.0.2.1:6789/0]")
        self.assertNotIn("mon_client_target_rank", conf["reference"])
        self.assertEqual(steps, ["ready", "resume"])
        self.assertEqual(result["before"]["bound"]["code"], 0)
        self.assertEqual(result["after"]["bound"], {"code": -110, "error": "timed out",
                                                    "started": result["after"]["bound"]["started"],
                                                    "ended": result["after"]["bound"]["ended"]})
        self.assertEqual(result["after"]["reference"]["code"], 0)
        self.assertLessEqual(result["ready"], result["resumed"])
        self.assertEqual(sorted(native.closed), ["bound", "reference", "unbound"])
        self.assertConnectBounded(native, keyring)
        status = [event for event in native.events if event.endswith("status")]
        self.assertEqual(len(status), 4)

    def test_interrupt_without_resume_reads_nothing_after(self):
        with tempfile.TemporaryDirectory() as directory:
            native = FakeNative(pathlib.Path("/root"))
            result = oracle.interrupt(native, "a", pathlib.Path(directory), lambda: None, lambda: False)
        self.assertNotIn("after", result)
        self.assertEqual(result["error"], "resume was not requested")
        self.assertEqual(sorted(native.closed), ["bound", "reference", "unbound"])

    def test_main_writes_and_removes_the_readiness_marker(self):
        with tempfile.TemporaryDirectory() as output:
            seen = []

            class Resume:
                def readline(self, limit):
                    seen.append(sorted(p.name for p in pathlib.Path(output).iterdir()))
                    return "resume\n"

            stdout = io.StringIO()
            oracle.main(["oracle", "interrupt", "/root", output, TOKEN, "a"], native_factory=FakeNative,
                        stdin=Resume(), stdout=stdout)
            self.assertEqual(seen, [["service-map-mon-binding.%s.ready" % TOKEN]])
            self.assertEqual(list(pathlib.Path(output).iterdir()), [])
            result = json.loads(stdout.getvalue())
            self.assertIn("after", result)
            stdout = io.StringIO()
            oracle.main(["oracle", "interrupt", "/root", output, TOKEN, "a"], native_factory=FakeNative,
                        stdin=io.StringIO("resume now\n"), stdout=stdout)
            self.assertEqual(json.loads(stdout.getvalue())["error"], "resume was not requested")

    def test_main_refuses_open_requests(self):
        for argv in (["oracle"], ["oracle", "dump", "/root", "a"], ["oracle", "query", "/root", "a; rm"],
                     ["oracle", "query", "/root"], ["oracle", "interrupt", "/root", "/out", "x" * 32, "a"],
                     ["oracle", "interrupt", "/root", "/out", TOKEN]):
            with self.assertRaises(ValueError):
                oracle.main(argv, native_factory=FakeNative, stdout=io.StringIO())


if __name__ == "__main__":
    unittest.main()

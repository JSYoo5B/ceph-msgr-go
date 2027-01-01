"""Exercise the catalog, health and monitor observers without a Ceph installation."""
import json
from pathlib import Path
import runpy
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import MagicMock, patch

import command_oracle
import native_env
import tell_command_oracle


class ProbeString(str):
    """The Python 3.6 strings in the earlier Quincy and Reef images lack isascii."""

    @property
    def isascii(self):
        raise AttributeError("Python 3.6 has no str.isascii")


class CommandOracles(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.out = Path(temp.name)
        module = MagicMock()
        self.client = module.Rados.return_value.__enter__.return_value
        self.enterContext(patch.dict(sys.modules, rados=module))
        self.cli = self.enterContext(patch.object(subprocess, "run"))

    def run_script(self, name, *args):
        script = Path(__file__).with_name(name + "_oracle.py")
        with patch.object(sys, "argv", [str(script), str(self.out), str(self.out), *args]):
            runpy.run_path(str(script), run_name="__main__")

    def files(self):
        return {p.name: json.loads(p.read_text()) for p in self.out.iterdir()}

    def test_probe_version_requires_printable_ascii_on_python_36(self):
        script = (Path(__file__).resolve().parents[1] / "integration/cluster.sh").read_text()
        start = script.index("\n", script.index("python3 - /out/tell-oracle-mon.json")) + 1
        check = compile(script[start:script.index("\nPY\n", start)], "cluster.sh", "exec")
        mon, mgr = native_env.RELEASES["squid"], native_env.RELEASES["quincy"]
        pins = {"mon.a": mon, "mgr.b": mgr}
        fields = {}
        for daemon, pin in pins.items():
            fields[daemon.encode()] = dict(version=pin["version"], release=pin["family"], release_type=ProbeString("stable"))
            (self.out / daemon).write_bytes(daemon.encode())
        argv = ["-", str(self.out / "mon.a"), str(self.out / "mgr.b"), "b"]
        with patch.object(native_env, "observed_release", side_effect=lambda name, out: pins[name]), \
                patch.object(sys, "argv", argv), patch.object(sys, "path", sys.path.copy()), \
                patch.object(json, "loads", side_effect=fields.__getitem__):
            exec(check, {})
            with patch.dict(fields, {b"mgr.b": fields[b"mon.a"]}), self.assertRaisesRegex(SystemExit, "differs from selected release"):
                exec(check, {})
            for invalid in ("", "a" * 129, "a\x1f", "a\x7f", "aé"):
                fields[b"mgr.b"]["release_type"] = ProbeString(invalid)
                with self.subTest(invalid), self.assertRaisesRegex(SystemExit, "bounded printable"):
                    exec(check, {})

    def test_catalog_preserves_descriptors_and_selects_literal_prefixes(self):
        mon = {"b": {"sig": ["config", "get", {"name": "key"}]}, "a": {"sig": ["status"]}}
        mgr = {"c": {"sig": ["pg", "stat"], "help": "summary"}}
        self.client.mon_command.return_value = 0, json.dumps(mon), ""
        self.client.mgr_command.return_value = 0, json.dumps(mgr), ""
        self.run_script("command", ProbeString("0"), "initial")
        self.assertEqual(self.files(), {
            "command-oracle-mon.json": mon, "command-oracle-mgr.json": mgr,
            "command-oracle-summary.json": {
                "label": "initial", "request_id": 0,
                "mon": {"entries": 2, "selected": {"config get": ["b"], "status": ["a"]}},
                "mgr": {"entries": 1, "selected": {"pg stat": ["c"], "balancer status": [], "iostat": []}}}})

    def test_catalog_refuses_bad_requests_and_incomplete_reads(self):
        for args in ((), ("", "initial"), ("-1", "initial"), ("１", "initial"), ("1\n", "initial"),
                     ("1", "other"), ("0", "renewal")):
            with self.assertRaises(SystemExit):
                self.run_script("command", *args)
        self.client.mon_command.assert_not_called()
        good = 0, '{"a":{"sig":[]}}', ""
        for role in ("mon", "mgr"):
            for bad in ((-1, "", ""), (0, "invalid", ""), (0, "{}", ""), (0, "[]", ""),
                        (0, '{"a":null}', ""), (0, '{"a":{"sig":"status"}}', "")):
                self.client.mon_command.return_value = self.client.mgr_command.return_value = good
                getattr(self.client, role + "_command").return_value = bad
                with self.subTest(role=role, bad=bad), self.assertRaises(ValueError):
                    command_oracle.collect(self.out, self.out, 2, "renewal")
                self.assertEqual(self.files(), {})

    def test_tell_publishes_all_four_catalogs_and_the_manager_identity(self):
        self.client.mon_command.return_value = 0, '{"available":true,"active_name":"b","active_gid":42}', ""
        targets = ["mon.a", "mon.b", "mon.c", "mgr.b"]
        self.cli.side_effect = [subprocess.CompletedProcess([], 0, json.dumps({target: {}})) for target in targets]
        tell_command_oracle.collect(self.out, self.out)
        self.assertEqual([call.args[0][-4] for call in self.cli.call_args_list], targets)
        roles = ["mon-a", "mon-b", "mon-c", "mgr"]
        expected = {"tell-command-oracle-" + role + ".json": {target: {}} for role, target in zip(roles, targets)}
        expected["tell-command-oracle-summary.json"] = {
            "manager_name": "b", "manager_id": 42, "entries": dict.fromkeys(roles, 1)}
        self.assertEqual(self.files(), expected)

    def test_tell_refuses_bad_map_and_bad_last_catalog_before_publication(self):
        for code, payload in ((-1, ""), (0, '{"available":false}'), (0, '{"available":true,"active_name":"x"}')):
            self.client.mon_command.return_value = code, payload, ""
            with self.assertRaisesRegex(ValueError, "MGR map"):
                tell_command_oracle.collect(self.out, self.out)
        self.cli.assert_not_called()
        self.client.mon_command.return_value = 0, '{"available":true,"active_name":"a","active_gid":42}', ""
        good = subprocess.CompletedProcess([], 0, '{"test":{}}')
        for last in ("{}", "[]", "invalid", subprocess.CalledProcessError(1, "ceph")):
            error = isinstance(last, Exception)
            self.cli.side_effect = [good] * 3 + [last if error else subprocess.CompletedProcess([], 0, last)]
            with self.assertRaises(subprocess.CalledProcessError if error else ValueError):
                tell_command_oracle.collect(self.out, self.out)
            self.assertEqual(self.files(), {})

    def test_health_and_named_monitor(self):
        self.client.mon_command.return_value = 0, '{"status":"HEALTH_OK"}', ""
        self.cli.return_value.stdout = '{"rank":1}'
        self.run_script("digest", "b", "initial")
        self.assertIn("mon.b", self.cli.call_args.args[0])
        self.assertEqual(self.files(), {"digest-oracle.json": {"name": "b", "label": "initial",
                          "health": {"status": "HEALTH_OK"}, "mon_status": {"rank": 1}}})

    def test_monitor_map_sorts_and_projects_ranks(self):
        monitors = [{"rank": 0, "name": "a"}, {"rank": 1, "name": "b"}]
        payload = {"epoch": 4, "fsid": "id", "mons": [dict(m, extra=True) for m in reversed(monitors)]}
        self.client.mon_command.return_value = 0, json.dumps(payload), ""
        self.run_script("monitor")
        self.assertEqual(self.files(), {"monitor-oracle.json": dict(payload, mons=monitors)})

    def test_monitor_and_health_refuse_failed_or_malformed_responses(self):
        self.cli.return_value.stdout = "{}"
        for name, args in (("monitor", ()), ("digest", ("a", "initial"))):
            for code, payload, error in ((-5, "", SystemExit), (0, "bad", ValueError)):
                self.client.mon_command.return_value = code, payload, ""
                with self.assertRaises(error):
                    self.run_script(name, *args)
        self.client.mon_command.return_value = 0, "{}", ""
        with self.assertRaises(KeyError):
            self.run_script("monitor")
        self.cli.return_value.stdout = "invalid"
        with self.assertRaises(ValueError):
            self.run_script("digest", "a", "initial")
        self.cli.side_effect = subprocess.TimeoutExpired("ceph", 10)
        with self.assertRaises(subprocess.TimeoutExpired):
            self.run_script("digest", "a", "initial")
        self.assertEqual(self.files(), {})


if __name__ == "__main__":
    unittest.main()

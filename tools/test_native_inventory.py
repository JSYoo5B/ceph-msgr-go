import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

import native_inventory as inv

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "native-scenarios.yml"
OURS = "a" * 64
OTHER = "b" * 64
LATE = "c" * 64
# A routed RGW checkpoint's go test child, a session of its own.
CHILD = "d" * 64


def container(id, session="", reaper="", image="quay.io/ceph/ceph"):
    return {"id": id, "name": id, "image": image, "status": "Up", "session": session, "reaper": reaper}


def network(id, session=""):
    return {"id": id, "name": id, "session": session, "reaper": ""}


def volume(id, session=""):
    return {"id": id, "name": id, "session": session, "reaper": ""}


def engine(containers=(), networks=(), volumes=()):
    return {"containers": list(containers), "networks": list(networks), "volumes": list(volumes)}


# The engine before the runner: default networks and another run's session.
BEFORE = engine(containers=[container("other-ryuk", OTHER, "true", "testcontainers/ryuk:0.14.0"),
                            container("other-mon", OTHER)],
                networks=[network("bridge"), network("host"), network("none"), network("other-net", OTHER)],
                volumes=[volume("other-vol", OTHER)])


def after(containers=(), networks=(), volumes=()):
    """BEFORE, with the other run's resources still there (plus one it made
    meanwhile), this job's reaper, and the given extra resources."""
    return engine(containers=BEFORE["containers"] + [container("other-new", OTHER),
                                                     container("our-ryuk", OURS, "true", "testcontainers/ryuk:0.14.0")]
                  + list(containers),
                  networks=BEFORE["networks"] + list(networks),
                  volumes=BEFORE["volumes"] + [volume("other-vol-2", OTHER)] + list(volumes))


def classify(current, announced=(OURS,), paths=(), processes=(), exited=100, finished=103, before=BEFORE, problems=()):
    return inv.classify(before, current, list(announced), list(paths), list(processes), exited, finished, problems)


class ClassifyTests(unittest.TestCase):
    def test_only_the_reaper_left_is_verified_and_other_sessions_never_count(self):
        result = classify(after())
        self.assertEqual(result["verdict"], "verified", result["reasons"])
        self.assertEqual([r["id"] for r in result["reapers"]], ["our-ryuk"])
        self.assertEqual(result["ignored"], {"preexisting": 7, "foreign_session": 2})
        self.assertEqual(result["unattributed"], [])

    def test_each_leaked_kind_fails(self):
        for kind, extra in (("containers", {"containers": [container("our-mon", OURS)]}),
                            ("networks", {"networks": [network("our-net", OURS)]}),
                            ("volumes", {"volumes": [volume("our-vol", OURS)]})):
            with self.subTest(kind=kind):
                result = classify(after(**extra))
                self.assertEqual(result["verdict"], "leaked")
                self.assertEqual([item["id"] for item in result["leaked"][kind]], [extra[kind][0]["id"]])
                self.assertEqual(sum(map(len, result["leaked"].values())), 1)

    def test_a_reaper_label_only_excepts_a_container(self):
        result = classify(after(networks=[dict(network("our-net", OURS), reaper="true")]))
        self.assertEqual(result["verdict"], "leaked")

    def test_leftover_path_and_process_fail(self):
        result = classify(after(), paths=["ceph-msgr-integration-123"])
        self.assertEqual((result["verdict"], result["leaked"]["paths"]), ("leaked", ["ceph-msgr-integration-123"]))
        process = {"pid": 42, "command": "integration.test"}
        result = classify(after(), processes=[process])
        self.assertEqual((result["verdict"], result["leaked"]["processes"]), ("leaked", [process]))

    def test_a_foreign_session_is_not_this_jobs_leak(self):
        # Another run's container that survived both listings, and one it
        # created during the job, are ignored, not leaks.
        result = classify(after(containers=[container("other-osd", OTHER)], volumes=[volume("v2", OTHER)]))
        self.assertEqual(result["verdict"], "verified")
        self.assertEqual(result["ignored"]["foreign_session"], 4)

    def test_an_unannounced_new_session_is_inconclusive_not_leaked(self):
        result = classify(after(containers=[container("late-mon", LATE)]))
        self.assertEqual(result["verdict"], "inconclusive")
        self.assertEqual([item["id"] for item in result["unattributed"]], ["late-mon"])
        self.assertFalse(any(result["leaked"].values()))

    def test_without_an_announcement_nothing_is_verified(self):
        # No marker and nothing new on the engine: an empty owned set would
        # establish nothing without the job's identity.
        result = classify(BEFORE, announced=())
        self.assertEqual(result["verdict"], "inconclusive")
        self.assertIn("the runner announced no Testcontainers session", result["reasons"])
        self.assertEqual(result["unattributed"], [])
        # A pre-existing session announced alone leaves no identity either.
        self.assertIn("the runner announced no Testcontainers session",
                      classify(BEFORE, announced=(OTHER,))["reasons"])

    def test_a_routed_checkpoint_child_session_is_owned(self):
        child_ryuk = container("child-ryuk", CHILD, "true", "testcontainers/ryuk:0.14.0")
        both = (OURS, CHILD)
        result = classify(after(containers=[child_ryuk]), announced=both)
        self.assertEqual(result["verdict"], "verified", result["reasons"])
        self.assertEqual(sorted(r["id"] for r in result["reapers"]), ["child-ryuk", "our-ryuk"])
        leaked = classify(after(containers=[child_ryuk, container("rgw-mon", CHILD)],
                                networks=[network("rgw-net", CHILD)], volumes=[volume("rgw-vol", CHILD)]),
                          announced=both)
        self.assertEqual(leaked["verdict"], "leaked")
        self.assertEqual({k: [i["id"] for i in v] for k, v in leaked["leaked"].items() if v},
                         {"containers": ["rgw-mon"], "networks": ["rgw-net"], "volumes": ["rgw-vol"]})
        # Without the child's announcement the same leftovers are only
        # unattributed: the gap this announcement closes.
        self.assertEqual(classify(after(containers=[container("rgw-mon", CHILD)]))["verdict"], "inconclusive")

    def test_a_failed_listing_keeps_the_other_kinds_leaks(self):
        current = after(containers=[container("our-mon", OURS)])
        del current["networks"]
        result = classify(current, problems=["docker networks listing exited 1: x"])
        self.assertEqual(result["verdict"], "leaked")
        self.assertEqual([i["id"] for i in result["leaked"]["containers"]], ["our-mon"])
        self.assertIn("no listing of networks after the runner", result["reasons"])
        # Without a leak the missing kind makes it inconclusive, before or after.
        clean = after()
        del clean["volumes"]
        self.assertEqual(classify(clean)["verdict"], "inconclusive")
        partial = dict(BEFORE)
        del partial["containers"]
        self.assertIn("no pre-run listing of containers", classify(after(), before=partial)["reasons"])

    def test_without_an_announcement_the_jobs_own_reaper_is_unattributed(self):
        # A tested revision without the announcement cannot be verified.
        result = classify(after(), announced=())
        self.assertEqual(result["verdict"], "inconclusive")
        self.assertEqual([item["id"] for item in result["unattributed"]], ["our-ryuk"])

    def test_an_unlabelled_new_resource_is_inconclusive(self):
        result = classify(after(volumes=[volume("anonymous")]))
        self.assertEqual(result["verdict"], "inconclusive")

    def test_an_announced_session_seen_before_the_run_is_inconclusive(self):
        result = classify(after(), announced=(OURS, OTHER))
        self.assertEqual(result["verdict"], "inconclusive")
        self.assertIn("announced session %s already had resources at the snapshot" % OTHER, result["reasons"])
        # Its resources stay another run's even though the log claims it.
        self.assertFalse(any(result["leaked"].values()))

    def test_a_leak_is_reported_whatever_else_is_unknown(self):
        result = classify(after(containers=[container("our-mon", OURS), container("late", LATE)]), exited=None)
        self.assertEqual(result["verdict"], "leaked")

    def test_the_reaper_window(self):
        self.assertEqual(classify(after(), exited=100, finished=109.9)["verdict"], "verified")
        late = classify(after(), exited=100, finished=110)
        self.assertEqual(late["verdict"], "inconclusive")
        self.assertIn("not within the reaper's 10 s", late["reasons"][0])
        self.assertEqual(classify(after(), exited=None)["verdict"], "inconclusive")

    def test_missing_observations_are_inconclusive(self):
        self.assertEqual(classify(after(), before=None)["verdict"], "inconclusive")
        self.assertEqual(classify(None, problems=["docker containers listing exited 1: x"])["verdict"],
                         "inconclusive")
        self.assertEqual(inv.classify(BEFORE, after(), [OURS], None, [], 100, 101, ["no process table"])["verdict"],
                         "inconclusive")


class FakeRun:
    def __init__(self, outputs):
        self.outputs = outputs
        self.calls = []

    def __call__(self, argv, **kwargs):
        self.calls.append(argv)
        kind = {"container": "containers", "network": "networks", "volume": "volumes"}[argv[1]]
        code, out = self.outputs.get(kind, (0, ""))
        return subprocess.CompletedProcess(argv, code, out, "daemon gone")


class ListingTests(unittest.TestCase):
    def test_lines_decode_with_their_labels(self):
        run = FakeRun({"containers": (0, json.dumps(container("x", OURS, "true")) + "\n\n"),
                       "volumes": (0, json.dumps(volume("v", OTHER)) + "\n")})
        resources, errors = inv.docker_resources(run)
        self.assertEqual(errors, [])
        self.assertEqual(resources["containers"][0]["session"], OURS)
        self.assertEqual(resources["networks"], [])
        self.assertEqual(resources["volumes"][0]["id"], "v")
        # Every listing names the session and reaper labels and keeps full IDs.
        for argv in run.calls:
            self.assertIn('(.Label "org.testcontainers.sessionId")', argv[-1])
            self.assertIn('(.Label "org.testcontainers.reaper")', argv[-1])
        self.assertIn("--all", run.calls[0])
        self.assertIn("--no-trunc", run.calls[1])

    def test_a_failed_or_undecodable_listing_is_left_out_with_its_error(self):
        leak = json.dumps(container("our-mon", OURS)) + "\n"
        for kind, outputs in (("networks", {"networks": (1, "")}), ("volumes", {"volumes": (0, "not json\n")}),
                              ("networks", {"networks": (0, '{"id": ""}\n')})):
            with self.subTest(outputs=outputs):
                resources, errors = inv.docker_resources(FakeRun(dict(outputs, containers=(0, leak))))
                self.assertEqual(len(errors), 1)
                self.assertTrue(errors[0].startswith("docker %s listing" % kind))
                self.assertNotIn(kind, resources)
                # The kind observed before the failure is kept.
                self.assertEqual(resources["containers"][0]["id"], "our-mon")

    def test_templates_are_valid_json_shapes(self):
        # Replace each Go template action by a JSON string and decode.
        for kind, (_, template) in inv.LISTINGS.items():
            with self.subTest(kind=kind):
                decoded = json.loads(re.sub(r"\{\{[^}]*\}\}", '"v"', template))
                self.assertLessEqual({"id", "name", "session", "reaper"}, set(decoded))


class ProcessTests(unittest.TestCase):
    def test_only_processes_carrying_the_token_are_owned(self):
        with tempfile.TemporaryDirectory() as temp:
            proc = Path(temp)
            for pid, env, cmd in ((10, b"A=1\0NATIVE_OWNER_TOKEN=tok\0", b"fixture\0run\0"),
                                  (11, b"NATIVE_OWNER_TOKEN=tokx\0", b"other\0"),
                                  (12, b"X=NATIVE_OWNER_TOKEN=tok\0", b"quoted\0"),
                                  (13, b"NATIVE_OWNER_TOKEN=tok\0", b"self\0")):
                (proc / str(pid)).mkdir()
                (proc / str(pid) / "environ").write_bytes(env)
                (proc / str(pid) / "cmdline").write_bytes(cmd)
            (proc / "14").mkdir()  # exited or unreadable: no environ
            (proc / "self").mkdir()
            found = inv.owned_processes("tok", proc, own_pid=13)
        self.assertEqual(found, [{"pid": 10, "command": "fixture run"}])

    def test_no_process_table_raises(self):
        with self.assertRaises(inv.InventoryError):
            inv.owned_processes("tok", Path("/nonexistent-proc-table"))


class RecordTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def run_job(self, after_state, log, leave=None, exited=100, finished=101):
        state = inv.snapshot(self.root, list_resources=lambda: (BEFORE, []), now=lambda: 90)
        if leave:
            (Path(state["tmpdir"]) / leave).mkdir()
        (self.root / inv.LOG).write_text(log)
        return inv.record(self.root, exited, list_resources=lambda: (after_state, []),
                          processes=lambda token: [], now=lambda: finished)

    def test_a_clean_run_is_verified_and_recorded(self):
        result = self.run_job(after(), "Running\nTestcontainers session: %s\n--- PASS: TestX\n" % OURS)
        self.assertEqual(result["verdict"], "verified", result["reasons"])
        self.assertEqual(json.loads((self.root / inv.RECORD).read_text()), result)
        state = json.loads((self.root / inv.BEFORE).read_text())
        self.assertEqual(state["docker"], BEFORE)
        self.assertRegex(state["token"], r"^[0-9a-f]{32}$")
        # The run's private directory is created 0700. Windows reports no
        # POSIX permission bits for it (its access is an ACL), so the mode is
        # checked where it is meaningful, as the other tools tests do.
        tmpdir = Path(state["tmpdir"])
        self.assertTrue(tmpdir.is_dir())
        if os.name == "posix":
            self.assertEqual(tmpdir.stat().st_mode & 0o777, 0o700)

    def test_a_retained_private_directory_is_a_leak(self):
        result = self.run_job(after(), "Testcontainers session: %s\n" % OURS, leave="ceph-msgr-integration-1")
        self.assertEqual(result["verdict"], "leaked")
        self.assertEqual(result["leaked"]["paths"], ["ceph-msgr-integration-1"])

    def test_snapshot_and_record_refuse_to_overwrite(self):
        self.run_job(after(), "")
        with self.assertRaises(FileExistsError):
            inv.snapshot(self.root, list_resources=lambda: (BEFORE, []))
        with self.assertRaises(FileExistsError):
            inv.record(self.root, 1, list_resources=lambda: (BEFORE, []), processes=lambda token: [])

    def test_a_missing_snapshot_or_failed_listing_is_inconclusive(self):
        (self.root / inv.LOG).write_text("Testcontainers session: %s\n" % OURS)

        def failing():
            return {}, ["docker containers listing exited 1: no daemon"]
        result = inv.record(self.root, 100, list_resources=failing, processes=lambda token: [], now=lambda: 101)
        self.assertEqual(result["verdict"], "inconclusive")
        self.assertTrue(result["reasons"][0].startswith("pre-run snapshot unreadable"))
        self.assertIn("docker containers listing exited 1: no daemon", result["reasons"])

    def test_a_partial_snapshot_still_gives_the_runner_its_identity(self):
        partial = {"containers": BEFORE["containers"], "networks": BEFORE["networks"]}
        state = inv.snapshot(self.root, list_resources=lambda: (partial, ["docker volumes listing exited 1: x"]),
                             now=lambda: 90)
        self.assertTrue(Path(state["tmpdir"]).is_dir())
        self.assertRegex(state["token"], r"^[0-9a-f]{32}$")
        (self.root / inv.LOG).write_text("Testcontainers session: %s\n" % OURS)
        leak = after(containers=[container("our-mon", OURS)])
        result = inv.record(self.root, 100, list_resources=lambda: (leak, []), processes=lambda token: [],
                            now=lambda: 101)
        self.assertEqual(result["verdict"], "leaked")
        self.assertIn("pre-run docker volumes listing exited 1: x", result["reasons"])
        self.assertIn("no pre-run listing of volumes", result["reasons"])

    def test_announcements_are_whole_lines(self):
        log = ("Testcontainers session: %s\r\n  Testcontainers session: %s\nTestcontainers session: %sx\n"
               "Testcontainers session: 0c4d5e8a-1b2c-4d3e-8f90-a1b2c3d4e5f6\n" % (OURS, OTHER, LATE))
        self.assertEqual(inv.announced_sessions(log), ["0c4d5e8a-1b2c-4d3e-8f90-a1b2c3d4e5f6", OURS])

    def test_the_marker_is_the_fixtures(self):
        source = (ROOT / "integration/fixture/session.go").read_text()
        prefix = re.search(r'const sessionMarkerPrefix = "([^"]*)"', source)[1]
        self.assertTrue(inv.SESSION_MARKER.pattern.startswith("(?m)^" + re.escape(prefix).replace("\\ ", " ")))
        self.assertIn("announceSession(os.Stderr)", (ROOT / "integration/fixture/main.go").read_text())
        # The routed checkpoint's go test child announces its own session
        # before it starts its cluster.
        checkpoint = (ROOT / "integration/fixture/rgw_native_fixture_test.go").read_text()
        start = checkpoint.index("func rgwNativeStartFixture(")
        self.assertLess(checkpoint.index("announceSession(os.Stdout)", start), checkpoint.index("rgw.Run(", start))

    def test_cli_runner_exit_time(self):
        self.assertIsNone(inv.epoch(""))
        self.assertEqual(inv.epoch("1764583971"), 1764583971)
        for text in ("0", "-1", "1.5", "x"):
            with self.subTest(text=text), self.assertRaises(Exception):
                inv.epoch(text)


class WorkflowTests(unittest.TestCase):
    def step(self, text, name):
        start = text.index("      - name: %s\n" % name)
        end = text.find("\n      - ", start + 1)
        return text[start:end]

    def test_the_inventory_brackets_the_runner(self):
        text = WORKFLOW.read_text(encoding="utf-8")
        self.assertLess(text.index('cp .trusted-native/tools/native_inventory.py "$RUNNER_TEMP/native_inventory.py"'),
                        text.index("ref: ${{ inputs.ref }}"))
        steps = re.findall(r"(?m)^      - (?:name: (.*)|uses: .*)$", text)
        run = steps.index("Real MON, MGR and opt-in OSD protocol verification")
        # The snapshot directly precedes the runner, and the record directly
        # follows it, before any other step can delay it past the reaper.
        self.assertEqual(steps[run - 1], "Record the engine's resources before the fixture runner")
        self.assertEqual(steps[run + 1], "Record what the job still owns after the fixture runner")
        self.assertLess(run + 1, steps.index("Record the scenario result"))
        before = self.step(text, "Record the engine's resources before the fixture runner")
        self.assertIn("id: inventory_before", before)
        self.assertIn('native_inventory.py" snapshot --directory "$RUNNER_TEMP" >> "$GITHUB_OUTPUT"', before)
        runner = self.step(text, "Real MON, MGR and opt-in OSD protocol verification")
        self.assertIn("TMPDIR: ${{ steps.inventory_before.outputs.tmpdir }}", runner)
        self.assertIn("%s: ${{ steps.inventory_before.outputs.token }}" % inv.TOKEN_VARIABLE, runner)
        self.assertLess(runner.index("integration/run.sh"), runner.index('echo "exited=$(date +%s)" >> "$GITHUB_OUTPUT"'))
        record = self.step(text, "Record what the job still owns after the fixture runner")
        self.assertIn("if: always() && steps.inventory_before.outcome == 'success' && steps.ceph.outcome != 'skipped'",
                      record)
        self.assertIn("RUNNER_EXITED: ${{ steps.ceph.outputs.exited }}", record)
        self.assertIn('native_inventory.py" record --directory "$RUNNER_TEMP" --runner-exited "$RUNNER_EXITED"', record)


if __name__ == "__main__":
    unittest.main()

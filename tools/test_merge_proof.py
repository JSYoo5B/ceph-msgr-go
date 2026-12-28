"""Two pull requests that add native tests merge without registry conflicts.

This is the acceptance test of issue #170 (issue #177). It copies the tracked
files of this checkout into a temporary Git repository, commits them as a
base and makes six branches from it. Each branch adds what the section
"Adding a native test" of .github/scenarios/README.md tells an author to add,
and only that:

- a native test TestCeph<Name>Integration with its scenario row and the SPEC
  path it covers declared beside it (//scenario:row and //scenario:covers in
  its doc comment), its //fixture: sharing line and a cluster-free helper
  test, in a new integration/<name>_test.go;
- the fixture capability the row declares, in a new integration/fixture file
  (defineCapability, or defineExclusiveCapability on a fixture with its own
  default selection), with the public receipt its control writes
  (collectDiagnosticFiles);
- a new owned-pool oracle mode, in its own module
  tools/osd_pool_mode_<name>_oracle.py (@oracle_mode), which the native test
  reads with nativePoolResult into a result type of its own;
- the row's own checks, in a new tools/test_ci_rows_<group>_<name>.py;
- and, from the section "Adding other registrations", a fixture control
  declared beside its function (defineControl) in the capability file, a
  catalog check
  tools/scenario_checks/<name>.py with its tests, a successful-evidence
  family tools/native_evidence_<name>.py with its tests, and a routed RGW
  checkpoint (a TestRGWNative...Integration test of the fixture module with
  its rgw_native=1 row, and its receipt check tools/rgw_native_gate_<name>.py
  with its tests).

Every branch is made from the base and its author's own name only: no
number, name or file is allocated across the branches, and the test
test_branches_are_independent rebuilds each one alone and compares the trees.

Case A merges an OSD branch with an MDS branch, which must merge without a
textual conflict in any file. Case B merges two RBD branches and Case C
merges two controls of the four-OSD erasure topology. Every case requires a
clean merge without conflict resolution. No two branches edit one file, and
each branch edits only its own files.

Case D merges every branch into one tree, again without conflict
resolution, and runs the whole tools test suite (this module excepted), the
.github/scripts tests and every test of the fixture module in it, so that a total or a
shared list reintroduced in any tools test fails here, not only in the
validators named below.

Each merged tree of Cases A to C passes the repository's own validators, run
from that tree: scenario_plan.py validate (catalog, selectors, the fixture's admission
and sharing of every row, and the SPEC path of every //scenario:covers line),
the cluster-free listing tools and the cluster-free tests with their result
gate, every test of the fixture module, every tools/test_ci_rows_* module and
the owned-pool oracle's tests. It also requires that the merged tree reads
both branches' covered paths, that the merged oracle registers both
branches' modes, that the fixture admits them from their declarations and
that the fixture collects both branches' receipts. A
validator that needs a total, a global list or a test-name admission list for
the selections the branches add to (single-OSD legacy rows, the MDS CephFS,
RBD and four-OSD erasure fixtures), or a central list of oracle modes or
collected receipts, fails on a merged tree, because no branch edits one; a
branch that did edit one would conflict in a file outside the area. Checks of
selections no branch adds to are not exercised here. A merged tree that
carries a catalog file again (.github/scenarios/catalog.d or catalog.json) is
refused by the planner, so the rows cannot move back into a shared file.

The test needs git and the Go toolchain of the fixture module, as the other
tools tests do. It runs no cluster. Cases A to C run one after another in one
clone of the branches, so the Go build cache serves the unchanged packages
between them. Case D runs beside them in a clone of its own. Both sides are
mostly one busy process at a time and take about equally long, so the proof
takes the time of the longer side instead of the sum.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import threading
import unittest
import unittest.mock

import go_test_annotations


# Set in the merged tree of Case D, whose whole tools suite runs this module
# too: the nested run skips it instead of repeating the proof.
NESTED = "CEPH_MSGR_MERGE_PROOF_NESTED"
# Set by a Basic CI step whose tools suite leaves this proof to another job
# of that workflow; the value names that job's ID. MergeProofScheduleTest
# requires the named job to run this proof itself, without the variable,
# and to fail when the proof is skipped there.
ELSEWHERE = "CEPH_MSGR_MERGE_PROOF_JOB"
# Set by a workflow step to a directory outside the proof's scratch tree,
# which the step uploads when it fails. Every nested run writes its complete
# output there as soon as it exits (go test runs their -json -fullpath event
# streams), so a failure keeps its first failing test after the scratch tree
# is removed. Unset, nothing outlives the proof.
EVIDENCE = "CEPH_MSGR_MERGE_PROOF_EVIDENCE"
# The bound of each part of a nested failure's message.
SUMMARY_LIMIT = 8000
TAIL_LIMIT = 2000
ROOT = Path(__file__).resolve().parents[1]
README = ROOT / ".github" / "scenarios" / "README.md"
BASIC_CI = ROOT / ".github" / "workflows" / "ci.yml"
SECTION = "## Adding a native test"
OTHER_SECTION = "## Adding other registrations"
TIMEOUT = 1800

BASE_PARAMS = {
    "key": "aes", "service": "aes", "mode": "crc", "family": "4", "stress": "", "runtime": "host",
    "osd": "1", "osd_store": "bluestore", "osd_replicas": "1", "osd_profile": "legacy-v6",
}
ID_PROFILE = "aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6"


class Author:
    """One branch's additions: one native test with the SPEC path it covers,
    one helper, one row, one capability with one receipt, one owned-pool
    oracle mode and the row's own checks."""

    def __init__(self, name, group, path, opt_ins, exclusive, requires, test=None, base=None, id_profile=ID_PROFILE, also=()):
        self.args = (name, group, path, opt_ins, exclusive, requires)
        self.kwargs = dict(test=test, base=base, id_profile=id_profile, also=also)
        self.name = name                      # e.g. OSD, RBDA
        self.snake = "merge_proof_" + name.lower()
        self.slug = "merge-proof-" + name.lower()
        # The SPEC.md environment scope path the test covers.
        self.group, self.path = group, path
        self.test = test or "TestCephMergeProof%sIntegration" % name
        self.helper = "TestMergeProof%sHelper" % name
        self.capability = self.slug
        self.selector = "^%s$" % self.test
        self.id = "%s.%s.t-mergeproof%s" % (group, id_profile, name.lower())
        # A fixture input of this author's own, declared beside its control
        # (defineInput) and set by its row.
        self.input = "merge_proof_" + name.lower()
        self.input_variable = "CEPH_MSGR_TEST_" + self.input.upper()
        self.params = dict(base or BASE_PARAMS, **opt_ins)
        # The four-OSD topology fixes its rows' configuration (its own row
        # checks); a mode there is admitted by a capability, so that row
        # declares the input without setting it.
        self.sets_input = base is None
        if self.sets_input:
            self.params[self.input] = "1"
        # The declared list: this author's capability and any existing one
        # its topology requires, sorted as the catalog requires.
        self.declared = ",".join(sorted((self.capability,) + tuple(also)))
        self.params.update(test_run=self.selector, capabilities=self.declared)
        self.exclusive, self.requires = exclusive, requires
        # The owned-pool oracle mode and the public receipt of the control.
        self.mode = "mergeproof" + name.lower()
        self.receipt = "%s-results.json" % self.slug
        # The other registrations: a fixture control, a catalog check and an
        # evidence family, each named after this author only.
        self.control = self.slug
        self.check = self.snake
        self.family = "mergeproof" + name.lower()
        self.checkpoint = "TestRGWNativeMergeProof%sIntegration" % name
        self.checkpoint_id = "rgw.aes256k.ip4.container.t-rgwmergeproof%s" % name.lower()
        self.gate_marker = "RGW_NATIVE_MERGE_PROOF_%s " % name

    # The files, as an author writes them.

    def native_test(self):
        return ("package integration_test\n\n"
                "import (\n\t\"context\"\n\t\"testing\"\n)\n\n"
                "// %s is a native test of the merge proof (tools/test_merge_proof.py).\n"
                "// It exists only in that test's temporary repository.\n"
                "//\n"
                "%s\n"
                "//scenario:covers %s\n"
                "//fixture:shareable changes nothing outside the temporary repository of the merge proof\n"
                "func %s(t *testing.T) {\n"
                "\tt.Skip(\"merge proof test; selected only in the merge proof's temporary repository\")\n"
                "\tvar result struct {\n\t\tSlot string `json:\"slot\"`\n\t}\n"
                "\tnativePoolResult(t, context.Background(), %s, nil, &result)\n"
                "}\n\n"
                "// %s is the cluster-free helper test of the merge proof.\n"
                "func %s(t *testing.T) {\n"
                "\tif selector := %s; selector[0] != '^' {\n"
                "\t\tt.Fatal(selector)\n"
                "\t}\n"
                "}\n" % (self.test, self.declaration(), self.path, self.test, json.dumps(self.mode), self.helper, self.helper,
                         json.dumps(self.selector)))

    def declaration(self):
        """The row, declared beside the test it selects."""
        written = " ".join("%s=%s" % (name, value) for name, value in self.params.items() if name != "test_run")
        return "//scenario:row %s %s" % (self.id, written)

    def capability_source(self):
        variable = "capMergeProof" + self.name
        if self.exclusive:
            call = "defineExclusiveCapability(%s, %s," % (self.exclusive, json.dumps(self.capability))
        else:
            call = "defineCapability(%s," % json.dumps(self.capability)
        return ("package main\n\n"
                "import \"context\"\n\n"
                "// %s admits the mode of the merge proof's test %s.\n"
                "var %s = %s\n"
                "\t\"admit the merge proof's mode for one test\",\n"
                "\t%s, nil)\n\n"
                "// mergeProof%sMode is the mode that %s admits.\n"
                "func mergeProof%sMode(p profile) bool { return p.admits(%s) }\n\n"
                "// The public receipt of the merge proof's control.\n"
                "var _ = collectDiagnosticFiles(%s)\n\n"
                "// controlMergeProof%s is the merge proof's fixture control; it serves no request.\n"
                "func (c *fixtureCluster) controlMergeProof%s(ctx context.Context, out string) error { return nil }\n\n"
                "var _ = defineControl(%s, controlAfterRanked, (*fixtureCluster).controlMergeProof%s)\n\n"
                "// mergeProof%sInput is the merge proof's fixture input, set by its row.\n"
                "var mergeProof%sInput = defineInput(%s, \"0\")\n"
                % (variable, self.test, variable, call, json.dumps(self.requires), self.name, variable, self.name, variable,
                   json.dumps(self.receipt), self.name, self.name, json.dumps(self.control), self.name,
                   self.name, self.name, json.dumps(self.input)))

    def oracle_mode(self):
        return ('"""Owned-pool oracle mode %s of the merge proof (tools/test_merge_proof.py).\n\n'
                "It exists only in that test's temporary repository.\n"
                '"""\n'
                "import osd_pool_oracle as pool\n"
                "from osd_pool_oracle import oracle_mode\n\n\n"
                "# %s reports the name of owned slot 1 and sends no command.\n"
                "@oracle_mode\n"
                "def mode_%s(rados, cluster, request, out):\n"
                "    return {\"slot\": pool.pool_name(1)}\n" % (self.mode, self.mode, self.mode))

    def row_checks(self):
        return ('"""Admission checks for the merge proof\'s %s row."""\n'
                "import re\n"
                "import unittest\n\n"
                "import ci_row_catalog\n\n\n"
                "class MergeProof%sRowsTest(ci_row_catalog.RowsTestCase):\n"
                "    def test_row_selects_only_its_test_with_its_capability(self):\n"
                "        rows = [row for row in self.rows if row.get(\"test_run\") == %r]\n"
                "        self.assertEqual(len(rows), 1)\n"
                "        self.assertEqual(rows[0][\"capabilities\"], %r)\n"
                "        selector = re.compile(rows[0][\"test_run\"])\n"
                "        self.assertEqual({name for name in self.declared if selector.search(name)}, {%r})\n\n\n"
                "if __name__ == \"__main__\":\n"
                "    unittest.main()\n" % (self.name, self.name, self.selector, self.declared, self.test))

    def scenario_check(self):
        return ('"""Catalog check of the merge proof\'s %s branch: its row is declared.\n\n'
                "It exists only in the temporary repository of tools/test_merge_proof.py.\n"
                '"""\n'
                "ROW = %r\n\n\n"
                "def check(context):\n"
                "    return [] if any(row[\"id\"] == ROW for row in context.scenarios) else [ROW + \" is not declared\"]\n"
                % (self.name, self.id))

    def scenario_check_test(self):
        return ('"""Tests of the merge proof\'s %s catalog check."""\n'
                "import unittest\n"
                "from pathlib import Path\n\n"
                "import scenario_checks\n"
                "from scenario_checks import %s as check\n\n\n"
                "class MergeProof%sCheckTest(unittest.TestCase):\n"
                "    def test_check_refuses_a_catalog_without_the_row(self):\n"
                "        context = scenario_checks.ScenarioContext(root=Path(\".\"), document={}, scenarios=[{\"id\": check.ROW}])\n"
                "        self.assertEqual(check.check(context), [])\n"
                "        self.assertEqual(check.check(scenario_checks.ScenarioContext(root=Path(\".\"), document={}, scenarios=[])),\n"
                "                         [check.ROW + \" is not declared\"])\n\n\n"
                "if __name__ == \"__main__\":\n"
                "    unittest.main()\n" % (self.name, self.check, self.name))

    def evidence_family(self):
        return ('"""Successful-evidence family of the merge proof\'s %s row.\n\n'
                "It exists only in the temporary repository of tools/test_merge_proof.py\n"
                "and claims only that row; it never collects a bundle.\n"
                '"""\n'
                "import native_evidence as evidence\n\n"
                "KIND = %r\n"
                "ROW = %r\n"
                "TEST = %r\n"
                "FILES = {\"tests.json\", \"runtime.json\"}\n"
                "CAPABILITIES = %r\n"
                "PARAMS = %r\n"
                "PROFILES = [dict(evidence.DEFAULTS, **{key: value for key, value in PARAMS.items() if key in evidence.DEFAULTS})]\n\n\n"
                "def claims(matrix):\n    return matrix.get(\"scenario\") == ROW\n\n\n"
                "def scenario_id(profile):\n    return ROW\n\n\n"
                "def selector(profile):\n    return profile[\"test_run\"]\n\n\n"
                "def runtime_facts(raw, ctx):\n    raise evidence.EvidenceError(\"merge-proof-family\")\n\n\n"
                "def gate(raw_tests):\n    return evidence.tests_projection(raw_tests, TEST)\n\n\n"
                "def project(receipts, tests, ctx):\n    raise evidence.EvidenceError(\"merge-proof-family\")\n\n\n"
                "def validate(payloads, ctx):\n    raise evidence.EvidenceError(\"merge-proof-family\")\n"
                % (self.name, "%s-success" % self.slug, self.id, self.test, self.declared, self.params))

    def evidence_family_test(self):
        return ('"""Tests of the merge proof\'s %s evidence family."""\n'
                "import unittest\n\n"
                "import native_evidence as evidence\n\n\n"
                "class MergeProof%sFamilyTest(unittest.TestCase):\n"
                "    def test_family_claims_only_its_row(self):\n"
                "        family = evidence.families()[%r]\n"
                "        self.assertTrue(family.claims({\"scenario\": family.ROW}))\n"
                "        self.assertFalse(family.claims({\"scenario\": family.ROW + \".other\"}))\n\n\n"
                "if __name__ == \"__main__\":\n"
                "    unittest.main()\n" % (self.name, self.name, self.family))

    def checkpoint_test(self):
        return ("package main\n\n"
                "import \"testing\"\n\n"
                "// %s is a routed RGW checkpoint of the merge proof (tools/test_merge_proof.py).\n"
                "// It exists only in that test's temporary repository.\n"
                "//\n"
                "//scenario:row %s key=aes256k service=aes256k family=4 stress= rgw_native=1\n"
                "//fixture:isolated would start its own owned RGW cluster; it exists only in the merge proof\n"
                "func %s(t *testing.T) {\n"
                "\tt.Skip(\"merge proof checkpoint; selected only in the merge proof's temporary repository\")\n"
                "}\n" % (self.checkpoint, self.checkpoint_id, self.checkpoint))

    def gate_module(self):
        return ('"""Receipt check of %s for tools/rgw_native_gate.py.\n\n'
                "It exists only in the temporary repository of tools/test_merge_proof.py.\n"
                '"""\n'
                "TEST = %r\n"
                "MARKER = %r\n\n\n"
                "def check(line, gate):\n"
                "    \"\"\"(problems, summary fields) of the one receipt line.\"\"\"\n"
                "    return ([] if gate.SOURCE in line else [\"merge proof receipt lacks its pinned source\"]), {}\n"
                % (self.checkpoint, self.checkpoint, self.gate_marker))

    def gate_test(self):
        return ('"""Receipt tests of %s."""\n'
                "import unittest\n\n"
                "import rgw_native_gate as gate\n"
                "import rgw_native_gate_%s as checkpoint\n"
                "from test_rgw_native_gate import IMAGE, stream\n\n"
                "SAMPLE = checkpoint.MARKER + \"image=%%s source=%%s\" %% (IMAGE, gate.SOURCE)\n\n\n"
                "class MergeProof%sReceiptTest(unittest.TestCase):\n"
                "    def test_receipt_names_the_source(self):\n"
                "        self.assertTrue(gate.verify(stream(checkpoint.TEST), checkpoint.TEST)[\"passed\"])\n\n\n"
                "if __name__ == \"__main__\":\n"
                "    unittest.main()\n" % (self.checkpoint, self.snake, self.name))

    def paths(self):
        return {
            "test": "integration/%s_test.go" % self.snake,
            "capability": "integration/fixture/%s.go" % self.snake,
            "checks": "tools/test_ci_rows_%s_%s.py" % (self.group.replace("-", "_"), self.snake),
            "mode": "tools/osd_pool_mode_%s_oracle.py" % self.mode,
            "scenario_check": "tools/scenario_checks/%s.py" % self.check,
            "scenario_check_test": "tools/test_scenario_check_%s.py" % self.check,
            "family": "tools/native_evidence_%s.py" % self.family,
            "family_test": "tools/test_native_%s_evidence.py" % self.family,
            "checkpoint": "integration/fixture/rgw_native_%s_test.go" % self.snake,
            "gate": "tools/rgw_native_gate_%s.py" % self.snake,
            "gate_test": "tools/test_rgw_native_gate_%s.py" % self.snake,
        }

    def files(self):
        """{path: text} of every file this author adds."""
        paths = self.paths()
        return {paths["test"]: self.native_test(), paths["capability"]: self.capability_source(),
                paths["checks"]: self.row_checks(), paths["mode"]: self.oracle_mode(),
                paths["scenario_check"]: self.scenario_check(), paths["scenario_check_test"]: self.scenario_check_test(),
                paths["family"]: self.evidence_family(), paths["family_test"]: self.evidence_family_test(),
                paths["checkpoint"]: self.checkpoint_test(), paths["gate"]: self.gate_module(),
                paths["gate_test"]: self.gate_test()}


# Two controls of the four-OSD erasure topology, the most frequent kind of
# new row. ECA declares its own mode capability beside the existing
# osd-erasure-width; ECB admits its test by an exclusive capability of its
# own (defineExclusiveCapability), the other path the README names.
ERASURE_PARAMS = {"key": "aes256k", "service": "aes256k", "family": "4", "stress": "", "runtime": "container",
                  "osd": "1", "osd_store": "bluestore", "osd_replicas": "4", "osd_profile": "replicated-pg-v8"}
ERASURE_ID_PROFILE = "aes256k.ip4.container.osd-store-bluestore.osd-replicas-4.osd-profile-replicated-pg-v8"
AUTHORS = {
    "osd": Author("OSD", "osd", "CLIENT to OSD", {}, None, "OSD=1 OSD_STORE=bluestore OSD_REPLICAS=1 OSD_PROFILE=legacy-v6"),
    "mds": Author("MDS", "mds-cephfs", "CLIENT to MDS/CephFS", {"mds_fresh": "1", "mds_cephfs": "1"}, "fixtureMDSCephFS", "MDS_FRESH=1 MDS_CEPHFS=1"),
    "rbda": Author("RBDA", "rbd", "RBD underlying I/O", {"rbd": "1"}, "fixtureRBD", "RBD=1"),
    "rbdb": Author("RBDB", "rbd", "RBD underlying I/O", {"rbd": "1"}, "fixtureRBD", "RBD=1"),
    "eca": Author("ECA", "osd", "CLIENT to OSD", {}, None, "OSD=1 OSD_STORE=bluestore OSD_REPLICAS=4",
                  test="TestCephOSDErasureMergeProofECAIntegration", base=ERASURE_PARAMS, id_profile=ERASURE_ID_PROFILE,
                  also=("osd-erasure-width",)),
    "ecb": Author("ECB", "osd", "CLIENT to OSD", {}, "fixtureOSDErasureCapacity", "OSD=1 OSD_STORE=bluestore OSD_REPLICAS=4",
                  test="TestCephOSDErasureMergeProofECBIntegration", base=ERASURE_PARAMS, id_profile=ERASURE_ID_PROFILE),
}


class Repository:
    """A temporary Git repository isolated from the user's and the system's
    Git configuration."""

    def __init__(self, path):
        self.path = path
        config = path.parent / "gitconfig"
        config.write_text("", encoding="utf-8")
        self.env = dict(os.environ, GIT_CONFIG_GLOBAL=str(config), GIT_CONFIG_NOSYSTEM="1",
                        GIT_TERMINAL_PROMPT="0", LC_ALL="C", PYTHONDONTWRITEBYTECODE="1")
        for name in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_OBJECT_DIRECTORY",
                     "GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT", "GIT_ATTR_SOURCE"):
            self.env.pop(name, None)
        # The user's attributes file (merge drivers such as merge=union) and
        # excludes file are read even without a global config; empty both.
        self.isolation = ("-c", "core.attributesFile=" + str(config), "-c", "core.excludesFile=" + str(config))

    def run(self, *args, check=True, cwd=None):
        result = subprocess.run(list(args), cwd=str(cwd or self.path), env=self.env, capture_output=True,
                                text=True, encoding="utf-8", errors="replace", timeout=TIMEOUT)
        if check and result.returncode != 0:
            raise AssertionError("%s failed with status %d:\n%s\n%s" % (" ".join(args), result.returncode,
                                                                        result.stdout[-4000:], result.stderr[-4000:]))
        return result

    def git(self, *args, check=True):
        return self.run("git", *self.isolation, "-c", "user.name=Merge proof", "-c", "user.email=merge-proof@example.invalid",
                        "-c", "core.autocrlf=false", "-c", "commit.gpgsign=false", "-c", "rerere.enabled=false",
                        # No background gc, maintenance or file monitor writes
                        # into the repository while it is removed.
                        "-c", "gc.auto=0", "-c", "maintenance.auto=false", "-c", "core.fsmonitor=false",
                        *args, check=check)

    def read(self, relative):
        return (self.path / relative).read_bytes().decode("utf-8")

    def write(self, relative, text):
        target = self.path / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(text.encode("utf-8"))


def copy_tracked(source, target):
    listing = subprocess.run(["git", "-C", str(source), "ls-files", "-z"], capture_output=True, timeout=120)
    if listing.returncode != 0:
        raise AssertionError("git cannot list the tracked files of %s: %s" % (source, listing.stderr.decode(errors="replace")))
    count = 0
    for name in listing.stdout.decode("utf-8").split("\0"):
        origin = source / name
        if not name or not origin.is_file() or origin.is_symlink():
            continue
        destination = target / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(origin, destination)
        count += 1
    return count


def remove_tree(path):
    def writable(function, name, _):
        # Read-only files (Git objects on Windows) need write permission to be
        # removed; a directory keeps read and search permission.
        os.chmod(name, stat.S_IRWXU)
        function(name)
    if sys.version_info >= (3, 12):
        shutil.rmtree(path, onexc=writable)
    else:
        shutil.rmtree(path, onerror=writable)


def preserve(name, text):
    """Write a nested run's output to the evidence directory, if one is set;
    returns where it went, or None."""
    directory = os.environ.get(EVIDENCE)
    if not directory:
        return None
    target = Path(directory) / name
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(text.encode("utf-8"))
    return target


def text_projection(events):
    """The -v text of a go test -json stream: the Output of each event in
    order. A line that is not an event (output go test prints itself) is kept
    as it is."""
    parts = []
    for line in events.splitlines(keepends=True):
        try:
            event = json.loads(line)
        except ValueError:
            event = None
        if isinstance(event, dict) and isinstance(event.get("Action"), str):
            if isinstance(event.get("Output"), str):
                parts.append(event["Output"])
        else:
            parts.append(line)
    return "".join(parts)


def unescape(value):
    return value.replace("%3A", ":").replace("%2C", ",").replace("%0A", "\n").replace("%0D", "\r").replace("%25", "%")


def bounded(text, limit):
    return text if len(text) <= limit else text[:limit] + "\n[truncated]"


def go_failure_summary(events, status, root):
    """The failed tests of a go test -json stream, first failure first, with
    their file:line assertions, as tools/go_test_annotations.py reports them
    for the unit jobs; bounded plain text, not workflow commands."""
    lines = []
    for annotation in go_test_annotations.annotations(events.splitlines(), status, root):
        match = re.fullmatch(r"::error (?:file=([^,]*),line=(\d+),)?title=[^:]*::(.*)", annotation, re.S)
        lines.append(unescape(match.group(3)) if match else annotation)
    return bounded("\n".join(lines), SUMMARY_LIMIT)


def unittest_failure_summary(output):
    """The FAIL and ERROR headers of a unittest run, in the order it reports
    them, so the first failures survive when the output is long."""
    headers = re.findall(r"(?m)^(?:FAIL|ERROR): .*$", output)
    return bounded("\n".join(headers), SUMMARY_LIMIT)


def indent(text):
    return "".join("    " + line for line in text.splitlines(keepends=True))


def kept(path):
    if path is None:
        return "not retained (%s is not set)" % EVIDENCE
    return str(path)


def dispatched(plan):
    """Every job of a printed plan, in batch order (scenario_plan.py plan)."""
    return [job for chunk in plan["batches"] for job in chunk["include"]]


def nested_go(name, args, cwd, env, root):
    """Run one nested go test with -json -fullpath and return its -v text.

    The event stream and stderr are preserved before anything is checked,
    and a nonzero exit fails with the first failed tests and their
    assertions (tools/go_test_annotations.py), not only the last lines."""
    command = ["go", "test", "-json", "-fullpath", *args]
    run = subprocess.run(command, cwd=str(cwd), env=env, capture_output=True, text=True, encoding="utf-8",
                         errors="replace", timeout=TIMEOUT)
    events = preserve(name + ".jsonl", run.stdout)
    preserve(name + ".stderr.txt", run.stderr)
    text = text_projection(run.stdout)
    if run.returncode != 0:
        raise AssertionError("%s (in %s) exited with status %d.\nFailed tests, first failure first:\n%s\n"
                             "Last output:\n%s\nstderr:\n%s\nFull event stream: %s"
                             % (" ".join(command), name, run.returncode,
                                indent(go_failure_summary(run.stdout, run.returncode, root)),
                                indent(text[-TAIL_LIMIT:]), indent(run.stderr[-TAIL_LIMIT:]), kept(events)))
    return text


def nested_python(name, args, cwd, env):
    """Run one nested unittest suite; its output is preserved before it is
    checked, and a failure names every failed test, not only the last
    lines."""
    run = subprocess.run(args, cwd=str(cwd), env=env, capture_output=True, text=True, encoding="utf-8",
                         errors="replace", timeout=TIMEOUT)
    output = run.stdout + run.stderr
    log = preserve(name + ".txt", output)
    if run.returncode != 0:
        raise AssertionError("%s (in %s) exited with status %d.\nFailed tests:\n%s\nLast output:\n%s\nFull output: %s"
                             % (" ".join(args), name, run.returncode, indent(unittest_failure_summary(output)),
                                indent(output[-SUMMARY_LIMIT:]), kept(log)))
    return run


def readme_patterns(text=None, section=SECTION):
    """The file patterns of a README section ("Adding a native test", or
    "Adding other registrations")."""
    text = README.read_text(encoding="utf-8") if text is None else text
    if section not in text:
        raise AssertionError("the scenario README has no section %r" % section)
    body = text.split(section, 1)[1].split("\n## ", 1)[0]
    patterns = re.findall(r"(?m)^- `([^`]+)`", body)
    # A <placeholder> is one path component part; the rest is literal.
    return [(pattern, re.compile("^%s$" % "[A-Za-z0-9_.-]+".join(map(re.escape, re.split(r"<[^<>/]+>", pattern)))))
            for pattern in patterns]


@unittest.skipIf(os.environ.get(NESTED) == "1", "running inside the merge proof's own merged tree")
@unittest.skipIf(bool(os.environ.get(ELSEWHERE)), "the Basic CI job %s runs the merge proof" % os.environ.get(ELSEWHERE))
class MergeProofTest(unittest.TestCase):
    # The two long parts of the proof, once a test asked for either (`part`).
    pool, parts = None, None

    @classmethod
    def setUpClass(cls):
        if shutil.which("git") is None or shutil.which("go") is None:
            raise AssertionError("the merge proof needs git and go on PATH")
        cls.scratch = Path(tempfile.mkdtemp(prefix="merge-proof-"))
        try:
            cls.repo = Repository(cls.scratch / "repo")
            cls.repo.path.mkdir()
            cls.copied = copy_tracked(ROOT, cls.repo.path)
            cls.repo.git("init", "-q")
            cls.repo.git("checkout", "-q", "-b", "base")
            cls.repo.git("add", "--all", ".")
            cls.repo.git("commit", "-q", "--no-verify", "-m", "base")
            cls.base_ids = cls.repo.run(sys.executable, "tools/scenario_plan.py", "list").stdout.split()
            cls.base_rows = int(cls.repo.run(sys.executable, "-c", "import scenario_plan; print(len(scenario_plan.load_catalog()))",
                                             cwd=cls.repo.path / "tools").stdout)
            cls.branches = {}
            for key, author in AUTHORS.items():
                cls.branches[key] = cls.author_branch(author)
        except BaseException:
            remove_tree(cls.scratch)
            raise

    @classmethod
    def tearDownClass(cls):
        # No nested run may still use the tree that is removed.
        if cls.pool is not None:
            cls.pool.shutdown(wait=True)
        remove_tree(cls.scratch)

    @classmethod
    def clone(cls, name):
        """A repository of its own with every branch of cls.repo."""
        repo = Repository(cls.scratch / name)
        repo.path.mkdir()
        repo.git("init", "-q")
        repo.git("fetch", "-q", str(cls.repo.path), "+refs/heads/*:refs/heads/*")
        return repo

    def part(self, name):
        """Finish one of the two long parts and raise its failure here.

        The first call starts both, each in its own clone, so the order of
        the tests does not matter and each part fails only its own test. The
        first caller's duration covers most of the time of both."""
        cls = type(self)
        if cls.parts is None:
            cls.pool = ThreadPoolExecutor(max_workers=2)
            cls.parts = {"pairs": cls.pool.submit(lambda: self.compose_pairs(cls.clone("pairs"))),
                         "whole": cls.pool.submit(lambda: self.compose_whole(cls.clone("whole")))}
        cls.parts[name].result()

    @classmethod
    def author_branch(cls, author, branch=None):
        """Make the author's branch from the base; it reads only the base
        tree and the author's own attributes."""
        repo, paths = cls.repo, author.paths()
        branch = branch or "add-" + author.name.lower()
        repo.git("checkout", "-q", "-f", "-b", branch, "base")
        for path, text in author.files().items():
            repo.write(path, text)
        repo.git("add", "--", *paths.values())
        repo.git("commit", "-q", "--no-verify", "-m", "add " + author.test)
        return branch

    def changed(self, branch):
        return set(self.repo.git("diff", "--name-only", "base", branch).stdout.split())

    def merge(self, repo, ours, theirs):
        """Require a clean merge commit of the independently registered rows."""
        tips = [repo.git("rev-parse", "--verify", branch + "^{commit}").stdout.strip() for branch in (ours, theirs)]
        repo.git("checkout", "-q", "-f", ours)
        result = repo.git("merge", "--no-ff", "--no-edit", theirs, check=False)
        unmerged = set(repo.git("diff", "--name-only", "--diff-filter=U").stdout.split())
        self.assertEqual(unmerged, set(), "independent registrations conflict")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(repo.git("rev-list", "--parents", "-n", "1", "HEAD").stdout.split()[1:], tips)
        self.assertEqual(repo.git("status", "--porcelain", "--untracked-files=no").stdout, "")
        return unmerged

    def validate(self, repo, authors):
        """Run the validators of the merged tree in it and check they saw the
        added rows, tests and capabilities."""
        python = sys.executable
        case = "-".join(author.name.lower() for author in authors)
        added = [author.id for author in authors] + [author.checkpoint_id for author in authors]
        listed = repo.run(python, "tools/scenario_plan.py", "list").stdout.split()
        self.assertEqual(sorted(sid for sid in listed if sid not in self.base_ids), sorted(added))
        validate = repo.run(python, "tools/scenario_plan.py", "validate", check=False)
        self.assertEqual(validate.returncode, 0, "scenario_plan.py validate refused the merged tree:\n" + validate.stderr[-6000:])
        rows = int(re.search(r"catalog valid: (\d+) scenarios", validate.stdout).group(1))
        self.assertEqual(rows, self.base_rows + 2 * len(authors))
        for author in authors:
            plan = json.loads(repo.run(python, "tools/scenario_plan.py", "plan", "--select", author.id).stdout)
            self.assertEqual(dispatched(plan), [dict(author.params, scenario=author.id)])
            # The row's own fixture input reaches the runner by rule.
            env = repo.run(python, "tools/scenario_plan.py", "env", author.id).stdout
            self.assertEqual("export %s=" % author.input_variable in env, author.sets_input, author.id)
        # A catalog file brought back next to the declarations is refused.
        for retired in (".github/scenarios/catalog.d/_catalog.json", ".github/scenarios/catalog.json"):
            repo.write(retired, "{}\n")
            refused = repo.run(python, "tools/scenario_plan.py", "list", check=False)
            (repo.path / retired).unlink()
            self.assertEqual(refused.returncode, 2, retired)
            self.assertIn("rows are declared beside their tests; remove this catalog file", refused.stderr)
        shutil.rmtree(repo.path / ".github" / "scenarios" / "catalog.d")
        self.assertEqual(repo.git("status", "--porcelain").stdout, "")

        repo.run(python, "tools/cluster_free_tests.py", "check")
        selector = repo.run(python, "tools/cluster_free_tests.py", "selector").stdout.strip()
        names = set(selector[2:-2].split("|"))
        for author in authors:
            self.assertIn(author.helper, names)
            self.assertNotIn(author.test, names)
        env = dict(repo.env, GOWORK="off", CGO_ENABLED="0")
        # The result gate reads the -v text, projected from the events.
        text = nested_go(case + "-cluster-free", ["-mod=readonly", "-count=1", "-v", "-run", selector, "./integration"],
                         repo.path, env, repo.path)
        log = self.scratch / "cluster-free.log"
        log.write_bytes(text.encode("utf-8"))
        repo.run(python, "tools/cluster_free_tests.py", "verify", "--log", str(log))

        # The one reader of the //scenario: lines reads both branches'
        # covered paths, which validate checked against SPEC.md above.
        covered = repo.run(python, "-c", "import scenario_declarations as d; print('\\n'.join('%s %s' % c[:2] for c in"
                           " d.coverage(d.tree_sources(d.Path('..')))))", cwd=repo.path / "tools").stdout.splitlines()
        for author in authors:
            self.assertIn("%s %s" % (author.test, author.path), covered)

        fixture = nested_go(case + "-fixture", ["-mod=readonly", "-count=1", "-v", "./..."],
                            repo.path / "integration" / "fixture", env, repo.path)
        for test in ("TestFixtureCapabilityDefinitions", "TestCatalogRowsAreAdmittedByTheFixture",
                     "TestCICatalogInventory",
                     "TestExclusiveCapabilityAdmitsOneTestOfItsOwnFixture",
                     "TestOwnedPoolOracleModesAreDeclaredBesideTheirHandlers", "TestDiagnosticFilesAreDeclaredBesideTheirControls",
                     "TestSaveMetadataCopiesOnlyDeclaredFiles"):
            self.assertRegex(fixture, r"(?m)^--- PASS: %s \(" % test)
        # The fixture admits both branches' modes from their own modules and
        # collects both branches' receipts, though neither edited a list.
        admitted = set(re.search(r"declared owned-pool oracle modes: ([a-z0-9 ]+)", fixture).group(1).split())
        collected = set(re.search(r"declared diagnostic files: (\S+(?: \S+)*)", fixture).group(1).split())
        for author in authors:
            self.assertTrue(author.mode in admitted, "the merged fixture does not admit mode " + author.mode)
            self.assertTrue(author.receipt in collected, "the merged fixture does not collect " + author.receipt)
        # The fixture polls both branches' controls, though neither edited a
        # sequence.
        polled = set(re.search(r"declared fixture controls after the recorded order: ([a-z0-9 -]*)", fixture).group(1).split())
        for author in authors:
            self.assertIn(author.control, polled, "the merged fixture does not poll control " + author.control)
        # Validate ran both branches' checks, and the collector reads both
        # families.
        checks = repo.run(python, "-c", "import scenario_checks as c; print(' '.join(path.stem for path in c.modules()))",
                          cwd=repo.path / "tools").stdout.split()
        families = repo.run(python, "-c", "import native_evidence as e; print(' '.join(sorted(e.families())))",
                            cwd=repo.path / "tools").stdout.split()
        routed = repo.run(python, "-c", "import rgw_native_gate as g; print(' '.join(g.TESTS))", cwd=repo.path / "tools").stdout.split()
        for author in authors:
            self.assertIn(author.checkpoint, routed, "the merged gate does not verify " + author.checkpoint)
            job = dispatched(json.loads(repo.run(python, "tools/scenario_plan.py", "plan", "--select", author.checkpoint_id).stdout))
            self.assertEqual([entry.get("test_run") for entry in job], ["^%s$" % author.checkpoint])
            self.assertIn(author.check, checks)
            self.assertIn(author.family, families)
            job = dispatched(json.loads(repo.run(python, "tools/scenario_plan.py", "plan", "--select", author.id).stdout))[0]
            step = subprocess.run([python, "tools/native_evidence.py", "family"], cwd=str(repo.path), capture_output=True,
                                  text=True, env=dict(repo.env, MATRIX_JSON=json.dumps(job)), timeout=TIMEOUT)
            self.assertEqual((step.returncode, step.stdout), (0, "family=%s\n" % author.family), step.stderr)
        # The oracle itself registers both modes, and its own tests pass.
        registered = repo.run(python, "-c", "import osd_pool_oracle as o; print(' '.join(sorted(o.HANDLERS)))",
                              cwd=repo.path / "tools").stdout.split()
        self.assertEqual(set(registered), admitted)
        oracle_tests = nested_python(case + "-owned-pool-oracle", [python, "-m", "unittest", "test_osd_pool_oracle", "-v"],
                                     repo.path / "tools", repo.env)
        self.assertRegex(oracle_tests.stderr, r"test_registered_modes_are_exactly_the_declared_ones .*\.\.\. ok")

        repo.run(python, "-m", "unittest", "discover", "-s", "tools", "-p", "test_scenario_catalog.py")

        checks = nested_python(case + "-row-checks", [python, "-m", "unittest", "discover", "-s", "tools", "-p", "test_ci_rows_*.py", "-v"],
                               repo.path, repo.env)
        for author in authors:
            self.assertRegex(checks.stderr, r"test_row_selects_only_its_test_with_its_capability \(test_ci_rows_[a-z_]+%s\.MergeProof%sRowsTest"
                             % (author.snake, author.name))

    def test_branches_edit_only_the_files_the_readme_names(self):
        text = self.repo.read(".github/scenarios/README.md")
        native, other = readme_patterns(text), readme_patterns(text, OTHER_SECTION)
        self.assertTrue(native)
        self.assertTrue(other)
        for key, branch in self.branches.items():
            changed = self.changed(branch)
            self.assertEqual(changed, set(AUTHORS[key].paths().values()))
            for path in changed:
                self.assertTrue([pattern for pattern, compiled in native + other if compiled.match(path)],
                                "%s edits %s, which the README sections do not name" % (branch, path))
            # Every file a native test needs, and every other registration.
            for pattern, compiled in native + other:
                self.assertTrue([path for path in changed if compiled.match(path)], "%s edits no %s" % (branch, pattern))

    def test_branches_are_independent(self):
        """Each branch is the same when its author is alone: no ID, number or
        file depends on the other authors or on the order they branch in."""
        for key in reversed(list(AUTHORS)):
            original = AUTHORS[key]
            alone = Author(*original.args, **original.kwargs)
            branch = self.author_branch(alone, "alone-" + key)
            self.assertEqual(self.repo.git("rev-parse", branch + "^{tree}").stdout,
                             self.repo.git("rev-parse", self.branches[key] + "^{tree}").stdout, key)
        keys = list(AUTHORS)
        for index, first in enumerate(keys):
            for second in keys[index + 1:]:
                self.assertEqual(self.changed(self.branches[first]) & self.changed(self.branches[second]),
                                 set(), "%s and %s edit a shared file" % (first, second))

    def test_merges_compose_and_validate(self):
        """Cases A to C: two branches in one tree, and its own validators."""
        self.part("pairs")

    def test_every_branch_composes_and_passes_the_whole_tools_suite(self):
        """Case D: all branches in one tree, and every tools test in it."""
        self.part("whole")

    def compose_pairs(self, repo):
        # Case A: different areas, no textual conflict in any file.
        self.assertEqual(self.merge(repo, self.branches["osd"], self.branches["mds"]), set(),
                         "two branches of different areas conflict")
        self.validate(repo, [AUTHORS["osd"], AUTHORS["mds"]])

        # Case B: two additions to one area must also merge cleanly.
        self.same_area(repo, "rbda", "rbdb")
        # Case C: two controls of the four-OSD erasure topology in one area.
        self.same_area(repo, "eca", "ecb")

    def compose_whole(self, repo):
        keys = list(AUTHORS)
        repo.git("checkout", "-q", "-f", "-B", "all", self.branches[keys[0]])
        for key in keys[1:]:
            self.merge(repo, "all", self.branches[key])
        env = dict(repo.env, GOWORK="off", **{NESTED: "1"})
        env.pop(EVIDENCE, None)
        nested_python("all-tools-suite", [sys.executable, "-m", "unittest", "discover", "-s", "tools", "-p", "test_*.py"],
                      repo.path, env)
        nested_python("all-scripts-suite", [sys.executable, "-m", "unittest", "discover", "-s", ".github/scripts", "-p", "test_*.py"],
                      repo.path, env)
        nested_go("all-fixture", ["-mod=readonly", "-count=1", "./..."], repo.path / "integration" / "fixture", env, repo.path)
        self.assertEqual(repo.git("status", "--porcelain", "--untracked-files=no").stdout, "")

    def same_area(self, repo, first, second):
        ours, theirs = AUTHORS[first], AUTHORS[second]
        self.assertNotEqual(ours.paths()["test"], theirs.paths()["test"])
        self.merge(repo, self.branches[first], self.branches[second])
        for author in (ours, theirs):
            self.assertIn(author.declaration(), repo.read(author.paths()["test"]))
            self.assertIn("//scenario:covers %s\n" % author.path, repo.read(author.paths()["test"]))
        self.validate(repo, [ours, theirs])


class ProofPartsTest(unittest.TestCase):
    def test_the_long_parts_overlap_and_fail_only_their_own_test(self):
        # Each part reaches the barrier only while the other one is running.
        both = threading.Barrier(2, timeout=60)

        class Parts(MergeProofTest):
            pool, parts = None, None  # not those of a proof that already ran
            clone = classmethod(lambda cls, name: name)

            def compose_pairs(self, repo):
                both.wait()
                raise AssertionError("refused in " + repo)

            def compose_whole(self, repo):
                both.wait()

        proof = Parts("test_merges_compose_and_validate")
        self.addCleanup(lambda: Parts.pool.shutdown(wait=True))
        proof.test_every_branch_composes_and_passes_the_whole_tools_suite()
        with self.assertRaisesRegex(AssertionError, "^refused in pairs$"):
            proof.test_merges_compose_and_validate()


class NestedRunReportTest(unittest.TestCase):
    """A nested run that fails reports its first failed test and keeps its
    whole output outside the scratch tree, which the proof removes."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory(prefix="merge-proof-report-")
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.evidence = self.root / "evidence"

    def test_the_summary_keeps_the_first_failure_that_a_tail_loses(self):
        source = self.root / "integration" / "early_test.go"
        events = [{"Action": "run", "Package": "example.invalid/m/integration", "Test": "TestEarly"},
                  {"Action": "output", "Package": "example.invalid/m/integration", "Test": "TestEarly",
                   "Output": "    %s:12: the early assertion\n" % source},
                  {"Action": "fail", "Package": "example.invalid/m/integration", "Test": "TestEarly"}]
        for number in range(700):
            name = "TestLater%03d" % number
            events += [{"Action": "output", "Package": "example.invalid/m/integration", "Test": name,
                        "Output": "--- PASS: %s (0.00s)\n" % name},
                       {"Action": "pass", "Package": "example.invalid/m/integration", "Test": name}]
        events.append({"Action": "fail", "Package": "example.invalid/m/integration"})
        stream = "".join(json.dumps(event) + "\n" for event in events)
        self.assertNotIn("the early assertion", text_projection(stream)[-6000:])
        summary = go_failure_summary(stream, 1, self.root)
        self.assertIn("TestEarly", summary)
        self.assertIn("integration/early_test.go:12: the early assertion", summary)
        self.assertNotIn("::error", summary)
        self.assertLessEqual(len(summary), SUMMARY_LIMIT + len("\n[truncated]"))

    def test_a_failing_nested_go_test_keeps_its_status_events_and_assertion(self):
        if shutil.which("go") is None:
            raise AssertionError("the merge proof needs go on PATH")
        module = self.root / "module"
        module.mkdir()
        (module / "go.mod").write_bytes(b"module example.invalid/m\n\ngo 1.21\n")
        (module / "m_test.go").write_bytes(
            b'package m\n\nimport "testing"\n\nfunc TestFirst(t *testing.T) { t.Fatal("the first assertion") }\n\n'
            b'func TestSecond(t *testing.T) {}\n')
        env = dict(os.environ, GOWORK="off", GOFLAGS="", CGO_ENABLED="0")
        with unittest.mock.patch.dict(os.environ, {EVIDENCE: str(self.evidence)}):
            with self.assertRaises(AssertionError) as failure:
                nested_go("case-cluster-free", ["-count=1", "-v", "./..."], module, env, self.root)
            message = str(failure.exception)
            self.assertIn("exited with status 1", message)
            self.assertIn("TestFirst", message)
            self.assertIn("module/m_test.go:5: the first assertion", message)
            kept_events = self.evidence / "case-cluster-free.jsonl"
            self.assertIn(str(kept_events), message)
            self.assertIn('"Action":"fail"', kept_events.read_text(encoding="utf-8"))
            self.assertTrue((self.evidence / "case-cluster-free.stderr.txt").is_file())
            # A passing run returns the -v text that the result gate reads.
            (module / "m_test.go").write_bytes(b'package m\n\nimport "testing"\n\nfunc TestFirst(t *testing.T) {}\n')
            text = nested_go("case-passing", ["-count=1", "-v", "./..."], module, env, self.root)
            self.assertRegex(text, r"(?m)^--- PASS: TestFirst \([^\r\n]*\)$")
        with unittest.mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop(EVIDENCE, None)
            with self.assertRaises(AssertionError) as failure:
                (module / "m_test.go").write_bytes(b'package m\n\nimport "testing"\n\nfunc TestFirst(t *testing.T) { t.Fail() }\n')
                nested_go("unkept", ["-count=1", "./..."], module, env, self.root)
            self.assertIn("not retained (%s is not set)" % EVIDENCE, str(failure.exception))

    def test_a_failing_nested_suite_names_its_first_failure_and_keeps_its_output(self):
        suite = self.root / "suite"
        suite.mkdir()
        cases = "".join("    def test_%03d(self):\n        self.fail('case %03d')\n" % (number, number) for number in range(300))
        (suite / "test_many.py").write_bytes(("import unittest\n\nclass Many(unittest.TestCase):\n" + cases).encode())
        with unittest.mock.patch.dict(os.environ, {EVIDENCE: str(self.evidence)}):
            with self.assertRaises(AssertionError) as failure:
                nested_python("all-tools-suite", [sys.executable, "-m", "unittest", "discover", "-s", str(suite)],
                              self.root, dict(os.environ))
        message = str(failure.exception)
        self.assertIn("FAIL: test_000 (test_many.Many", message)
        self.assertIn("exited with status 1", message)
        self.assertIn("case 299", (self.evidence / "all-tools-suite.txt").read_text(encoding="utf-8"))
        self.assertIn("case 000", (self.evidence / "all-tools-suite.txt").read_text(encoding="utf-8"))


class AuthorInstructionsTest(unittest.TestCase):
    def test_readme_sections_name_the_files(self):
        """Every file an author writes matches a README pattern, and every
        pattern names a file an author writes."""
        patterns = readme_patterns() + readme_patterns(section=OTHER_SECTION)
        paths = Author("X", "g", "CLIENT to OSD", {}, None, "").paths().values()
        for path in paths:
            self.assertTrue([pattern for pattern, compiled in patterns if compiled.match(path)], path)
        for pattern, compiled in patterns:
            self.assertTrue([path for path in paths if compiled.match(path)], pattern)


def workflow_jobs(text):
    """{job ID: job text} of a workflow."""
    body = text.split("\njobs:\n", 1)[1]
    parts = re.split(r"(?m)^  ([A-Za-z0-9_-]+):[ \t]*\n", body)
    return dict(zip(parts[1::2], parts[2::2]))


def job_steps(job):
    return re.split(r"(?m)^      - ", job)[1:]


def step_script(step):
    """The shell script of a step's `run: |` block."""
    return "\n".join(line[10:] for line in step.split("        run: |\n", 1)[1].splitlines())


class MergeProofScheduleTest(unittest.TestCase):
    """A Basic CI step that leaves the merge proof to another job names that
    job, and that job runs the proof and fails when the proof does not run."""

    def setUp(self):
        self.text = BASIC_CI.read_text(encoding="utf-8")
        self.jobs = workflow_jobs(self.text)

    def deferring(self):
        """[(job ID, step, named job)] of the steps that set ELSEWHERE."""
        found = []
        for name, job in self.jobs.items():
            for step in job_steps(job):
                match = re.search(r"(?m)^          %s: (\S+)\s*$" % ELSEWHERE, step)
                if match:
                    found.append((name, step, match.group(1)))
        return found

    def proof_steps(self, job):
        return [step for step in job_steps(self.jobs[job]) if "bash tools/check.sh merge-proof" in step]

    def test_the_deferring_step_names_a_job_that_runs_the_proof(self):
        deferring = self.deferring()
        self.assertTrue(deferring, "no Basic CI step leaves the merge proof to another job")
        for job, step, named in deferring:
            self.assertIn("bash tools/check.sh tools", step, job)
            checks = (ROOT / "tools/check.sh").read_text()
            self.assertIn("-m unittest discover -s tools -p 'test_*.py'", checks.split("    tools)")[1].split(";;")[0])
            self.assertIn("-p 'test_merge_proof.py'", checks.split("    merge-proof)")[1].split(";;")[0])
            self.assertIn(named, self.jobs, "%s leaves the merge proof to %s, which is not a Basic CI job" % (job, named))
            self.assertNotEqual(named, job)
            steps = self.proof_steps(named)
            self.assertEqual(len(steps), 1, "%s does not run the merge proof once" % named)
            self.assertNotRegex(self.jobs[named], r"(?m)^\s+%s:" % ELSEWHERE, "%s would skip the proof it runs" % named)
            # Both jobs run under the same condition, so the proof runs
            # whenever the suite that leaves it does.
            condition = re.compile(r"(?m)^    if: (.+)$")
            self.assertEqual(condition.findall(self.jobs[named]), condition.findall(self.jobs[job]))
            self.assertNotIn("continue-on-error", self.jobs[named])
        # No other workflow leaves the proof to anyone.
        for path in BASIC_CI.parent.glob("*.yml"):
            if path != BASIC_CI:
                self.assertNotRegex(path.read_text(encoding="utf-8"), r"(?m)^\s+%s:" % ELSEWHERE, path.name)

    @unittest.skipUnless(os.name == "posix", "Basic CI runs the step with bash on Linux")
    def test_the_proof_step_fails_unless_every_test_ran(self):
        named = self.deferring()[0][2]
        script = step_script(self.proof_steps(named)[0])
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / "bin"
            binary.mkdir()
            python = binary / "python3"
            # A stand-in for the unittest run: prints the given summary and
            # exits with the given status.
            python.write_text("#!%s\nimport os, sys\nprint('Ran 5 tests in 1.0s', file=sys.stderr)\n"
                              "print(os.environ['SUMMARY'], file=sys.stderr)\nsys.exit(int(os.environ['STATUS']))\n" % sys.executable)
            python.chmod(0o755)
            for summary, status, passes in (("OK", 0, True), ("OK (skipped=5)", 0, False), ("OK (skipped=1)", 0, False),
                                            ("FAILED (failures=1)", 1, False), ("OK", 3, False)):
                with self.subTest(summary=summary, status=status):
                    env = dict(os.environ, PATH=str(binary) + os.pathsep + os.environ["PATH"], RUNNER_TEMP=str(root),
                               SUMMARY=summary, STATUS=str(status))
                    env.pop(ELSEWHERE, None)
                    result = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
                                            cwd=ROOT, env=env, capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, passes, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()

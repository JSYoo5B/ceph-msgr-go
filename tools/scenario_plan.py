#!/usr/bin/env python3
"""Validate the native interoperability scenario catalog and plan a selection.

The catalog (scenario_catalog.py) is the discoverable set of the real-daemon
scenarios and selectable platform check suites. Each native row is declared
beside the test it selects (//scenario:row or //scenario:suite,
scenario_declarations.py) with a stable identifier, its group (the identifier
before the first dot) and its workflow matrix parameters; the fixed checks are
the selectable jobs of the reusable platform workflow. This tool validates the
catalog against those jobs, the tests it selects and the fixture, and prints
the selected matrix with an explanation. Every row is in the default coverage
(`all`) except long rows and explicit Ceph families; there is no separate list of required rows. Rows are planned in
planning order (scenario_declarations.planning_key): the rows that predate the
declarations in their recorded order, then later rows by identifier. `validate` resolves test selectors against the tests Go
lists for the native suites (go_test_list.py compiles them and executes no
test body) and passes every row it read to the fixture's admission (one
cluster-free Go test of integration/fixture, which needs the fixture module's
Go toolchain); the declarations have this one reader, and the fixture takes
its rows from it (`rows`, CEPH_MSGR_PLANNED_ROWS); it starts no cluster. `list`, `plan`
and `env` read local files and Git objects only.

  scenario_plan.py validate               invariants, fixed jobs, selector targets, documented
                                          reproductions, fixture admission of every row
  scenario_plan.py list                   one identifier per line
  scenario_plan.py plan --select S        batched plan JSON on stdout, explanation on stderr
  scenario_plan.py outputs FILE           a controller's step outputs for a printed plan
  scenario_plan.py env ID [ID ...]        shell exports of the native workflow's environment for one row,
                                          or for the one job that several rows of one fixture share
  scenario_plan.py sharing                every row's fixture sharing value and the jobs of the default
                                          coverage
  scenario_plan.py rows                   every row as JSON ([{"id", "params"}]), the one reading of the
                                          declarations that the fixture's catalog tests use

`list`, `plan` and `env` accept --revision SHA to read another revision's
declarations (a pull request's vocabulary) from its Git objects, without a
checkout, while running this trusted script; the fixture sharing declarations
that group rows come from the same objects, and the fixed checks from this
tree's workflow.

A selector S is "all", "group:<group>", a scenario identifier or one
"arch:<architecture>" (below); several can be given. An unknown selector is an error, never an empty or conservative match.

A row may declare the fixture capabilities its test needs in the parameter
"capabilities": a comma-separated, sorted list of names that the fixture
defines with defineCapability (or defineExclusiveCapability) calls in
integration/fixture. Every reading of the catalog refuses a capability on a
row whose test_run is not exactly one anchored test (^TestName$). Whether the fixture defines a declared capability
and admits it on the row's topology is the fixture's own decision: validate
passes every row, as the native workflow forwards it, through the fixture's
loadProfile (TestCatalogRowsAreAdmittedByTheFixture) and reports each row the
fixture refuses, so the planner keeps no copy of the fixture's rules. plan
reads another revision's catalog and leaves that check to that revision's own
validate and to its fixture, which refuses the same rows before it starts a
cluster.

`env ID` prints one `export NAME=value` line for every fixture input the
native workflow forwards for the row's job (native_env.py, with its
fallbacks), so a local run can use the same inputs. This does not check test results:

  (
    env_lines=$(python3 tools/scenario_plan.py env ID) &&
    eval "$env_lines" &&
    sh integration/run.sh
  )

`env` exits non-zero and prints nothing on stdout for an unknown row. The
assignment keeps that status, which `eval "$(...)"` would replace with eval's
own success, so the && chain never starts the runner with another row's
environment, and the subshell keeps one row's environment from the next.

Every native test declares whether it may share a fixture with the tests
after it, beside its function (//fixture:shareable <reason> or
//fixture:isolated <reason>; the rule is in fixture_sharing.py). A row is
shareable only when every test its effective selector selects is. The
declarations have one reader, fixture_sharing.py; the fixture reports each
row's effective selector (its own default when the row has no test_run) from
the admission test, and fixture_sharing.row_values derives the row's value.
validate and sharing refuse a row without a value, a test without a
declaration, a misplaced declaration and a native test that Go does not list.
A fixture configuration is a row's parameters without test_run.

plan groups the selected rows: the shareable rows of one configuration with
an explicit test_run, in planning order, run as one job of at most
MAX_SEQUENCE_ROWS rows, a fixture sequence (integration/fixture/sequence.go).
Every other selected row, and a configuration with one such row selected,
keeps a job of its own, exactly as before; a request of one row is therefore
never grouped. The plan reads the declarations with the same reader, as text,
because it may plan another revision, and groups by a row's test_run;
validate requires the fixture's effective selector of every row with an
explicit test_run to be that test_run. A sequence
job carries the rows' selectors in test_sequence (CEPH_MSGR_TEST_SEQUENCE),
their union in test_run, the row identifiers in scenarios and its first row in
scenario. sharing lists, per configuration, the shareable and isolated rows
and the default coverage's job count.

GitHub generates at most MATRIX_JOB_LIMIT jobs from one matrix, so plan
prints the planned jobs, in order, cut into consecutive batches of at most that
many: {"batches": [{"batch": N, "include": [...]}], "batch_ids": [...],
"fixed": [...]} (dispatch). Each job appears once, in its batch; a fixture
sequence is one job and never spans two batches. The controllers
(ci-command-request.yml, periodic.yml) call native-scenarios.yml once per batch, and a
job is identified in its run by its batch and its index within the batch.
batch_problems checks a plan's batches, and plan refuses to print a plan that
fails it or that exceeds PLAN_OUTPUT_LIMIT, the job output a controller keeps
it in.

A long row is a row whose measured interval does not fit an ordinary job: a
parameter value that LONG_ROW_MINUTES, this trusted file, lists (today
osd_soak=60m, the 60-minute soak rows). Its job runs it alone, never
in a fixture sequence, and carries job_minutes, the job's budget in minutes,
which native-scenarios.yml compares with the listed values for its
timeout-minutes and the run step's deadline; every other job keeps the
ordinary budget there. A long row is planned only when a request names its
identifier: `all` and `group:` leave it out and say so, so the periodic run and
broad requests never start an hour-long job. No row can set job_minutes
(native_env.PLANNER_KEYS), and a pull request cannot add a value: the table
and the workflow are the default branch's.

A request may choose the runner architecture of the rows it names with one
`arch:<architecture>` selector; ARCHITECTURES, this trusted file, lists the
architectures other than the default (amd64) with their runner label and job
limit (today arm64 on ubuntu-24.04-arm, at most 3 jobs). An architecture
request names row identifiers only: `all`, `group:`, check suites, long
rows, routed RGW checkpoints (which write no fixture manifest) and rows on
another image than the pinned one are refused with it, so a broad request
and the periodic run never place a row on another architecture, and every
planned job can record the architecture observations its result needs. Its
rows are never grouped into a fixture sequence, so each runs one fixture in
a 45-minute test window plus any native OSD client build allowance.
Every job carries the planner key arch,
which native-scenarios.yml maps to the listed runner label
(tools/test_scenario_plan_architectures.py) and the evidence collector
records (native_evidence.py). Rows never declare an architecture: the same
row runs on either runner. No row can set arch (native_env.PLANNER_KEYS),
and a pull request cannot add an architecture: the table and the workflow
are the default branch's.

`outputs FILE` prints, for a printed plan, the small step outputs a
controller decides with (native=true|false, has_checks=true|false and
checks={"fixed": [...]} for the platform workflow), so no condition reads an
element of the plan and no step receives the plan in its environment: one
environment string is limited to 128 KiB on Linux, and the full plan is
larger.

validate refuses a documented `env ID` of an unknown row, a documented `env`
that is not this checked form, and a hand-written reproduction that selects
the exact test of a row with capabilities but does not declare them. It also
refuses a scenario declaration outside the native suites' test files and the
catalog files of the earlier layout. A further check is a module of its own in
tools/scenario_checks (see that package), which validate runs in name order;
adding one edits no function, list or test class of this file.
"""
import argparse
import functools
import json
import os
import re
import shlex
import subprocess
import sys
import tempfile
from pathlib import Path

import fixture_sharing as sharing_sources
import go_test_list
import native_env
import release_pins
import rgw_native_gate
import scenario_catalog
import scenario_checks
import scenario_declarations

# The Go listings this tool runs: (subcommands that run Go, or None for every
# invocation; the module directories Go loads). tools/test_workflow_toolchains.py
# reads this declaration to require a Go that can list those modules.
# Here: validate and sharing list the suites and run the fixture's TestCatalogRowsAreAdmittedByTheFixture.
GO_LISTING = (("validate", "sharing"), (".", "integration/fixture"))

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yml"
CHECKS_WORKFLOW = ROOT / ".github" / "workflows" / "platform-checks.yml"
NATIVE_WORKFLOW = ROOT / ".github" / "workflows" / "native-scenarios.yml"
REQUIRED_PARAMS = ("key", "service", "family")
SUPPORTED_RELEASE = re.compile(r"^20\.2\.\d+$")
FIXTURE = ROOT / "integration" / "fixture"
# The fixture's exactTestSelector and capabilityNamePattern (capability.go).
EXACT_TEST = re.compile(r"\^Test[A-Za-z0-9_]+\$")
CAPABILITY_NAME = re.compile(r"[a-z][a-z0-9]*(-[a-z0-9]+)*")
# The fixture test that passes every catalog row through loadProfile, and the
# mark of each problem line it reports (capability_test.go).
ADMISSION_TEST = "TestCatalogRowsAreAdmittedByTheFixture"
ADMISSION_MARK = "catalog admission: "
# The mark of the line on which the same test reports an admitted row's
# effective selector: "<id> <routed 0|1> <selector>" (capability_test.go).
SELECTOR_ROW_MARK = "catalog selector row: "
SHARING_VALUES = sharing_sources.VALUES
# A documented assignment of one exact test selector, and a documented
# reproduction through `env` (reproduction_problems).
DOCUMENTED_RUN = re.compile(r"CEPH_MSGR_TEST_RUN=['\"]?(\^Test[A-Za-z0-9_]+\$)")
DOCUMENTED_CAPABILITIES = re.compile(r"CEPH_MSGR_TEST_CAPABILITIES=['\"]?([a-z0-9,-]+)")
DOCUMENTED_ENV = re.compile(r"scenario_plan\.py env ((?:[^\s\"'`)]+)(?: [^\s\"'`)-][^\s\"'`)]*)*)")
# The checked form of a documented `env` (env_recipe_problems): the lookup is
# assigned on its own line inside a subshell, and its status reaches the runner
# through an && chain.
CHECKED_ENV = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*)=\$\(python3 tools/scenario_plan\.py env [^\s)]+(?: [^\s)]+)*\) &&$")
SUBSTITUTED_ENV = re.compile(r"\$\(\s*(?:python3\s+)?\S*scenario_plan\.py env |`python3\s+\S*scenario_plan\.py env ")
DOCUMENTED_RUNNER = re.compile(r"integration/run\.sh|integration/fixture run ")
# The most rows one fixture sequence runs; a larger group is split in order.
MAX_SEQUENCE_ROWS = 8
# Matrix parameters only the planner sets, for a fixture sequence.
SEQUENCE_PARAMS = ("test_sequence", "scenarios", "sequence_rows")
# Long rows: {(parameter, value): job minutes}. A row with one of these
# parameter values runs alone in a job of that budget and is planned only by
# its identifier (see the module docstring). native-scenarios.yml repeats
# each budget in its timeout-minutes expression
# (tools/test_native_job_budget.py); a budget above 180 minutes, or one the
# workflow does not repeat, is refused there.
LONG_ROW_MINUTES = {("osd_soak", "60m"): "90"}
# The planner's job budget key, a native_env.PLANNER_KEYS member.
JOB_MINUTES = "job_minutes"
# Reserve the native-scenarios.yml build step once per staging job.
OSD_CLIENT_BUILD_MINUTES = 35
# Runner architectures other than the default amd64: {name: (runner label,
# most jobs one request plans)}. A request chooses one with an arch:<name>
# selector and names its rows by identifier (see the module docstring).
# native-scenarios.yml maps the planner key ARCH to exactly these labels
# (tools/test_scenario_plan_architectures.py). The three arm64 jobs keep
# 135 test minutes in total, plus one build allowance per staging job.
ARCHITECTURES = {"arm64": ("ubuntu-24.04-arm", 3)}
DEFAULT_ARCHITECTURE = "amd64"
# The planner's architecture key, a native_env.PLANNER_KEYS member.
ARCH = "arch"
ARCH_SELECTOR = "arch:"
# The most jobs GitHub generates from one matrix; native-scenarios.yml expands
# one batch of the plan per call.
MATRIX_JOB_LIMIT = 256
# GitHub keeps at most 1 MB of outputs per job; a controller's planning job
# holds the printed plan in one output.
PLAN_OUTPUT_LIMIT = 1000 * 1000


class PlanError(Exception):
    pass


def check_output_size(text):
    """Bound the complete job output in UTF-16 bytes without a byte order mark."""
    size = len(text.encode("utf-16-le"))
    if size > PLAN_OUTPUT_LIMIT:
        raise PlanError("the plan is %d UTF-16 bytes, more than a job output's %d" % (size, PLAN_OUTPUT_LIMIT))


def load_catalog_document(revision=None):
    """The catalog of this tree, or of a revision's Git objects."""
    try:
        if revision:
            return scenario_catalog.load_revision(revision, Path.cwd(), ROOT)
        return scenario_catalog.load(ROOT)
    except scenario_catalog.CatalogError as error:
        raise PlanError(str(error)) from None


def fixed_only(selectors, fixed_jobs):
    """Whether every selector names a check suite of the trusted platform
    workflow (an ID or group:checks), so no row of the tested revision is
    needed."""
    ids = {job["id"] for job in fixed_jobs}
    return bool(selectors) and all(selector in ids or selector == "group:checks" for selector in selectors)


def plan_document(revision, selectors):
    """The catalog plan reads for these selectors. A request of check suites
    only takes them from the trusted platform workflow and reads none of the
    tested revision's declarations, so a revision from before rows were
    declared beside their tests still gets its check suites; any row
    selector reads the revision and refuses such a revision with a request
    to merge the default branch."""
    if revision:
        fixed = scenario_catalog.fixed_jobs((ROOT / scenario_catalog.PLATFORM_WORKFLOW).read_text(encoding="utf-8"))
        if fixed_only(selectors, fixed):
            return {"scenarios": [], "fixed_jobs": fixed}
    return load_catalog_document(revision)


def load_catalog(revision=None):
    return load_catalog_document(revision)["scenarios"]


def validate_catalog(scenarios):
    """Return a list of problems; empty when the catalog is consistent."""
    problems, seen = [], set()
    if not scenarios:
        problems.append("catalog has no scenarios")
    for index, entry in enumerate(scenarios):
        sid = entry.get("id")
        if not isinstance(sid, str) or not sid:
            problems.append("entry %d has no identifier" % index)
            continue
        if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,159}", sid) or sid == "all":
            problems.append("entry %d has an invalid identifier" % index)
        if sid in seen:
            problems.append("duplicate identifier %s" % sid)
        seen.add(sid)
        if not entry.get("group"):
            problems.append("%s has no group" % sid)
        params = entry.get("params")
        if not isinstance(params, dict) or not params:
            problems.append("%s has no parameters" % sid)
            continue
        # The trusted revision's forwarding (native_env.py) decides which
        # names a row may set, even for a newer pull-request catalog; which
        # inputs exist is the fixture's admission (fixture_admission).
        for name in sorted(params):
            problem = native_env.parameter_problem(name)
            if problem:
                problems.append("%s: trusted native runner does not support parameter %s: %s" % (sid, name, problem))
        for name in SEQUENCE_PARAMS + (JOB_MINUTES,):
            if name in params:
                problems.append("%s: parameter %s is set by the planner, not by a row" % (sid, name))
        for name in REQUIRED_PARAMS:
            if not params.get(name):
                problems.append("%s lacks required parameter %s" % (sid, name))
        release = params.get("release")
        if release is not None and not SUPPORTED_RELEASE.match(release):
            problems.append("%s names unsupported release %s" % (sid, release))
        problems.extend(release_problems(sid, params))
        if "test_run" in params:
            pattern = params["test_run"]
            if not pattern:
                problems.append("%s has an empty test selector" % sid)
            else:
                if "/" in pattern:
                    problems.append("%s: only top-level test selectors are supported" % sid)
                if re.search(r"\s", pattern):
                    problems.append("%s: a test selector has no white space" % sid)
                try:
                    re.compile(pattern)
                except re.error as error:
                    problems.append("%s has an invalid test selector: %s" % (sid, error))
        if "capabilities" in params:
            problems.extend(declaration_problems(sid, params))
        problems.extend(routing_problems(sid, params))
    return problems


def release_problems(sid, params):
    """A row on another release family names a declared one, says so in its
    identifier (which names its job and artifacts) and pins nothing itself."""
    try:
        family = native_env.release(params)["family"]
    except native_env.ForwardingError as error:
        return ["%s: %s" % (sid, error)]
    components = [part for part in sid.split(".") if part.startswith("ceph-")]
    if on_reference(params):
        if components:
            return ["%s: a ceph component needs a release parameter" % sid]
        image = params.get("image")
        if image and not image.startswith("quay.io/ceph/ceph:v%d.2." % native_env.release(params)["number"]):
            return ["%s: image override must belong to the reference release" % sid]
        return []
    problems = ["%s: %s is set by the declared release, not by a row" % (sid, name)
                for name in ("image", "release") if name in params]
    # The native OSD clients and the RGW gate are built and checked for the reference pin.
    problems += ["%s: %s runs on the reference release only" % (sid, name)
                 for name in ("osd_native_clients", ROUTING_PARAM) if params.get(name) == "1"]
    if components != ["ceph-" + family]:
        problems.append("%s: the identifier needs exactly one component ceph-%s" % (sid, family))
    if not params.get("test_run"):
        problems.append("%s: a row on another release names its tests" % sid)
    return problems


def on_reference(params):
    """Whether a row runs on the reference release family."""
    return native_env.RELEASE_PARAM not in params


# The row parameter that routes a row to one RGW checkpoint of the fixture
# module (integration/fixture/rgw_native_route.go) instead of the
# controller's fixture, and the closed set of tests it may route to: the
# tests the trusted RGW result gate verifies.
ROUTING_PARAM = "rgw_native"
ROUTED_SUITE = "integration/fixture"


def routed(params):
    """Whether a row runs an RGW checkpoint of the fixture module."""
    return params.get(ROUTING_PARAM) == "1"


def routing_problems(sid, params):
    """A routed row names exactly one known RGW checkpoint and nothing else.

    The trusted planner checks this on every catalog it reads, a pull
    request's included, so a row can never route the native workflow to
    another test of the fixture module or to a union of checkpoints."""
    if ROUTING_PARAM not in params:
        return []
    value = params[ROUTING_PARAM]
    if value not in ("0", "1"):
        return ["%s: %s must be 0 or 1, not %r" % (sid, ROUTING_PARAM, value)]
    if value == "0":
        return []
    allowed = ["^%s$" % name for name in rgw_native_gate.TESTS]
    problems = []
    if params.get("test_run") not in allowed:
        problems.append("%s: %s=1 requires a test_run of exactly one of %s, not %r"
                        % (sid, ROUTING_PARAM, ", ".join(allowed), params.get("test_run")))
    if params.get("capabilities"):
        problems.append("%s: %s=1 admits no capabilities" % (sid, ROUTING_PARAM))
    return problems


def declaration_problems(sid, params):
    """A capability admits a fixture mode for exactly one anchored test."""
    value = params["capabilities"]
    names = value.split(",") if isinstance(value, str) else None
    if not names or not all(CAPABILITY_NAME.fullmatch(name) for name in names):
        return ["%s has an invalid capability list %r" % (sid, value)]
    problems = []
    if names != sorted(set(names)):
        problems.append("%s: capabilities must be sorted and unique" % sid)
    selector = params.get("test_run")
    if not isinstance(selector, str) or not EXACT_TEST.fullmatch(selector):
        problems.append("%s: capabilities %s require a test_run of exactly one anchored test (^TestName$), not %r"
                        % (sid, value, selector))
    return problems


def markdown_chunks(text):
    """The fenced code blocks and the paragraphs of a Markdown text."""
    chunks, current, fenced = [], [], False
    for line in text.splitlines():
        if line.lstrip().startswith("```"):
            if current:
                chunks.append("\n".join(current))
            current, fenced = [], not fenced
        elif not fenced and not line.strip():
            if current:
                chunks.append("\n".join(current))
            current = []
        else:
            current.append(line)
    if current:
        chunks.append("\n".join(current))
    return chunks


def documentation_files(root=ROOT):
    """The Markdown files of the tree, outside .git."""
    return sorted(path for path in Path(root).rglob("*.md") if ".git" not in path.relative_to(root).parts)


def env_recipe_problems(name, chunk):
    """A documented `env` lookup cannot start a runner after it failed.

    `eval "$(python3 tools/scenario_plan.py env ID)"` evaluates an empty string
    when the lookup fails and succeeds, so the next line starts the runner
    with whatever environment the shell already had (under `sh -e` as well).
    Every line that substitutes an `env` lookup is therefore the
    assignment CHECKED_ENV on the line after one that opens a subshell "(",
    followed by `eval "$VAR"` and the runner in one && chain, with the
    subshell closed on the line after the runner."""
    problems = []
    lines = [line.strip() for line in chunk.splitlines()]
    for index, line in enumerate(lines):
        if "scenario_plan.py env " not in line:
            continue
        checked = CHECKED_ENV.match(line)
        if not checked:
            if SUBSTITUTED_ENV.search(line):
                problems.append("%s: unchecked env lookup %r; assign it, then chain eval and the runner with &&"
                                % (name, line))
            continue
        variable = checked.group(1)
        if index == 0 or not lines[index - 1].endswith("("):
            problems.append("%s: env lookup %r does not open a subshell" % (name, line))
        evaluated, runner = False, None
        for later in range(index + 1, len(lines)):
            if lines[later] == 'eval "$%s" &&' % variable:
                evaluated = True
            if DOCUMENTED_RUNNER.search(lines[later]):
                runner = later
                break
            if not (lines[later].endswith("&&") or lines[later].endswith("\\")):
                break
        if runner is None:
            problems.append("%s: env lookup %r does not reach its runner through an && chain" % (name, line))
        elif not evaluated:
            problems.append('%s: env lookup %r is not evaluated by eval "$%s" &&' % (name, line, variable))
        elif runner + 1 >= len(lines) or not lines[runner + 1].startswith(")"):
            problems.append("%s: env lookup %r leaves its subshell open after the runner" % (name, line))
    return problems


def reproduction_problems(documents, scenarios):
    """A documented reproduction runs a catalog row as the fixture admits it.

    documents is [(name, text)]. A reproduction through `scenario_plan.py env
    ID` names a row of the catalog. A hand-written environment that selects
    the exact test of a row declaring capabilities declares the same
    capabilities in the same code block or paragraph; without them the fixture
    refuses the run before it starts a cluster. An `env` lookup has the
    checked form of env_recipe_problems."""
    ids = {entry["id"] for entry in scenarios}
    declared = {}
    for entry in scenarios:
        params = entry.get("params", {})
        if params.get("capabilities"):
            declared.setdefault(params.get("test_run"), set()).add(params["capabilities"])
    problems = []
    for name, text in documents:
        for chunk in markdown_chunks(text):
            problems += env_recipe_problems(name, chunk)
            for listed in DOCUMENTED_ENV.findall(chunk):
                for sid in listed.split():
                    if sid not in ids and sid != "ID":
                        problems.append("%s: reproduction names unknown scenario %s" % (name, sid))
            given = set(DOCUMENTED_CAPABILITIES.findall(chunk))
            for selector in DOCUMENTED_RUN.findall(chunk):
                wanted = declared.get(selector)
                if wanted and not given & wanted:
                    problems.append("%s: reproduction of %s lacks CEPH_MSGR_TEST_CAPABILITIES=%s"
                                    % (name, selector, " or ".join(sorted(wanted))))
    return problems


def planned_rows(scenarios):
    """The rows as the fixture reads them: [{"id", "params"}] in plan order."""
    return [{"id": row["id"], "params": row["params"]} for row in scenarios]


def fixture_admission(run=subprocess.run, directory=FIXTURE, planned=(), rows=()):
    """(problems, {row: (routed, effective selector)}): the rows of this
    tree's catalog that its fixture refuses, and the effective selector of
    every row it admits, on lines marked SELECTOR_ROW_MARK.

    Runs the fixture's TestCatalogRowsAreAdmittedByTheFixture on rows (the
    rows this planner read, in CEPH_MSGR_PLANNED_ROWS), which passes every
    row through loadProfile
    with the native workflow's bindings and reports each refusal on a line
    marked ADMISSION_MARK. A check that does not run, does not pass and
    reports no row is a problem as well, never a silent pass. planned are
    matrix entries of fixture sequences the planner makes; the same test
    passes each of them through loadProfile."""
    command = ["go", "test", "-mod=readonly", "-count=1", "-json", "-run", "^%s$" % ADMISSION_TEST, "."]
    with tempfile.TemporaryDirectory() as scratch:
        jobs = Path(scratch) / "planned-jobs.json"
        jobs.write_text(json.dumps(list(planned)), encoding="utf-8")
        declared = Path(scratch) / "planned-rows.json"
        declared.write_text(json.dumps(planned_rows(rows)), encoding="utf-8")
        try:
            result = run(command, cwd=str(directory), env=dict(os.environ, GOWORK="off", CEPH_MSGR_PLANNED_JOBS=str(jobs),
                                                               CEPH_MSGR_PLANNED_ROWS=str(declared)),
                         capture_output=True, text=True, timeout=1200)
        except (OSError, subprocess.SubprocessError) as error:
            return ["the fixture admission check (%s) did not run: %s" % (ADMISSION_TEST, error)], {}
    problems, selectors, actions = [], {}, []
    for line in result.stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if not isinstance(event, dict) or event.get("Test") != ADMISSION_TEST:
            continue
        if event.get("Action") in ("pass", "fail", "skip"):
            actions.append(event["Action"])
        output = event.get("Output") or ""
        if ADMISSION_MARK in output:
            problems.append(output.split(ADMISSION_MARK, 1)[1].rstrip())
        elif SELECTOR_ROW_MARK in output:
            fields = output.split(SELECTOR_ROW_MARK, 1)[1].split()
            if len(fields) != 3 or fields[1] not in ("0", "1") or fields[0] in selectors:
                problems.append("the fixture admission check reported an unreadable selector line %r" % output.strip())
            else:
                selectors[fields[0]] = (fields[1] == "1", fields[2])
    if result.returncode == 0 and actions == ["pass"] and not problems:
        return [], selectors
    if not problems:
        tail = " | ".join((result.stderr or result.stdout).strip().splitlines()[-5:])
        problems.append("the fixture admission check (%s) reported %s with exit status %d and no row: %s"
                        % (ADMISSION_TEST, ",".join(actions) or "no result", result.returncode, tail))
    return problems, selectors


def fixture_values(scenarios, selectors, tests, listing, routed_listing):
    """(problems, {row: value}): every row's fixture sharing value, derived
    from the fixture's effective selectors and the //fixture: declarations
    (fixture_sharing.py, their one reader), and the inventory check.

    tests is fixture_sharing.test_declarations of this tree. A native test
    that the reader finds but Go does not list (a file the build excludes),
    or that Go lists but the reader does not find, is a problem: the reader
    must see exactly the tests that exist."""
    problems = []
    read = {key.rsplit("/", 1)[1] for key in tests if not key.startswith("fixture/")}
    listed = {name for names in listing.values() for name in names
              if sharing_sources.PRODUCT_TEST.fullmatch(name)}
    routed_read = {key.rsplit("/", 1)[1] for key in tests if key.startswith("fixture/")}
    routed = {name for names in (routed_listing or {}).values() for name in names
              if sharing_sources.ROUTED_TEST.fullmatch(name)}
    for name in sorted(read - listed):
        problems.append("native test %s is declared in a file Go does not list (build-excluded?)" % name)
    for name in sorted(listed - read):
        problems.append("native test %s is listed by Go but not found by the fixture sharing reader" % name)
    for name in sorted(routed_read ^ routed):
        problems.append("RGW checkpoint %s: Go and the fixture sharing reader disagree on whether it exists" % name)
    values, derived = sharing_sources.row_values(scenarios, selectors, tests)
    for entry in scenarios:
        selector = entry["params"].get("test_run")
        if selector and entry["id"] in selectors and selectors[entry["id"]] != (entry["params"].get("rgw_native") == "1", selector):
            problems.append("%s: the fixture's effective selector %r is not the row's test_run %r, by which plan groups it"
                            % (entry["id"], selectors[entry["id"]][1], selector))
    return problems + derived, values


def sharing_problems(scenarios, values):
    """Every row has exactly one fixture sharing value and no value names an
    unknown row: the planner refuses a row without one."""
    ids = [entry["id"] for entry in scenarios]
    problems = ["%s has no fixture sharing value" % sid for sid in ids if values.get(sid) not in SHARING_VALUES]
    problems += ["fixture sharing value for unknown row %s" % sid for sid in sorted(set(values) - set(ids))]
    return problems


def configuration(params):
    """A row's fixture configuration: its parameters without test_run."""
    return {name: value for name, value in params.items() if name != "test_run"}


def sharing_groups(scenarios, values):
    """[(configuration, shareable ids, isolated ids)] in catalog order.

    The shareable rows of one configuration can run on one fixture; every
    isolated row keeps a fixture of its own."""
    groups, order = {}, []
    for entry in scenarios:
        key = json.dumps(configuration(entry["params"]), sort_keys=True)
        if key not in groups:
            groups[key] = (configuration(entry["params"]), [], [])
            order.append(key)
        groups[key][1 if values[entry["id"]] == "shareable" else 2].append(entry["id"])
    return [groups[key] for key in order]


def long_row_minutes(params):
    """The job budget of a long row in minutes, as text, or None."""
    for (name, value), minutes in LONG_ROW_MINUTES.items():
        if params.get(name) == value:
            return minutes
    return None


def jobs(entries, declared):
    """[[entry]] in order: the shareable rows of one configuration with an
    explicit test_run (fixture_sharing.shareable_row) form one job of at most
    MAX_SEQUENCE_ROWS rows, placed where its first row is; every other row,
    and every long row, is a job of its own. declared is
    fixture_sharing.test_declarations of the planned sources; None means
    unknown sources, and then nothing is grouped."""
    result, open_jobs = [], {}
    for entry in entries:
        params = entry["params"]
        if (declared is None or "check" in params or long_row_minutes(params)
                or not sharing_sources.shareable_row(params, declared)):
            result.append([entry])
            continue
        key = json.dumps(configuration(params), sort_keys=True)
        job = open_jobs.get(key)
        if job is None or len(job) == MAX_SEQUENCE_ROWS:
            job = open_jobs[key] = []
            result.append(job)
        job.append(entry)
    return result


def fixed_job_problems(document, workflow_text):
    """Selectable suites must exist in the reusable platform workflow."""
    problems = []
    seen = {entry.get("id") for entry in document.get("scenarios", [])}
    jobs = document.get("fixed_jobs", [])
    if not jobs:
        problems.append("catalog lists no fixed jobs")
    for job in jobs:
        name = job.get("job", "")
        if job.get("id") != name:
            problems.append("fixed check identifier must equal its job name: %r" % job.get("id"))
        if job.get("id") in seen:
            problems.append("duplicate fixed job %s" % job.get("id"))
        seen.add(job.get("id"))
        if not re.search(r"(?m)^  %s:\s*$" % re.escape(name), workflow_text):
            problems.append("fixed job %r is not defined in the workflow" % name)
    return problems


SUITE_PACKAGES = ("integration", "daemon/mgr", "client/control")


def suite_tests(root=ROOT):
    """{package: {top-level test: count}} that Go lists for the native suites.

    The native runner applies one selector to the API suite (integration), the
    daemon suite (daemon/mgr) and the client suite (client/control), as the
    result gate does."""
    return go_test_list.list_tests(root, ["./" + package for package in SUITE_PACKAGES])


def integration_tests(root=ROOT):
    """Names of the top-level Go tests of the native suites, each once."""
    return set().union(*suite_tests(root).values())


def routed_tests(root=ROOT):
    """{".": {top-level test: count}} that Go lists for the fixture module's
    root package, where the routed RGW checkpoints are declared."""
    return go_test_list.list_tests(Path(root) / ROUTED_SUITE, ["."])


def selector_problems(scenarios, listing, routed_listing=None):
    """A row's test selector must select at least one listed test, each of
    them listed once.

    `listing` is suite_tests(). A selector that matches no test would silently
    run nothing. A selected name that Go lists more than once in one suite
    package (the internal and the external test package both declare it)
    cannot be selected alone, and the result gate refuses it before the run
    (go_test_list.selected_tests), so the row is refused here already.

    A routed row (rgw_native=1) runs its one test in the fixture module
    instead; `routed_listing` is routed_tests(), and the row's test must be
    listed there exactly once. A routed row is never checked against the
    product suites, nor any other row against the fixture module."""
    problems = []
    for entry in scenarios:
        pattern = entry["params"].get("test_run")
        if routed(entry["params"]):
            names = (routed_listing or {}).get(".", {})
            name = pattern[1:-1] if pattern else ""
            if names.get(name) != 1:
                problems.append("%s: routed selector %s is listed %d times in %s, not once"
                                % (entry["id"], pattern, names.get(name, 0), ROUTED_SUITE))
            continue
        if not pattern:
            continue
        def chosen(package, name):
            return bool(re.search(pattern, name))
        if not any(chosen(package, name) for package, names in listing.items() for name in names):
            problems.append("%s: selector %s matches no integration test" % (entry["id"], pattern))
        for repeat in go_test_list.repeated(listing, chosen):
            problems.append("%s: selector %s selects %s" % (entry["id"], pattern, go_test_list.repeated_message(*repeat)))
    return problems


def select(scenarios, selectors):
    """Return (selected entries in catalog order, explanation lines)."""
    if not selectors:
        raise PlanError("no selector given")
    by_id = {entry["id"]: entry for entry in scenarios}
    groups = {entry["group"] for entry in scenarios}
    long_rows = {sid for sid, entry in by_id.items() if long_row_minutes(entry["params"])}
    other = {sid for sid, entry in by_id.items() if not on_reference(entry["params"])}
    chosen, explanation = set(), []

    def broad(selector, matched):
        """A broad selector leaves the long rows and the rows of another
        release family out and names them."""
        left = sorted(matched & long_rows)
        explanation.append("%s: %d scenarios%s" % (selector, len(matched - long_rows - other), "".join(
            ["; long row %s is planned only by its identifier" % sid for sid in left]
            + ["; row %s of another release is planned only by its identifier" % sid for sid in sorted(matched & other)])))
        return matched - long_rows - other
    for selector in selectors:
        if selector == "all":
            matched = broad(selector, set(by_id))
        elif selector.startswith("group:"):
            group = selector[len("group:") :]
            if group not in groups:
                raise PlanError("unknown group %r (known: %s)" % (group, ", ".join(sorted(groups))))
            matched = broad(selector, {sid for sid, entry in by_id.items() if entry["group"] == group})
        elif selector in by_id:
            matched = {selector}
            explanation.append("%s: 1 scenario" % selector)
        else:
            raise PlanError("unknown scenario %r" % selector)
        chosen |= matched
    return [entry for entry in scenarios if entry["id"] in chosen], explanation


def request_architecture(selectors):
    """(architecture or None, the other selectors) of a request. At most one
    arch: selector, naming a listed architecture."""
    named = [selector[len(ARCH_SELECTOR):] for selector in selectors if selector.startswith(ARCH_SELECTOR)]
    rest = [selector for selector in selectors if not selector.startswith(ARCH_SELECTOR)]
    if not named:
        return None, rest
    if len(set(named)) > 1:
        raise PlanError("a request runs on one architecture, not %s" % ", ".join(sorted(set(named))))
    if named[0] not in ARCHITECTURES:
        raise PlanError("unknown architecture %r (known: %s; %s is the default and needs no selector)" % (
            named[0], ", ".join(sorted(ARCHITECTURES)), DEFAULT_ARCHITECTURE))
    if not rest:
        raise PlanError("arch:%s names no row" % named[0])
    return named[0], rest


def architecture_problems(architecture, selectors, scenarios):
    """Why an architecture request cannot be planned. It names row
    identifiers only and no more rows than its job limit, and every row is
    one whose job records all the architecture observations the result
    needs (native_terminal.py): no long row, no routed RGW checkpoint (its
    backend writes no fixture manifest, so the fixture's image architecture
    would stay unobserved) and no row on another image than the pinned
    multi-platform index (native_env.IMAGE)."""
    by_id = {entry["id"]: entry for entry in scenarios}
    problems = []
    for selector in selectors:
        entry = by_id.get(selector)
        if entry is None or "check" in entry["params"]:
            problems.append("arch:%s takes row identifiers only, not %r" % (architecture, selector))
        elif long_row_minutes(entry["params"]):
            problems.append("arch:%s does not run long row %s" % (architecture, selector))
        elif routed(entry["params"]):
            problems.append("arch:%s does not run routed RGW checkpoint %s, which records no fixture image architecture"
                            % (architecture, selector))
        elif not on_reference(entry["params"]) or entry["params"].get("image", native_env.IMAGE) != native_env.IMAGE:
            problems.append("arch:%s runs rows on the pinned image only, not %s" % (architecture, selector))
    limit = ARCHITECTURES[architecture][1]
    if len(set(selectors)) > limit:
        problems.append("arch:%s plans at most %d jobs, not %d" % (architecture, limit, len(set(selectors))))
    return problems


def on_architecture(planned, architecture):
    """The planned jobs of an architecture request, each carrying ARCH."""
    return dict(planned, include=[dict(job, **{ARCH: architecture}) for job in planned["include"]])


def job_parameters(job):
    """The matrix entry of one job: a row's parameters, or a fixture sequence.
    A long row's job also carries its budget (JOB_MINUTES), and the job of a
    row on another release family that release's image."""
    params = job[0]["params"]
    if not on_reference(params):
        image = native_env.release(params)["image"]
        job = [dict(entry, params=dict(entry["params"], image=image)) for entry in job]
    if len(job) == 1:
        minutes = long_row_minutes(job[0]["params"])
        return dict(job[0]["params"], scenario=job[0]["id"], **({JOB_MINUTES: minutes} if minutes else {}))
    runs = [entry["params"]["test_run"] for entry in job]
    return dict(configuration(job[0]["params"]), scenario=job[0]["id"], scenarios=" ".join(entry["id"] for entry in job),
                sequence_rows=str(len(job)), test_run="|".join(runs), test_sequence=" ".join(runs))


def batches(include, limit=MATRIX_JOB_LIMIT):
    """The planned jobs in consecutive batches of at most limit jobs, in
    order, each numbered from 0."""
    return [{"batch": number, "include": include[start:start + limit]}
            for number, start in enumerate(range(0, len(include), limit))]


def job_rows(job):
    """The row identifiers one planned job runs, in order."""
    return job.get("scenarios", job["scenario"]).split()


def dispatched_jobs(document):
    """Every job of a printed plan, in batch order."""
    return [job for chunk in document.get("batches") or [] if isinstance(chunk, dict)
            for job in chunk.get("include") or []]


def batch_problems(document, planned=None, limit=MATRIX_JOB_LIMIT):
    """Why a printed plan's batches do not dispatch its jobs exactly once
    within the matrix limit (and, given the planned jobs, all of them in
    order); empty when they do."""
    problems = []
    chunks = document.get("batches")
    if not isinstance(chunks, list):
        return ["the plan has no batches"]
    if document.get("batch_ids") != list(range(len(chunks))):
        problems.append("batch_ids %r do not number the %d batches" % (document.get("batch_ids"), len(chunks)))
    for number, chunk in enumerate(chunks):
        if not isinstance(chunk, dict) or chunk.get("batch") != number or not isinstance(chunk.get("include"), list):
            problems.append("batch %d is not {\"batch\": %d, \"include\": [...]}" % (number, number))
            continue
        if not chunk["include"]:
            problems.append("batch %d is empty" % number)
        if len(chunk["include"]) > limit:
            problems.append("batch %d has %d jobs, more than the matrix limit of %d" % (number, len(chunk["include"]), limit))
    dispatched = dispatched_jobs(document)
    if planned is not None and dispatched != planned:
        problems.append("the batches dispatch %d jobs, not the %d planned jobs in order" % (len(dispatched), len(planned)))
    rows = [row for job in dispatched for row in job_rows(job)]
    problems += ["row %s is dispatched %d times" % (row, rows.count(row)) for row in sorted(set(rows)) if rows.count(row) > 1]
    return problems


def dispatch(planned):
    """The printed plan of a matrix: its jobs in batches, and its fixed checks."""
    chunks = batches(planned["include"])
    return {"batches": chunks, "batch_ids": [chunk["batch"] for chunk in chunks], "fixed": planned["fixed"]}


def controller_outputs(document):
    """[(name, value)] a controller step writes for a printed plan."""
    problems = batch_problems(document)
    fixed = document.get("fixed")
    if not isinstance(fixed, list) or not all(isinstance(check, str) for check in fixed):
        problems.append("the plan's fixed checks are not a list of names")
    if problems:
        raise PlanError("; ".join(problems))
    return [("native", "true" if document["batches"] else "false"),
            ("has_checks", "true" if fixed else "false"),
            ("checks", json.dumps({"fixed": fixed}, separators=(",", ":")))]


def matrix(entries, declared=None):
    native = [entry for entry in entries if "check" not in entry["params"]]
    return {
        "include": [job_parameters(job) for job in jobs(native, declared)],
        "fixed": [entry["params"]["check"] for entry in entries if "check" in entry["params"]],
    }


def plan_sources(revision=None):
    """The native tests' fixture sharing declarations plan and env group by:
    this tree's, or a revision's from its Git objects."""
    if revision:
        try:
            return sharing_sources.test_declarations(sharing_sources.revision_sources(revision, Path.cwd()))[0]
        except scenario_catalog.CatalogError as error:
            raise PlanError("test sources of %s: %s" % (revision, error)) from None
    return sharing_sources.test_declarations(sharing_sources.tree_sources(ROOT))[0]


def require_revision_pins(revision, planned):
    """Refuse native jobs of a revision whose fixture expects another daemon
    than the image this planner's definitions choose."""
    if not revision:
        return
    read = functools.lru_cache(maxsize=None)(
        lambda path: scenario_catalog.revision_text(revision, Path.cwd(), path))
    problems = {release_pins.problem(job, read) for job in planned} - {None}
    if problems:
        raise PlanError("; ".join(sorted(problems)) + ". Only the automatic pull request checks run a reviewed"
                        " change of these pins before it reaches the default branch")


def fixed_entries(document):
    return [{"id": job["id"], "group": "checks", "params": {"check": job["id"]}}
            for job in document.get("fixed_jobs", [])]


def command_validate(args):
    problems = scenario_declarations.stray_declarations(ROOT)
    try:
        document = scenario_catalog.load(ROOT)
    except scenario_catalog.CatalogError as error:
        for problem in problems + str(error).splitlines():
            print(problem, file=sys.stderr)
        return 1
    scenarios = document["scenarios"]
    listing, routed_listing = suite_tests(), routed_tests()
    tests, declared = sharing_sources.test_declarations(sharing_sources.tree_sources(ROOT))
    admitted, selectors = fixture_admission(planned=[job for job in matrix(
        scenarios, tests)["include"] if "test_sequence" in job], rows=scenarios)
    shared, values = fixture_values(scenarios, selectors, tests, listing, routed_listing)
    problems += (validate_catalog(scenarios)
                 + fixed_job_problems(document, CHECKS_WORKFLOW.read_text(encoding="utf-8"))
                 + selector_problems(scenarios, listing, routed_listing)
                 + reproduction_problems([(str(path.relative_to(ROOT)), path.read_text(encoding="utf-8"))
                                          for path in documentation_files()], scenarios)
                 + admitted + declared + shared + sharing_problems(scenarios, values))
    # A new check is a module of tools/scenario_checks, not a call here.
    problems += scenario_checks.run(scenario_checks.ScenarioContext(
        root=ROOT, document=document, scenarios=scenarios, listing=listing, routed_listing=routed_listing,
        sharing=tests, selectors=selectors, values=values))
    for problem in problems:
        print(problem, file=sys.stderr)
    if problems:
        return 1
    long_rows = sum(1 for entry in scenarios if long_row_minutes(entry["params"]))
    print("catalog valid: %d scenarios, %d in default coverage and %d long rows planned only by identifier,"
          " selecting existing tests, admitted by the fixture, each with a fixture sharing value"
          % (len(scenarios), len(select(scenarios, ["all"])[0]), long_rows))
    return 0


def command_rows(args):
    print(json.dumps(planned_rows(load_catalog())))
    return 0


def command_sharing(args):
    scenarios = load_catalog()
    tests, problems = sharing_sources.test_declarations(sharing_sources.tree_sources(ROOT))
    admitted, selectors = fixture_admission(rows=scenarios)
    shared, values = fixture_values(scenarios, selectors, tests, suite_tests(), routed_tests())
    problems += admitted + shared + sharing_problems(scenarios, values)
    if problems:
        for problem in problems:
            print(problem, file=sys.stderr)
        return 1
    groups = sharing_groups(scenarios, values)
    defaults, _ = select(scenarios, ["all"])
    planned = jobs(defaults, tests)
    for params, shareable, isolated in groups:
        print("configuration %s" % json.dumps(params, sort_keys=True))
        for sid in shareable:
            print("  shareable %s" % sid)
        for sid in isolated:
            print("  isolated  %s" % sid)
    shareable_rows = sum(len(group[1]) for group in groups)
    print("%d rows: %d shareable, %d isolated; %d configurations, %d with more than one shareable row"
          % (len(scenarios), shareable_rows, len(scenarios) - shareable_rows, len(groups),
             sum(1 for group in groups if len(group[1]) > 1)))
    sequences = [job for job in planned if len(job) > 1]
    print("default coverage: %d rows in %d jobs, %d of them fixture sequences of %s rows"
          % (len(defaults), len(planned), len(sequences), "+".join(str(len(job)) for job in sequences) or "no"))
    return 0


def command_list(args):
    document = load_catalog_document(args.revision)
    for entry in document["scenarios"] + fixed_entries(document):
        print(entry["id"])
    return 0


def command_env(args):
    scenarios = load_catalog(args.revision)
    problems = validate_catalog(scenarios)
    if problems:
        raise PlanError("; ".join(problems))
    by_id = {entry["id"]: entry for entry in scenarios}
    for sid in args.id:
        if sid not in by_id:
            raise PlanError("unknown scenario %r" % sid)
    if len(set(args.id)) != len(args.id):
        raise PlanError("a scenario is named twice")
    planned = jobs([entry for entry in scenarios if entry["id"] in args.id], plan_sources(args.revision))
    if len(planned) != 1:
        raise PlanError("the rows %s do not form one fixture sequence (%d jobs)" % (" ".join(args.id), len(planned)))
    require_revision_pins(args.revision, [job_parameters(planned[0])])
    try:
        forwarded = native_env.environment(job_parameters(planned[0]))
    except native_env.ForwardingError as error:
        raise PlanError(str(error)) from None
    for name, value in forwarded.items():
        print("export %s=%s" % (name, shlex.quote(value)))
    return 0


def command_plan(args):
    architecture, selectors = request_architecture(args.select)
    document = plan_document(args.revision, selectors)
    scenarios = document["scenarios"]
    # A request of check suites only reads no row (plan_document).
    problems = ((validate_catalog(scenarios) if scenarios or not fixed_only(selectors, document["fixed_jobs"]) else [])
                + fixed_job_problems(document, CHECKS_WORKFLOW.read_text(encoding="utf-8")))
    if problems:
        raise PlanError("; ".join(problems))
    vocabulary = scenarios + fixed_entries(document)
    if architecture:
        problems = architecture_problems(architecture, selectors, vocabulary)
        if problems:
            raise PlanError("; ".join(problems))
    entries, explanation = select(vocabulary, selectors)
    for line in explanation:
        print(line, file=sys.stderr)
    print("selected %d of %d scenarios/checks" % (len(entries), len(vocabulary)), file=sys.stderr)
    # Sharing declarations are read only when a row is selected; an
    # architecture request groups nothing, one fixture per job.
    native = any("check" not in entry["params"] for entry in entries)
    if architecture:
        planned = on_architecture(matrix(entries, None), architecture)
        print("on %s (%s): %d jobs of at most %d" % (architecture, ARCHITECTURES[architecture][0],
              len(planned["include"]), ARCHITECTURES[architecture][1]), file=sys.stderr)
    else:
        planned = matrix(entries, plan_sources(args.revision) if native else {})
    require_revision_pins(args.revision, planned["include"])
    sequences = [job for job in planned["include"] if "test_sequence" in job]
    for job in sequences:
        print("fixture sequence of %s rows: %s" % (job["sequence_rows"], job["scenarios"]), file=sys.stderr)
    print("%d native jobs" % len(planned["include"]), file=sys.stderr)
    document = dispatch(planned)
    print("%d batches of at most %d jobs: %s" % (len(document["batches"]), MATRIX_JOB_LIMIT, " ".join(
        str(len(chunk["include"])) for chunk in document["batches"]) or "none"), file=sys.stderr)
    problems = batch_problems(document, planned["include"])
    if problems:
        raise PlanError("; ".join(problems))
    text = json.dumps(document, separators=(",", ":"))
    check_output_size(text + "\n")
    print(text)
    return 0


def command_outputs(args):
    try:
        document = json.loads(Path(args.plan).read_text(encoding="utf-8"))
    except (OSError, ValueError) as error:
        raise PlanError("the plan is unreadable: %s" % error) from None
    if not isinstance(document, dict):
        raise PlanError("the plan is not a plan object")
    for name, value in controller_outputs(document):
        print("%s=%s" % (name, value))
    return 0


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("validate").set_defaults(run=command_validate)
    listing = sub.add_parser("list")
    listing.set_defaults(run=command_list)
    listing.add_argument("--revision")
    plan = sub.add_parser("plan")
    plan.set_defaults(run=command_plan)
    plan.add_argument("--select", action="append", required=True)
    plan.add_argument("--revision")
    outputs = sub.add_parser("outputs")
    outputs.set_defaults(run=command_outputs)
    outputs.add_argument("plan")
    sub.add_parser("sharing").set_defaults(run=command_sharing)
    sub.add_parser("rows").set_defaults(run=command_rows)
    env = sub.add_parser("env")
    env.set_defaults(run=command_env)
    env.add_argument("id", nargs="+")
    env.add_argument("--revision")
    args = parser.parse_args(argv)
    try:
        return args.run(args)
    except PlanError as error:
        print("scenario_plan: %s" % error, file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())

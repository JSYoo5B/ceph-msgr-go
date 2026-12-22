"""Every workflow restores Go caches once per job and saves them only from
trusted default-branch revisions, whose producers keep the entries alive.

actions/setup-go's own cache restored GOMODCACHE and GOCACHE (`go env`) on
every invocation, whatever cache-dependency-path chose for the key, so a job
with two cached installations extracted a second archive over the module
files the first one had restored, and a job that ran `go install` before a
cached installation did the same: tar failed with `Cannot open: File exists`
and exit code 2, the action logged only a warning and the job went on
without that cache (Basic CI 46115279523 and 46112041149, periodic
46260501378, Code quality 46863801834). Its post step then saved the job's
caches on every event: a pull request into its own merge-ref scope, which no
other pull request can read, and a `/ci run` request (issue_comment or
dispatch, which run in the default branch's scope) caches built from the
requested pull request revision into the scope every pull request reads.

Later every shared entry disappeared while pull requests kept missing: the
writers ran only for dependency or workflow changes and the weekly schedule,
and an entry keyed by go.mod/go.sum could never publish the outputs of a
newer source revision (issue 408).

The layout this test requires (tools/go_cache.py):

- every actions/setup-go step sets `cache: false`, and no step uses the
  combined actions/cache action, whose post step saves on any event;
- a job restores Go caches at most once: its first setup-go, then
  `tools/go_cache.py locate <family>`, then one actions/cache/restore of the
  located path, key and restore keys, before any other step;
- a job saves them at most once, after that restore, with the same path and
  key, only from trusted default-branch code: the condition requires the
  default branch, an event among push, schedule and manual dispatch, the
  tested checkout's HEAD being the event's commit (the located `revision`,
  so a `/ci run` request or a dispatch that tests another revision never
  writes) and no exact restore, and it never runs when the job failed or
  was cancelled;
- each family has one writing job, and every family a job restores is
  written by some job;
- the producer is reachable: a family that a pull request workflow reads,
  or that follows the tested revision (go_cache.REVISION_FAMILIES), is
  written by a workflow that runs on every push to the default branch,
  without a path filter, and whose save admits that push, so the next push
  writes a lost entry again;
- a revision family's key changes with the revision; its writer reports the
  key it saved (`go_cache_saved`), and a job of its workflow with
  `actions: write` prunes the entries that key superseded. The step right
  before its save runs `go_cache.py trim` under the save's own condition,
  so a saved entry holds about one revision's build outputs (entries older
  than an hour before the job are deleted) instead of piling up every
  output of the last five days (Basic CI 48723098638: 1.8 and 2.9 GB
  entries whose restores took 50 and 77 seconds, to spare one compiler
  run each). That job checks
  out only the workflow's own revision and runs only on the default branch;
  no job that restores Go caches, and no writer workflow as a whole, has
  `actions: write`;
- every job that restores a revision family runs `go test` with -count=1,
  so a result restored from another revision never stands in for a test
  execution;
- the locator comes from the workflow's own revision. A job whose checkouts
  all take the event's revision (the workflow's own) may run the
  workspace's `tools/go_cache.py`. A job that checks out another revision
  (`inputs.ref`, a pull request head, `main`) runs a copy from a checkout of
  `github.workflow_sha`: directly from that checkout's path, or copied from
  it to $RUNNER_TEMP before the tested checkout. The tested revision may
  predate the locator; a `/ci run` request for such a head would otherwise
  fail before its fixture starts.

- an isolated namespace (GO_CACHE_NAMESPACE on a locate step) comes only
  from the workflow's own manual dispatch input `go_cache_namespace`, and
  the workflow's concurrency group includes it, so a namespaced dispatch
  never cancels the default branch's writer or is cancelled by it. Its
  keys never meet the shared ones (tools/go_cache.py).

Go cache steps that bypass the helper (an actions/cache step whose path
names the module or build cache) are refused.
"""
import re
import unittest

import check_steps
from pathlib import Path

import go_cache
from test_workflow_toolchains import jobs, steps

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"

REF = "github.ref == format('refs/heads/{0}', github.event.repository.default_branch)"
TRUSTED_EVENTS = {"push", "schedule", "workflow_dispatch"}
BOUND = "steps.go_cache.outputs.revision == github.sha"
RESTORED = "steps.go_cache_restore.outputs.cache-hit != 'true'"
EVENTS = re.compile(r"\(?github\.event_name == '[a-z_]+'(?: \|\| github\.event_name == '[a-z_]+')*\)?")
SAVED = "${{ steps.go_cache_save.outcome == 'success' && steps.go_cache.outputs.key || '' }}"
WITH = {"path": "${{ steps.go_cache.outputs.path }}", "key": "${{ steps.go_cache.outputs.key }}"}
PREFIX = "${{ steps.go_cache.outputs.prefix }}"
GO_PATHS = re.compile(r"go/pkg/mod|go-build|GOMODCACHE|GOCACHE|steps\.go_cache\.outputs")
# A shell command running `go test`, after a step's `run:` or a separator.
GO_TEST = re.compile(r"(?:^|[;&|]\s*)(?:\w+=\S*\s+)*go (?:-C \S+ )?test\b(.*)$")
ACTIONS_WRITE = re.compile(r"(?m)^\s+actions: write\s*$")


def field(step, key):
    """A top-level key of a step (its first line or an 8-space line)."""
    match = re.search(r"(?m)^(?:        )?%s: ?(.*?)\s*$" % re.escape(key), step)
    return match.group(1) if match else None


def inputs(step):
    """The `with:` mapping of a step, single-line values only."""
    block = re.search(r"(?ms)^        with:\n(.*?)(?=^        \S|\Z)", step)
    if not block:
        return {}
    return dict(re.findall(r"(?m)^          ([\w-]+): ?(.*?)\s*$", block.group(1)))


def uses(step, action):
    value = field(step, "uses")
    return bool(value) and value.startswith(action + "@")


def is_go_cache(step):
    return GO_PATHS.search(inputs(step).get("path", "")) is not None


def conjuncts(condition):
    """The top-level `&&` operands of a condition."""
    condition = condition.strip()
    if condition.startswith("${{") and condition.endswith("}}"):
        condition = condition[3:-2].strip()
    parts, depth, current, index = [], 0, "", 0
    while index < len(condition):
        char = condition[index]
        depth += {"(": 1, ")": -1}.get(char, 0)
        if depth == 0 and condition.startswith("&&", index):
            parts.append(current.strip())
            current, index = "", index + 2
            continue
        current += char
        index += 1
    parts.append(current.strip())
    return [part for part in parts if part]


def save_events(condition):
    """The events a save condition admits; None unless it is limited to the
    default branch's own tested revision, trusted events and a restore that
    was not exact."""
    parts = conjuncts(condition)
    events = None
    for part in parts:
        if EVENTS.fullmatch(part) and events is None:
            events = set(re.findall(r"'([a-z_]+)'", part))
        elif "||" in part:
            return None
    if not events or not events <= TRUSTED_EVENTS:
        return None
    if REF not in parts or BOUND not in parts or RESTORED not in parts:
        return None
    return events


def triggers(text):
    """{event: its block} of a workflow's `on:` mapping."""
    match = re.search(r"(?ms)^on:\n(.*?)(?=^\S)", text)
    if not match:
        return {}
    return dict(re.findall(r"(?ms)^  ([a-z_]+):[ \t]*\n?(.*?)(?=^  [a-z_]+:|\Z)", match.group(1)))


def every_maintained_push(text):
    block = triggers(text).get("push")
    if block is None or not re.search(r"(?m)^\s+branches: \[develop, main, 'support/\*'\]\s*$", block):
        return False
    return not re.search(r"(?m)^\s+(?:paths|paths-ignore|branches-ignore|tags|tags-ignore):", block)


def workflow_permissions(text):
    match = re.search(r"(?ms)^permissions:(.*?)(?=^\S)", text)
    return match.group(1) if match else ""


def job_header(job):
    """The job's own keys before its steps."""
    return re.split(r"(?m)^    steps:\n", job, maxsplit=1)[0]


def needs(job):
    match = re.search(r"(?m)^    needs: (?:\[(.*)\]|(\S+))\s*$", job)
    if not match:
        return []
    return [name.strip() for name in (match.group(1) or match.group(2)).split(",") if name.strip()]


LOCATE_COMMAND = re.compile(r"(?m)(\S*?)go_cache\.py\"? locate (.+?)\s*$")
WORKFLOW_SHA = "${{ github.workflow_sha }}"


def locate_family(step):
    match = LOCATE_COMMAND.search(step)
    return match.group(2) if match else None


def locator_problem(where, all_steps, index):
    """Why the locate step at index may run a locator the tested revision
    lacks; None when its source is the workflow's own revision."""
    source = LOCATE_COMMAND.search(all_steps[index]).group(1).lstrip('"')
    before = all_steps[:index]
    checkouts = [inputs(s) for s in before if uses(s, "actions/checkout")]
    trusted = {c.get("path") for c in checkouts if c.get("ref") == WORKFLOW_SHA and c.get("path")}
    if source == "tools/":
        if any("ref" in c for c in checkouts):
            return "%s: runs the tested checkout's locator after checking out another revision" % where
        return None
    if source == "$RUNNER_TEMP/":
        copied = any(re.search(r"(?m)^\s*cp (\S+)/tools/go_cache\.py \"\$RUNNER_TEMP/go_cache\.py\"\s*$", s)
                     and re.search(r"(?m)^\s*cp (\S+)/tools/go_cache\.py", s).group(1) in trusted
                     for s in before)
        if copied:
            return None
    elif source.endswith("/tools/") and source[:-len("/tools/")] in trusted:
        return None
    return "%s: runs a locator that no checkout of the workflow's revision provides" % where


def cache_action(operation):
    return (ROOT / ".github/actions" / ("go-cache-" + operation) / "action.yml").read_text()


def composite_steps(source):
    body = source.split("  steps:\n")[1].replace("\n    ", "\n      ")
    return steps("\n  " + body)


def cache_steps(where, job, result):
    """Resolve the two composites before applying the job-level policy.

    Check the interface as well as the underlying action pins and arguments.
    The save is authorized by a boolean output computed at restore time.
    """
    expanded = []
    for step in steps(job):
        action = field(step, "uses") or ""
        if "/actions/go-cache-" not in action:
            expanded.append(step)
            continue
        remote = action.startswith("./.go-cache-locator/")
        prefix = ".go-cache-locator/" if remote else ""
        operation = action.rsplit("-", 1)[1]
        if action != "./" + prefix + ".github/actions/go-cache-" + operation:
            result.append(where + ": unexpected cache action source")
        if remote and not any(uses(c, "actions/checkout") and inputs(c).get("ref") == WORKFLOW_SHA
                              and inputs(c).get("path") == ".go-cache-locator" for c in expanded):
            result.append(where + ": no workflow checkout for the cache action")
        if field(step, "continue-on-error"):
            result.append(where + ": ignores cache failure")
        params = inputs(step)
        if operation == "restore":
            if field(step, "id") != "go_cache" or not params.get("family"):
                result.append(where + ": missing restore binding")
            source = cache_action("restore")
            if '"$GITHUB_ACTION_PATH/../../../tools/go_cache.py" locate "$FAMILY"' not in source:
                result.append(where + ": locator must come from the action checkout")
            source = source.replace('"$GITHUB_ACTION_PATH/../../../', '"' + prefix)
            source = source.replace('locate "$FAMILY"', 'locate ' + params.get("family", ""))
            expanded.extend(composite_steps(source))
        elif operation == "save":
            condition = field(step, "if") or ""
            if "steps.go_cache.outputs.writable == 'true'" not in conjuncts(condition):
                result.append(where + ": save bypasses the restore decision")
            condition = condition.replace("steps.go_cache.outputs.writable == 'true'", writable_condition())
            trim, save = composite_steps(cache_action("save"))
            if params.get("trim") == "'true'":
                expanded.append(trim.replace("inputs.trim == 'true'", condition))
            for key in ("key", "path"):
                save = save.replace("${{ inputs." + key + " }}", params.get(key, ""))
            expanded.append(save + "        id: " + (field(step, "id") or "") + "\n        if: " + condition + "\n")
        else:
            result.append(where + ": unknown cache operation")
    return expanded


def writable_condition():
    return re.search(r"(?m)^    value: \$\{\{ (github.ref .*?) \}\}$", cache_action("restore"))[1]


def job_problems(name, job_name, job):
    """{problems, restored family, written family, save events} of a job."""
    where = "%s %s" % (name, job_name)
    result = []
    all_steps = cache_steps(where, job, result)
    setups = [i for i, s in enumerate(all_steps) if uses(s, "actions/setup-go")]
    locates = [i for i, s in enumerate(all_steps) if locate_family(s) is not None]
    restores = [i for i, s in enumerate(all_steps)
                if (uses(s, "actions/cache/restore") or uses(s, "actions/cache")) and is_go_cache(s)]
    saves = [i for i, s in enumerate(all_steps)
             if (uses(s, "actions/cache/save") or uses(s, "actions/cache")) and is_go_cache(s)]
    for i, step in enumerate(all_steps):
        if uses(step, "actions/setup-go") and inputs(step).get("cache") != "false":
            result.append("%s: setup-go step %d caches automatically" % (where, i + 1))
        if uses(step, "actions/cache"):
            result.append("%s: step %d uses actions/cache, which saves on every event" % (where, i + 1))
    for what, found in (("locates", locates), ("restores", restores), ("saves", saves)):
        if len(found) > 1:
            result.append("%s %s Go caches %d times" % (where, what, len(found)))
    family = locate_family(all_steps[locates[0]]) if locates else None
    restored = written = events = None
    if restores:
        index = restores[0]
        step = all_steps[index]
        expected = dict(WITH, **{"restore-keys": PREFIX})
        if field(step, "id") != "go_cache_restore" or inputs(step) != expected:
            result.append("%s: the Go cache restore is not one restore of the located path, key and prefix" % where)
        if not setups or not locates or index != setups[0] + 2 or locates[0] != setups[0] + 1 \
                or field(all_steps[locates[0]], "id") != "go_cache":
            result.append("%s: the Go cache restore does not directly follow the first setup-go and its locate step"
                          % where)
        restored = family
        problem = locator_problem(where, all_steps, locates[0]) if locates else None
        if problem:
            result.append(problem)
        if ACTIONS_WRITE.search(job_header(job)):
            result.append("%s: restores Go caches with actions: write" % where)
    elif locates:
        result.append("%s: locates Go caches it never restores" % where)
    if restored in go_cache.REVISION_FAMILIES:
        for line in check_steps.expand(job).splitlines():
            command = GO_TEST.search(re.sub(r'^(?:(?:- )?run: ?|events [^ ]+ )', "", line.strip()))
            if command and not line.strip().startswith("#") and not re.search(r"\s-(?:list|c)\b", command.group(1)) \
                    and not re.search(r"\s-count=1\b", command.group(1)):
                result.append("%s: runs go test without -count=1 on the restored %s family: %s"
                              % (where, restored, line.strip()))
    if saves:
        index = saves[0]
        step = all_steps[index]
        condition = field(step, "if") or ""
        if not restores or index < restores[0]:
            result.append("%s: saves Go caches it did not restore first" % where)
        if inputs(step) != WITH:
            result.append("%s: the Go cache save does not save the located path under the located key" % where)
        events = save_events(condition)
        if events is None:
            result.append("%s: the Go cache save is not limited to the default branch's own revision on push, "
                          "schedule or dispatch without an exact restore" % where)
        if re.search(r"\b(?:always|failure|cancelled)\(\)", condition) or field(step, "continue-on-error"):
            result.append("%s: the Go cache save runs or fails without the job's checks passing" % where)
        written = family
        if family in go_cache.REVISION_FAMILIES and (
                field(step, "id") != "go_cache_save"
                or not re.search(r"(?m)^      go_cache_saved: %s\s*$" % re.escape(SAVED), job_header(job))):
            result.append("%s: saves the revision family %s without reporting the saved key as go_cache_saved"
                          % (where, family))
        before = all_steps[index - 1] if index else ""
        if family in go_cache.REVISION_FAMILIES and (
                not re.search(r"go_cache\.py\S*\s+trim\b", field(before, "run") or "")
                or (field(before, "if") or "") != condition):
            result.append("%s: saves the revision family %s without trimming old build cache entries "
                          "right before, under the save's condition" % (where, family))
    return {"problems": result, "restored": restored, "written": written, "events": events or set()}


def prune_problems(name, text, writer):
    """Why no job of the writer's workflow prunes the entries its saved key
    supersedes with only the workflow's own code."""
    where = "%s %s" % (name, writer)
    for job_name, job in jobs(text):
        if "go_cache.py prune" not in job or writer not in needs(job) \
                or "needs.%s.outputs.go_cache_saved" % writer not in job:
            continue
        result = []
        header = job_header(job)
        if not ACTIONS_WRITE.search(header):
            result.append("%s %s: prunes Go caches without actions: write" % (name, job_name))
        condition = re.search(r"(?m)^    if: (.*)$", header)
        if not condition or REF not in conjuncts(condition.group(1)):
            result.append("%s %s: prunes Go caches outside the default branch" % (name, job_name))
        if any(inputs(s).get("ref") != WORKFLOW_SHA for s in steps(job) if uses(s, "actions/checkout")):
            result.append("%s %s: prunes Go caches with a checkout of another revision than the workflow's"
                          % (name, job_name))
        return result
    return ["%s: no job prunes the Go cache entries its saved key supersedes" % where]


NAMESPACE_ENV = re.compile(r"(?m)^\s+GO_CACHE_NAMESPACE:\s*(.*?)\s*$")
NAMESPACE_INPUT = "${{ inputs.go_cache_namespace }}"


def namespace_problems(name, text):
    """Why a namespaced locate step could take its namespace from anything
    but the workflow's dispatch input, or share the writer's concurrency."""
    values = NAMESPACE_ENV.findall(text)
    if not values:
        return []
    result = ["%s: GO_CACHE_NAMESPACE is %s, not the dispatch input %s" % (name, value, NAMESPACE_INPUT)
              for value in values if value != NAMESPACE_INPUT]
    events = triggers(text)
    if not re.search(r"(?m)^      go_cache_namespace:\s*$", events.get("workflow_dispatch", "")) \
            or "workflow_call" in events:
        result.append("%s: takes a Go cache namespace without its own manual dispatch input go_cache_namespace"
                      % name)
    group = re.search(r"(?m)^concurrency:\n  group: (.*)$", text)
    if not group or "inputs.go_cache_namespace" not in group.group(1):
        result.append("%s: a namespaced dispatch shares the concurrency group of the default branch's writer" % name)
    return result


def problems(workflows):
    """{file name: text} -> every violation of the layout above."""
    result = []
    readers = {}
    writers = {}
    pull_request_families = set()
    for name, text in sorted(workflows.items()):
        pull_request = "pull_request" in triggers(text)
        result += namespace_problems(name, text)
        for job_name, job in jobs(text):
            found = job_problems(name, job_name, job)
            result += found["problems"]
            where = (name, job_name)
            if found["restored"] is not None and pull_request:
                pull_request_families.add(found["restored"])
            if found["written"] is not None:
                writers.setdefault(found["written"], []).append((where, found["events"]))
            elif found["restored"] is not None:
                readers.setdefault(found["restored"], []).append(where)
    for family, written in sorted(writers.items()):
        names = ["%s %s" % where for where, _ in written]
        if len(written) > 1:
            result.append("Go cache family %s has %d writers: %s" % (family, len(written), ", ".join(names)))
        (name, job_name), events = written[0]
        text = workflows[name]
        if family in pull_request_families or family in go_cache.REVISION_FAMILIES:
            if not every_maintained_push(text) or "push" not in events:
                result.append("Go cache family %s: its writer %s does not save on every push to the default branch"
                              % (family, names[0]))
        if family in go_cache.REVISION_FAMILIES:
            result += prune_problems(name, text, job_name)
            if ACTIONS_WRITE.search(workflow_permissions(text)):
                result.append("%s: grants actions: write to every job" % name)
    for family, where in sorted(readers.items()):
        if family not in writers:
            result.append("Go cache family %s is restored by %s but no job writes it"
                          % (family, ", ".join("%s %s" % w for w in where)))
    return result


def repository():
    return {path.name: path.read_text(encoding="utf-8") for path in sorted(WORKFLOWS.glob("*.yml"))}


SETUP = """      - uses: actions/setup-go@v
        with:
          go-version: '%s'
          cache: false
"""
LOCATE = """      - name: Locate the Go caches
        id: go_cache
        run: python3 tools/go_cache.py locate %s
"""
RESTORE = """      - name: Restore the Go caches
        id: go_cache_restore
        uses: actions/cache/restore@v
        with:
          path: ${{ steps.go_cache.outputs.path }}
          key: ${{ steps.go_cache.outputs.key }}
          restore-keys: ${{ steps.go_cache.outputs.prefix }}
"""
TRUSTED = REF + " && (github.event_name == 'push' || github.event_name == 'schedule')"
CONDITION = "%s && %s && %s" % (TRUSTED, BOUND, RESTORED)
SAVE = """      - name: Save the Go caches from the default branch
        id: go_cache_save
        if: %s
        uses: actions/cache/save@v
        with:
          path: ${{ steps.go_cache.outputs.path }}
          key: ${{ steps.go_cache.outputs.key }}
""" % CONDITION
TOOLS = "      - run: python3 -m unittest discover -s tools -p 'test_*.py'\n"
PRODUCT = "      - run: go test -count=1 ./...\n"
# A /ci run job: the tested revision, then the locator from the workflow's.
TESTED = ("jobs:\n  unit:\n    steps:\n      - uses: actions/checkout@v\n        with:\n"
          "          ref: ${{ inputs.ref }}\n"
          "      - uses: actions/checkout@v\n        with:\n          ref: ${{ github.workflow_sha }}\n"
          "          path: .go-cache-locator\n"
          + SETUP % "1.27.x" + LOCATE % "tooling" + RESTORE + PRODUCT + SAVE).replace(
    "python3 tools/go_cache.py", "python3 .go-cache-locator/tools/go_cache.py")
COPIED = ("jobs:\n  native:\n    steps:\n      - uses: actions/checkout@v\n        with:\n"
          "          ref: ${{ github.workflow_sha }}\n          path: .trusted\n"
          "      - run: |\n          cp .trusted/tools/go_cache.py \"$RUNNER_TEMP/go_cache.py\"\n"
          "      - uses: actions/checkout@v\n        with:\n          ref: ${{ inputs.ref }}\n"
          + SETUP % "1.27.x" + LOCATE % "tooling" + RESTORE + PRODUCT).replace(
    "python3 tools/go_cache.py", "python3 \"$RUNNER_TEMP/go_cache.py\"")

# A dependency family's job as this test requires it, and Basic CI's
# product job as it was before: two cached installations, the second
# restoring over the first.
BASIC = ("jobs:\n  basic:\n    steps:\n      - uses: actions/checkout@v\n"
         + SETUP % "1.27.x" + LOCATE % "tooling" + RESTORE + TOOLS + SETUP % "1.25.0" + PRODUCT + SAVE)
READER = ("jobs:\n  native:\n    steps:\n      - uses: actions/checkout@v\n"
          + SETUP % "1.27.x" + LOCATE % "tooling" + RESTORE + PRODUCT)
# A revision family as Basic CI writes it: every push, the saved key, and
# the prune job that keeps one entry.
PUSH = "  push:\n    branches: [develop, main, 'support/*']\n"
PUSHED = "on:\n  pull_request:\n" + PUSH + "  schedule:\n    - cron: '41 4 * * 1'\n"
PRUNE = """  prune:
    needs: [basic]
    if: ${{ !cancelled() && github.ref == format('refs/heads/{0}', github.event.repository.default_branch) && needs.basic.outputs.go_cache_saved != '' }}
    permissions:
      actions: write
      contents: read
    steps:
      - uses: actions/checkout@v
        with:
          ref: ${{ github.workflow_sha }}
      - name: Delete the older entries
        env:
          KEY: ${{ needs.basic.outputs.go_cache_saved }}
        run: python3 tools/go_cache.py prune --repository "$GITHUB_REPOSITORY" --ref "$GITHUB_REF" "$KEY"
"""
TRIM = """      - name: Trim old entries from the Go build cache
        if: %s
        run: python3 tools/go_cache.py trim "$RUNNER_TEMP/go-cache-census.json"
""" % CONDITION
REVISION = (PUSHED + "jobs:\n  basic:\n    outputs:\n      go_cache_saved: " + SAVED + "\n    steps:\n"
            "      - uses: actions/checkout@v\n"
            + SETUP % "1.27.x" + LOCATE % "basic" + RESTORE + TOOLS + PRODUCT + TRIM + SAVE + PRUNE)
REVISION_READER = (PUSHED.replace(PUSH, "") + "jobs:\n  native:\n    steps:\n"
                   "      - uses: actions/checkout@v\n" + SETUP % "1.27.x" + LOCATE % "basic" + RESTORE
                   + "      - run: go -C integration/fixture test -c -o x.test .\n")
OLD_BASIC = """jobs:
  basic:
    steps:
      - uses: actions/checkout@v
      - uses: actions/setup-go@v
        with:
          go-version: '1.27.x'
          cache-dependency-path: integration/fixture/go.sum
      - run: python3 -m unittest discover -s tools -p 'test_*.py'
      - uses: actions/setup-go@v
        with:
          go-version: '1.25.0'
      - run: go test ./...
"""
# Code quality's vulnerability job before this test: the scanner install
# filled the module cache before the cached installation restored over it.
OLD_VULNERABILITIES = """jobs:
  vulnerabilities:
    steps:
      - uses: actions/setup-go@v
        with:
          go-version: '1.27.x'
          cache: false
      - run: go install golang.org/x/vuln/cmd/govulncheck@v1.9.0
      - uses: actions/setup-go@v
        with:
          go-version: ${{ matrix.go }}
          cache-dependency-path: |
            go.sum
            integration/fixture/go.sum
"""
# Basic CI's triggers before issue 408: only dependency and workflow pushes.
FILTERED = PUSHED.replace(PUSH, PUSH + "    paths:\n      - '**/go.mod'\n")


class WorkflowGoCacheTest(unittest.TestCase):
    def test_composite_cache_bindings(self):
        restore = cache_action("restore")
        save = cache_action("save")
        self.assertEqual(save_events(writable_condition()), TRUSTED_EVENTS)
        self.assertIn("FAMILY: ${{ inputs.family }}", restore)
        for key in ("path", "key"):
            self.assertIn("value: ${{ steps.go_cache.outputs." + key + " }}", restore)
            self.assertIn(key + ": ${{ inputs." + key + " }}", save)
        self.assertIn("if: inputs.trim == 'true'", save)
        self.assertLess(save.index('go_cache.py" trim'), save.index('uses: actions/cache/save@'))
        self.assertEqual(save.count("uses:"), 1)
        self.assertEqual(restore.count("uses:"), 1)
        basic = dict(jobs(repository()["ci.yml"]))["basic"]
        for mutation in (basic.replace("outputs.writable", "outputs.other"),
                         basic.replace("trim: 'true'", "trim: 'false'"),
                         basic.replace("outputs.path", "outputs.key")):
            self.assertTrue(job_problems("ci.yml", "basic", mutation)["problems"])

    def test_the_repository_workflows_follow_the_layout(self):
        workflows = repository()
        self.assertEqual(problems(workflows), [])
        # The jobs this issue was about restore once, and the Linux fixture
        # family they and the native jobs read has its default-branch writer.
        restored = {}
        for name, text in workflows.items():
            for job_name, job in jobs(text):
                found = job_problems(name, job_name, job)
                restored[(name, job_name)] = (found["restored"], found["written"])
        self.assertEqual(restored[("ci.yml", "basic")], ("basic", "basic"))
        self.assertEqual(restored[("ci.yml", "fixture-static")], ("fixture", "fixture"))
        self.assertEqual(restored[("platform-checks.yml", "unit")][1], "platform-unit-${{ matrix.go }}")
        self.assertEqual(restored[("code.yml", "vulnerabilities")][1], "vuln-${{ matrix.id }}")
        for reader in (("native-scenarios.yml", "ceph"), ("rgw-native.yml", "native"), ("periodic.yml", "prepare")):
            self.assertEqual(restored[reader], ("fixture", None))
        for writer in ("basic", "fixture-static"):
            self.assertEqual(prune_problems("ci.yml", workflows["ci.yml"], writer), [])
        self.assertTrue(every_maintained_push(workflows["ci.yml"]))
        self.assertTrue(every_maintained_push(workflows["code.yml"]))

    def test_cache_readers_need_no_write_authority(self):
        # PRs (including forks) and selected revisions still reach restore.
        restore = cache_action("restore").split("  steps:", 1)[1].split("    - name: Record", 1)[0]
        self.assertIn("uses: actions/cache/restore@", restore)
        self.assertNotIn("if:", restore)
        condition = writable_condition()
        self.assertNotIn("pull_request", save_events(condition))
        for weakened in (condition.replace(REF, "github.ref == 'refs/heads/main'"),
                         condition.replace(BOUND, "true")):
            self.assertIsNone(save_events(weakened))

    def test_a_revision_family_key_follows_the_revision(self):
        linux = {"RUNNER_OS": "Linux", "RUNNER_ARCH": "X64"}
        go_env = {"GOMODCACHE": "/m", "GOCACHE": "/b", "GOVERSION": "go1.27.4"}
        for family in go_cache.REVISION_FAMILIES:
            with self.subTest(family=family):
                first = go_cache.outputs(family, linux, go_env, "0" * 32, "a" * 40)
                second = go_cache.outputs(family, linux, go_env, "0" * 32, "b" * 40)
                self.assertNotEqual(first["key"], second["key"])
                self.assertTrue(first["key"].startswith(second["prefix"].split("\n")[0]))

    def test_the_example_layouts_pass(self):
        self.assertEqual(problems({"ci.yml": BASIC}), [])
        self.assertEqual(problems({"ci.yml": BASIC, "n.yml": READER}), [])
        self.assertEqual(problems({"ci.yml": REVISION, "n.yml": REVISION_READER}), [])
        dispatch = REVISION.replace("github.event_name == 'schedule')",
                                    "github.event_name == 'schedule' || github.event_name == 'workflow_dispatch')")
        self.assertEqual(problems({"ci.yml": dispatch}), [])
        uncached = "jobs:\n  poc:\n    steps:\n" + SETUP % "1.25.0" + PRODUCT + SETUP % "1.27.x" + PRODUCT
        self.assertEqual(problems({"p.yml": uncached}), [])

    def test_a_namespace_comes_only_from_the_dispatch_input(self):
        located = LOCATE % "basic"
        namespaced = located.replace("        run:", "        env:\n          GO_CACHE_NAMESPACE: %s\n        run:")
        dispatch = ("  workflow_dispatch:\n    inputs:\n      go_cache_namespace:\n        type: string\n")
        group = ("concurrency:\n  group: basic-${{ github.ref }}${{ inputs.go_cache_namespace && "
                 "format('-{0}', inputs.go_cache_namespace) || '' }}\n")
        on = PUSHED.replace("  schedule:", dispatch + "  schedule:")
        good = on + group + REVISION[len(PUSHED):].replace(located, namespaced % NAMESPACE_INPUT)
        self.assertEqual(problems({"ci.yml": good}), [])
        self.assertEqual(problems({"ci.yml": good.replace(NAMESPACE_INPUT, "${{ github.head_ref }}")}),
                         ["ci.yml: GO_CACHE_NAMESPACE is ${{ github.head_ref }}, not the dispatch input "
                          + NAMESPACE_INPUT])
        self.assertEqual(problems({"ci.yml": good.replace(dispatch, "  workflow_dispatch:\n")}),
                         ["ci.yml: takes a Go cache namespace without its own manual dispatch input "
                          "go_cache_namespace"])
        self.assertEqual(problems({"ci.yml": good.replace(group, "concurrency:\n  group: basic-${{ github.ref }}\n")}),
                         ["ci.yml: a namespaced dispatch shares the concurrency group of the default branch's writer"])

    def test_the_old_double_restores_are_refused(self):
        self.assertEqual(problems({"ci.yml": OLD_BASIC}),
                         ["ci.yml basic: setup-go step 2 caches automatically",
                          "ci.yml basic: setup-go step 4 caches automatically"])
        self.assertEqual(problems({"code.yml": OLD_VULNERABILITIES}),
                         ["code.yml vulnerabilities: setup-go step 3 caches automatically"])
        combined = BASIC.replace("actions/cache/restore@v", "actions/cache@v")
        self.assertIn("ci.yml basic: step 4 uses actions/cache, which saves on every event", problems({"ci.yml": combined}))

    def test_a_second_or_late_restore_is_refused(self):
        twice = BASIC.replace(PRODUCT, RESTORE.replace("go_cache_restore", "again") + PRODUCT, 1)
        self.assertIn("ci.yml basic restores Go caches 2 times", problems({"ci.yml": twice}))
        late = BASIC.replace(LOCATE % "tooling" + RESTORE + TOOLS, TOOLS + LOCATE % "tooling" + RESTORE)
        self.assertEqual(problems({"ci.yml": late}),
                         ["ci.yml basic: the Go cache restore does not directly follow the first setup-go "
                          "and its locate step"])
        # Restoring for the second toolchain is as late as after a go install.
        second = BASIC.replace(LOCATE % "tooling" + RESTORE, "").replace(
            SETUP % "1.25.0", SETUP % "1.25.0" + LOCATE % "tooling" + RESTORE)
        self.assertEqual(problems({"ci.yml": second}),
                         ["ci.yml basic: the Go cache restore does not directly follow the first setup-go "
                          "and its locate step"])
        literal = BASIC.replace(PRODUCT, "      - uses: actions/cache/restore@v\n        with:\n"
                                         "          path: ~/go/pkg/mod\n          key: k\n" + PRODUCT, 1)
        self.assertIn("ci.yml basic restores Go caches 2 times", problems({"ci.yml": literal}))
        unrestored = BASIC.replace(RESTORE, "").replace(SAVE, "")
        self.assertEqual(problems({"ci.yml": unrestored}), ["ci.yml basic: locates Go caches it never restores"])
        other_key = BASIC.replace("          restore-keys: ${{ steps.go_cache.outputs.prefix }}\n",
                                  "          restore-keys: go-\n")
        self.assertEqual(problems({"ci.yml": other_key}),
                         ["ci.yml basic: the Go cache restore is not one restore of the located path, key and prefix"])

    def test_an_untrusted_or_unconditional_save_is_refused(self):
        refused = ["ci.yml basic: the Go cache save is not limited to the default branch's own revision on push, "
                   "schedule or dispatch without an exact restore"]
        events = "(github.event_name == 'push' || github.event_name == 'schedule')"
        for condition in (
                # Any default-branch event, a pull request or a comment.
                "%s && %s && %s" % (REF, BOUND, RESTORED),
                "%s && github.event_name != 'pull_request' && %s && %s" % (REF, BOUND, RESTORED),
                "%s && (github.event_name == 'push' || github.event_name == 'pull_request') && %s && %s"
                % (REF, BOUND, RESTORED),
                "%s && (github.event_name == 'issue_comment') && %s && %s" % (REF, BOUND, RESTORED),
                # Another branch.
                "%s && %s && %s" % (events, BOUND, RESTORED),
                # A dispatch or /ci run request testing another revision.
                "%s && %s && %s" % (TRUSTED, RESTORED, "github.event_name != 'pull_request'"),
                "%s && %s" % (TRUSTED, RESTORED),
                # An exact restore saved again.
                "%s && %s" % (TRUSTED, BOUND),
                # A disjunction that admits anything.
                "%s || %s" % (CONDITION, "github.event_name == 'pull_request'")):
            with self.subTest(condition=condition):
                save = BASIC.replace("        if: %s\n" % CONDITION, "        if: %s\n" % condition)
                self.assertEqual(problems({"ci.yml": save}), refused)
        always = BASIC.replace(RESTORED, RESTORED + " && always()")
        self.assertEqual(problems({"ci.yml": always}),
                         ["ci.yml basic: the Go cache save runs or fails without the job's checks passing"])
        missing = BASIC.replace("        if: %s\n" % CONDITION, "")
        self.assertEqual(problems({"ci.yml": missing}), refused)
        other = BASIC.replace("          key: ${{ steps.go_cache.outputs.key }}\n" + "", "          key: other\n")
        self.assertIn("ci.yml basic: the Go cache save does not save the located path under the located key",
                      problems({"ci.yml": other}))
        early = BASIC.replace(SAVE, "").replace(RESTORE, SAVE + RESTORE)
        self.assertIn("ci.yml basic: saves Go caches it did not restore first", problems({"ci.yml": early}))

    def test_an_unreachable_producer_is_refused(self):
        unreachable = "Go cache family basic: its writer ci.yml basic does not save on every push to the default branch"
        # The layout before issue 408: dependency and workflow pushes only.
        self.assertEqual(problems({"ci.yml": REVISION.replace(PUSHED, FILTERED)}), [unreachable])
        self.assertEqual(problems({"ci.yml": REVISION.replace(PUSH, "")}), [unreachable])
        scheduled = REVISION.replace(TRUSTED, REF + " && (github.event_name == 'schedule')")
        self.assertEqual(problems({"ci.yml": scheduled}), [unreachable])
        # A dependency family that pull requests read needs the same producer.
        pulled = PUSHED.replace(PUSH, "") + BASIC
        self.assertEqual(problems({"code.yml": pulled}),
                         ["Go cache family tooling: its writer code.yml basic does not save on every push to the "
                          "default branch"])
        self.assertEqual(problems({"code.yml": PUSHED + BASIC}), [])
        # Platform families written by the schedule alone have no pull request reader.
        self.assertEqual(problems({"p.yml": "on:\n  workflow_call:\n" + BASIC}), [])

    def test_a_revision_snapshot_that_never_advances_or_piles_up_is_refused(self):
        unreported = REVISION.replace("    outputs:\n      go_cache_saved: " + SAVED + "\n", "")
        self.assertEqual(problems({"ci.yml": unreported}),
                         ["ci.yml basic: saves the revision family basic without reporting the saved key as "
                          "go_cache_saved"])
        unpruned = REVISION.replace(PRUNE, "")
        self.assertEqual(problems({"ci.yml": unpruned}),
                         ["ci.yml basic: no job prunes the Go cache entries its saved key supersedes"])
        self.assertEqual(problems({"ci.yml": REVISION.replace("      actions: write\n", "")}),
                         ["ci.yml prune: prunes Go caches without actions: write"])
        self.assertEqual(problems({"ci.yml": REVISION.replace("github.ref == format('refs/heads/{0}', github.event.repository.default_branch) && needs",
                                                              "needs")}),
                         ["ci.yml prune: prunes Go caches outside the default branch"])
        tested = REVISION.replace("          ref: ${{ github.workflow_sha }}\n      - name: Delete",
                                  "          ref: ${{ inputs.ref }}\n      - name: Delete")
        self.assertEqual(problems({"ci.yml": tested}),
                         ["ci.yml prune: prunes Go caches with a checkout of another revision than the workflow's"])
        writable = REVISION.replace("jobs:\n  basic:\n", "jobs:\n  basic:\n    permissions:\n      actions: write\n")
        self.assertEqual(problems({"ci.yml": writable}), ["ci.yml basic: restores Go caches with actions: write"])
        everyone = REVISION.replace("jobs:\n", "permissions:\n  actions: write\njobs:\n", 1)
        self.assertIn("ci.yml: grants actions: write to every job", problems({"ci.yml": everyone}))
        untrimmed = ["ci.yml basic: saves the revision family basic without trimming old build cache "
                     "entries right before, under the save's condition"]
        self.assertEqual(problems({"ci.yml": REVISION.replace(TRIM, "")}), untrimmed)
        # Go work after the trim, or a trim under another condition, keeps outputs out of the entry or
        # trims a cache that is never saved.
        late = REVISION.replace(TRIM + SAVE, TRIM + PRODUCT + SAVE)
        self.assertEqual(problems({"ci.yml": late}), untrimmed)
        always = REVISION.replace("        if: %s\n        run: python3 tools/go_cache.py trim" % CONDITION,
                                  "        if: always()\n        run: python3 tools/go_cache.py trim")
        self.assertEqual(problems({"ci.yml": always}), untrimmed)
        # A dependency family's entry never advances, so it needs no trim.
        self.assertNotIn(TRIM, BASIC)

    def test_a_restored_revision_family_never_replaces_test_execution(self):
        cached = REVISION.replace(PRODUCT, "      - run: go test -json ./... > out.jsonl\n")
        self.assertEqual(problems({"ci.yml": cached}),
                         ["ci.yml basic: runs go test without -count=1 on the restored basic family: "
                          "- run: go test -json ./... > out.jsonl"])
        fixture = REVISION_READER.replace("test -c -o x.test .", "test -mod=readonly ./...")
        self.assertEqual(problems({"ci.yml": REVISION, "n.yml": fixture}),
                         ["n.yml native: runs go test without -count=1 on the restored basic family: "
                          "- run: go -C integration/fixture test -mod=readonly ./..."])
        listed = REVISION.replace(PRODUCT, "      # go test caches results\n      - run: go test -list . ./...\n")
        self.assertEqual(problems({"ci.yml": listed}), [])
        # A dependency family keeps its existing test commands.
        self.assertEqual(problems({"ci.yml": BASIC.replace("go test -count=1", "go test")}), [])

    def test_the_locator_comes_from_the_workflow_revision(self):
        self.assertEqual(problems({"t.yml": TESTED}), [])
        self.assertEqual(problems({"t.yml": TESTED, "n.yml": COPIED}), [])
        # The layout of #327's first head: the tested revision's own locator,
        # which a head from before the locator does not have.
        tested = TESTED.replace("python3 .go-cache-locator/tools/go_cache.py", "python3 tools/go_cache.py")
        self.assertEqual(problems({"t.yml": tested}),
                         ["t.yml unit: runs the tested checkout's locator after checking out another revision"])
        unrelated = TESTED.replace("path: .go-cache-locator", "path: .elsewhere")
        untrusted = TESTED.replace("ref: ${{ github.workflow_sha }}", "ref: ${{ inputs.ref }}")
        uncopied = COPIED.replace("cp .trusted/tools/go_cache.py", "cp tools/go_cache.py")
        for name, text in (("t.yml", unrelated), ("t.yml", untrusted), ("n.yml", uncopied)):
            with self.subTest(text=text):
                job = "unit" if name == "t.yml" else "native"
                found = problems({name: text, "w.yml": BASIC} if name == "n.yml" else {name: text})
                self.assertIn("%s %s: runs a locator that no checkout of the workflow's revision provides"
                              % (name, job), found)

    def test_family_ownership(self):
        self.assertEqual(problems({"n.yml": READER}),
                         ["Go cache family tooling is restored by n.yml native but no job writes it"])
        self.assertEqual(problems({"a.yml": BASIC, "b.yml": BASIC}),
                         ["Go cache family tooling has 2 writers: a.yml basic, b.yml basic"])


if __name__ == "__main__":
    unittest.main()

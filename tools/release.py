"""Plan an exact revision, judge the dispatched batches and recheck a release.

The controller comes from a trusted workflow revision. Only the declaration reader examines Git
objects of the selected revision. The candidate may predate the controller.
A campaign's batches need distinct numbers even when the same scenario
occurs on another runner architecture or in another repetition: that number
is part of every native artifact's name.
"""
import argparse
import ast
import collections
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time

import native_env
import native_verdict
import scenario_plan as planner
import windows_interop

sys.path.append(str(planner.ROOT / ".github/scripts"))
import main_rules
import native_job_names


REPOSITORY = "JSYoo5B/ceph-msgr-go"
WORKFLOW = ".github/workflows/release.yml"
CHECKS = ("unit", "fixture-tools", "race", "fuzz", "windows-ceph")
REPRESENTATIVE_AREAS = ("control", "osd", "mds")
REHEARSAL_ROW = "mon-mgr.aes256k.ip4"
ARM64 = (
    REHEARSAL_ROW,
    "osd.aes256k.ip4.osd-store-bluestore",
    "mds-cephfs.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-suite-1c00e7",
)
MAX_REPETITIONS, MAX_JOBS, MAX_MINUTES = 10, 100, 3000
IMAGE_SOURCES = {
    "windows": ("tools/native_env.py", "IMAGE"),
    "race": ("integration/fixture/profile.go", "profileDefaultImage"),
    "mgr_vip": ("integration/fixture/mgr_vip.go", "mgrVIPHelperImage"),
    "rbd_mirror": ("integration/fixture/rbd_mirror.go", "rbdMirrorNetemImage"),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def revision(sha, checkout=False):
    require(re.fullmatch("[a-f0-9]{40}", sha), "expected one full lowercase commit SHA")
    actual = subprocess.check_output(["git", "rev-parse", "--verify", "HEAD" if checkout else sha + "^{commit}"],
                                     text=True).strip()
    require(sha == actual, "checkout or commit identity mismatch")


def windows_rows(source):
    """Compare ordered suites and parent tests without running candidate code."""
    values = {}
    for node in ast.parse(source).body:
        if not isinstance(node, ast.Assign):
            continue
        for target in node.targets:
            if isinstance(target, ast.Name) and target.id in ("API_TESTS", "PROFILES"):
                require(target.id not in values, "duplicate Windows declaration")
                values[target.id] = node.value
    require(set(values) == {"API_TESTS", "PROFILES"}, "missing Windows declarations")
    api_tests = ast.literal_eval(values["API_TESTS"])
    require(api_tests == windows_interop.API_TESTS, "candidate Windows API tests differ")

    def read(node):
        if isinstance(node, ast.Tuple):
            return tuple(read(item) for item in node.elts)
        if isinstance(node, ast.Name) and node.id == "API_TESTS":
            return api_tests
        return ast.literal_eval(node)

    profiles = read(values["PROFILES"])
    expected = windows_interop.PROFILES
    require(isinstance(profiles, tuple) and len(profiles) == len(expected), "invalid Windows profiles")
    for entry, (row, suites) in zip(profiles, expected):
        require(isinstance(entry, tuple) and len(entry) == 2 and entry[0] == row,
                "candidate Windows profiles differ")
        selected = entry[1]
        require(isinstance(selected, tuple) and len(selected) == len(suites),
                f"candidate Windows suites differ for {row}")
        for suite, required in zip(selected, suites):
            require(isinstance(suite, tuple) and len(suite) == 3 and suite[:2] == required[:2],
                    f"candidate Windows suite or parents differ for {row}")
    return [row for row, _ in profiles]


def pinned(image):
    require(isinstance(image, str) and re.fullmatch(r"[^@\s]+@sha256:[0-9a-f]{64}", image),
            "release image needs a pinned digest")
    return image


def candidate_images(sha):
    """Read candidate-owned runtime pins without importing or building the candidate."""
    definitions = []
    # Candidates predating release selection have two literal runtime
    # constants. Read those only when neither definition exists.
    for path in ("tools/ceph_releases.json", "integration/fixture/ceph_releases.json"):
        try:
            source = subprocess.check_output(["git", "show", sha + ":" + path], text=True,
                                             stderr=subprocess.PIPE)
        except subprocess.CalledProcessError:
            continue
        definitions.append(source)
    images = {}
    if definitions:
        require(len(definitions) == 2 and definitions[0] == definitions[1], "candidate fixture definition differs")
        definition = json.loads(definitions[0])
        errors = native_env.release_problems(definition)
        require(not errors, "; ".join(errors))
        images = dict.fromkeys(("windows", "race"), pinned(definition["releases"][definition["reference"]]["image"]))
    for role, (path, name) in IMAGE_SOURCES.items():
        if role in images:
            continue
        source = subprocess.check_output(["git", "show", sha + ":" + path], text=True)
        values = re.findall(r'(?m)^[ \t]*(?:const )?' + name + r'[ \t]*=[ \t]*"([^"]+)"[ \t]*$', source)
        require(len(values) == 1, f"expected one runtime pin for {name}")
        images[role] = pinned(values[0])
    require(images["windows"] == images["race"], "candidate fixture pin differs")
    return images


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("ascii")


def coverage(plan, platform):
    """Describe qualification inputs independently of revision, batch order and run."""
    require(plan["mode"] == "qualify", "observations have no release coverage")
    require(sorted(plan["fixed"]) == sorted(CHECKS), "platform release scope mismatch")
    require(set(plan["runtime_images"]) == set(IMAGE_SOURCES), "runtime image scope mismatch")
    images = {role: pinned(value) for role, value in plan["runtime_images"].items()}
    require(plan["windows"] == [row for row, _ in windows_interop.PROFILES], "Windows coverage mismatch")
    native = []
    for job in planner.dispatched_jobs(plan):
        env = native_env.environment(job)
        native.append(dict(job, planned_ceph=native_env.REFERENCE, arch=job.get("arch", "amd64"),
                           image=pinned(env["CEPH_MSGR_TEST_IMAGE"]),
                           test_run=env["CEPH_MSGR_TEST_RUN"]))
    native.sort(key=lambda row: (row["arch"], row["scenario"]))
    windows = [{"row": row, "suites": [{"suite": suite, "tests": list(tests)}
                                       for suite, tests, _ in suites]}
               for row, suites in windows_interop.PROFILES]
    return dict(version=1, native=native, platform=platform_checks(platform), windows=windows,
                images=dict(images, controller=pinned(native_env.IMAGE)))


def fingerprint(manifest):
    return hashlib.sha256(canonical(manifest)).hexdigest()


def verify_coverage(plan, required):
    """Compare the complete frozen manifest with independently planned coverage."""
    require(canonical(plan.get("coverage")) == canonical(required), "release coverage mismatch")
    require(plan.get("coverage_sha256") == fingerprint(required), "release coverage digest mismatch")


def qualified_rows(catalog):
    """Return the reference rows, including historical patches and long rows."""
    return [row for row in catalog["scenarios"] if planner.on_reference(row["params"])]


def validate_scope(plan, catalog):
    """Prove one occurrence per required (architecture, row), including long rows."""
    rows = qualified_rows(catalog)
    declared = {row["id"]: planner.job_parameters([row]) for row in rows}
    require(len(declared) == len(rows), "duplicate declared release row")
    expected = collections.Counter(("amd64", sid) for sid in declared)
    expected.update(("arm64", sid) for sid in ARM64)
    actual = collections.Counter((job.get("arch", "amd64"), sid)
                                 for job in planner.dispatched_jobs(plan) for sid in planner.job_rows(job))
    require(actual == expected, "native release scope mismatch: missing %s, extra %s" %
            (expected - actual, actual - expected))
    for job in planner.dispatched_jobs(plan):
        inputs = {key: value for key, value in job.items() if key != "arch"}
        require(inputs == declared.get(job["scenario"]), "release row inputs differ from declaration")
    require(sorted(plan["fixed"]) == sorted(CHECKS), "platform release scope mismatch")
    require(any(planner.long_row_minutes(row["params"]) for row in rows), "no long workloads declared")
    require(all(("amd64", row) in expected for row, _ in windows_interop.PROFILES),
            "missing Windows relay control row")


def representatives(sha, rows):
    """Read the candidate's extended PR representatives without executing its planner."""
    path = "tools/automatic_native.py"
    result = subprocess.run(["git", "show", sha + ":" + path], capture_output=True)
    require(result.returncode == 0, f"missing representative declarations in {path} at {sha}")
    try:
        tree = ast.parse(result.stdout)
    except SyntaxError as error:
        raise ValueError(f"invalid representative source in {path}") from error
    declarations = [node.value for node in tree.body if isinstance(node, ast.Assign)
                    for target in node.targets if isinstance(target, ast.Name) and target.id == "EXTENDED"]
    require(declarations, "missing EXTENDED declaration")
    require(len(declarations) == 1 and isinstance(declarations[0], ast.Dict),
            "ambiguous EXTENDED declaration: expected one dictionary literal")
    selections = {}
    # Inspect keys before evaluation: a Python dict would discard duplicate areas.
    for key, value in zip(declarations[0].keys, declarations[0].values):
        require(isinstance(key, ast.Constant) and isinstance(key.value, str), "ambiguous EXTENDED key")
        area = key.value
        if area not in REPRESENTATIVE_AREAS:
            continue
        require(area not in selections, f"ambiguous representative for {area}")
        require(isinstance(value, ast.Constant) and isinstance(value.value, str),
                f"expected a literal scenario ID for {area}")
        require(value.value not in selections.values(), f"ambiguous shared representative for {area}")
        selections[area] = value.value
    for area in REPRESENTATIVE_AREAS:
        require(area in selections, f"missing representative for {area}")
        sid = selections[area]
        require(any(row["id"] == sid for row in rows), f"missing {area} scenario {sid!r}")
    return selections


def build(sha, catalog, mode, selectors=(), repetitions=1, *, plan_attempt=1):
    rows = catalog["scenarios"]
    problems = planner.validate_catalog(rows)
    require(not problems, "; ".join(problems))
    require(1 <= repetitions <= MAX_REPETITIONS, "repetitions outside 1..10")
    fixed = []
    if mode in ("replay", "representative"):
        if mode == "representative":
            require(not selectors, "representative does not take selectors")
            selections = representatives(sha, rows)
            selectors = list(selections.values())
        arch, names = planner.request_architecture(selectors)
        if arch:
            problems = planner.architecture_problems(arch, names, rows)
            require(not problems, "; ".join(problems))
        selected, _ = planner.select(rows, names)
        require(selected, "select at least one native row")
        jobs = planner.matrix(selected)["include"]
        if arch:
            jobs = [dict(job, arch=arch) for job in jobs]
        require(len(jobs) * repetitions <= MAX_JOBS, "more than 100 jobs")
        # Replay runs one row per job. Charge every repetition for a cold cache.
        minutes = sum(int(job.get(planner.JOB_MINUTES, 45)) +
                      (planner.OSD_CLIENT_BUILD_MINUTES if job.get("osd_native_clients") == "1" else 0)
                      for job in jobs)
        require(minutes * repetitions <= MAX_MINUTES,
                "more than 3000 job-minutes")
        batches = [{"batch": i, "include": jobs, "repetition_id": i + 1} for i in range(repetitions)]
    else:
        require(not selectors and repetitions == 1, "selectors require replay, repetitions require replay or representative")
        require(mode in ("qualify", "rehearse"), "unknown campaign mode")
        # Run rows individually so each failure, inventory and retry belongs
        # to exactly one row. A shared fixture could stop before later rows.
        problems = planner.architecture_problems("arm64", ARM64, rows)
        require(not problems, "; ".join(problems))
        arm, _ = planner.select(rows, ARM64)
        if mode == "qualify":
            fixed = [entry["id"] for entry in catalog["fixed_jobs"]]
            batches = planner.batches(planner.matrix(qualified_rows(catalog))["include"])
        else:
            # select returns catalog order, independent of the selector order.
            arm, _ = planner.select(arm, [REHEARSAL_ROW])
            batches = planner.batches(planner.matrix(arm)["include"])
        batches.append({"batch": len(batches), "include": planner.on_architecture(
            planner.matrix(arm), "arm64")["include"]})
    # Freeze the names the jobs will display, so that every reader of the plan
    # finds a job by the same name, whatever a later revision would call it.
    for batch in batches:
        batch["names"] = native_job_names.batch_names(batch["include"])
    plan = dict(sha=sha, mode=mode, plan_attempt=plan_attempt, batches=batches, fixed=fixed,
                batch_ids=list(range(len(batches))))
    if mode == "representative":
        plan.update(representatives=selections, job_minutes=minutes * repetitions)
    for batch in batches:
        problems = planner.batch_problems(planner.dispatch({"include": batch["include"], "fixed": []}))
        require(len(batch["include"]) <= planner.MATRIX_JOB_LIMIT and not problems, "invalid batch: %s" % problems)
    if mode == "qualify":
        validate_scope(plan, catalog)
    return plan


def full_sha(value):
    require(isinstance(value, str) and re.fullmatch("[a-f0-9]{40}", value)
            and value != "0" * 40, "missing commit identity")
    return value


def pull_identity(pr):
    """Pin the target name and source revision across lookups of the live PR."""
    return (pr["number"], pr["base"]["repo"]["full_name"], pr["base"]["ref"],
            pr["head"]["repo"]["full_name"],
            pr["head"]["ref"], full_sha(pr["head"]["sha"]))


def current_merge(identity, get):
    number = identity[0]
    # Wait only for computation of the merge for these exact refs.
    for delay in (0, 1, 2, 4, 8):
        if delay:
            time.sleep(delay)
        current = get(f"pulls/{number}")
        require(current["state"] == "open" and pull_identity(current) == identity,
                "superseded pull request")
        if current["mergeable"] is not None:
            break
    require(current["mergeable"] is True, "test merge unavailable")
    return current


def select_event(event, payload, env, get):
    """Select only immutable revisions. A live lookup may veto an obsolete PR."""
    require(env["GITHUB_REPOSITORY"] == REPOSITORY, "unexpected repository")
    controller = full_sha(env["GITHUB_WORKFLOW_SHA"])
    execution = dict(event=event, controller=controller, run_id=env["GITHUB_RUN_ID"])
    if event == "workflow_dispatch":
        require(env["GITHUB_REF"] == "refs/heads/main", "dispatch from main only")
        inputs = payload["inputs"]
        sha = full_sha(inputs["sha"])
        return dict(execution, target="main", base=controller, head=sha, tested=sha,
                    mode=inputs["mode"], stage="full")

    stage = env["QUALIFICATION_STAGE"]
    require(stage in ("plan", "full"), "automatic qualification disabled")
    registered = env.get("QUALIFICATION_SUPPORT", "").split()
    if event == "push":
        require(env["GITHUB_REF_PROTECTED"] == "true" and not payload["deleted"]
                and payload["ref"] == env["GITHUB_REF"] and payload["ref"].startswith("refs/heads/"),
                "expected protected branch push")
        target = payload["ref"].removeprefix("refs/heads/")
        if target != "main":
            main_rules.require_support(target, registered)
        sha = full_sha(payload["after"])
        require(controller == sha == env["GITHUB_SHA"], "wrong publication revision")
        return dict(execution, target=target, base=payload["before"], head=sha, tested=sha,
                    mode="qualify", stage=stage)

    require(event == "workflow_run" and payload["action"] == "completed", "unsupported event")
    run = payload["workflow_run"]
    require(run["event"] == "pull_request" and run["path"] == ".github/workflows/pr-target.yml"
            and run["repository"]["full_name"] == REPOSITORY, "unexpected signal")
    # PR-controlled text can suggest a lookup, never supply the checkout.
    # A fork can lack run associations. Check its exact source against the
    # live PR too, and reject contradictory associations when present.
    match = re.fullmatch(r"(opened|reopened|synchronize|edited) (main|support/0\.[0-9]+) ([1-9][0-9]*)",
                         run["display_title"])
    require(match, "not a candidate update")
    action, target, number = match[1], match[2], int(match[3])
    source, branch, head = run["head_repository"]["full_name"], run["head_branch"], full_sha(run["head_sha"])
    identity = (number, REPOSITORY, target, source, branch, head)
    require(not run["pull_requests"] or any(
        pr["number"] == number and pr["base"]["ref"] == target and pr["head"]["sha"] == head
        for pr in run["pull_requests"]), "wrong pull request")
    execution["signal_run"] = run["id"]
    kind = main_rules.classify_pr(target, branch, source, registered)
    require(kind in ("promotion", "maintenance"), "not a publication target")
    current = current_merge(identity, get)
    sha = full_sha(current["merge_commit_sha"])
    # The PR can retain an earlier base SHA after the branch moves.
    # Only the test merge is checked out. Its first parent must be this tip.
    tip = get(f"git/ref/heads/{target}")
    require(tip["ref"] == f"refs/heads/{target}" and tip["object"]["type"] == "commit",
            "unexpected publication ref")
    base = full_sha(tip["object"]["sha"])
    return dict(execution, action=action, pull=number, target=target, base=base, head=head,
                tested=sha, mode="qualify", stage=stage)


def event_execution():
    payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    return select_event(os.environ["GITHUB_EVENT_NAME"], payload, os.environ, api)


def route(args):
    execution = event_execution()
    print("sha=" + execution["tested"])
    print("execution=" + canonical(execution).decode())


def bind_execution(execution, sha, mode):
    require(execution["tested"] == sha and execution["mode"] == mode, "wrong event candidate")
    if mode == "representative":
        require(execution["event"] == "workflow_dispatch", "representative requires manual dispatch")
    if execution["event"] == "workflow_run":
        parents = subprocess.check_output(["git", "show", "-s", "--format=%P", sha], text=True)
        require(parents.split() == [execution["base"], execution["head"]], "wrong test merge parents")


def plan_command(args):
    revision(args.sha, checkout=True)
    plan = build(args.sha, planner.load_catalog_document(args.sha), args.mode,
                 args.selectors.split(), args.repetitions, plan_attempt=int(os.getenv("GITHUB_RUN_ATTEMPT", "1")))
    if os.getenv("RELEASE_EXECUTION"):
        plan["execution"] = json.loads(os.environ["RELEASE_EXECUTION"])
        bind_execution(plan["execution"], args.sha, args.mode)
    planner.require_revision_pins(args.sha, [job for batch in plan["batches"] for job in batch["include"]])
    if args.mode == "qualify":
        plan["windows"] = windows_rows(subprocess.check_output(["git", "show", args.sha + ":tools/windows_interop.py"]))

    content = json.dumps(plan, separators=(",", ":"))
    outputs = "matrix=" + content + "\nchecks=" + json.dumps({"fixed": plan["fixed"]}) + "\n"
    planner.check_output_size(outputs)
    # Only dispatch inputs cross the job output boundary. Keep the full proof
    # in the frozen artifact consumed by the summary job.
    if args.mode == "qualify":
        plan["runtime_images"] = candidate_images(args.sha)
        plan["coverage"] = coverage(plan, planner.CHECKS_WORKFLOW.read_text(encoding="utf-8"))
        plan["coverage_sha256"] = fingerprint(plan["coverage"])
    if args.mode == "representative":
        preview = representative_preview(plan)
        print(preview, file=sys.stderr)
        if os.getenv("GITHUB_STEP_SUMMARY"):
            with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as summary:
                print(preview, file=summary)
    args.output.write_bytes(canonical(plan) + b"\n")
    print(outputs, end="")
    if os.getenv("RELEASE_EXECUTION"):
        print("digest=" + fingerprint(plan))


def representative_preview(plan):
    """Print the matrix as indented JSON, including the runner defaults for image and selector."""
    jobs = []
    areas = {sid: area for area, sid in plan["representatives"].items()}
    for batch in plan["batches"]:
        for index, job in enumerate(batch["include"]):
            env = native_env.environment(job)
            entry = dict(area=areas[job["scenario"]], repetition=batch["repetition_id"],
                         batch=batch["batch"], index=index, arch=job.get("arch", "amd64"),
                         image=env["CEPH_MSGR_TEST_IMAGE"], test_run=env["CEPH_MSGR_TEST_RUN"], matrix=job)
            jobs.append("    " + canonical(entry).decode())
    return (f"Representative campaign at {plan['sha']}, {len(jobs)} jobs, "
            f"{plan['job_minutes']} job-minutes\n\n" + "\n".join(jobs))


def representative_config(plan, job, record):
    """The pinned plan fixes one matrix per scenario. Split on observed runtime differences."""
    image = native_env.environment(job)["CEPH_MSGR_TEST_IMAGE"]
    image_id, go = record.get("image_id"), record.get("go_version")
    arch = job.get("arch", "amd64")
    if (record.get("commit") == plan["sha"] and
            record.get("controller_sha") == plan["execution"]["controller"] and
            record.get("image") == image and
            record.get("runner_arch") == record.get("pulled_image_arch") == arch and
            record.get("architecture_check") in ("matched", "unobserved") and
            isinstance(image_id, str) and re.fullmatch(r"sha256:[0-9a-f]{64}", image_id) and
            isinstance(go, str) and re.fullmatch(r"(?:go)?[0-9]+\.[0-9]+\.[0-9]+", go)):
        return f"{arch} {go} {image_id}"
    return None


def representative_cleanup(source, record):
    try:
        evidence = json.loads(Path(source).with_name("cleanup-inventory.json").read_bytes())
    except (OSError, ValueError):
        return "missing"
    cleanup = record.get("native_cleanup")
    if (isinstance(evidence, dict) and evidence.get("verdict") == cleanup
            and cleanup in ("verified", "leaked", "inconclusive")):
        return cleanup
    return "inconsistent"


def representative_summary(plan, found):
    """Keep every attempt under this plan, even when a later attempt passed."""
    groups = collections.defaultdict(list)
    problems = []
    for batch in plan["batches"]:
        repetition = batch["repetition_id"]
        jobs = {job["scenario"]: job for job in batch["include"]}
        # Only the planning attempt dispatches every job. Later attempts
        # can rerun a subset and cannot replace a lost initial observation.
        missing = set(jobs)
        for source, record in found[batch["batch"]]:
            sid = record["scenario"]
            if record["run_attempt"] == plan["plan_attempt"]:
                missing.discard(sid)
            label = f"r{repetition}/a{record['run_attempt']}"
            config = representative_config(plan, jobs[sid], record)
            cleanup = representative_cleanup(source, record)
            outcome = record.get("test_result")
            if outcome not in ("passed", "failed", "skipped", "cancelled"):
                outcome = "unknown"
            if outcome == "passed" and (record.get("accepted") is not True or
                                        record.get("result") != "success" or record.get("failed_preparation")):
                outcome = "passed, job rejected"
            if not config or outcome != "passed" or cleanup != "verified":
                problems.append(f"{sid} {label} incomplete or failed, cleanup {cleanup}")
            groups[sid, config or f"unmatched {label}"].append(f"{label} {outcome} (cleanup {cleanup})")
        for sid in sorted(missing):
            observation = f"r{repetition}/a{plan['plan_attempt']} no result (cleanup unknown)"
            groups[sid, "missing"].append(observation)
            problems.append(f"{sid} {observation}")
    print("\n### Representative observations\n")
    for (sid, config), observations in sorted(groups.items()):
        print(f"- `{sid}` `{config}` — " + ", ".join(observations))
    return problems


def evaluate(plan, results, sha, mode, run, attempt):
    """Run the native verdict separately per batch, including previous attempts."""
    require(plan["sha"] == sha and plan["mode"] == mode, "plan identity mismatch")
    require(1 <= plan["plan_attempt"] <= attempt, "wrong plan attempt")
    found = collections.defaultdict(list)
    records, problems = native_verdict.read_results(results)
    for source, record in records:
        name = Path(source).relative_to(results).parts[0]
        match = re.fullmatch(r"scenario-(\d+)-(\d+)-(\d+)-(\d+)-(.+)", name)
        require(match is not None, "malformed scenario artifact")
        run_id, number, batch, index = map(int, match.groups()[:4])
        require(run_id == run and 1 <= number <= attempt and record.get("run_attempt") == number,
                "wrong run or attempt")
        if number < plan["plan_attempt"]:
            continue
        require(batch in plan["batch_ids"] and index < len(plan["batches"][batch]["include"]),
                "artifact outside the plan")
        job = plan["batches"][batch]["include"][index]
        require(match[5] == job["scenario"] == record["scenario"] and
                job.get("arch", "amd64") == record["planned_arch"], "wrong scenario or architecture")
        if (plan.get("execution", {}).get("event") == "workflow_run" and record.get("accepted") is True):
            inventory = Path(source).with_name("cleanup-inventory.json")
            require(record["native_cleanup"] == "verified" and json.loads(inventory.read_text())["verdict"] == "verified",
                    "unverified candidate cleanup")
        retry_path = Path(source).with_name("release-retry.json")
        if retry_path.exists() and record.get("accepted") is True:
            retry = json.loads(retry_path.read_text())
            require(mode == "qualify" and retry["passed_on_retry"] is True and
                    record["native_cleanup"] == "verified", "incomplete retry evidence")
        found[batch].append((source, record))
    for batch in plan["batches"]:
        key = batch["batch"]
        local = planner.dispatch({"include": batch["include"], "fixed": []})
        errors, summary = native_verdict.verdict(local, found[key], sha, run, attempt)
        print("Batch %d, repetition %s: %s" % (key, batch.get("repetition_id", "-"), summary))
        problems.extend(errors)
    if mode == "representative":
        problems.extend(representative_summary(plan, found))
    require(plan["batches"] and not problems, "\n".join(problems) or "no batches")


def platform_checks(text):
    """Read the actual runner and toolchain labels of the platform workflow."""
    checks = {}
    names = set()
    for check in CHECKS:
        sections = text.split("\n  " + check + ":\n")
        require(len(sections) == 2, f"expected one platform job for {check}")
        body = sections[1]
        body = re.split(r"\n  [a-z][\w-]*:\n", body, maxsplit=1)[0]
        display = re.search(r"(?m)^    name: (.+)$", body)
        runners = re.findall(r"(?m)^    runs-on: (.+)$", body)
        require(len(runners) == 1, f"expected one runner for {check}")
        runner = runners[0]
        if check in ("unit", "fixture-tools"):
            require(runner == "${{ matrix.os }}", "unexpected platform runner")
            systems = re.search(r"(?m)^        os: \[(.+)\]$", body)[1].split(", ")
            require(sorted(system.split("-")[0] for system in systems) == ["macos", "ubuntu", "windows"],
                    "platform OS matrix incomplete")
            if check == "unit":
                versions = re.search(r"(?m)^        go: \[(.+)\]$", body)[1].replace("'", "").split(", ")
                require(len(versions) == len(set(versions)) == 2, "unit toolchain matrix incomplete")
                template = display[1] if display else "unit (${{ matrix.os }}, ${{ matrix.go }})"
                labels = [template.replace("${{ matrix.os }}", system).replace("${{ matrix.go }}", go)
                          for system in systems for go in versions]
            else:
                labels = [display[1].replace("${{ matrix.os }}", system) for system in systems]
        else:
            labels = [display[1] if display else check]
        require(len(labels) == len(set(labels)) and names.isdisjoint(labels), "duplicate platform job")
        names.update(labels)
        toolchains = re.findall(r"(?m)^          go-version: (.+)$", body)
        checks[check] = dict(runner=runner, jobs=sorted(labels), toolchains=toolchains)
    return checks


def platform_names(text):
    return {"Platform / " + name for check in platform_checks(text).values() for name in check["jobs"]}


def native_jobs(plan):
    """Map each planned native job's full name to (batch number, index, matrix entry)."""
    found = {}
    for batch in plan["batches"]:
        # Plans frozen before display names existed ran under their scenario IDs.
        names = batch.get("names") or [job["scenario"] for job in batch["include"]]
        require(len(names) == len(batch["include"]), "incomplete job names")
        for index, (name, job) in enumerate(zip(names, batch["include"])):
            name = "Native (%d) / %s" % (batch["batch"], name)
            require(name not in found, "ambiguous job name " + name)
            found[name] = (batch["batch"], index, job)
    return found


def expected_names(plan, attempt, platform):
    # The trusted controller determines whether allocation was mandatory.
    names = platform_names(platform)
    if "uses: ./.github/workflows/native-capacity.yml" in platform:
        names.add("Platform / capacity / allocate")
        names.update("Native (%d) / capacity / allocate" % batch["batch"] for batch in plan["batches"])
    return names | {
        "Plan " + plan["sha"], "Qualification %s attempt %d" % (plan["sha"], attempt),
    } | native_jobs(plan).keys()


class ServerError(Exception):
    pass


def api(path, data=None, method=None):
    command = ["gh", "api", "repos/%s/%s" % (REPOSITORY, path)]
    if method:
        command += ["--method", method]
    if data is not None:
        command += ["--input", "-"]
    result = subprocess.run(command, input=None if data is None else json.dumps(data),
                            capture_output=True, text=True, timeout=90)
    if result.returncode:
        if re.search(r"HTTP 5\d\d", result.stderr):
            raise ServerError(result.stderr)
        raise ValueError(result.stderr)
    return json.loads(result.stdout)


def jobs(get, path):
    # Restart pagination at page one when reducing the page size.
    for size in (100, 30, 10):
        page, found = 1, []
        try:
            while True:
                result = get("%s/jobs?per_page=%d&page=%d" % (path, size, page))
                found.extend(result["jobs"])
                if len(found) >= result["total_count"]:
                    require(len(found) == result["total_count"], "inconsistent jobs page")
                    return found
                require(result["jobs"], "truncated jobs page")
                page += 1
        except ServerError:
            if size == 10:
                raise


def verify(get, run, attempt, sha, names):
    path = "actions/runs/%d" % run
    info = get(path)
    require(attempt > 0 and info["id"] == run and info["run_attempt"] == attempt and
            info["path"] == WORKFLOW and info["event"] == "workflow_dispatch" and
            info["head_branch"] == "main" and info["display_title"] == "qualify " + sha and
            info["status"] == "completed" and info["conclusion"] == "success", "wrong or incomplete qualification")
    # head_sha identifies the trusted dispatcher. The checked-out candidate
    # is bound by the input in the run title, plan and aggregate job names.
    # GitHub lists carried successes under the latest attempt too. A Plan
    # entry alone cannot tell us whether the workflow rebuilt the plan.
    seen = set()
    for job in jobs(get, path + "/attempts/%d" % attempt):
        name = job["name"]
        require(job["run_id"] == run and job["run_attempt"] == attempt and
                job["head_sha"] == info["head_sha"] and name not in seen, "ambiguous job " + name)
        if name == "Open publication check" and job["status"] == "completed" and job["conclusion"] == "skipped":
            continue
        require(job["status"] == "completed" and job["conclusion"] == "success", "unaccepted job " + name)
        seen.add(name)
    require(seen == names, "missing jobs %s, extra jobs %s" % (names - seen, seen - names))
    latest = get(path)
    identity = ("id", "run_attempt", "head_sha", "path", "event", "head_branch",
                "display_title", "status", "conclusion")
    require(all(latest[key] == info[key] for key in identity), "run changed during verification")
    return info["head_sha"]


def evidence(args):
    if args.target or args.version or args.registered:
        import pretag
        return pretag.evidence(args)
    revision(args.sha)
    plan = build(args.sha, planner.load_catalog_document(args.sha), "qualify")
    controller = api("actions/runs/%d" % args.run)["head_sha"]
    revision(controller)
    platform = subprocess.check_output(
        ["git", "show", controller + ":.github/workflows/platform-checks.yml"], text=True)
    names = expected_names(plan, args.attempt, platform)
    require(verify(api, args.run, args.attempt, args.sha, names) == controller, "controller changed")
    print("Qualified %s in run %d attempt %d, controller %s, %d jobs" %
          (args.sha, args.run, args.attempt, controller, len(names)))


def report_recoveries(results, sha, run, attempt, request=api):
    """File one typed issue for each recovered job, including every failed parent.

    Never publish candidate-controlled logs. Only validated identifiers and
    a link to the original run leave the artifacts.
    """
    known = None
    for path in sorted(results.glob("*/release-retry.json")):
        report = json.loads(path.read_text())
        if report["passed_on_retry"] is not True:
            continue
        match = re.fullmatch(r"scenario-(\d+)-(\d+)-(\d+)-(\d+)-([a-z0-9._-]{1,160})", path.parent.name)
        require(match and int(match[1]) == run and 1 <= int(match[2]) <= attempt, "wrong recovery identity")
        artifact = "first-failure-" + "-".join(match.groups()[:4])
        title = "Release qualification: investigate " + artifact
        tests = ["%s/%s" % (suite, test) for suite, test in report["failed"]]
        require(tests and len(tests) <= 500 and all(re.fullmatch(
            r"(api|client|daemon)/Test[A-Za-z0-9_]{1,200}", item) for item in tests), "invalid failed parents")
        if known is None:
            known = {}
            page = 1
            while True:
                items = request("issues?state=all&creator=github-actions%%5Bbot%%5D&per_page=100&page=%d" % page)
                known.update({item["title"]: item for item in items})
                if len(items) < 100:
                    break
                page += 1
        issue = known.get(title)
        if issue is None:
            body = (
                "### Area\n\nFixture or native test\n\n"
                f"### Module version or commit\n\n`{sha}`\n\n"
                "### Ceph release and image\n\nUnknown. Check the preserved job record.\n\n"
                f"### Host platform or CI job\n\n[Run {run}, attempt {match[2]}]"
                f"(https://github.com/{REPOSITORY}/actions/runs/{run}/attempts/{match[2]}), "
                f"batch {match[3]}, job index {match[4]}.\n\n"
                f"### Minimal reproduction\n\nReplay row `{match[5]}` on the candidate above.\n\n"
                "### Expected behavior\n\nEvery selected parent passes on the first run.\n\n"
                "### Actual behavior\n\nThe first native run failed. Its only retry passed. "
                "The cause remains unresolved.\n\n"
                f"### Redacted evidence\n\nSee artifact `{artifact}` for these failed parents.\n\n"
                + "\n".join("- `%s`" % name for name in tests)
            )
            issue = request("issues", {"title": title, "body": body, "type": "Bug", "labels": ["area:ci"]})
        require((issue.get("type") or {}).get("name") == "Bug" and
                any(label["name"] == "area:ci" for label in issue["labels"]), "check issue type and area: " + title)
        print("Intermittent failure tracked in #%d" % issue["number"])


def verdict(args):
    plan = json.loads(args.plan.read_text())
    require(re.fullmatch("[a-f0-9]{40}", args.sha) and plan["sha"] == args.sha and
            plan["mode"] == args.mode, "wrong frozen plan")
    execution = json.loads(os.environ["RELEASE_EXECUTION"])
    require(execution == plan["execution"] and execution["stage"] == "full" and
            execution["tested"] == args.sha and execution["mode"] == args.mode and
            execution["run_id"] == str(args.run), "obsolete or incomplete execution")
    if args.mode == "qualify":
        required = coverage(plan, planner.CHECKS_WORKFLOW.read_text(encoding="utf-8"))
        verify_coverage(plan, required)
        if execution["event"] != "workflow_run":
            report_recoveries(args.results, args.sha, args.run, args.attempt)
    else:
        print("Observations only. This run cannot qualify a candidate.")
    evaluate(plan, args.results, args.sha, args.mode, args.run, args.attempt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(required=True)
    commands.add_parser("route").set_defaults(handler=route)
    for name, handler in (("plan", plan_command), ("evidence", evidence), ("verdict", verdict)):
        command = commands.add_parser(name)
        command.set_defaults(handler=handler)
        command.add_argument("--sha", required=True)
        if name == "evidence":
            command.add_argument("--target")
            command.add_argument("--version")
            command.add_argument("--registered", action="append", default=[])
        if name != "evidence":
            command.add_argument("--mode", choices=["qualify", "replay", "representative", "rehearse"], required=True)
        if name == "plan":
            command.add_argument("--selectors", default="")
            command.add_argument("--repetitions", type=int, default=1)
            command.add_argument("--output", type=Path, required=True)
        else:
            command.add_argument("--run", type=int, required=True)
            command.add_argument("--attempt", type=int, required=True)
        if name == "verdict":
            command.add_argument("--plan", type=Path, required=True)
            command.add_argument("--results", type=Path, required=True)
    args = parser.parse_args()
    try:
        args.handler(args)
    except (ValueError, KeyError, OSError, ServerError, subprocess.SubprocessError, planner.PlanError) as error:
        sys.exit("release: %s" % error)


if __name__ == "__main__":
    main()

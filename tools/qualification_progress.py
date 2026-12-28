"""Show each promotion's qualification run on its PR head while the run continues.

The controller's verdict lives on the test merge, where the PR does not list
it. This publisher only reads that run and reports it in a check of its own.
No ruleset requires the check and no release verifier reads it, so it cannot
accept a candidate. It holds no state: every call looks at all runs that can
still change, so a later call completes what a dropped one missed.
"""
import collections
from datetime import datetime, timedelta, timezone
import re
import subprocess
import sys
import time
from urllib.parse import quote

import candidate_check
import periodic
import publication
import release
from release import require

ACTIVE = ("requested", "waiting", "pending", "queued", "in_progress")
# Skipped controllers are numerous and GitHub cuts each listing at 1000 runs.
FINISHED = ("success", "failure", "cancelled", "timed_out", "stale")
# A rerun keeps its creation date. GitHub allows it for 30 days.
WINDOW = timedelta(days=35)
APP = 15368  # GitHub Actions
STATES = ("failed", "passed", "cancelled", "skipped", "missing", "running", "waiting")
ENDED = {"success": "passed", "cancelled": "cancelled", "skipped": "skipped"}
WEB = "https://github.com/" + release.REPOSITORY
LIMIT = 60000  # GitHub refuses a summary or text above 65535 characters.


def context(target):
    return f"Release qualification progress ({target})"


def runs(pages=periodic.pages, now=None):
    """PR candidates that run or could have been retried, by run ID."""
    since = (now or datetime.now(timezone.utc)) - WINDOW
    base = f"repos/{release.REPOSITORY}/actions/workflows/release.yml/runs?event=workflow_run"
    # Ask for finished runs last. A run that ends during the scan is then still found.
    queries = ["&status=" + status for status in ACTIVE]
    queries += [f"&status={status}&created=%3E%3D{since:%Y-%m-%d}" for status in FINISHED]
    found = {}
    for query in queries:
        for run in pages(base + query, "workflow_runs"):
            if (run["path"] == release.WORKFLOW and run["conclusion"] != "skipped"
                    and periodic.candidate_run(run)):
                # The last listing has the latest status of a moving run.
                found[run["id"]] = run
    return found


def checks(sha, name, get):
    """GitHub Actions checks of one name on a commit, including replaced ones."""
    listing = get(f"commits/{release.full_sha(sha)}/check-runs?check_name={quote(name)}&filter=all&per_page=100")
    require(listing["total_count"] == len(listing["check_runs"]), "too many checks named " + name)
    return [check for check in listing["check_runs"] if check["app"]["id"] == APP and check["name"] == name]


def execution(check):
    """The run and attempt a progress check reports."""
    match = re.fullmatch(r"([1-9]\d*):([1-9]\d*)", check["external_id"] or "")
    return (int(match[1]), int(match[2])) if match else (0, 0)


def frozen(run, jobs, get, download):
    """Return the plan and its verdict check once this attempt has published both.

    Test jobs run candidate code in the same run and could replace an artifact.
    Only the controller can write the plan digest to the check on the test merge.
    Raise Unavailable if the plan is lost or is not the published one.
    """
    for name in ("Plan ", "Open publication check"):
        if not any(job["name"].startswith(name) and job["conclusion"] == "success" for job in jobs):
            return None, None
    plan, = download(run["id"], f"qualification-plan-{run['id']}", ["plan.json"], get)
    target, pull, head = periodic.candidate_run(run).groups()
    try:
        event = plan["execution"]
        same = ((event["target"], str(event["pull"]), event["head"], event["run_id"], event["controller"], plan["sha"])
                == (target, pull, head, str(run["id"]), run["head_sha"], event["tested"]))
        fields = candidate_check.identity(event, release.fingerprint(plan))
        release.full_sha(event["tested"])
    except (KeyError, TypeError, ValueError) as error:
        raise publication.Unavailable("malformed plan") from error
    if not same:
        raise publication.Unavailable("plan of another candidate")
    matching = [check for check in checks(event["tested"], fields["name"], get)
                if check["external_id"] == fields["external_id"]]
    if not matching:
        raise publication.Unavailable("plan differs from the published digest")
    return plan, max(matching, key=lambda check: check["id"])


def observe(plan, run, jobs):
    """Match every planned job by its full name. Return {name: (group, state, job, scenario)}."""
    planned = {name: ("Native", job["scenario"]) for name, (_, _, job) in release.native_jobs(plan).items()}
    planned.update({"Platform / " + name: ("Platform", None)
                    for check in plan["coverage"]["platform"].values() for name in check["jobs"]})
    listed = {}
    for job in jobs:
        if not job["name"].startswith(("Native", "Platform")):
            continue
        require(job["name"] not in listed and job["run_id"] == run["id"]
                and job["run_attempt"] == run["run_attempt"] and job["head_sha"] == run["head_sha"],
                "ambiguous job " + job["name"])
        listed[job["name"]] = job
    result = {}
    for name in [*planned, *(name for name in listed if name not in planned)]:
        job = listed.get(name)
        group, scenario = planned.get(name, (name.split()[0], None))
        if job is None:
            state = "missing" if run["status"] == "completed" else "waiting"
        elif job["status"] == "completed":
            state = ENDED.get(job["conclusion"], "failed")
        else:
            state = "running" if job["status"] == "in_progress" else "waiting"
        result[name] = (group, state, job, scenario)
    return result


def bullets(rows, footer):
    lines, size = [], 0
    for name, (_, state, job, scenario) in rows:
        line = f"- [{name}]({job['html_url']})" if job else "- " + name
        line += " " + (job["conclusion"] if job and job["conclusion"] else state)
        if scenario and scenario not in name:
            line += f" `{scenario}`"
        size += len(line) + 1
        if size > LIMIT - 5000:
            lines.append(f"- {len(rows) - len(lines)} more in {footer}")
            break
        lines.append(line)
    return "\n".join(lines)


def report(run, jobs, plan, verdict, now, problem=None):
    """Render one attempt as check fields. A finished run alone gets a conclusion.

    A problem says why the plan of a finished run cannot be used.
    """
    number, attempt = run["id"], run["run_attempt"]
    link = f"[run {number}, attempt {attempt}]({WEB}/actions/runs/{number}/attempts/{attempt})"
    target, _, head = periodic.candidate_run(run).groups()
    fields = dict(name=context(target), external_id=f"{number}:{attempt}", status="in_progress")
    done = run["status"] == "completed"
    if done:
        fields.update(status="completed", conclusion="cancelled" if run["conclusion"] == "cancelled" else "failure")
    if problem:
        return dict(fields, output=dict(title="Qualification evidence is unavailable", summary=(
            f"Release qualification in {link} for `{head}` ended with `{run['conclusion']}`, but its plan cannot be "
            f"used: {problem}. Its results cannot be matched to a candidate, so none of them counts as passed here.")))
    if plan is None:
        # Without the published digest nothing identifies the tested merge.
        return dict(fields, output=dict(title="No candidate was planned" if done else "Planning the candidate",
                                        summary=f"Release qualification in {link} has no published plan for `{head}`."))
    rows = observe(plan, run, jobs)
    count = collections.Counter(state for _, state, _, _ in rows.values())
    parts = [f"{count[state]} {state}" for state in STATES[:5] if count[state]]
    if done:
        accepted = (run["conclusion"] == "success" and verdict["conclusion"] == "success"
                    and count["passed"] == len(rows))
        if accepted:
            fields["conclusion"] = "success"
        title = "Qualified" if accepted else "Cancelled" if fields["conclusion"] == "cancelled" else "Not qualified"
        title += ": " + ", ".join(parts)
    else:
        parts.append(f"{count['running'] + count['waiting']} remaining")
        title = ", ".join(parts)
    event = plan["execution"]
    lines = [
        "| Candidate | Qualification | Updated |", "| --- | --- | --- |",
        f"| [`{plan['sha']}`]({WEB}/commit/{plan['sha']}) | {link} | {now:%Y-%m-%d %H:%M} UTC |", "",
        f"The candidate is the test merge of `{event['head']}` into `{target}` at `{event['base']}`. "
        "Its qualification is separate from the ordinary PR checks. This check only reports it. "
        f"The verdict is `{verdict['name']}` on the candidate commit, now "
        f"`{verdict['conclusion'] or verdict['status']}`.", "",
        "| Jobs | " + " | ".join(state.capitalize() for state in STATES) + " |",
        "| --- |" + " ---: |" * len(STATES)]
    for group in ("Native", "Platform"):
        part = collections.Counter(state for kind, state, _, _ in rows.values() if kind == group)
        lines.append(f"| {group} | " + " | ".join(str(part[state]) for state in STATES) + " |")
    failed = [(name, row) for name, row in rows.items() if row[1] == "failed"]
    # The controller can reject evidence although every job passed.
    summary = f"Qualification {plan['sha']} attempt {attempt}"
    failed += [(name, ("", "failed", job, None)) for job in jobs
               if (name := job["name"]) == summary and job["conclusion"] not in (None, "success")]
    lines += ["", f"### Known failures ({len(failed)})", "",
              bullets(failed, link) or ("None." if done else "None so far.")]
    absent = [(name, row) for name, row in rows.items() if row[1] in ("cancelled", "skipped", "missing")]
    output = dict(title=title, summary="\n".join(lines))
    if absent:
        output["text"] = "### Jobs without a result\n\nNone of these counts as passed.\n\n" + bullets(absent, link)
    return dict(fields, output=output)


def close(check, reason, send):
    send(f"check-runs/{check['id']}", dict(status="completed", conclusion="cancelled", output=dict(
        title="Superseded", summary=f"{reason} This check no longer describes the current candidate.")), "PATCH")


def current_run(numbers, found, live):
    """Return the newest run for the PR's live target and head, if any.

    Run IDs follow the order in which signals finished. A late signal of an
    earlier head has a higher ID, but its controller refuses to plan.
    """
    source = (live["base"]["ref"], live["head"]["sha"])
    return max((number for number in numbers
                if periodic.candidate_run(found[number]).group(1, 3) == source), default=None)


def update(run, newest, live, get, download, send, now):
    """Write the current run's check, or close another run's. Return whether it is still planning."""
    target, _, head = periodic.candidate_run(run).groups()
    own = (run["id"], run["run_attempt"])
    present = checks(head, context(target), get)
    if own[0] != newest:
        for check in present:
            if execution(check)[0] == own[0] and check["status"] != "completed":
                close(check, f"Run {newest} replaced this candidate." if newest else
                      f"The pull request moved to `{live['head']['sha']}` into `{live['base']['ref']}`.", send)
        return False
    # A check of a later run or attempt is never written from here, and a
    # finished attempt keeps its result.
    if any(execution(check) > own or execution(check) == own and check["status"] == "completed"
           for check in present):
        return False
    current = [check for check in present if execution(check) == own]
    if not current and run["status"] == "completed" and live["state"] != "open":
        return False  # Nobody is waiting for a first report on a closed PR.
    jobs = release.jobs(get, f"actions/runs/{own[0]}/attempts/{own[1]}")
    plan = verdict = problem = None
    try:
        plan, verdict = frozen(run, jobs, get, download)
    except publication.Unavailable as error:
        # A running attempt keeps the last verified report. Other errors can
        # pass, so they leave the check for the next call.
        if run["status"] != "completed":
            raise
        problem = str(error)
    fields = report(run, jobs, plan, verdict, now or datetime.now(timezone.utc), problem)
    if current:
        send(f"check-runs/{current[0]['id']}", fields, "PATCH")
    else:
        send("check-runs", dict(fields, head_sha=head), "POST")
    for check in present:
        if execution(check) < own and check["status"] != "completed":
            close(check, f"Run {own[0]}, attempt {own[1]} replaced it.", send)
    print(f"{own[0]}/{own[1]}: {fields['output']['title']}")
    return plan is None and run["status"] != "completed"


def publish(found, get=release.api, download=publication.archive, send=release.api, now=None):
    """Update the current run of each PR. Return the runs that are still planning."""
    pulls = collections.defaultdict(list)
    for number, run in found.items():
        pulls[periodic.candidate_run(run)[2]].append(number)
    planning, broken, live = [], [], {}
    for number, run in sorted(found.items()):
        pull = periodic.candidate_run(run)[2]
        try:
            if pull not in live:
                live[pull] = get(f"pulls/{pull}")
            if update(run, current_run(pulls[pull], found, live[pull]), live[pull], get, download, send, now):
                planning.append(number)
        except (ValueError, KeyError, OSError, release.ServerError, subprocess.SubprocessError) as error:
            # One unreadable run must not hide the state of another PR.
            print(f"::error::Run {number}: {type(error).__name__}: {error}")
            broken.append(number)
    require(not broken, "unreported runs " + " ".join(map(str, broken)))
    return planning


def main():
    # A run's first event can precede its plan. Later calls come from the schedule.
    for delay in (20, 20, 40, 0):
        if not publish(runs()) or not delay:
            break
        time.sleep(delay)


if __name__ == "__main__":
    sys.exit(main())

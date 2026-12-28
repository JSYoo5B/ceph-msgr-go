"""Reconcile a saved native plan with one Actions attempt's REST jobs offline."""
import argparse
from collections import Counter, defaultdict
from datetime import datetime
import json
from pathlib import Path
import re
import sys

import periodic_plan
import scenario_history
import scenario_plan

sys.path.append(str(scenario_plan.ROOT / ".github/scripts"))
import native_job_names


RUNNERS = {"ubuntu-24.04": "amd64", "ubuntu-24.04-arm": "arm64"}


def positive(value):
    return type(value) is int and value > 0


def profile(value):
    return isinstance(value, str) and re.fullmatch(scenario_history.PROFILE, value)


def previous_label(scenario):
    """The label of periodic runs whose native jobs were listed under "ceph"."""
    profile, _, test = scenario.partition(".t-")
    group = profile.partition(".")[0]
    part = profile.partition(".suite-part-")[2]
    if not test:
        return group + " " + part if part else profile
    if group in ("osd-cache-pools", "mgr-service"):
        return group + " " + test.removeprefix(group.replace("-", ""))
    return group + " " + test if test.startswith("suite-") else test


def entries(plan, workflow):
    batches = plan["batches"]
    if not isinstance(batches, list):
        raise ValueError("expected batches")
    for number, batch in enumerate(batches):
        if not isinstance(batch, dict) or not isinstance(batch.get("include"), list):
            yield {"batch": number, "state": "malformed"}
            continue
        jobs = batch["include"]
        ids = [job.get("scenario") if isinstance(job, dict) else None for job in jobs]
        # Invalid rows must not shift later names. Qualification plans freeze
        # their names, or predate them and ran under their scenario IDs.
        names = batch.get("names") or (ids if workflow == "qualification" else native_job_names.batch_names(
            [job if profile(sid) else dict(scenario="invalid") for job, sid in zip(jobs, ids)]))
        if not isinstance(names, list) or len(names) != len(jobs):
            yield {"batch": number, "state": "malformed"}
            continue
        for index, (job, sid) in enumerate(zip(jobs, ids)):
            entry = dict(batch=number, index=index, state="malformed")
            if (type(batch.get("batch")) is not int or batch["batch"] != number or not profile(sid)
                    or job.get("arch", "amd64") not in RUNNERS.values()
                    or not isinstance(job.get("scenarios", sid), str)):
                yield entry
                continue
            rows = scenario_plan.job_rows(job)
            size = str(len(rows)) if len(rows) > 1 else None
            if (not rows or rows[0] != sid or not all(map(profile, rows))
                    or job.get("sequence_rows") != size):
                yield entry
                continue
            suffix = f" ({size} rows)" if size else ""
            yield dict(entry, name=f"{native_job_names.call_name(batch)} / {names[index]}", profiles=rows,
                       previous_name=f"ceph ({number}) / {index} {previous_label(sid)}{suffix}",
                       arch=job.get("arch", "amd64"), state="missing")


def execution_attempt(job):
    """GitHub can copy a previous execution into a newly created job record."""
    listed = job["run_attempt"]
    if listed == 1:
        return listed, False
    try:
        created = datetime.fromisoformat(job["created_at"])
        started = datetime.fromisoformat(job["started_at"])
    except (KeyError, TypeError, ValueError):
        return "unknown", None
    if not created.tzinfo or not started.tzinfo:
        return "unknown", None
    if started < created:
        # Only the second attempt has exactly one possible predecessor.
        return 1 if listed == 2 else "unknown", True
    return listed, False


def observation(job, url, attempt):
    if not isinstance(job, dict):
        return {"state": "malformed"}
    result = dict(id=job.get("id"), listed_attempt=job.get("run_attempt"),
                  name=job.get("name"), state="malformed")
    if not (positive(result["id"]) and positive(result["listed_attempt"])
            and isinstance(result["name"], str) and result["name"].strip()
            and positive(job.get("run_id")) and isinstance(job.get("run_url"), str)):
        return result
    if (job["run_url"].lower() != url.lower() or str(job["run_id"]) != url.split("/")[-1]
            or result["listed_attempt"] > attempt):
        result["state"] = "foreign"
        return result
    labels = job.get("labels")
    if not isinstance(labels, list) or not all(isinstance(v, str) for v in labels):
        return result
    arches = {RUNNERS[v] for v in labels if v in RUNNERS}
    origin, copied = execution_attempt(job)
    result.update(attempt=origin, carried=result["listed_attempt"] < attempt or copied)
    result.update(arch=next(iter(arches)) if len(arches) == 1 else "unknown", state="out_of_scope")
    return result


def evidence(entry, attempt, history, run, sha):
    result = dict(checkout="unknown", test_result="unknown", test_evidence="unknown")
    matches = [r for r in history if isinstance(r, dict) and r.get("schema") == scenario_history.SCHEMA
               and r.get("job") == "native" and r.get("profiles") == entry["profiles"]
               and positive(r.get("run_id")) and r["run_id"] == run
               and positive(r.get("attempt")) and r["attempt"] == attempt]
    if len(matches) != 1 or not sha:
        return result
    row = matches[0]
    identity, phases, source = (row.get(k) for k in ("identity", "phases", "source"))
    if (not all(isinstance(v, dict) for v in (identity, phases, source))
            or source.get("commit") != sha or identity.get("arch") != entry["arch"]
            or identity.get("profiles") != entry["profiles"] or identity.get("kind") != "native"
            or any(phases.get("prepare_" + k) != "success" for k in ("checkout", "bind_commit", "bind_batch"))):
        return result
    result["checkout"] = sha
    if phases.get("test_result") in ("passed", "failed", "skipped", "cancelled"):
        result["test_result"] = phases["test_result"]
    if phases.get("test_evidence") in ("missing", "partial", "completed"):
        result["test_evidence"] = phases["test_evidence"]
    return result


def reconcile(repository, run, attempt, plan, jobs, history=(), workflow="periodic", sha=None):
    if not re.fullmatch(r"[\w.-]+/[\w.-]+", repository) or not positive(run) or not positive(attempt):
        raise ValueError("invalid repository, run or attempt")
    if not isinstance(plan, dict):
        raise ValueError("expected plan object")
    if "plan" in plan:
        data = (json.dumps(plan["plan"], separators=(",", ":")) + "\n").encode()
        if plan != periodic_plan.record(run, plan["sha"], data):
            raise ValueError("wrong frozen periodic plan")
        sha, plan = sha or plan["sha"], dict(plan["plan"], sha=plan["sha"])
    sha = sha or plan.get("sha")
    if sha is not None and (not re.fullmatch(scenario_history.SHA, sha) or plan.get("sha", sha) != sha):
        raise ValueError("invalid or conflicting plan SHA")
    if isinstance(jobs, dict):
        if "total_count" in jobs and jobs["total_count"] != len(jobs["jobs"]):
            raise ValueError("incomplete listing: combine all jobs pages")
        jobs = jobs["jobs"]
    if not isinstance(jobs, list) or not isinstance(history, (list, tuple)):
        raise ValueError("expected jobs and history arrays")
    if "batch_ids" in plan and plan["batch_ids"] != list(range(len(plan["batches"]))):
        raise ValueError("batch_ids do not match batches")
    url = f"https://api.github.com/repos/{repository}/actions/runs/{run}"
    actual = [observation(job, url, attempt) for job in jobs]
    planned = list(entries(plan, workflow))
    by_name = defaultdict(list)
    for index, entry in enumerate(planned):
        if "name" in entry:
            by_name[entry["name"]].append(index)
            by_name[entry.pop("previous_name")].append(index)
    ids = Counter(j["id"] for j in actual if positive(j.get("id")))
    candidates = defaultdict(list)
    for pos, job in enumerate(actual):
        if job["state"] != "out_of_scope":
            continue
        options = by_name.get(job["name"], [])
        if not options:
            # Historical allocation jobs never represent a scenario.
            if re.match(r"(ceph|Native) \(\d+\) / (?!capacity / allocate$)", job["name"]):
                job["state"] = "unexpected"
            continue
        if job["arch"] == "unknown":
            job["state"] = "malformed"
        elif len(options) > 1:
            job["state"] = "ambiguous"
            for i in options:
                planned[i]["state"] = "ambiguous"
        elif planned[options[0]]["arch"] != job["arch"]:
            job["state"] = "wrong_arch"
        else:
            candidates[options[0]].append(pos)
    for i, positions in candidates.items():
        entry = planned[i]
        job = actual[positions[0]]
        if len(positions) > 1 or ids[job["id"]] > 1:
            state = "duplicate"
        else:
            state = "carried" if job["carried"] else "observed"
            if job["carried"] is None:
                state = "unknown_attempt"
            entry["attempt"] = job["attempt"]
            entry.update(evidence(entry, job["attempt"], history if workflow == "periodic" else (), run, sha))
        entry.update(state=state, jobs=positions)
        for pos in positions:
            actual[pos].update(state=state, batch=entry["batch"], index=entry["index"])
    return dict(repository=repository, workflow=workflow, run=run, attempt=attempt, sha=sha,
                planned=planned, jobs=actual)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("repository")
    parser.add_argument("run", type=int)
    parser.add_argument("attempt", type=int)
    parser.add_argument("plan", type=Path)
    parser.add_argument("jobs", type=Path)
    parser.add_argument("--history", type=Path, action="append", default=[])
    parser.add_argument("--workflow", choices=("periodic", "qualification"), default="periodic")
    parser.add_argument("--sha")
    args = parser.parse_args()
    try:
        history = []
        for path in args.history:
            rows = json.loads(path.read_bytes())
            if not isinstance(rows, list):
                raise ValueError("expected history array")
            history.extend(rows)
        print(json.dumps(reconcile(args.repository, args.run, args.attempt, json.loads(args.plan.read_bytes()),
                                   json.loads(args.jobs.read_bytes()), history, args.workflow, args.sha), indent=2))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        parser.error(str(error))

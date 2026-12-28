"""Match a qualification run's jobs with its frozen plan."""
import release
from release import require


def context(event):
    """Name the job that validates a candidate, which release.yml declares."""
    require(event["event"] == "pull_request" and event["stage"] == "full"
            and event["mode"] == "qualify", "not a publication PR")
    return f"Release candidate validated ({event['target']})"


def matrix_jobs(plan, attempt, get):
    event = plan["execution"]
    run = int(event["run_id"])
    path = f"actions/runs/{run}"
    info = get(path)
    require(info["id"] == run and info["path"] == release.WORKFLOW and info["event"] == event["event"]
            and info["head_sha"] == release.run_head(event) and info["run_attempt"] == attempt,
            "wrong controller or attempt")
    expected = release.expected_names(plan, attempt, release.planner.CHECKS_WORKFLOW.read_text())
    expected = {name for name in expected if name.startswith(("Native (", "Platform / "))}
    seen = {}
    for job in release.jobs(get, f"{path}/attempts/{attempt}"):
        name = job["name"]
        if not name.startswith(("Native", "Platform")):
            continue
        require(name not in seen and job["run_id"] == run and job["run_attempt"] == attempt
                and job["head_sha"] == release.run_head(event) and job["status"] == "completed"
                and job["conclusion"] == "success", "unaccepted job " + name)
        seen[name] = job
    require(expected == seen.keys(), "incomplete or unexpected qualification matrix")
    return seen

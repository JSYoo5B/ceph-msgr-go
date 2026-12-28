"""Read-only release note inputs from a verified publication push."""
import json
import subprocess
from urllib.parse import quote

import promotion
import publication
import release
from release import require


def destination(args, get):
    match = release.main_rules.STABLE.fullmatch(args.version or "")
    require(match, "expected a stable root module tag")
    if args.target == "main":
        require(match[2] == "0", "feature releases start at patch zero")
    else:
        release.main_rules.require_support(args.target, args.registered)
        require(args.target == "support/0." + match[1] and int(match[2]) > 0, "wrong patch line")
    branch = get("branches/" + quote(args.target, safe=""))
    require(branch["name"] == args.target and branch["protected"] and branch["commit"]["sha"] == args.sha,
            "publication tip changed or unprotected")
    tags = get("git/matching-refs/tags/" + args.version)
    require(all(item["ref"] != "refs/tags/" + args.version for item in tags), "tag already exists")
    page = 1
    while True:
        releases = get(f"releases?per_page=100&page={page}")
        for item in releases:
            if item["tag_name"] == args.version:
                require(item["draft"] and item["target_commitish"] == args.sha, "published or stale draft")
        if len(releases) < 100:
            break
        page += 1


def code_checks(args, get):
    rules = json.loads(release.main_rules.DEFINITION.read_text())["rules"]
    links = []
    for workflow in ("ci.yml", "code.yml"):
        path = ".github/workflows/" + workflow
        names = {n for n in release.main_rules.checks(rules) if release.main_rules.workflow(n) == path}
        runs = get(f"actions/workflows/{workflow}/runs?event=push&head_sha={args.sha}&per_page=100")
        run = max((r for r in runs["workflow_runs"] if r["head_branch"] == args.target
                   and r["head_sha"] == args.sha and r["path"] == path), key=lambda r: r["id"], default=None)
        require(run and names, "missing code checks")
        publication.successful(run, "push", path)
        link = f"actions/runs/{run['id']}/attempts/{run['run_attempt']}"
        require_jobs(release.jobs(get, link), run, names)
        links.append(link)
    return links


def require_jobs(jobs, run, names):
    for name in names:
        matches = [job for job in jobs if job["name"] == name]
        require(len(matches) == 1 and matches[0]["run_id"] == run["id"]
                and matches[0]["head_sha"] == run["head_sha"] and matches[0]["run_attempt"] == run["run_attempt"]
                and matches[0]["status"] == "completed" and matches[0]["conclusion"] == "success",
                "missing or unsuccessful " + name)


def verify(args, plan, get=release.api, download=publication.archive):
    destination(args, get)
    path = f"actions/runs/{args.run}"
    run = get(path)
    publication.successful(run, "push")
    require(run["id"] == args.run and run["run_attempt"] == args.attempt and run["path"] == release.WORKFLOW
            and run["head_branch"] == args.target and run["head_sha"] == args.sha
            and run["display_title"] == "publication " + args.sha, "wrong publication push")
    attempt = f"{path}/attempts/{args.attempt}"
    jobs = release.jobs(get, attempt)
    require_jobs(jobs, run, {f"Qualification {args.sha} attempt {args.attempt}", "Plan " + args.sha})
    links = [attempt] + code_checks(args, get)
    frozen, = download(args.run, f"qualification-plan-{args.run}", ["plan.json"], get)
    event = frozen["execution"]
    require(event["event"] == "push" and event["stage"] == "full" and event["mode"] == "qualify"
            and event["tested"] == event["head"] == event["controller"] == args.sha
            and event["target"] == args.target and event["run_id"] == str(args.run)
            and 1 <= frozen["plan_attempt"] <= args.attempt, "obsolete push plan")
    require(frozen == dict(plan, execution=event, plan_attempt=frozen["plan_attempt"]), "coverage drift")
    receipt, rows = download(args.run, f"promotion-{args.run}-{args.attempt}", ["receipt.json", "jobs.json"], get)
    require(receipt["execution"] == event, "wrong push evidence")
    if "reuse" in receipt:
        source, rows = publication.resolve(frozen, get, download, pinned=receipt)
        require(receipt["reuse"] == release.fingerprint(source) and receipt["source"] == source["execution"]["run_id"]
                and receipt["attempt"] == source["attempt"], "different promotion")
        links.append(f"actions/runs/{receipt['source']}/attempts/{receipt['attempt']}")
    else:
        require(receipt["plan_digest"] == release.fingerprint(frozen), "wrong planning attempt")
        require(promotion.commit(get, args.sha) == dict(tree=receipt["tree"], parents=receipt["parents"]),
                "wrong publication tree")
        publication.validate(frozen, receipt, rows, run, get)
    latest = get(path)
    publication.successful(latest, "push")
    require(latest["run_attempt"] == args.attempt, "push rerun")
    destination(args, get)
    return links, rows


def investigations(rows):
    for name, row in rows.items():
        # Replay needs the exact scenario behind the display name.
        if "scenario" in row:
            name += " [" + row["scenario"] + "]"
        if failure := row.get("workflow_failure"):
            cleanup = row.get("failure_evidence", {}).get("native_cleanup", "not recorded")
            print("Investigate", name, "attempt", failure["attempt"], "job", failure["id"],
                  failure["verdict"], "cleanup", cleanup)
        if row.get("failed"):
            print("Investigate", row["first_failure"], row["failed"])


def evidence(args):
    release.revision(args.sha, checkout=True)
    require(not subprocess.check_output(["git", "status", "--porcelain"]), "use a clean publication checkout")
    plan = release.build(args.sha, release.planner.load_catalog_document(args.sha), "qualify")
    plan["runtime_images"] = release.candidate_images(args.sha)
    plan["windows"] = release.windows_rows(subprocess.check_output(["git", "show", args.sha + ":tools/windows_interop.py"]))
    plan["coverage"] = release.coverage(plan, release.planner.CHECKS_WORKFLOW.read_text(encoding="utf-8"))
    plan["coverage_sha256"] = release.fingerprint(plan["coverage"])
    links, rows = verify(args, plan)
    print(f"{args.version} on {args.target} at {args.sha}, {len(rows)} jobs, coverage {plan['coverage_sha256']}")
    for link in links:
        print(f"https://github.com/{release.REPOSITORY}/{link}")
    investigations(rows)
    print("Limited to the recorded profiles. Review retry investigations and tag protection before publication.")

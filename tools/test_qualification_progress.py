"""Replay recorded job states through the publisher without writing to GitHub."""
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import re
import subprocess
import unittest
from unittest.mock import patch
import zipfile

import candidate_check
import publication
import qualification_progress as progress
import release
from test_candidate_check import fixture
from test_native_verdict import evaluate, truthy

NOW = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
SOURCE = (release.planner.ROOT / ".github/workflows/qualification-progress.yml").read_text()


class Progress(unittest.TestCase):
    def setUp(self):
        self.plan, jobs = fixture()
        self.event = self.plan["execution"]
        self.sha = self.plan["sha"]
        for job in jobs:
            job["html_url"] = f"https://github.com/{release.REPOSITORY}/actions/runs/42/job/{job['id']}"
        self.controller = [dict(jobs[0], name=name, id=9000 + i) for i, name in enumerate(
            ("Plan 17", "Open publication check"))]
        self.jobs = {1: jobs}
        self.runs = {42: self.run_record()}
        verdict = dict(candidate_check.identity(self.event, release.fingerprint(self.plan)),
                       id=1, app=dict(id=progress.APP), status="in_progress", conclusion=None)
        self.verdict = verdict
        self.checks = [verdict]
        self.sent = []
        self.pull = "open"
        self.download = lambda *args: [self.plan]
        self.artifacts = []
        self.live = {8: ("main", self.event["head"])}

    def run_record(self, **changes):
        return dict(dict(id=42, run_attempt=1, status="in_progress", conclusion=None, event="workflow_run",
                         path=release.WORKFLOW, head_sha=self.event["controller"],
                         display_title=f"candidate opened main 8 {self.event['head']}"), **changes)

    def get(self, path):
        if "/artifacts?" in path:
            return dict(total_count=len(self.artifacts), artifacts=self.artifacts)
        if "/jobs?" in path:
            attempt, page = int(path.split("/")[4]), int(path.split("&page=")[1])
            jobs = [dict(job, run_attempt=attempt) for job in self.controller + self.jobs[attempt]
                    if path.startswith("actions/runs/42/")]
            return dict(total_count=len(jobs), jobs=jobs[(page - 1) * 100:page * 100])
        if path.startswith("pulls/"):
            target, head = self.live[int(path.removeprefix("pulls/"))]
            return dict(state=self.pull, base=dict(ref=target), head=dict(sha=head))
        sha = re.match(r"commits/([a-f0-9]{40})/check-runs\?", path)[1]
        found = [check for check in self.checks if check["head_sha"] == sha]
        return dict(total_count=len(found), check_runs=found)

    def send(self, path, fields, method):
        self.sent.append((method, path, fields))
        if method == "POST":
            self.checks.append(dict(dict(conclusion=None), **fields, id=len(self.checks) + 1, app=dict(id=progress.APP)))
        else:
            check, = [c for c in self.checks if path == f"check-runs/{c['id']}"]
            check.update(fields)

    def publish(self):
        self.sent = []
        with patch("builtins.print"):
            return progress.publish(self.runs, self.get, self.download, self.send, NOW)

    def shown(self):
        return [check for check in self.checks if check["head_sha"] == self.event["head"]]

    def test_known_failures_appear_before_the_last_job(self):
        jobs = self.jobs[1]
        native = [job for job in jobs if job["name"].startswith("Native")]
        failed, running, queued = native[:3]
        failed["conclusion"] = "failure"
        running.update(status="in_progress", conclusion=None)
        queued.update(status="queued", conclusion=None)
        unlisted = native[3]
        jobs.remove(unlisted)
        platform = next(job for job in jobs if job["name"].startswith("Platform"))
        platform["conclusion"] = "timed_out"
        self.publish()
        check, = self.shown()
        self.assertEqual((check["name"], check["status"], check["conclusion"], check["external_id"]),
                         ("Release qualification progress (main)", "in_progress", None, "42:1"))
        output = check["output"]
        self.assertEqual(output["title"], f"2 failed, {len(jobs) - 4} passed, 3 remaining")
        scenario = release.native_jobs(self.plan)[failed["name"]][2]["scenario"]
        for text in (self.sha, "run 42, attempt 1", "/actions/runs/42/attempts/1", "separate from the ordinary PR checks",
                     f"- [{failed['name']}]({failed['html_url']}) failure `{scenario}`",
                     f"- [{platform['name']}]({platform['html_url']}) timed_out",
                     "`Release candidate validated (main)` on the candidate commit, now `in_progress`"):
            self.assertIn(text, output["summary"])
        self.assertNotIn(running["name"], output["summary"])
        self.assertNotIn("text", output)
        # The next call updates the same check.
        self.publish()
        self.assertEqual([call[:2] for call in self.sent], [("PATCH", f"check-runs/{check['id']}")])

    def finish(self, conclusion="success", verdict="success"):
        self.runs[42] = self.run_record(status="completed", conclusion=conclusion)
        self.verdict.update(status="completed", conclusion=verdict)
        self.publish()
        check, = self.shown()
        self.assertEqual(check["status"], "completed")
        return check["conclusion"], check["output"]

    def test_success_needs_the_run_the_verdict_and_every_job(self):
        result, output = self.finish()
        self.assertEqual((result, output["title"]), ("success", f"Qualified: {len(self.jobs[1])} passed"))
        # A finished attempt keeps its result.
        self.publish()
        self.assertEqual(self.sent, [])

    def test_closed_pull_request_gets_no_first_report(self):
        self.pull = "closed"
        self.runs[42] = self.run_record(status="completed", conclusion="success")
        self.publish()
        self.assertEqual(self.sent, [])
        # A check opened during the run still gets its result.
        self.runs[42] = self.run_record()
        self.publish()
        self.assertEqual(self.finish()[0], "success")

    def test_missing_skipped_and_cancelled_jobs_never_pass(self):
        for state in ("skipped", "cancelled", "missing"):
            with self.subTest(state=state):
                self.setUp()
                job = self.jobs[1][-1]
                if state == "missing":
                    self.jobs[1].remove(job)
                else:
                    job["conclusion"] = state
                result, output = self.finish()
                self.assertEqual(result, "failure")
                self.assertIn("1 " + state, output["title"])
                self.assertIn(job["name"], output["text"])
                self.assertIn("None.", output["summary"])
        for run, verdict, expected in (("success", "failure", "failure"), ("failure", "failure", "failure"),
                                       ("cancelled", "failure", "cancelled")):
            self.setUp()
            self.assertEqual(self.finish(run, verdict)[0], expected)

    def test_rejected_evidence_names_the_verdict_job(self):
        name = f"Qualification {self.sha} attempt 1"
        self.jobs[1].append(dict(self.jobs[1][0], name=name, id=9100, conclusion="failure", html_url="https://example.com/v"))
        result, output = self.finish("failure", "failure")
        self.assertEqual(result, "failure")
        self.assertIn(f"- [{name}](https://example.com/v) failure", output["summary"])

    def test_later_attempt_and_candidate_own_the_current_result(self):
        self.jobs[1][0]["conclusion"] = "failure"
        self.finish("failure", "failure")
        # GitHub lists carried successes again under the new attempt.
        self.jobs[2] = [dict(job, conclusion="success") for job in self.jobs[1]]
        self.jobs[2][0] = dict(self.jobs[2][0], status="queued", conclusion=None)
        self.runs[42] = self.run_record(run_attempt=2, status="queued")
        self.publish()
        first, second = self.shown()
        self.assertEqual((first["conclusion"], second["external_id"], second["status"]), ("failure", "42:2", "in_progress"))
        # A stale listing of the first attempt changes nothing.
        self.runs[42] = self.run_record()
        self.publish()
        self.assertEqual(self.sent, [])

        # A newer run of the same PR takes over, on the same head or another.
        newer = self.run_record(id=43, display_title=f"candidate synchronize main 8 {'7' * 40}")
        self.runs = {42: self.run_record(run_attempt=2), 43: newer}
        self.live = {8: ("main", "7" * 40), 9: ("main", self.event["head"])}
        self.jobs[1], self.controller = [], []
        self.assertEqual(self.publish(), [43])
        self.assertEqual((second["status"], second["conclusion"], second["output"]["title"]),
                         ("completed", "cancelled", "Superseded"))
        self.assertEqual(self.checks[-1]["head_sha"], "7" * 40)
        self.assertEqual(self.checks[-1]["output"]["title"], "Planning the candidate")
        # Another PR's older run stays current.
        self.runs = {42: self.run_record(display_title=newer["display_title"].replace("main 8", "main 9"), status="queued"),
                     43: newer}
        self.assertEqual(self.publish(), [43])

    def test_new_run_closes_an_unfinished_check_on_the_same_head(self):
        self.publish()
        old, = self.shown()
        self.runs[43] = self.run_record(id=43)
        self.controller = []
        self.publish()
        self.assertEqual((old["conclusion"], old["output"]["title"]), ("cancelled", "Superseded"))
        self.assertEqual(self.shown()[-1]["external_id"], "43:1")
        # The replaced run alone cannot write again.
        self.runs = {42: self.run_record()}
        self.publish()
        self.assertEqual(self.sent, [])

    def test_late_signal_of_another_head_or_target_replaces_nothing(self):
        for title in (f"candidate synchronize main 8 {'6' * 40}",
                      f"candidate edited support/0.1 8 {self.event['head']}"):
            with self.subTest(title=title):
                self.setUp()
                self.publish()
                current, = self.shown()
                # The controller of the late signal starts, then refuses to plan.
                for state in (dict(status="queued"), dict(status="completed", conclusion="failure")):
                    self.runs[43] = self.run_record(id=43, display_title=title, **state)
                    self.assertEqual(self.publish(), [])
                    self.assertEqual([call[:2] for call in self.sent], [("PATCH", f"check-runs/{current['id']}")])
                self.assertEqual((current["status"], current["external_id"]), ("in_progress", "42:1"))
                self.assertEqual(self.finish()[0], "success")

    def test_moved_pull_request_closes_its_open_check(self):
        self.publish()
        check, = self.shown()
        self.live[8] = ("main", "7" * 40)
        self.publish()
        self.assertEqual((check["conclusion"], check["output"]["title"]), ("cancelled", "Superseded"))
        self.assertIn("7" * 40, check["output"]["summary"])
        self.publish()
        self.assertEqual(self.sent, [])

    def test_retry_of_an_old_run_gets_its_result(self):
        # A rerun keeps its creation date. GitHub allows it for 30 days.
        def pages(url, key):
            run = self.runs[42]
            query = dict(part.split("=") for part in url.split("?")[1].split("&"))
            if (query.get("status", run["status"]) in (run["status"], run["conclusion"])
                    and run["created_at"] >= query.get("created", "").removeprefix("%3E%3D")):
                yield run
        self.jobs[2] = self.jobs[1]
        for state in (dict(status="in_progress"), dict(status="completed", conclusion="success")):
            self.runs = {42: self.run_record(run_attempt=2, created_at="2025-12-02T12:00:00Z", **state)}
            if state["status"] == "completed":
                self.verdict.update(state)
            self.runs = progress.runs(pages, NOW)
            self.publish()
        check, = self.shown()
        self.assertEqual((check["external_id"], check["status"], check["conclusion"]), ("42:2", "completed", "success"))

    def store(self, blob):
        """Serve these bytes as the run's plan artifact through the real reader."""
        def download(*args):
            with patch("subprocess.check_output", return_value=blob):
                return publication.archive(*args)
        self.download = download
        self.artifacts = [dict(id=5, name="qualification-plan-42", expired=False,
                               digest="sha256:" + hashlib.sha256(blob).hexdigest())]

    def test_completed_retry_without_its_plan_gets_a_final_report(self):
        def packed(content, name="plan.json"):
            data = io.BytesIO()
            with zipfile.ZipFile(data, "w") as file:
                file.writestr(name, content)
            return data.getvalue()

        def altered(**changes):
            return packed(json.dumps(dict(self.plan, execution=dict(self.event, **changes))))
        for reason, spoil in {
                "expired evidence": lambda: self.artifacts[0].update(expired=True),
                "missing or duplicate evidence": lambda: self.artifacts.clear(),
                "unexpected evidence layout": lambda: self.store(packed("{}", "other.json")),
                "unreadable evidence": lambda: self.store(b"not a zip"),
                "malformed plan": lambda: self.store(packed("[]")),
                "plan of another candidate": lambda: self.store(altered(pull=9)),
                "plan differs from the published digest": lambda: self.store(altered(base="1" * 40))}.items():
            with self.subTest(reason=reason):
                self.setUp()
                self.jobs[2] = self.jobs[1]
                self.store(packed(json.dumps(self.plan)))
                self.runs[42] = self.run_record(run_attempt=2)
                self.publish()
                check, = self.shown()
                known = dict(check["output"])
                spoil()
                # The last verified state stays while the retry runs.
                with self.assertRaisesRegex(ValueError, "unreported runs 42"):
                    self.publish()
                self.assertEqual((check["status"], check["output"]), ("in_progress", known))
                # Even a successful run does not count without its plan.
                for conclusion, expected in (("failure", "failure"), ("success", "failure"), ("cancelled", "cancelled")):
                    check.update(status="in_progress", conclusion=None)
                    self.runs[42] = self.run_record(run_attempt=2, status="completed", conclusion=conclusion)
                    self.publish()
                    self.assertEqual((check["status"], check["conclusion"], check["external_id"]),
                                     ("completed", expected, "42:2"))
                    self.assertEqual(check["output"]["title"], "Qualification evidence is unavailable")
                    for text in (reason, "run 42, attempt 2", "/actions/runs/42/attempts/2", f"`{conclusion}`"):
                        self.assertIn(text, check["output"]["summary"])
                    self.assertNotIn(self.sha, check["output"]["summary"])
                self.publish()
                self.assertEqual(self.sent, [])

    def test_transient_errors_leave_a_finished_run_for_the_next_call(self):
        self.publish()
        check, = self.shown()
        self.runs[42] = self.run_record(status="completed", conclusion="success")
        self.verdict.update(status="completed", conclusion="success")
        blob = b"cut"
        for error in (release.ServerError("HTTP 502"), ValueError("HTTP 403"), subprocess.TimeoutExpired("gh", 90),
                      subprocess.CalledProcessError(1, "gh"), None):
            def download(*args):
                if error:
                    raise error
                with patch("subprocess.check_output", return_value=blob):
                    return publication.archive(*args)
            self.artifacts = [dict(id=5, name="qualification-plan-42", expired=False, digest="sha256:other")]
            self.download = download
            with self.assertRaisesRegex(ValueError, "unreported runs 42"):
                self.publish()
            self.assertEqual((check["status"], self.sent), ("in_progress", []))
        self.download = lambda *args: [self.plan]
        self.assertEqual(self.finish()[0], "success")

    def test_untrusted_plans_and_foreign_checks(self):
        self.verdict["external_id"] = "42:8:" + "0" * 64
        with self.assertRaisesRegex(ValueError, "unreported runs 42"):
            self.publish()
        self.assertEqual(self.sent, [])
        self.setUp()
        self.runs[42]["head_sha"] = "9" * 40
        with self.assertRaises(ValueError):
            self.publish()
        self.setUp()
        foreign = dict(name=progress.context("main"), head_sha=self.event["head"], external_id="99:9",
                       id=70, app=dict(id=1), status="completed", conclusion="success")
        self.checks.append(foreign)
        self.publish()
        self.assertEqual([call[:2] for call in self.sent], [("POST", "check-runs")])

    def test_unfinished_planning_has_no_candidate(self):
        self.controller = []
        for conclusion in ("failure", "cancelled"):
            self.runs[42] = self.run_record(run_attempt=len(self.shown()) + 1, status="completed", conclusion=conclusion)
            self.jobs[len(self.shown()) + 1] = []
            self.publish()
            self.assertEqual(self.shown()[-1]["conclusion"], conclusion)
            self.assertEqual(self.shown()[-1]["output"]["title"], "No candidate was planned")

    def test_full_failure_fits_one_check(self):
        for job in self.jobs[1]:
            job["conclusion"] = "failure"
        output = self.finish("failure", "failure")[1]
        self.assertLess(len(output["summary"].encode()), 65535)
        self.assertRegex(output["summary"], r"- \d+ more in \[run 42")
        for job in self.jobs[1]:
            job["conclusion"] = "cancelled"
        self.setUp()
        self.jobs[1].clear()
        self.assertLess(len(self.finish("failure", "failure")[1]["text"].encode()), 65535)

    def test_selects_only_candidate_runs(self):
        ours = self.run_record()
        others = [self.run_record(id=1, display_title="candidate text main 8 " + self.event["head"]),
                  self.run_record(id=2, event="push", display_title="publication " + self.sha),
                  self.run_record(id=3, path="other.yml"), self.run_record(id=4, conclusion="skipped")]
        urls = []

        def pages(url, key):
            urls.append(url)
            return [ours, *others]
        self.assertEqual(progress.runs(pages, NOW), {42: ours})
        # Skipped controllers are numerous, and GitHub cuts a listing at 1000 runs.
        self.assertNotIn("skipped", "".join(urls))
        self.assertTrue(all("&status=" in url for url in urls))

    def test_reports_cannot_reach_the_gate(self):
        # Neither the release verifiers nor a ruleset can accept this check.
        self.assertNotEqual(progress.context("main"), candidate_check.context(self.event))
        rules = Path(release.main_rules.DEFINITION).parent
        for path in rules.glob("*.json"):
            self.assertNotIn("qualification progress", path.read_text().lower())
        self.assertNotIn("qualification-progress", (release.planner.ROOT / release.WORKFLOW).read_text())
        self.assertIn("permissions: {}\n", SOURCE)
        self.assertEqual(re.findall(r"(?m)^      (\w[\w-]*): (read|write)$", SOURCE),
                         [("actions", "read"), ("checks", "write"), ("contents", "read"),
                          ("pull-requests", "read")])
        self.assertIn("ref: ${{ github.workflow_sha }}", SOURCE)
        self.assertNotIn("download-artifact", SOURCE)
        self.assertIn("  cancel-in-progress: false\n", SOURCE)

    def test_events(self):
        condition = " ".join(SOURCE.split("    if: >-\n")[1].split("    runs-on:")[0].split())

        def runs(trigger, stage="full", **run):
            context = dict(vars=dict(QUALIFICATION_STAGE=stage), github=dict(
                event_name=trigger, event=dict(workflow_run=dict(dict(event="workflow_run", conclusion=None,
                                                                    display_title="candidate opened main 8 a"), **run))))
            return truthy(evaluate(condition, context))
        self.assertTrue(runs("schedule"))
        self.assertTrue(runs("workflow_run"))
        self.assertTrue(runs("workflow_run", conclusion="failure"))
        self.assertFalse(runs("schedule", stage="plan"))
        for change in (dict(event="push"), dict(conclusion="skipped"), dict(display_title="candidate text main 8 a"),
                       dict(display_title="workflow_run a")):
            self.assertFalse(runs("workflow_run", **change), change)

    def test_api_method(self):
        with patch("subprocess.run") as command:
            command.return_value.returncode, command.return_value.stdout = 0, "{}"
            release.api("check-runs/1", {"status": "completed"}, "PATCH")
        self.assertEqual(command.call_args.args[0], ["gh", "api", f"repos/{release.REPOSITORY}/check-runs/1",
                                                     "--method", "PATCH", "--input", "-"])
        self.assertEqual(json.loads(command.call_args.kwargs["input"]), {"status": "completed"})


if __name__ == "__main__":
    unittest.main()

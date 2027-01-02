"""Rules that keep the workflows cheap and safe. actionlint checks their syntax."""
import fnmatch
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

import ci_command
import git_flow
import tests

ROOT = Path(__file__).resolve().parents[2]
WORKFLOWS = {path.name: path.read_text(encoding="utf-8") for path in sorted((ROOT / ".github/workflows").glob("*.yml"))}


def triggers(text):
    block = re.search(r"^on:(.*\n(?:(?:[ #].*)?\n)*)", text, re.MULTILINE)[1]
    inline = re.findall(r"\w+", block.split("\n", 1)[0])
    return set(inline or re.findall(r"^  (\w+):", block, re.MULTILINE))


def jobs(text):
    """{job id: its lines}"""
    parts = re.split(r"^  ([\w-]+):\n", text.split("\njobs:\n", 1)[1], flags=re.MULTILINE)
    return dict(zip(parts[1::2], parts[2::2]))


def permissions(job):
    found = re.search(r"^    permissions:\n((?:      .*\n)+)", job, re.MULTILINE)
    return dict(re.findall(r"([\w-]+): (\w+)", found[1])) if found else None


# Jobs that run outside pull requests must use different check names.
EXTRA = "${{ github.event_name != 'pull_request' && 'Extra ' || '' }}"


class Rules(unittest.TestCase):
    def test_nothing_starts_when_a_pull_request_is_merged(self):
        # The pull request has tested the commit that it merges.
        for name, text in WORKFLOWS.items():
            with self.subTest(name):
                self.assertFalse(triggers(text) & {"push", "merge_group"})
                self.assertNotIn("types: [closed", text)

    def test_required_checks_exist_and_run_for_every_maintained_branch(self):
        for workflow, (names, noting) in git_flow.RELEASE_CHECKS.items():
            text = WORKFLOWS[workflow]
            self.assertIn("    branches: [develop, main, 'support/**']\n", text)
            self.assertIn("pull_request", triggers(text))
            prefix = EXTRA if workflow == "code.yml" else ""
            for name in names:
                variant = re.fullmatch(r"(.*) \((.*)\)", name)  # one job of a matrix
                if variant:
                    self.assertIn("- {name: %s, " % variant[2], text)
                    name = variant[1] + " (${{ matrix.name }})"
                if workflow == "tests.yml":
                    self.assertIn("'%s'" % name, jobs(text)["result"])
                else:
                    self.assertIn("\n    name: " + prefix + name + "\n", text)
            note = next(body for body in jobs(text).values() if "    name: %s%s\n" % (prefix, noting) in body)
            self.assertIn("title=Tested tree::$(git rev-parse 'HEAD^{tree}') for #$PULL into $BASE", note)

    def test_required_names_expand_on_documentation_pull_requests(self):
        # A skipped job can report its unevaluated name. Skip only the work.
        code = jobs(WORKFLOWS["code.yml"])
        for job in ("unit", "race", "lint", "scripts", "vulncheck"):
            with self.subTest(job):
                condition = re.findall(r"^    if: (.*)$", code[job], re.MULTILINE)
                self.assertIn(condition, (["${{ github.event_name != 'schedule' && !cancelled() }}"],
                                          ["${{ !cancelled() }}"]))
                if job in ("race", "lint", "vulncheck"):
                    steps = code[job].split("\n      - ")[1:]
                    self.assertTrue(steps)
                    for step in steps:
                        self.assertIn("needs.changes.outputs.docs_only != 'true'", step)
        self.assertIn("\n    if: always()\n", jobs(WORKFLOWS["tests.yml"])["result"])

    def test_no_other_job_reports_a_required_check(self):
        required = {*git_flow.CODE, git_flow.INTEGRATION, git_flow.RELEASE, git_flow.REQUESTED}
        for workflow, text in WORKFLOWS.items():
            for job, body in jobs(text).items():
                name = re.search("^    name: (.*)", body, re.MULTILINE)[1]
                variants = re.findall(r"- \{name: ([^,]+),", body) or [""]
                for variant in variants:
                    with self.subTest(workflow=workflow, job=job, variant=variant):
                        self.assertNotIn(name.replace("${{ matrix.name }}", variant), required)

    def test_no_command_is_cut_off_by_a_comment(self):
        # In a value on the line of its key, YAML reads " #" as a comment.
        for path in [*(ROOT / ".github").glob("workflows/*.yml"), *(ROOT / ".github").glob("actions/*/action.yml")]:
            with self.subTest(path.name):
                self.assertNotRegex(path.read_text(encoding="utf-8"), r"run: [^|>\n].* #")

    def test_a_release_check_has_its_own_name(self):
        # The same commit can be the head of a pull request to develop, whose
        # smaller run must not satisfy the rules of main and support/X.Y.
        required = {}
        for rule in git_flow.desired([]):
            names = [check["context"] for part in rule["rules"] if part["type"] == "required_status_checks"
                     for check in part["parameters"]["required_status_checks"]]
            for ref in rule["conditions"]["ref_name"]["include"]:
                required.setdefault(ref, set()).update(names)
        common = {*git_flow.CODE, git_flow.REQUESTED}
        self.assertEqual(required["refs/heads/develop"], common | {git_flow.INTEGRATION})
        self.assertEqual(required["refs/heads/main"], common | {git_flow.RELEASE})
        self.assertEqual(required[git_flow.SUPPORT], common | {git_flow.RELEASE})
        self.assertIn("    name: ${{ github.event_name != 'pull_request' && 'Selected tests' || "
                      "(github.base_ref == 'main' || startsWith(github.base_ref, 'support/'))"
                      " && '%s' || '%s' }}\n" % (git_flow.RELEASE, git_flow.INTEGRATION), jobs(WORKFLOWS["tests.yml"])["result"])
        self.assertIn("pull_request:*)       plan all --release all ;;", WORKFLOWS["tests.yml"])

    def test_names_are_plain(self):
        # GitHub shows "workflow / job". Every job has a name, and it does not
        # repeat the workflow. The one exception is the check that branch rules
        # require, which has to make sense without its workflow.
        for workflow, text in WORKFLOWS.items():
            title = re.search("^name: (.*)", text, re.MULTILINE)[1]
            for job, body in jobs(text).items():
                with self.subTest(workflow + " " + job):
                    name = re.search("^    name: (.*)", body, re.MULTILINE)[1]
                    self.assertLessEqual(len(re.sub(r"\$\{\{.*?\}\}", "", name)), 25)
                    if git_flow.INTEGRATION not in name:
                        self.assertFalse(set(title.lower().split()) & set(name.lower().split()))

    def test_weekly_saves_only_the_generated_fuzz_corpus(self):
        for name, text in WORKFLOWS.items():
            with self.subTest(name):
                if name == "weekly.yml":
                    fuzz = jobs(text)["fuzz"]
                    self.assertEqual(text.count("actions/cache/save@"), 1)
                    self.assertIn("actions/cache/save@", fuzz)
                    self.assertNotIn("cache-mode: read", fuzz)
                    self.assertIn('path=$(go env GOCACHE)/fuzz', fuzz)
                    self.assertEqual(fuzz.count("path: ${{ steps.corpus.outputs.path }}"), 2)
                    self.assertEqual(fuzz.count("key: weekly-corpus-v1-${{ github.run_id }}-${{ github.run_attempt }}"), 2)
                    self.assertIn("restore-keys: weekly-corpus-v1-", fuzz)
                    self.assertIn("github.ref_name == github.event.repository.default_branch", fuzz)
                else:
                    self.assertEqual("actions/cache/save" in text, name == "periodic.yml")
                self.assertNotRegex(text, r"actions/cache@|cache: true")
                self.assertLessEqual(set(re.findall(r"cache-mode: (.*)", text)), {"read"})

    def test_every_commit_of_a_pull_request_gets_the_gate(self):
        # GitHub starts nothing on pull_request_target in a public repository,
        # so the gate follows a workflow that every pull request starts.
        for name, text in WORKFLOWS.items():
            self.assertNotIn("pull_request_target", triggers(text), name)
        text = WORKFLOWS["ci-command.yml"]
        self.assertIn("  workflow_run:\n    workflows: [Code checks]\n    types: [requested]\n", text)
        self.assertTrue(WORKFLOWS["code.yml"].startswith("name: Code checks\n"))
        self.assertIn("ci_command.py push --head", jobs(text)["push"])

    def test_privileged_workflows_never_run_the_pull_request(self):
        for name, text in WORKFLOWS.items():
            if not triggers(text) & {"issue_comment", "workflow_run", "workflow_call"}:
                continue
            for job, body in jobs(text).items():
                with self.subTest(name + " " + job):
                    if "actions/run-tests" in body:
                        self.assertEqual(permissions(body), {"contents": "read"})
                        self.assertIn("\n    cache-mode: read\n", body)
                        continue
                    self.assertNotIn("setup-go", body)
                    self.assertNotIn("working-directory", body)
                    if "/head" in body:  # read as data, beside the trusted checkout
                        self.assertIn("path: head\n", body)
                        self.assertNotRegex(body, r"run: .*(\./head|head/)")

    def test_workflows_that_can_save_caches_test_only_their_own_commit(self):
        # A run of a schedule or by hand on the default branch writes the caches
        # that every pull request reads, so it must not run the code of one.
        for name, text in WORKFLOWS.items():
            if triggers(text) & {"schedule", "workflow_dispatch"}:
                with self.subTest(name):
                    self.assertLessEqual(set(re.findall(r"^ +ref: (.*)", text, re.MULTILINE)), {"scenario-history", "${{ github.sha }}"})

    def test_ci_command_finds_the_names_it_looks_for(self):
        text = WORKFLOWS["ci-command.yml"]
        self.assertIn("run-name: ${{ github.event.issue.number && format('#{0}', github.event.issue.number) ||", text)
        # GitHub names the jobs of a called workflow "caller / job".
        self.assertIn("    name: %s\n" % ci_command.CALLED.removesuffix(" / "), jobs(text)["tests"])
        called = WORKFLOWS["ci-command-run.yml"]
        self.assertIn("name: Commit ${{ needs.start.outputs.sha }}\n", called)
        self.assertIn("    name: ${{ matrix.group.name }}\n", jobs(called)["run"])

    def test_the_groups_of_a_plan_run_as_planned(self):
        # Two levels of names make the title of a job, which finish and
        # git_flow.py evidence look for. A release or a selection of a comment
        # is a matrix of its own, so no run is too large.
        for name, job, output in (("tests.yml", "plan", "plan"), ("ci-command-run.yml", "start", "start")):
            with self.subTest(name):
                self.assertIn("      groups: ${{ steps.%s.outputs.groups }}\n" % output, jobs(WORKFLOWS[name])[job])
                run = jobs(WORKFLOWS[name])["run"]
                self.assertIn("    name: ${{ matrix.group.name }}\n", run)
                manual = name == "tests.yml"
                outer = "${{ github.event_name == 'workflow_dispatch' && 1 || %d }}" % tests.RUNNERS if manual else "1"
                inner = "${{ github.event_name == 'workflow_dispatch' && 12 || matrix.group.parallel }}" if manual else "12"
                self.assertIn("      max-parallel: %s\n" % outer, run)
                self.assertIn("      queue: max\n", run)
                self.assertIn("manual-native" if manual else "requested-native", run)
                self.assertIn("        group: ${{ fromJSON(needs.%s.outputs.groups) }}\n    uses: ./.github/workflows/native-jobs.yml\n" % job, run)
                self.assertIn("      jobs: ${{ toJSON(matrix.group.jobs) }}\n      parallel: %s\n" % inner, run)
        self.assertIn("      ref: ${{ needs.start.outputs.sha }}\n", jobs(WORKFLOWS["ci-command-run.yml"])["run"])
        for name, job in (("tests.yml", "plan"), ("ci-command-run.yml", "start")):
            body = jobs(WORKFLOWS[name])[job]
            self.assertIn("--output plan.json", body)
            self.assertIn("          name: Plan-attempt-${{ github.run_attempt }}\n          path: plan.json\n", body)
            self.assertNotIn("overwrite: true", body)
            self.assertIn("plan-id: ${{ steps.upload.outputs.artifact-id }}", body)
            self.assertIn("plan-id: ${{ needs.%s.outputs.plan-id }}" % job, jobs(WORKFLOWS[name])["run"])
        called = jobs(WORKFLOWS["native-jobs.yml"])["run"]
        self.assertIn("          artifact-ids: ${{ inputs.plan-id }}\n          merge-multiple: true", called)
        self.assertIn("    name: ${{ matrix.job.name }}\n", called)
        self.assertIn("      max-parallel: ${{ inputs.parallel }}\n      matrix:\n        job: ${{ fromJSON(inputs.jobs) }}\n", called)
        self.assertIn("          ref: ${{ inputs.ref }}\n", called)

    def test_a_native_job_checks_its_own_upload_before_passing(self):
        action = (ROOT / ".github/actions/run-tests/action.yml").read_text()
        upload = action.split("uses: actions/download-artifact@", 1)[0]
        self.assertIn("if: always()", upload)
        self.assertIn("id: upload", upload)
        self.assertIn("if-no-files-found: error", upload)
        self.assertIn('test -n "$ARTIFACT_ID"', upload)
        self.assertIn("ARTIFACT_ID: ${{ steps.upload.outputs.artifact-id }}", upload)
        steps = action.split("\n    - ")[1:]
        reads = [step for step in steps if "uses: actions/download-artifact@" in step]
        self.assertEqual(len(reads), 3)
        self.assertEqual([step for step in steps if "continue-on-error" in step], reads[:-1])
        for step in reads:
            self.assertIn("artifact-ids: ${{ steps.upload.outputs.artifact-id }}", step)
            self.assertIn("digest-mismatch: error", step)
            self.assertIn("skip-decompress: true", step)
            self.assertIn("merge-multiple: true", step)
            self.assertIn("path: ${{ runner.temp }}/saved", step)
        self.assertNotIn("if:", reads[0])
        for index, delay in enumerate((2, 8)):
            first, retry = reads[index:index + 2]
            self.assertIn("continue-on-error: true", first)
            identifier = re.search(r"^      id: (\w+)$", first, re.MULTILINE)[1]
            condition = "if: steps.%s.outcome == 'failure'" % identifier
            wait = steps[steps.index(first) + 1]
            self.assertIn("      " + condition, wait.splitlines())
            self.assertIn("      " + condition, retry.splitlines())
            self.assertEqual(steps[steps.index(first) + 2], retry)
            script = wait.split("run: |\n", 1)[1]
            with tempfile.TemporaryDirectory() as directory:
                saved = Path(directory, "saved")
                for state in ("missing", "empty", "downloaded"):
                    if state == "empty":
                        saved.mkdir()
                    if state == "downloaded":
                        saved.mkdir(exist_ok=True)
                        (saved / ".partial").touch()
                    result = subprocess.run(["bash", "-e", "-c", 'sleep() { echo "$1"; }\n' + script],
                                            env={"RUNNER_TEMP": directory}, capture_output=True, text=True)
                    self.assertEqual(result.returncode == 0, state != "downloaded", state)
                    self.assertEqual(str(delay) in result.stdout.splitlines(), state != "downloaded")
                self.assertTrue((saved / ".partial").exists())
        # The last read and the content check must both fail the job on error.
        self.assertEqual(steps[-2], reads[-1])
        self.assertNotIn("if:", steps[-1])
        self.assertIn("DIGEST: ${{ steps.upload.outputs.artifact-digest }}", steps[-1])
        self.assertIn('native_results.py "$JOB" "$RUNNER_TEMP/saved" "$DIGEST"', steps[-1])

    def test_attempts_preserve_diagnostics_and_only_new_results_are_counted(self):
        action = (ROOT / ".github/actions/run-tests/action.yml").read_text()
        self.assertNotIn("overwrite: true", action)
        self.assertIn("name: attempt-${{ github.run_attempt }}-${{ fromJSON(inputs.job).artifact }}", action)
        record = jobs(WORKFLOWS["periodic.yml"])["record"]
        self.assertIn("pattern: attempt-*-*", record)
        self.assertIn("digest-mismatch: error", record)
        self.assertIn("actions: read", record)
        self.assertIn("--paginate --slurp", record)
        self.assertIn("jobs?filter=all", record)
        self.assertIn('gh api --paginate --slurp "repos/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID/artifacts?', record)
        self.assertIn('--uploads "$RUNNER_TEMP/uploads.json"', record)
        self.assertIn("PLAN: ${{ needs.plan.outputs.jobs }}", record)
        self.assertIn('--plan "$PLAN" --jobs "$RUNNER_TEMP/jobs.json"', record)
        self.assertIn('--run-id "$GITHUB_RUN_ID" --artifacts results', record)
        self.assertIn("git add periodic.json README.md attempts.json", record)
        self.assertIn("git diff --cached --quiet", record)

    def test_earlier_patches_are_advisory_on_release_and_rehearsal_only(self):
        parts = jobs(WORKFLOWS["tests.yml"])
        self.assertIn("github.event_name == 'pull_request' && github.base_ref != 'develop'", parts["plan"])
        self.assertIn("inputs.tests == 'all' && inputs.release == 'all'", parts["plan"])
        self.assertIn("tests.py probes", parts["plan"])
        self.assertIn("continue-on-error: true", parts["probes"])
        self.assertIn("needs: [plan, run]", parts["result"])
        self.assertNotIn("probes", parts["result"])

    def test_a_job_finds_its_entry_in_the_plan(self):
        body = jobs(WORKFLOWS["native-jobs.yml"])["run"]
        self.assertIn("          ARTIFACT: ${{ matrix.job.artifact }}\n", body)
        self.assertIn("          job: ${{ steps.plan.outputs.job }}\n", body)
        script = re.search(r"id: plan\n(?:.*\n)*?        run: \|\n((?: {10}.*\n)+)", body)[1]
        cases, others = tests.find_cases()
        patterns = ("rgw", "TestCephOSD*Integration", "TestCephOSD??Integration", "TestCephOSD?PIntegration", "TestCephOSD[U]PIntegration", "TestCephMap*")
        groups = tests.divide([(word + " on 20.2.6", tests.select([word], cases, others), "20.2.6")
                               for word in patterns if any(fnmatch.fnmatchcase(case.test, word) or case.area == word for case in cases.values())], cases)
        self.assertGreater(len(groups), 3)
        with tempfile.TemporaryDirectory() as directory:
            Path(directory, "plan").mkdir()
            tests.save(groups, Path(directory, "plan", "plan.json"))
            self.assertGreater(len(tests.jobs_of(groups)), len({entry["name"] for entry in tests.jobs_of(groups)}))  # they overlap
            for entry in [*tests.jobs_of(groups), None]:
                output = Path(directory, "output")
                output.write_text("")
                ended = subprocess.run(["bash", "-e", "-c", script], check=False, capture_output=True, env={
                    "PATH": os.environ["PATH"], "RUNNER_TEMP": directory, "GITHUB_OUTPUT": str(output), "ARTIFACT": entry["artifact"] if entry else "none"})
                self.assertEqual(ended.returncode == 0, entry is not None)
                if entry:
                    self.assertEqual(json.loads(output.read_text().removeprefix("job=")), entry)

    def test_the_result_of_a_run_of_any_size(self):
        # Linux starts no program with a variable of 128 KiB, so a plan reaches no step as one.
        for name, text in WORKFLOWS.items():
            self.assertNotRegex(text, r"\n {10}\w+: \$\{\{ needs\.\w+\.outputs\.groups \}\}", name)
        cases, others = tests.find_cases()
        full = tests.outline(tests.plan({release: tests.select(["all"], cases, others, release) for release in tests.RELEASES}, cases))
        body = jobs(WORKFLOWS["tests.yml"])["result"]
        self.assertIn("          NOTHING: ${{ needs.plan.outputs.groups == '[]' }}\n", body)
        script = re.search(r"run: \|\n((?: {10}.*\n)+)", body)[1]
        for plan, run, groups, passes in (("success", "success", full, True), ("success", "skipped", "[]", True), ("success", "skipped", full, False),
                                          ("success", "failure", full, False), ("success", "cancelled", full, False),
                                          ("failure", "skipped", "", False), ("failure", "skipped", "[]", False)):
            with self.subTest(plan=plan, run=run, nothing=groups == "[]"):
                values = {"needs.plan.result": plan, "needs.run.result": run, "needs.plan.outputs.groups == '[]'": str(groups == "[]").lower()}
                env = {key: values[expression] for key, expression in re.findall(r"^ {10}(\w+): \$\{\{ (.*) \}\}$", body, re.MULTILINE)}
                ended = subprocess.run(["bash", "-e", "-c", script], env=env, capture_output=True, check=False)
                self.assertEqual(ended.returncode == 0, passes)

    def test_commands_of_a_pull_request_wait_for_each_other(self):
        # The commit is read inside the queue, and only what runs is in it: a
        # new comment is checked, and a push cancels, without waiting.
        parts = jobs(WORKFLOWS["ci-command.yml"])
        self.assertIn("    concurrency:\n      group: ci-command-${{ github.event.issue.number }}\n"
                      "      cancel-in-progress: false\n      queue: max\n", parts["tests"])
        self.assertIn("    uses: ./.github/workflows/ci-command-run.yml\n", parts["tests"])
        self.assertEqual([name for name, body in parts.items() if "concurrency:" in body], ["tests"])
        self.assertNotIn("\nconcurrency:", WORKFLOWS["ci-command.yml"])
        self.assertIn("ci_command.py start --head-directory head", jobs(WORKFLOWS["ci-command-run.yml"])["start"])

    def test_the_gate_follows_every_change_of_a_command(self):
        text = WORKFLOWS["ci-command.yml"]
        self.assertIn("    types: [created, edited, deleted]\n", text)
        parts = jobs(text)
        self.assertIn("github.event.action != 'created'", parts["edit"])
        self.assertIn("contains(github.event.changes.body.from, '/ci ')", parts["edit"])  # the last command was removed
        self.assertIn("ci_command.py gate --pull", parts["edit"])
        self.assertIn("github.event.action == 'created'", parts["accept"])
        self.assertRegex(parts["accept"], r"- if: failure\(\)\n(?: +.*\n)+? +run: python3 .*ci_command.py gate --pull")

    def test_only_develop_is_promoted_to_main(self):
        # In Plan, before the note: without them the required result fails, and
        # git_flow.py evidence finds nothing.
        plan = jobs(WORKFLOWS["tests.yml"])["plan"]
        check = plan.index("github.event_name == 'pull_request' && github.base_ref == 'main'\n")
        self.assertLess(check, plan.index("title=Tested tree"))
        self.assertIn("SOURCE: ${{ github.event.pull_request.head.repo.full_name }}:${{ github.head_ref }}\n", plan)
        script = re.search(r"run: \|\n((?: {10}.*\n)+)", plan[check:])[1]
        for source, accepted in (("o/r:develop", True), ("o/r:fix", False), ("fork/r:develop", False), (":develop", False)):
            with self.subTest(source):
                ended = subprocess.run(["bash", "-e", "-c", script], env={"SOURCE": source, "GITHUB_REPOSITORY": "o/r"},
                                       capture_output=True, check=False)
                self.assertEqual(ended.returncode == 0, accepted)
        result = jobs(WORKFLOWS["tests.yml"])["result"]
        self.assertIn("PLAN: ${{ needs.plan.result }}\n", result)
        self.assertIn('test "$PLAN" = success\n', result)


if __name__ == "__main__":
    unittest.main()

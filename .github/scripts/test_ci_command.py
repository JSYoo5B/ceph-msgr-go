import json
import os
import re
import subprocess
import tempfile
import unittest
from unittest import mock

import ci_command as ci
from test_tests import MALFORMED, registry, registry_page

OLD, NEW = "a" * 40, "b" * 40
DEFAULT = ci.tests.DEFAULT
COMMIT = ci.CALLED + "Commit "


class GitHub:
    """The part of the API that the script uses. Commands go to pull request 7."""

    def __init__(self, sha=OLD):
        self.sha, self.repository, self.pull_state = sha, "o/r", "open"
        self.comments, self.reactions, self.statuses, self.jobs, self.runs = [], {}, [], {}, []
        self.cancelled = []
        self.others = {}  # number: (head, comments) of more open pull requests
        self.newest_first = True

    def comment(self, body, association="OWNER", user="User"):
        self.comments.append({"id": len(self.comments) + 1, "body": body, "author_association": association,
                              "user": {"type": user}, "reactions": {"confused": 0, "eyes": 0},
                              "created_at": "1", "updated_at": "1", "lastEditedAt": None})
        return self.comments[-1]

    def edit(self, comment, body):
        comment.update(body=body, updated_at="2", lastEditedAt="2")

    def react(self, comment, content, login=ci.BOT):
        self.reactions.setdefault(comment["id"], []).append({"user": {"login": login}, "content": content})
        comment["reactions"][content] += 1

    def __call__(self, path, method="GET", **fields):
        path, _, query = path.partition("?")
        parts = path.split("/")
        if method == "GET":
            if path == "pulls":
                if "head=" in query and not query.endswith("&head=o%3Atopic%2F%231"):
                    return []
                heads = {7: self.sha, **{number: head for number, (head, _) in self.others.items()}}
                return [{"number": number, "head": {"sha": heads[number]}}
                        for number in sorted(heads, reverse=self.newest_first)]
            if parts[0] == "pulls" and int(parts[1]) in self.others:
                return {"head": {"sha": self.others[int(parts[1])][0]}}
            if parts[0] == "issues" and parts[1].isdigit() and int(parts[1]) in self.others:
                return self.others[int(parts[1])][1]
            if parts[0] == "pulls":
                return {"state": self.pull_state, "head": {"sha": self.sha, "repo": {"full_name": self.repository}}}
            if path == "issues/7/comments":
                return list(self.comments)
            if path.endswith("/reactions"):
                return [given for given in self.reactions.get(int(parts[2]), []) if query == "content=" + given["content"]]
            if path.endswith("/statuses"):
                return [status for status in reversed(self.statuses) if status["sha"] == parts[1]]
            if path.endswith("/runs"):
                return {"workflow_runs": self.runs}
        elif parts[0] == "statuses":
            return self.statuses.append({"sha": parts[1], "creator": {"login": ci.BOT}, **fields})
        elif path == "issues/7/comments":
            return self.comment(fields["body"], "NONE", "Bot") and None
        elif path.endswith("/reactions"):
            return self.react(self.comments[int(parts[2]) - 1], fields["content"])
        elif path.endswith("/cancel"):
            return self.cancelled.append(int(parts[2]))
        raise AssertionError((method, path))

    def jobs_of(self, run):
        return self.jobs.get(run, [])

    def state(self, context=ci.GATE, sha=None):
        return next((status["state"] for status in reversed(self.statuses)
                     if status["context"] == context and status["sha"] == (sha or self.sha)), None)


class Case(unittest.TestCase):
    def setUp(self):
        self.github, self.outputs, self.events, self.planned = GitHub(), {}, {}, {}
        for patch in (mock.patch.object(ci, "api", self.github),
                      mock.patch.object(ci, "last_edit", lambda comment: comment["lastEditedAt"]),
                      mock.patch.object(ci, "checked_out", lambda directory: self.github.sha),
                      mock.patch.object(ci, "all_jobs", lambda run: self.github.jobs_of(int(run))),
                      mock.patch.object(ci.tests, "write_output", self.outputs.__setitem__),
                      mock.patch.object(ci.tests, "save", lambda groups, path: self.outputs.__setitem__("plan", ci.tests.jobs_of(groups))),
                      mock.patch.dict(os.environ, {"GITHUB_SERVER_URL": "https://g", "GITHUB_REPOSITORY": "o/r", "GITHUB_RUN_ID": "0"}),
                      mock.patch("builtins.print")):
            patch.start()
            self.addCleanup(patch.stop)

    def say(self, body, association="OWNER", waits=False):
        """Post a comment, and start its tests unless earlier ones hold the queue.
        Returns the statuses that its run will report."""
        self.outputs.clear()
        self.run_id = int(os.environ["GITHUB_RUN_ID"]) + 1  # every comment starts a run
        os.environ["GITHUB_RUN_ID"] = str(self.run_id)
        self.events[self.run_id] = {"comment": self.github.comment(body, association), "issue": {"number": 7}}
        ci.accept(self.events[self.run_id], ci.tests.ROOT)
        if waits or self.outputs.get("accepted") != "true":
            return []
        return self.turn(self.run_id)

    def turn(self, run):
        """The queue reaches this run."""
        with mock.patch.dict(os.environ, {"GITHUB_RUN_ID": str(run)}):
            ci.start(self.events[run], ci.tests.ROOT, "plan.json")
        self.planned[run] = json.loads(self.outputs["statuses"])
        self.github.jobs[run] = [{"name": COMMIT + self.outputs["sha"], "conclusion": None}]
        return list(self.planned[run])

    def finish(self, results, sha=None, run=None, status=ci.REQUIRE):
        """End a run, the last one by default. The jobs of each item had these
        conclusions, the last one for all that remain; "missing" is not listed."""
        run = run or self.run_id
        statuses, jobs = {}, []
        for item, conclusions in results.items():
            titles = self.planned.get(run, {}).get(status + item) or [item + " / mon (secure)"]
            statuses[status + item] = titles
            conclusions = (conclusions or ["missing"]) + (conclusions or ["missing"])[-1:] * len(titles)
            jobs += [{"name": ci.CALLED + title, "conclusion": conclusion}
                     for title, conclusion in zip(titles, conclusions, strict=False) if conclusion != "missing"]
        self.github.jobs[run] = jobs
        with mock.patch.dict(os.environ, {"GITHUB_RUN_ID": str(run)}):
            ci.finish(7, sha or self.github.sha, statuses)

    def push(self, sha=NEW):
        self.github.sha = sha
        ci.publish_gate(7)


def started(job, action, body, before=None, pull_request=True):
    """Whether this job of ci-command.yml runs for an event of a comment."""
    workflow = (ci.tests.ROOT / ".github/workflows/ci-command.yml").read_text(encoding="utf-8")
    condition = re.search(r"^  %s:\n    name: .*\n    if: >-\n((?:      .*\n)+)" % job, workflow, re.MULTILINE)[1]
    values = {"event_name": "issue_comment", "event.action": action, "event.comment.body": body,
              "event.changes.body.from": before or "", "event.issue.pull_request": pull_request}
    condition = re.sub(r"github\.([\w.]+)", r"values['\1']", " ".join(condition.split())).replace("&&", "and").replace("||", "or")
    return bool(eval(condition, {"values": values, "contains": lambda text, part: part in text}))


class Parse(unittest.TestCase):
    def test_words_and_releases_make_items(self):
        self.assertEqual(ci.parse("text\n/ci run rgw TestA* on 20.2.6 20.2.4\n"), [("run", [
            "rgw on 20.2.6", "rgw on 20.2.4", "TestA* on 20.2.6", "TestA* on 20.2.4"])])
        self.assertEqual(ci.parse("/ci require rgw on all"), [("require", ["rgw on " + r for r in ci.tests.RELEASES])])
        self.assertEqual(ci.parse("/ci retry"), [("retry", [])])

    def test_other_text_is_no_command(self):
        self.assertEqual(ci.parse("we use /ci run rgw here\n`/ci run rgw`\n/cirun"), [])

    def test_examples_are_no_commands(self):
        for body in ("```\n/ci drop rgw\n```", "```sh\n/ci drop rgw\n```", "~~~\n/ci drop rgw\n~~~", "- so:\n  ```\n/ci drop rgw\n  ```",
                     "    /ci drop rgw", "\t/ci drop rgw", " /ci drop rgw", "> /ci drop rgw"):
            with self.subTest(body):
                self.assertEqual(ci.parse(body), [])
                self.assertEqual(ci.parse(body + "\n\n/ci run rgw on 20.2.4"), [("run", ["rgw on 20.2.4"])])

    def test_only_its_own_kind_of_fence_ends_an_example(self):
        for inside in ("~~~", "``", "```", "````sh"):
            with self.subTest(inside):
                self.assertEqual(ci.command_lines("````\n%s\n/ci drop rgw\n`````\n/ci retry" % inside), ["/ci retry"])
        self.assertEqual(ci.command_lines("```\n/ci drop rgw\n\n/ci retry"), [], "GitHub shows the rest as code")
        self.assertEqual(ci.command_lines("```a``` is code\n/ci retry\r\n/ci run rgw\r\n"), ["/ci retry", "/ci run rgw"])

    def test_incomplete_commands_are_refused(self):
        for body in ("/ci", "/ci test rgw", "/ci run", "/ci run rgw on", "/ci retry on 20.2.4", "/ci drop"):
            with self.subTest(body), self.assertRaises(ValueError):
                ci.parse(body)


class Planned(Case):
    """The jobs of a comment, with the tests of this repository."""

    ALL = "/ci require all on all"
    SOAK = "/ci require TestCephOSDSoak* on 20.2.6 20.2.4"

    def setUp(self):
        super().setUp()
        self.found = ci.tests.find_cases()
        self.enterContext(mock.patch.object(ci.tests, "find_cases", return_value=self.found))

    def check(self, statuses):
        """Every item has its own jobs, with the cases of its selection and no other."""
        jobs = self.outputs["plan"]
        self.assertEqual([job["artifact"] for job in ci.tests.jobs_of(json.loads(self.outputs["groups"]))], [job["artifact"] for job in jobs])
        titles = json.loads(self.outputs["statuses"])
        for group in json.loads(self.outputs["groups"]):
            self.assertLessEqual(len(group["jobs"]), ci.tests.MATRIX)
        self.assertEqual(len({job["artifact"] for job in jobs}), len(jobs))
        self.assertEqual(sorted(title for own in titles.values() for title in own), sorted(job["title"] for job in jobs))
        self.assertEqual(set(titles), set(statuses))
        for status, own in titles.items():
            word, release = status.removeprefix(ci.REQUIRE).split(" on ")
            chosen = [job for job in jobs if job["title"] in own]
            self.assertEqual({job["release"] for job in chosen}, {release})
            self.assertEqual(sorted(name for job in chosen for name in job["cases"]), sorted(ci.tests.select([word], *self.found, release)), status)
        return {job["name"] for job in jobs}

    def test_a_comment_of_any_size_keeps_its_short_jobs(self):
        statuses = self.say(self.ALL + "\n" + self.SOAK)
        self.assertEqual(len(statuses), len(ci.tests.RELEASES) + 2)
        self.assertGreater(len(ci.tests.jobs_of(json.loads(self.outputs["groups"]))), ci.tests.MATRIX)
        self.assertIn("osd suites aes (crc)", self.check(statuses))
        self.finish({status.removeprefix(ci.REQUIRE): ["success"] for status in statuses})
        self.assertEqual(self.github.state(), "success")

    def test_a_retry_of_any_size_keeps_its_short_jobs(self):
        self.say(self.ALL)
        self.say(self.SOAK)
        self.push()
        self.assertIn("osd suites aes (crc)", self.check(self.say("/ci retry")))

    def test_the_outputs_of_a_large_retry_fit(self):
        self.say(self.ALL)
        self.say("/ci require osd on 20.2.6 20.2.4\n/ci require rbd")
        self.push()
        self.check(self.say("/ci retry"))
        size = sum(len(self.outputs[name].encode("utf-16-le")) for name in ("groups", "statuses", "sha"))
        self.assertLess(size, ci.tests.OUTPUTS // 2)  # room for the areas that some releases do not run yet
        self.assertLess(len(self.outputs["statuses"].encode()), ci.tests.ARGUMENT)

    def test_a_comment_that_no_run_can_hold_is_refused(self):
        names = sorted({case.test for case in self.found[0].values() if not case.manual and case.runs_on(ci.tests.DEFAULT)}, key=lambda name: (len(name), name))
        words = names[:ci.tests.MATRIX + 1]
        self.assertEqual(len(self.say("/ci require " + " ".join(words[:-1]))), ci.tests.MATRIX)
        for limit, value, body in (("MATRIX", ci.tests.MATRIX, "/ci require " + " ".join(words)), ("OUTPUTS", 1000, self.ALL), ("ARGUMENT", 1000, self.ALL)):
            with self.subTest(limit), mock.patch.object(ci.tests, limit, value):
                before = self.github.state()
                self.assertEqual(self.say(body), [])
                self.assertIn("`/ci` refused: ", self.github.comments[-1]["body"])
                self.assertEqual(self.github.state(), before)

    def test_overlapping_patterns_keep_their_own_jobs(self):
        self.say("/ci require TestCephOSD*Integration")
        self.say("/ci require TestCephOSD??Integration")
        self.push()
        self.check(self.say("/ci retry"))

    def test_all_fits_when_every_release_runs_every_area(self):
        with mock.patch.object(ci.tests, "RELEASES", dict.fromkeys(ci.tests.RELEASES, ci.tests.AREAS)):
            self.check(self.say("/ci require all on 20.2.6 20.2.4 21.2.2 19.2.8"))


class Gate(Case):
    def test_nothing_required_passes(self):
        self.push()
        self.assertEqual(self.github.state(), "success")

    def test_run_is_only_information(self):
        self.assertEqual(self.say("/ci run rgw"), ["ci run: rgw on " + DEFAULT])
        self.finish({"rgw on " + DEFAULT: ["failure"]}, status=ci.RUN)
        self.assertEqual(self.github.state("ci run: rgw on " + DEFAULT), "failure")
        self.assertEqual(self.github.state(), "success")

    def test_run_does_not_replace_a_required_result(self):
        self.say("/ci require rgw")
        self.finish({"rgw on " + DEFAULT: ["failure"] * 7})
        self.say("/ci run rgw")
        self.assertEqual(self.github.state(), "failure")
        self.finish({"rgw on " + DEFAULT: ["success"] * 7}, status=ci.RUN)
        self.assertEqual(self.github.state(), "failure")

    def test_one_comment_that_runs_and_requires_an_item_runs_it_once(self):
        for body in ("/ci run rgw\n/ci require rgw", "/ci require rgw\n/ci run rgw"):
            with self.subTest(body):
                self.assertEqual(self.say(body), ["ci require: rgw on " + DEFAULT])

    def test_the_last_required_run_decides_whichever_ends_last(self):
        item = "rgw on " + DEFAULT
        for first, last in (("success", "failure"), ("failure", "success")):
            for order in ((0, 1), (1, 0)):
                with self.subTest(first=first, last=last, order=order):
                    self.github = GitHub()
                    with mock.patch.object(ci, "api", self.github), mock.patch.object(ci, "all_jobs", self.github.jobs_of):
                        self.say("/ci require rgw")
                        older = self.run_id
                        self.say("/ci retry rgw")
                        runs = ((older, first), (self.run_id, last))
                        self.finish({item: [runs[order[0]][1]]}, run=runs[order[0]][0])
                        if order[0] == 0:
                            self.assertEqual(self.github.state(), "pending", "the retry is still running")
                        self.finish({item: [runs[order[1]][1]]}, run=runs[order[1]][0])
                        self.assertEqual(self.github.state(), last)
                        self.assertEqual(self.github.state(ci.REQUIRE + item), last)

    def test_a_late_result_that_was_already_being_written_does_not_count(self):
        self.say("/ci require rgw")
        late = {"sha": OLD, "context": "ci require: rgw on " + DEFAULT, "creator": {"login": ci.BOT}, "state": "success",
                "target_url": ci.run_url()}
        self.say("/ci retry rgw")
        self.github.statuses.append(late)
        ci.publish_gate(7)
        self.assertEqual(self.github.state(), "pending")

    def test_only_success_of_every_job_opens_the_gate(self):
        for conclusions in (["success", "failure"], ["success", "cancelled"], ["success", "skipped"], ["success", None], ["success", "missing"], []):
            with self.subTest(conclusions):
                self.github = GitHub()
                with mock.patch.object(ci, "api", self.github), mock.patch.object(ci, "all_jobs", self.github.jobs_of):
                    self.say("/ci require rbd on 20.2.4")
                    self.assertEqual(self.github.state(), "pending")
                    self.finish({"rbd on 20.2.4": conclusions})
                    self.assertEqual(self.github.state(), "failure")
                    self.finish({"rbd on 20.2.4": ["success", "success"]})
                    self.assertEqual(self.github.state(), "success")

    def test_a_push_keeps_the_requirement_and_drops_the_result(self):
        self.say("/ci require rgw")
        self.finish({"rgw on " + DEFAULT: ["success"]})
        self.push()
        self.assertEqual(self.github.state(), "pending")
        self.finish({"rgw on " + DEFAULT: ["success"]}, sha=OLD)
        self.assertEqual(self.github.state(), "pending", "a late result of the earlier commit")
        self.assertEqual(self.say("/ci retry"), ["ci require: rgw on " + DEFAULT])
        self.finish({"rgw on " + DEFAULT: ["success"]})
        self.assertEqual(self.github.state(), "success")

    def test_pull_requests_with_the_same_head_share_what_they_require(self):
        # A commit has one status of a name, whichever pull request it is for.
        item, other = "rgw on " + DEFAULT, "rbd on " + DEFAULT
        wants = {"id": 0, "body": "/ci require rbd", "author_association": "OWNER", "user": {"type": "User"},
                 "reactions": {"confused": 0, "eyes": 0}, "created_at": "1", "updated_at": "1"}
        for newest_first in (True, False):
            for same_head in (True, False):
                with self.subTest(newest_first=newest_first, same_head=same_head):
                    self.github = GitHub()
                    self.github.newest_first = newest_first
                    self.github.others = {8: (OLD, []), 9: (OLD if same_head else NEW, [wants])}
                    with mock.patch.object(ci, "api", self.github), mock.patch.object(ci, "all_jobs", self.github.jobs_of):
                        self.say("/ci require rgw")
                        ci.main(["push", "--head", "o:topic/#1"])
                        self.assertEqual(self.github.state(), "pending", "after a push")
                        ci.publish_gate(8)
                        self.assertEqual(self.github.state(), "pending", "after an event of the one that requires nothing")
                        self.finish({item: ["success"]})
                        self.assertEqual(self.github.state(), "pending" if same_head else "success")
                        self.say("/ci drop rgw")
                        self.assertEqual(self.github.state(), "pending" if same_head else "success")
                        self.finish({other: ["success"]})
                        self.assertEqual(self.github.state(), "success")

    def test_items_are_retried_and_dropped_one_by_one(self):
        self.say("/ci require rgw rbd")
        self.finish({"rgw on " + DEFAULT: ["success"], "rbd on " + DEFAULT: ["failure"]})
        self.assertEqual(self.github.state(), "failure")
        self.assertEqual(self.say("/ci retry"), ["ci require: rbd on " + DEFAULT])
        self.say("/ci drop rbd")
        self.assertEqual(self.github.state(), "success")

    def test_a_failed_evaluation_closes_the_gate(self):
        # The comment that dropped a failed item was deleted, so the success is
        # outdated. Whichever read fails, also when the gate is looked at again,
        # it must not stay.
        item = "rgw on " + DEFAULT
        self.say("/ci require rgw rbd")
        self.say("/ci drop rbd")
        self.finish({item: ["failure"]})
        self.say("/ci drop rgw")
        self.github.comments = [comment for comment in self.github.comments if comment["body"] != "/ci drop rgw"]
        before, reads = list(self.github.statuses), []

        def failing(number):
            def api(path, method="GET", **fields):
                if method == "GET":
                    reads.append(path)
                    if len(reads) == number:
                        raise subprocess.CalledProcessError(1, "gh")
                return self.github(path, method, **fields)
            return api

        with mock.patch.object(ci, "api", failing(None)):
            ci.main(["gate", "--pull", "7"])
        paths = list(reads)
        for kind in ("comments?", "reactions?", "statuses?", "pulls?"):
            self.assertTrue([path for path in paths if kind in path], kind)
        for number, path in enumerate(paths[1:], 2):  # the first one is the head
            with self.subTest(number=number, path=path):
                self.github.statuses, reads[:] = list(before), []
                self.assertEqual(self.github.state(), "success")
                with mock.patch.object(ci, "api", failing(number)), self.assertRaises(subprocess.CalledProcessError):
                    ci.main(["gate", "--pull", "7"])
                self.assertEqual(self.github.state(), "error")
                ci.main(["gate", "--pull", "7"])
                self.assertEqual(self.github.state(), "failure")
                self.assertEqual(self.github.state(ci.REQUIRE + item), "failure")


class Queue(Case):
    """Commands of one pull request run one after another."""

    def test_a_waiting_command_runs_on_the_commit_of_its_turn(self):
        osd, mds = "osd on " + DEFAULT, "mds on " + DEFAULT
        self.say("/ci require osd")
        first = self.run_id
        self.say("/ci require mds", waits=True)
        second = self.run_id
        self.github.jobs[second] = [{"name": "Accept", "conclusion": "success"}]
        self.github.runs = [{"id": run, "display_title": "#7", "html_url": ""} for run in (first, second)]
        self.github.sha = NEW
        ci.main(["push", "--head", "o:topic/#1"])
        self.assertEqual(set(self.github.cancelled), {first}, "only the one that tests the earlier commit")
        self.assertEqual(self.github.state(), "pending")
        self.finish({osd: ["success", "cancelled"]}, sha=OLD, run=first)  # its Report still runs
        self.assertEqual(self.github.state(), "pending")
        self.assertEqual(self.turn(second), [ci.REQUIRE + mds])
        self.assertEqual(self.outputs["sha"], NEW)
        self.finish({mds: ["success"]}, run=second)
        self.assertEqual(self.github.state(), "pending", "osd has no result on the new commit")
        self.assertEqual(self.say("/ci retry"), [ci.REQUIRE + osd])
        self.finish({osd: ["success"]})
        self.assertEqual(self.github.state(), "success")

    def test_a_waiting_command_already_closes_the_gate(self):
        self.say("/ci require rgw")
        self.finish({"rgw on " + DEFAULT: ["success"]})
        self.say("/ci require rgw", waits=True)
        self.assertEqual(self.github.state(), "pending", "asked for again")

    def test_a_waiting_retry_runs_what_has_not_passed_by_then(self):
        rgw, rbd = "rgw on " + DEFAULT, "rbd on " + DEFAULT
        self.say("/ci require rgw rbd")
        first = self.run_id
        self.say("/ci retry", waits=True)
        second = self.run_id
        self.finish({rgw: ["success"], rbd: ["failure"]}, run=first)
        self.assertEqual(self.github.state(ci.REQUIRE + rgw), "success", "the waiting retry does not discard it")
        self.assertEqual(self.turn(second), [ci.REQUIRE + rbd])

    def test_a_retry_with_nothing_left_runs_nothing(self):
        self.say("/ci require rgw")
        first = self.run_id
        self.say("/ci retry", waits=True)
        self.finish({"rgw on " + DEFAULT: ["success"]}, run=first)
        self.assertEqual(self.turn(self.run_id), [])
        self.assertEqual((self.outputs["groups"], self.github.state()), ("[]", "success"))

    def test_a_command_whose_tests_are_gone_says_so_and_keeps_the_gate_closed(self):
        self.say("/ci require rgw", waits=True)
        with mock.patch.object(ci.tests, "select", side_effect=ValueError("no test matches 'rgw'")), self.assertRaises(SystemExit):
            self.turn(self.run_id)
        self.assertIn("`/ci require rgw` did not start on %s: no test matches" % OLD, self.github.comments[-1]["body"])
        self.assertEqual(self.github.state(), "failure")
        self.assertEqual(self.github.comments[0]["reactions"]["confused"], 0)
        self.assertNotIn("groups", self.outputs)


class Changed(Case):
    """Commands are deleted, not edited."""

    def test_deleting_a_drop_restores_the_requirement(self):
        self.say("/ci require rgw")
        self.finish({"rgw on " + DEFAULT: ["failure"]})
        self.say("/ci drop rgw")
        self.assertEqual(self.github.state(), "success")
        del self.github.comments[-1]
        ci.main(["gate", "--pull", "7"])
        self.assertEqual(self.github.state(), "failure")

    def test_an_edited_command_closes_the_gate_until_it_is_deleted(self):
        self.say("/ci require rgw")
        self.finish({"rgw on " + DEFAULT: ["failure"]})
        self.say("/ci run rbd")
        for body in ("/ci drop rgw", "/ci drop rgw\n/ci run typo", "/ci run rbd on 20.2.4", "/ci typo", "never mind"):
            with self.subTest(body):
                self.github.edit(self.github.comments[1], body)
                ci.main(["gate", "--pull", "7"])
                self.assertEqual(self.github.state(), "failure")
                self.assertIn("delete it and write a new one", self.github.statuses[-1]["description"])
                self.assertEqual(ci.required_by(7), (["rgw on " + DEFAULT], True))
        self.finish({"rgw on " + DEFAULT: ["success"]}, run=1)
        self.assertEqual(self.github.state(), "failure")
        # Its last text was no command, and deleting it must still open the gate.
        self.assertTrue(started("edit", "deleted", self.github.comments.pop(1)["body"]))
        ci.main(["gate", "--pull", "7"])
        self.assertEqual(self.github.state(), "success")

    def test_the_workflow_starts_for_every_comment_that_can_change_the_gate(self):
        for job, action, body, before, expected in (
                ("accept", "created", "/ci run osd", None, True), ("accept", "created", "text\n/ci run osd", None, True),
                ("accept", "created", "text", None, False), ("accept", "edited", "/ci run osd", "text", False),
                ("edit", "created", "/ci run osd", None, False), ("edit", "edited", "text", "other text", False),
                ("edit", "edited", "/ci run osd", "text", True), ("edit", "edited", "text", "/ci run osd", True),
                ("edit", "deleted", "/ci run osd", None, True), ("edit", "deleted", "text", None, True)):
            with self.subTest(job=job, action=action, body=body):
                self.assertEqual(started(job, action, body, before), expected)
                self.assertFalse(started(job, action, body, before, pull_request=None))
        self.assertEqual(ci.command_lines("/ci\trun osd"), [], "the workflow does not start for it")

    def test_a_command_that_an_edit_adds_closes_the_gate(self):
        self.say("some text")
        self.github.edit(self.github.comments[0], "other text")
        ci.main(["gate", "--pull", "7"])
        self.assertEqual(self.github.state(), "success")
        self.github.edit(self.github.comments[0], "/ci require rgw")
        ci.main(["gate", "--pull", "7"])
        self.assertEqual(self.github.state(), "failure")

    def test_an_edit_does_not_revive_a_refused_command(self):
        self.say("/ci require rgw")
        self.say("/ci drop typo")
        self.github.edit(self.github.comments[1], "/ci drop rgw")
        self.assertEqual(ci.required_by(7), (["rgw on " + DEFAULT], False))

    def test_a_hidden_command_still_counts(self):
        self.say("/ci require rgw")
        self.say("/ci drop rgw")
        for comment in self.github.comments:
            comment["updated_at"] = "2"
        self.assertEqual(ci.required_by(7), ([], False))


class Refusal(Case):
    def refused(self, body, reason, **options):
        self.assertEqual(self.say(body, **options), [])
        self.assertIn(reason, self.github.comments[-1]["body"])
        self.assertEqual(ci.required_by(7), ([], False))

    def test_a_command_is_taken_whole_or_not_at_all(self):
        self.refused("/ci require rgw\n/ci require TestNothing*", "no test matches")
        self.refused("/ci require rbd on 20.2.4 18.2.6", "the tests run on Ceph 20.2.6, 20.2.4, 21.2.2, 19.2.8, 18.2.7, 17.2.8 and later patches of these releases, not on '18.2.6'")

    def test_only_a_later_published_patch_is_taken(self):
        with registry("18.2.6", "19.2.7", "19.2.9", "20.2.3"):
            for release in ("18.2.6", "19.2.7", "20.2.3", "21.2.0", "19.2", "v19.2.9"):
                with self.subTest(release):
                    self.refused("/ci require rgw on 19.2.9 " + release, "and later patches of these releases, not on '%s'" % release)
            self.refused("/ci require rgw on 19.2.9 19.2.10", "the Ceph registry has no 19.2.10")
            self.refused("/ci require TestCephRBDMigrationIntegration on 19.2.9", "needs a later release than 19.2.9 for TestCephRBDMigrationIntegration")
            self.assertEqual(self.say("/ci require rgw on 19.2.9"), ["ci require: rgw on 19.2.9"])
            self.assertEqual({job["release"] for job in self.outputs["plan"]}, {"19.2.9"})
            self.finish({"rgw on 19.2.9": ["failure"]})
            self.assertEqual(self.github.state(), "failure")
            self.assertEqual(self.say("/ci retry"), ["ci require: rgw on 19.2.9"])

    def test_without_the_registry_the_pinned_patches_still_run(self):
        with registry(error="timed out"):
            self.refused("/ci require rgw on 19.2.9", "the Ceph registry could not be read (timed out)")
            self.assertEqual(self.say("/ci require rbd on all"), ["ci require: rbd on " + release for release in ci.tests.RELEASES])

    def test_a_malformed_registry_page_is_answered(self):
        for page in MALFORMED:
            with self.subTest(page), registry_page(page):
                self.refused("/ci require rgw on 19.2.9", "the Ceph registry could not be read")
                self.assertEqual(self.github.state(), "success")

    def test_a_registry_that_fails_later_starts_nothing_and_blocks(self):
        with registry("19.2.9"):
            self.say("/ci require rgw on 19.2.9", waits=True)
        with registry(error="timed out"), self.assertRaisesRegex(SystemExit, "could not be read"):
            self.turn(self.run_id)
        self.assertEqual(self.github.state("ci require: rgw on 19.2.9"), "error")
        self.assertEqual(self.github.state(), "failure")
        with registry(error="timed out"):
            self.say("/ci drop rgw on 19.2.9")
        self.assertEqual(self.github.state(), "success")

    def test_a_test_that_the_release_cannot_run_is_refused(self):
        # Without its C++ client it skips, and the suites that run it pass.
        self.refused("/ci require TestCephOSDSparseReadIntegration on all", "TestCephOSDSparseReadIntegration has no test that runs on 20.2.4")
        self.assertTrue(self.say("/ci require TestCephOSDSparseReadIntegration"))

    def test_an_area_that_the_release_does_not_run_is_refused(self):
        self.enterContext(mock.patch.dict(ci.tests.RELEASES, {"18.2.7": ("mon", "mgr", "mds", "rbd")}))
        self.enterContext(mock.patch.object(ci.tests, "find_cases", return_value=ci.tests.find_cases()))
        for body in ("/ci require osd on 18.2.7", "/ci run osd on 18.2.7", "/ci require rbd osd on 18.2.7",
                     "/ci require rbd on 18.2.7\n/ci run osd on all"):
            with self.subTest(body):
                self.refused(body, "osd needs osd, and 18.2.7 runs only mon, mgr, mds, rbd")
        self.refused("/ci require TestCephOSDIOIntegration on 18.2.7", "18.2.7 runs only mon, mgr, mds, rbd")
        self.refused("/ci require TestCeph*DWrit*eIntegration on 18.2.7", "needs osd, and 18.2.7 runs only mon, mgr, mds, rbd")
        self.assertEqual(self.say("/ci require osd on 20.2.6 21.2.2"), ["ci require: osd on 20.2.6", "ci require: osd on 21.2.2"])

    def test_a_selection_that_reef_does_not_run_is_refused_also_on_all(self):
        self.enterContext(mock.patch.dict(ci.tests.RELEASES, {"18.2.7": ("mon", "mgr", "mds", "rbd")}))
        self.enterContext(mock.patch.object(ci.tests, "find_cases", return_value=ci.tests.find_cases()))
        for body in ("/ci require rgw on 18.2.7", "/ci run rgw on all", "/ci require rbd rgw on all", "/ci require rbd on all\n/ci run rgw on 18.2.7"):
            with self.subTest(body):
                self.refused(body, "rgw needs rgw, and 18.2.7 runs only mon, mgr, mds, rbd")
        for body in ("/ci run smoke on 18.2.7", "/ci require smoke on all"):
            with self.subTest(body), mock.patch.dict(ci.tests.RELEASES, {"18.2.7": ("rbd",)}):  # without a smoke test
                self.refused(body, "smoke has no test that runs on 18.2.7")
        self.refused("/ci require TestCephRBDCloneIntegration on 18.2.7", "needs a later release than 18.2.7 for TestCephRBDCloneIntegration")
        self.assertEqual(self.say("/ci require rbd mon on 18.2.7"), ["ci require: rbd on 18.2.7", "ci require: mon on 18.2.7"])
        self.assertEqual(self.say("/ci require mds rbd on 18.2.7"), ["ci require: mds on 18.2.7", "ci require: rbd on 18.2.7"])

    def test_quincy_takes_the_tests_of_its_areas_and_no_others(self):
        self.enterContext(mock.patch.object(ci.tests, "find_cases", return_value=ci.tests.find_cases()))
        self.refused("/ci require rgw on 17.2.8", "rgw has no test that runs on 17.2.8")
        self.refused("/ci require TestCephFullFSMapIntegration on 17.2.8", "needs a later release than 17.2.8 for TestCephFullFSMapIntegration")
        self.refused("/ci require TestCephMDSStandbyCommandIntegration on 17.2.8", "needs a later release than 17.2.8 for TestCephMDSStandbyCommandIntegration")
        self.refused("/ci require TestCephRBDCloneIntegration on 17.2.8", "needs a later release than 17.2.8 for TestCephRBDCloneIntegration")
        self.assertEqual(self.say("/ci require mon osd on 17.2.8"), ["ci require: mon on 17.2.8", "ci require: osd on 17.2.8"])
        self.assertEqual(self.say("/ci require mds rbd on 17.2.8"), ["ci require: mds on 17.2.8", "ci require: rbd on 17.2.8"])
        self.assertEqual(self.say("/ci require smoke on all"), ["ci require: smoke on " + release for release in ci.tests.RELEASES])

    def test_a_test_that_starts_with_a_later_release_is_refused(self):
        self.enterContext(mock.patch.object(ci.tests, "find_cases", return_value=ci.tests.find_cases()))
        for test in ("TestCephRBDGroupSnapshotIntegration", "TestCephRBDMigrationIntegration", "TestCephMgrDaemonControlIntegration"):
            for body in ("/ci require %s on 19.2.8", "/ci run %s on all", "/ci require rbd %s on 19.2.8", "/ci require rgw on 19.2.8\n/ci run %s on 20.2.6 19.2.8"):
                with self.subTest(body % test):
                    self.refused(body % test, test + " needs a later release than 19.2.8")
        self.refused("/ci require TestCephRBD* on 19.2.8", "needs a later release than 19.2.8 for TestCephRBDGroupSnapshotIntegration, TestCephRBDMigration")
        self.assertEqual(self.say("/ci require mon osd on 19.2.8"), ["ci require: mon on 19.2.8", "ci require: osd on 19.2.8"])

    def test_unknown_people_and_forks_get_no_run(self):
        self.refused("/ci require rgw", "only collaborators", association="CONTRIBUTOR")
        self.github.pull_state = "closed"
        self.refused("/ci require rgw", "closed")
        self.github.pull_state = "open"
        self.github.repository = "fork/r"
        self.refused("/ci require rgw", "fork")

    def test_a_drop_is_taken_whole_or_not_at_all(self):
        self.say("/ci require osd")
        self.finish({"osd on " + DEFAULT: ["failure"]})
        for body, reason in {"/ci drop osd typo": "nothing to retry or drop", "/ci drop osd\n/ci drop typo": "nothing to retry or drop",
                             "/ci drop osd on all": "nothing to retry or drop", "/ci drop osd\n/ci drop osd": "nothing to retry or drop",
                             "/ci drop osd\n/ci run typo": "no test matches", "/ci drop osd\n/ci run rgw on 17.2.7": "not on '17.2.7'",
                             "/ci drop osd\n/ci run TestCephOSDSparseReadIntegration on 20.2.4": "has no test that runs on 20.2.4"}.items():
            with self.subTest(body):
                self.github.comment(body)  # nobody has looked at it yet
                self.assertEqual(ci.required_by(7), (["osd on " + DEFAULT], False))
                del self.github.comments[-1]
                self.assertEqual(self.say(body), [])
                self.assertIn(reason, self.github.comments[-1]["body"])
                self.assertEqual((ci.required_by(7), self.github.state()), ((["osd on " + DEFAULT], False), "failure"))

    def test_an_example_of_a_drop_drops_nothing(self):
        self.say("/ci require osd")
        self.finish({"osd on " + DEFAULT: ["failure"]})
        for body in ("```\n/ci drop osd\n```", "    /ci drop osd", "> /ci drop osd"):
            self.assertEqual(self.say(body), [])
            ci.publish_gate(7)
            self.assertEqual((ci.required_by(7), self.github.state()), ((["osd on " + DEFAULT], False), "failure"))

    def test_a_requirement_whose_test_is_gone_can_be_dropped(self):
        self.github.comment("/ci require TestCephDeletedIntegration")
        ci.publish_gate(7)
        self.assertEqual(self.github.state(), "pending")
        self.say("/ci drop TestCephDeletedIntegration")
        self.assertEqual((ci.required_by(7), self.github.state()), (([], False), "success"))

    def test_retry_needs_a_requirement(self):
        self.refused("/ci retry rgw", "not required")

    def test_nobody_else_can_mark_a_command_as_refused(self):
        self.say("/ci require rgw")
        self.github.react(self.github.comments[0], "confused", login="someone")
        self.assertEqual(ci.required_by(7), (["rgw on " + DEFAULT], False))

    def test_nobody_else_can_accept_a_drop(self):
        self.say("/ci require rgw")
        self.github.react(self.github.comment("/ci drop rgw\n/ci run typo"), "eyes", login="someone")
        self.assertEqual(ci.required_by(7), (["rgw on " + DEFAULT], False))

    def test_a_comment_without_a_command_changes_nothing(self):
        self.assertEqual(self.say("what does /ci do?"), [])
        self.assertEqual((len(self.github.comments), self.github.statuses), (1, []))


class Superseded(Case):
    def test_only_runs_of_earlier_commits_of_this_pull_request_are_cancelled(self):
        def run(number, title, *names):
            self.github.jobs[number] = [{"name": name} for name in names]
            return {"id": number, "display_title": title, "html_url": ""}
        self.github.runs = [run(1, "#7", "Accept", COMMIT + OLD), run(2, "#7", COMMIT + NEW),
                            run(3, "#70", COMMIT + OLD), run(4, "#7", "Accept"),
                            run(5, "#7", COMMIT + "${{ needs.start.outputs.sha }}")]
        self.github.sha = NEW
        ci.main(["push", "--head", "o:topic/#1"])
        self.assertEqual(set(self.github.cancelled), {1})

    def test_a_push_while_the_runs_are_read_does_not_cancel_the_run_of_the_new_head(self):
        # The event of OLD is handled late: the pull request moves to NEW, and
        # its run is already listed, before the handler looks at that run.
        self.github.runs = [{"id": number, "display_title": "#7", "html_url": ""} for number in (1, 2)]
        self.github.jobs = {1: [{"name": COMMIT + "c" * 40}], 2: [{"name": COMMIT + NEW}]}

        def jobs_of(run):
            if run == 2:
                self.github.sha = NEW
            return self.github.jobs[run]
        with mock.patch.object(ci, "all_jobs", jobs_of):
            ci.main(["push", "--head", "o:topic/#1"])
        self.assertEqual(set(self.github.cancelled), {1})

    def test_a_push_sets_the_gate_of_the_pull_requests_of_that_branch(self):
        ci.main(["push", "--head", "o:other"])
        self.assertIsNone(self.github.state())
        ci.main(["push", "--head", "o:topic/#1"])
        self.assertEqual(self.github.state(), "success")

    def test_the_run_checks_the_head_itself(self):
        self.github.sha = NEW
        for sha, expected in ((OLD, "false"), (NEW, "true")):
            ci.main(["current", "--pull", "7", "--sha", sha])
            self.assertEqual(self.outputs["current"], expected)


class Commands(Case):
    def test_accept_and_start_read_the_event_file(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json") as event:
            json.dump({"comment": self.github.comment("/ci run TestCephMapWaitI* on 20.2.4"), "issue": {"number": 7}}, event)
            event.flush()
            with mock.patch.dict(os.environ, {"GITHUB_EVENT_PATH": event.name}):
                ci.main(["accept", "--head-directory", str(ci.tests.ROOT)])
                self.assertEqual(self.outputs, {"accepted": "true"})
                ci.main(["start", "--head-directory", str(ci.tests.ROOT), "--output", "plan.json"])
        self.assertEqual([(job["title"], job["cases"]) for job in self.outputs["plan"]],
                         [("TestCephMapWaitI* on 20.2.4 / mon (secure)", [name for name, case in sorted(ci.tests.find_cases()[0].items())
                                                             if case.test == "TestCephMapWaitIntegration" and case.runs_on("20.2.4")])])
        self.assertEqual(self.outputs["sha"], OLD)


if __name__ == "__main__":
    unittest.main()

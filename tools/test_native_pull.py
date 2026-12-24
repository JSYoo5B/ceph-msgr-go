"""Transient registry errors, permanent responses and attempt accounting."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock

import native_pull


class PullTests(unittest.TestCase):
    def simulate(self, messages, limit=3, diagnostic=None):
        results = [subprocess.CompletedProcess([], int(bool(s)), "", s) for s in messages]
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(native_pull.subprocess, "run", side_effect=results) as run, \
                mock.patch.object(native_pull.time, "sleep") as sleep, redirect_stdout(io.StringIO()) as log:
            code = native_pull.pull(["docker", "pull", "image"], "fixture", limit, directory)
            text = (Path(directory) / "pull-fixture.json").read_text()
            self.assertNotIn("private", text + log.getvalue())
            records = json.loads(text)
            if diagnostic is not None:
                self.assertEqual(records[-1]["diagnostic"], diagnostic)
                self.assertIn("Docker diagnostic: " + diagnostic + "\n", log.getvalue())
            for record in records:
                self.assertEqual("diagnostic" in record, record["outcome"] == "other")
            self.assertEqual(log.getvalue().count("Docker diagnostic:"),
                             sum(r["outcome"] == "other" for r in records))
            self.assertEqual([r["attempt"] for r in records], list(range(1, run.call_count + 1)))
            self.assertEqual(sleep.call_count, run.call_count - 1)
            self.assertEqual(code, records[-1]["exit_code"])
            return [r["outcome"] for r in records]

    def test_transient_then_success(self):
        self.assertEqual(self.simulate(["Head https://private@registry/?k=private: i/o timeout",
                                        "unexpected status from HEAD request to https://registry: 503 Service Unavailable",
                                        ""]), ["transport", "http_5xx", "success"])
        for message in ("connection reset by peer", "unexpected EOF", "net/http: TLS handshake timeout",
                        "HTTP/1.1 500", "unexpected status from HEAD request: 503", "received unexpected HTTP status: 502 Bad Gateway"):
            with self.subTest(message=message):
                self.assertEqual(self.simulate([message, ""])[-1], "success")

    def test_do_not_retry_client_errors_or_unclassified_failures(self):
        for message in ("status code: 404", "404 Not Found: i/o timeout", "HTTP 429: i/o timeout", "HTTP 500: HTTP 401 Unauthorized"):
            self.assertEqual(self.simulate([message]), ["http_4xx"])
        for message in ("unauthorized", "disk full", "certificate signed by unknown authority"):
            self.assertEqual(self.simulate([message]), ["other"])
        self.assertEqual(self.simulate(["HTTP 503", "HTTP 403"]), ["http_5xx", "http_4xx"])

    def test_registry_status_context_controls_attempts(self):
        self.assertEqual(self.simulate(["unexpected status from HEAD request: 403: i/o timeout"]),
                         ["http_4xx"])
        self.assertEqual(self.simulate(["unexpected status from HEAD request: 503 (Service Unavailable)", ""]),
                         ["http_5xx", "success"])
        for prefix in ("", "Error response from daemon: "):
            self.assertEqual(self.simulate([prefix + "500 bytes remaining: disk full"]), ["other"])
        self.assertEqual(self.simulate(["Error response from daemon: 502 Bad Gateway", ""]),
                         ["http_5xx", "success"])

    def test_exhausted(self):
        self.assertEqual(self.simulate(["HTTP 503"] * 3), ["http_5xx"] * 3)

    def test_diagnostic_limits_each_stream_and_discards_free_text(self):
        private = ("https://user:secret@registry.invalid:443/path?token=value "
                   "Authorization: Bearer secret\n::warning::secret "
                   "192.0.2.1 [2001:db8::1] /private/path\n")
        result = subprocess.CompletedProcess([], 1, private * 1000 + "manifest unknown",
                                             "EOF: denied: disk full: unauthorized: DISK FULL " + private)
        self.assertEqual(native_pull.diagnostic(result),
                         "stderr: denied, unauthorized, disk full | stdout: manifest unknown")
        result.stderr = ""
        result.stdout = private
        self.assertEqual(native_pull.diagnostic(result), "stdout: redacted")
        result.stdout = ""
        self.assertEqual(native_pull.diagnostic(result), "no output")

    def test_success_ignores_docker_output(self):
        result = subprocess.CompletedProcess([], 0, "private", "private: disk full")
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(native_pull.subprocess, "run", return_value=result), \
                redirect_stdout(io.StringIO()) as log:
            self.assertEqual(native_pull.pull(["docker", "pull", "image"], "reaper", 5, directory), 0)
            self.assertEqual(log.getvalue(), "reaper image pull 1/5: success\n")
            self.assertEqual(json.loads((Path(directory) / "pull-reaper.json").read_text()),
                             [{"attempt": 1, "outcome": "success", "exit_code": 0}])

    def test_unclassified_docker_errors_preserve_only_the_cause(self):
        cases = (
            ('Get "https://private@registry.invalid/v2/?token=private": net/http: request canceled '
             '(Client.Timeout exceeded while awaiting headers)', "client.timeout exceeded while awaiting headers"),
            ("dial tcp 192.0.2.1:443: connect: no route to host", "no route to host"),
            ("read tcp [2001:db8::1]:443: use of closed network connection", "use of closed network connection"),
            ("http2: server sent GOAWAY and closed the connection; debug=private", "server sent goaway"),
            ("stream error: stream ID 7; INTERNAL_ERROR; received from peer", "internal_error"),
            ("remote error: tls: handshake failure", "tls: handshake failure"),
            ("filesystem layer verification failed for digest sha256:private", "filesystem layer verification failed"),
        )
        for message, cause in cases:
            with self.subTest(cause=cause):
                self.assertEqual(self.simulate([message], limit=5, diagnostic="stderr: " + cause), ["other"])

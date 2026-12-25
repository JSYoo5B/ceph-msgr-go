"""Relate client request latency to Go runtime activity on Linux or macOS.

Runs client/osd BenchmarkClientLatency in isolated processes: a steady load,
bursts at the same average rate, and the steady load beside an unrelated
allocating goroutine. Every load runs with and without the execution trace,
so the pair shows what observing costs.

Requests are due on a fixed schedule. Latency counts from a request's
arrival, not from its submission, so a stall also charges the requests that
queued behind it. A request arrives when it is due, or when its idle worker
woke if that was later: Go timers can fire about a millisecond late on Linux,
which delays this load generator and not the client. That lateness is
reported as wake, and since_due_ns includes it, because a runtime stall can
cause it too. For the traced process, request events and runtime events share
the trace clock. Each request gets these times in nanoseconds:

  wake       due to arrival, outside the latency
  backlog    arrival to submission, behind earlier requests of the worker
  service    submission to completion
  gc_stw     garbage collection stop-the-world pauses, arrival to completion
  other_stw  other stop-the-world pauses, such as starting the trace
  gc_mark    concurrent mark phases, arrival to completion
  service_*  the last three again, submission to completion
  assist     mark assist on the request's goroutines, submission to completion
  runnable   those goroutines ready but not running, submission to completion

The request's goroutines are the worker, those that woke it and those it woke
while the request was outstanding. The times overlap each other and do not
add up to the latency. The slowest percent by latency is mostly requests that
queued behind a stall, the slowest percent by service the ones that met it.
Compare the latter by the service_* times: a pause that ended while a request
was still queued is part of its latency and not of its service.

An overlap is not a cause: a mark phase that covers a
fifth of the run overlaps about a fifth of all requests. Compare the slowest
requests with all requests, and the allocating load with the steady one.
"""
import argparse
import bisect
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


GO_LISTING = (None, (".",))

LOADS = ("steady", "burst", "allocating")
PERCENTILES = (("p50", 500), ("p90", 900), ("p99", 990), ("p999", 999))
OWN = ("wake", "backlog", "service")
SPANS = ("gc_stw", "other_stw", "gc_mark")
SERVICE_SPANS = tuple("service_" + name for name in SPANS)
PATH = ("assist", "runnable")
PARTS = OWN + SPANS + SERVICE_SPANS + PATH
EVENT = re.compile(r"M=\S+ P=\S+ G=(-?\d+) (\w+) Time=(\d+) ?(.*)")
TRANSITION = re.compile(r"GoID=(\d+) (\w+)->(\w+)")
RANGE = re.compile(r'Name="([^"]*)" Scope=(\S+)')
LOG = re.compile(r'Category="(submit|done)" Message="(\d+) (\d+)"')


def percentiles(values):
    """The percentiles with at least ten samples beyond them, and the maximum."""
    values = sorted(values)
    result = {}
    for name, rate in PERCENTILES:
        rank = (len(values) * rate + 999) // 1000
        if len(values) - rank >= 10:
            result[name] = values[rank - 1]
    if values:
        result["max"] = values[-1]
    return result


class Spans:
    """Closed intervals of one kind, merged, with their overlap of a window."""

    def __init__(self, spans=()):
        self.starts, self.ends, self.before = [], [], [0]
        for start, end in sorted(spans):
            if self.ends and start <= self.ends[-1]:
                self.ends[-1] = max(self.ends[-1], end)
            else:
                self.starts.append(start)
                self.ends.append(end)
        for start, end in zip(self.starts, self.ends):
            self.before.append(self.before[-1] + end - start)

    def until(self, time):
        """The covered time before the given time."""
        index = bisect.bisect_right(self.starts, time)
        if index == 0:
            return 0
        return self.before[index - 1] + min(time, self.ends[index - 1]) - self.starts[index - 1]

    def overlap(self, start, end):
        return self.until(end) - self.until(start)


def read_trace(lines):
    """Collect the runtime spans and request events of `go tool trace -d=parsed`."""
    pauses, phases, assist, runnable, wakes = [], [], {}, {}, []
    opened, ready, requests = {}, {}, {}
    last = 0
    for line in lines:
        match = EVENT.match(line)
        if not match:
            continue  # stack frames and clock synchronization
        by, kind, time, rest = int(match[1]), match[2], int(match[3]), match[4]
        last = time
        if kind == "StateTransition":
            change = TRANSITION.match(rest)
            if not change:
                continue  # a processor, not a goroutine
            goroutine, new = int(change[1]), change[3]
            if goroutine in ready:
                runnable.setdefault(goroutine, []).append((ready.pop(goroutine), time))
            if new == "Runnable":
                ready[goroutine] = time
                if change[2] == "Waiting" and by >= 0 and by != goroutine:
                    wakes.append((time, by, goroutine))
        elif kind in ("RangeBegin", "RangeActive"):
            span = RANGE.match(rest)
            if span:
                opened.setdefault(span.groups(), time)
        elif kind == "RangeEnd":
            span = RANGE.match(rest)
            if span and span.groups() in opened:
                close(span.groups(), opened.pop(span.groups()), time, pauses, phases, assist)
        elif kind == "Log":
            log = LOG.search(rest)
            if log:
                requests.setdefault((int(log[2]), int(log[3])), {"goroutine": by})[log[1]] = time
    for key, start in opened.items():
        close(key, start, last, pauses, phases, assist)
    for goroutine, start in ready.items():
        runnable.setdefault(goroutine, []).append((start, last))
    return {"pauses": pauses, "mark": phases, "requests": requests, "wakes": wakes,
            "assist": {g: Spans(s) for g, s in assist.items()},
            "runnable": {g: Spans(s) for g, s in runnable.items()}}


def close(key, start, end, pauses, phases, assist):
    name, scope = key
    if name.startswith("stop-the-world"):
        pauses.append((start, end, name))
    elif name == "GC concurrent mark phase":
        phases.append((start, end))
    elif name == "GC mark assist":
        assist.setdefault(int(re.sub(r"\D", "", scope)), []).append((start, end))


def rows(records):
    """Split every request's latency on its own clock. Needs no trace."""
    result = []
    for worker, requests in enumerate(records):
        dues, previous, busy = [due for due, _, _ in requests], None, 0
        for index, (due, submitted, done) in enumerate(requests):
            if previous is None or previous <= due:
                busy = submitted  # the worker was idle when this was due
            arrival = max(due, busy)
            result.append({"worker": worker, "index": index, "latency": done - arrival, "since_due": done - due,
                           "wake": arrival - due, "backlog": submitted - arrival, "service": done - submitted,
                           # Requests of this worker due and not completed, itself included.
                           "depth": bisect.bisect_right(dues, submitted) - index})
            previous = done
    return result


def relate(requests, trace):
    """Add each request's overlap with the runtime spans, on the trace clock."""
    spans = {"gc_stw": Spans((s, e) for s, e, name in trace["pauses"] if "(GC" in name),
             "other_stw": Spans((s, e) for s, e, name in trace["pauses"] if "(GC" not in name),
             "gc_mark": Spans(trace["mark"])}
    wakes = {}
    for time, by, woken in trace["wakes"]:
        wakes.setdefault(by, []).append((time, woken))
        wakes.setdefault(woken, []).append((time, by))
    nothing = Spans()
    for row in requests:
        event = trace["requests"].get((row["worker"], row["index"]), {})
        if "submit" not in event or "done" not in event:
            raise SystemExit("the trace has no events for request %(worker)d %(index)d" % row)
        start, end, worker = event["submit"], event["done"], event["goroutine"]
        arrival = start - row["backlog"]
        near = wakes.get(worker, [])
        path = {worker} | {g for _, g in near[bisect.bisect_left(near, (start, -1)):bisect.bisect_right(near, (end, 1 << 62))]}
        for name, span in spans.items():
            row[name] = span.overlap(arrival, end)
            row["service_" + name] = span.overlap(start, end)
        row.update(arrival=arrival, submitted=start, done=end,
                   assist=sum(trace["assist"].get(g, nothing).overlap(start, end) for g in path),
                   runnable=sum(trace["runnable"].get(g, nothing).overlap(start, end) for g in path))
    return requests


def describe(selected, parts):
    count = len(selected)
    return {"samples": count,
            "mean_ns": {part: round(sum(row[part] for row in selected) / count) for part in parts},
            "overlapping": {part: round(sum(row[part] > 0 for row in selected) / count, 4) for part in parts if part != "service"},
            "mean_depth": round(sum(row["depth"] for row in selected) / count, 2)}


def summarize(result, trace=None):
    requests = rows(result["requests"])
    parts = OWN
    if trace is not None:
        relate(requests, trace)
        parts = PARTS
    slowest = sorted(requests, key=lambda row: -row["latency"])
    count = len(requests)
    summary = {key: value for key, value in result.items() if key != "requests"}
    summary.update(samples=count, latency_ns=percentiles([row["latency"] for row in requests]),
                   since_due_ns=percentiles([row["since_due"] for row in requests]),
                   # What a loop that waits for each reply would have reported.
                   service_ns=percentiles([row["service"] for row in requests]),
                   max_depth=max(row["depth"] for row in requests),
                   cpu_ns_per_request=round(result["cpu_s"] * 1e9 / count),
                   allocated_bytes_per_request=round(result["allocated_bytes"] / count),
                   all=describe(requests, parts), slowest_percent=describe(slowest[:max(count // 100, 1)], parts),
                   # Queued requests inherit a stall. These met one themselves.
                   slowest_service_percent=describe(sorted(requests, key=lambda row: -row["service"])[:max(count // 100, 1)], parts))
    timeline = None
    if trace is not None:
        begin = min(row["arrival"] for row in requests)
        finish = max(row["done"] for row in requests)
        inside = [p for p in trace["pauses"] if p[1] >= begin and p[0] <= finish]
        summary["gc_mark_share"] = round(Spans(trace["mark"]).overlap(begin, finish) / (finish - begin), 4)
        summary["pause_ns"] = percentiles([end - start for start, end, name in inside if "(GC" in name])
        timeline = {"unit": "nanoseconds since the first arrival",
                    "pauses": [[start - begin, end - begin, name] for start, end, name in inside],
                    "mark_phases": [[start - begin, end - begin] for start, end in trace["mark"] if end >= begin and start <= finish],
                    "slowest_requests": [dict(row, arrival=row["arrival"] - begin, submitted=row["submitted"] - begin, done=row["done"] - begin)
                                         for row in slowest[:50]]}
    return summary, timeline


def show(name, summary):
    def us(values):
        return " ".join("%s=%.0f" % (key, value / 1000) for key, value in values.items())
    print("%s: latency us %s | service us %s | depth<=%d | cpu/request %.1f us" % (
        name, us(summary["latency_ns"]), us(summary["service_ns"]), summary["max_depth"], summary["cpu_ns_per_request"] / 1000))
    if "gc_mark_share" in summary:
        # Each slow group follows all requests over the same window.
        for label, parts in (("all", ("backlog",) + SPANS), ("slowest_percent", ("backlog",) + SPANS),
                             ("all", SERVICE_SPANS + PATH), ("slowest_service_percent", SERVICE_SPANS + PATH)):
            row = summary[label]
            print("  %-23s n=%-6d %s" % (label, row["samples"], " ".join(
                "%s=%.0fus/%.0f%%" % (part, row["mean_ns"][part] / 1000, 100 * row["overlapping"][part]) for part in parts)))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("directory", type=Path, help="a new directory for the results")
    parser.add_argument("--transport", choices=("secure", "crc"), default="secure")
    parser.add_argument("--load", choices=LOADS, action="append", help="run only this load; repeatable")
    parser.add_argument("--runs", type=int, default=1, help="repeat every pair, alternating its order")
    args = parser.parse_args()
    if not 1 <= args.runs <= 20:
        parser.error("--runs takes 1 through 20")
    root = args.directory.resolve()
    root.mkdir(mode=0o700)
    # GOGC and GOMEMLIMIT stay as the caller set them, and are recorded.
    env = dict(os.environ, GOWORK="off", GOMAXPROCS="2")
    env.pop("GODEBUG", None)

    def query(*command):
        return subprocess.check_output(command, env=env, text=True, timeout=30).strip()

    manifest = json.loads(query("go", "env", "-json", "GOOS", "GOARCH", "GOVERSION"))
    manifest.update(commit=query("git", "rev-parse", "HEAD"), dirty=bool(query("git", "status", "--porcelain")),
                    transport=args.transport, GOMAXPROCS=2, GOGC=env.get("GOGC", ""), GOMEMLIMIT=env.get("GOMEMLIMIT", ""))
    (root / "environment.json").write_text(json.dumps(manifest, indent=2) + "\n")
    with tempfile.TemporaryDirectory() as tmp:
        binary = str(Path(tmp) / "client.test")
        subprocess.run(["go", "test", "-mod=readonly", "-c", "-o", binary, "./client/osd"], env=env, check=True, timeout=180)
        for run in range(args.runs):
            for load in args.load or LOADS:
                for traced in ((False, True) if run % 2 == 0 else (True, False)):
                    target = root / ("%s-%s-%d" % (load, "traced" if traced else "plain", run + 1))
                    target.mkdir()
                    subprocess.run([binary, "-test.run=^$", "-test.bench=^BenchmarkClientLatency$", "-test.benchtime=1x", "-test.timeout=60s"],
                                   cwd=target, check=True, timeout=70, stdout=subprocess.DEVNULL,
                                   env=dict(env, CEPH_MSGR_LATENCY_DIR=str(target), CEPH_MSGR_LATENCY_LOAD=load,
                                            CEPH_MSGR_LATENCY_TRACE=str(int(traced)), CEPH_MSGR_LOAD_TRANSPORT=args.transport))
                    events = None
                    if traced:
                        with subprocess.Popen(["go", "tool", "trace", "-d=parsed", str(target / "runtime.trace")],
                                              env=env, text=True, stdout=subprocess.PIPE) as reader:
                            events = read_trace(reader.stdout)
                        if reader.returncode:
                            raise SystemExit("go tool trace failed")
                    summary, timeline = summarize(json.loads((target / "requests.json").read_text()), events)
                    (target / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
                    if timeline is not None:
                        (target / "timeline.json").write_text(json.dumps(timeline) + "\n")
                    show(target.name, summary)


if __name__ == "__main__":
    main()

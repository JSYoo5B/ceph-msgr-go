import unittest

import client_latency as latency


def event(goroutine, kind, time, rest=""):
    return "M=1 P=0 G=%d %s Time=%d %s\n" % (goroutine, kind, time, rest)


def log(goroutine, time, name, message):
    return event(goroutine, "Log", time, 'Task=0 Category="%s" Message="%s"' % (name, message))


def moves(by, time, goroutine, change):
    return event(by, "StateTransition", time, 'GoID=%d %s Reason=""' % (goroutine, change))


class Percentiles(unittest.TestCase):
    def test_needs_ten_samples_beyond(self):
        self.assertEqual(latency.percentiles([]), {})
        self.assertEqual(latency.percentiles(range(1, 20)), {"max": 19})
        self.assertEqual(latency.percentiles(range(1, 1001)), {"p50": 500, "p90": 900, "p99": 990, "max": 1000})
        self.assertEqual(latency.percentiles(range(1, 10001))["p999"], 9990)


class SpanOverlap(unittest.TestCase):
    def test_merges_and_clips(self):
        spans = latency.Spans([(50, 60), (10, 20), (15, 30)])
        for window, want in (((0, 100), 30), ((12, 18), 6), ((20, 55), 15), ((30, 50), 0), ((70, 80), 0), ((0, 5), 0)):
            with self.subTest(window=window):
                self.assertEqual(spans.overlap(*window), want)
        self.assertEqual(latency.Spans().overlap(0, 10), 0)


class QueuedRequests(unittest.TestCase):
    def rows(self, requests):
        return {key: [row[key] for row in latency.rows([requests])]
                for key in ("latency", "since_due", "wake", "backlog", "service", "depth")}

    def test_a_stall_charges_the_requests_behind_it(self):
        # The first request stalls for 100. The second and third were due
        # meanwhile, and the fourth finds an idle worker that wakes 3 late.
        self.assertEqual(self.rows([(0, 0, 100), (10, 101, 105), (20, 105, 109), (200, 203, 207)]), {
            "latency": [100, 95, 89, 4], "since_due": [100, 95, 89, 7], "wake": [0, 0, 0, 3],
            "backlog": [0, 91, 85, 0], "service": [100, 4, 4, 4], "depth": [1, 2, 1, 1]})

    def test_a_late_generator_does_not_charge_its_burst(self):
        # Three requests due at once and a worker that wakes 50 late: only
        # waiting behind each other counts. The last was due while it slept.
        self.assertEqual(self.rows([(0, 50, 60), (0, 60, 70), (0, 70, 80), (40, 80, 90)]), {
            "latency": [10, 20, 30, 40], "since_due": [60, 70, 80, 50], "wake": [50, 50, 50, 10],
            "backlog": [0, 10, 20, 30], "service": [10, 10, 10, 10], "depth": [4, 3, 2, 1]})


class Correlation(unittest.TestCase):
    def trace(self):
        return latency.read_trace([
            "M=-1 P=-1 G=-1 Sync Time=900 N=1\n",
            event(1, "RangeBegin", 950, 'Name="stop-the-world (start trace)" Scope=Goroutine(1)'),
            event(1, "RangeEnd", 960, 'Name="stop-the-world (start trace)" Scope=Goroutine(1) Attributes=[]'),
            log(7, 1000, "submit", "0 0"),
            "\tframe @ 0x1\n",
            moves(7, 1010, 7, "Running->Waiting"),
            event(3, "RangeBegin", 1020, 'Name="GC concurrent mark phase" Scope=None'),
            # The reader (8) waits 15 for a processor and assists for 5.
            moves(-1, 1030, 8, "Waiting->Runnable"),
            moves(-1, 1045, 8, "Runnable->Running"),
            event(8, "RangeBegin", 1046, 'Name="GC mark assist" Scope=Goroutine(8)'),
            event(8, "RangeEnd", 1051, 'Name="GC mark assist" Scope=Goroutine(8) Attributes=[]'),
            # An unrelated goroutine's delay and assist are not the request's.
            moves(5, 1040, 9, "Waiting->Runnable"),
            moves(-1, 1060, 9, "Runnable->Running"),
            event(9, "RangeBegin", 1061, 'Name="GC mark assist" Scope=Goroutine(9)'),
            event(9, "RangeEnd", 1069, 'Name="GC mark assist" Scope=Goroutine(9) Attributes=[]'),
            moves(8, 1070, 7, "Waiting->Runnable"),
            moves(-1, 1072, 7, "Runnable->Running"),
            event(3, "RangeEnd", 1080, 'Name="GC concurrent mark phase" Scope=None Attributes=[]'),
            event(3, "RangeBegin", 1080, 'Name="stop-the-world (GC mark termination)" Scope=Goroutine(3)'),
            event(3, "RangeEnd", 1084, 'Name="stop-the-world (GC mark termination)" Scope=Goroutine(3) Attributes=[]'),
            event(3, "StateTransition", 1085, 'ProcID=2 Idle->Running Reason=""'),
            log(7, 1090, "done", "0 0"),
        ])

    def result(self):
        return {"requests": [[(100, 160, 250)]], "cpu_s": 1e-6, "allocated_bytes": 640}

    def test_places_runtime_activity_on_the_request(self):
        summary, timeline = latency.summarize(self.result(), self.trace())
        mean = summary["all"]["mean_ns"]
        # The pause at 950 ended before the arrival at 1000.
        self.assertEqual(mean, {"wake": 60, "backlog": 0, "service": 90, "gc_stw": 4, "other_stw": 0,
                                "gc_mark": 60, "service_gc_stw": 4, "service_other_stw": 0, "service_gc_mark": 60,
                                "assist": 5, "runnable": 17})
        self.assertEqual(summary["all"]["overlapping"]["gc_stw"], 1)
        self.assertEqual((summary["cpu_ns_per_request"], summary["allocated_bytes_per_request"]), (1000, 640))
        self.assertEqual(timeline["pauses"], [[80, 84, "stop-the-world (GC mark termination)"]])
        self.assertEqual(timeline["mark_phases"], [[20, 80]])
        self.assertEqual([(r["arrival"], r["submitted"], r["done"]) for r in timeline["slowest_requests"]], [(0, 0, 90)])

    def test_a_pause_during_the_backlog_is_not_part_of_the_service(self):
        # The mark phase and pauses end while the second request, the slowest
        # by service, still queues behind the first.
        trace = latency.read_trace([
            log(7, 1000, "submit", "0 0"),
            event(3, "RangeBegin", 1015, 'Name="GC concurrent mark phase" Scope=None'),
            event(3, "RangeBegin", 1020, 'Name="stop-the-world (GC mark termination)" Scope=Goroutine(3)'),
            event(3, "RangeEnd", 1030, 'Name="stop-the-world (GC mark termination)" Scope=Goroutine(3) Attributes=[]'),
            event(3, "RangeEnd", 1040, 'Name="GC concurrent mark phase" Scope=None Attributes=[]'),
            event(1, "RangeBegin", 1050, 'Name="stop-the-world (read metrics)" Scope=Goroutine(1)'),
            event(1, "RangeEnd", 1055, 'Name="stop-the-world (read metrics)" Scope=Goroutine(1) Attributes=[]'),
            log(7, 1100, "done", "0 0"), log(7, 1101, "submit", "0 1"), log(7, 1301, "done", "0 1")])
        summary, _ = latency.summarize({"requests": [[(0, 0, 100), (10, 101, 301)]], "cpu_s": 0, "allocated_bytes": 0}, trace)
        slowest, everything = summary["slowest_service_percent"], summary["all"]
        for part, spent in (("gc_stw", 10), ("other_stw", 5), ("gc_mark", 25)):
            with self.subTest(part=part):
                self.assertEqual((slowest["mean_ns"][part], slowest["overlapping"][part]), (spent, 1))
                self.assertEqual((slowest["mean_ns"]["service_" + part], slowest["overlapping"]["service_" + part]), (0, 0))
                # Only the first request met them in its service.
                self.assertEqual((everything["overlapping"][part], everything["overlapping"]["service_" + part]), (1, 0.5))

    def test_without_a_trace_reports_no_runtime_activity(self):
        summary, timeline = latency.summarize(self.result())
        self.assertIsNone(timeline)
        self.assertEqual(set(summary["all"]["mean_ns"]), {"backlog", "wake", "service"})
        self.assertNotIn("gc_mark_share", summary)

    def test_refuses_a_trace_that_lost_a_request(self):
        trace = self.trace()
        del trace["requests"][0, 0]["done"]
        with self.assertRaises(SystemExit):
            latency.summarize(self.result(), trace)

    def test_a_span_open_at_the_end_lasts_to_the_last_event(self):
        trace = latency.read_trace([event(3, "RangeActive", 10, 'Name="GC concurrent mark phase" Scope=None'),
                                    moves(3, 12, 4, "Waiting->Runnable"), log(3, 20, "submit", "0 0")])
        self.assertEqual(trace["mark"], [(10, 20)])
        self.assertEqual(trace["runnable"][4].overlap(0, 100), 8)


if __name__ == "__main__":
    unittest.main()

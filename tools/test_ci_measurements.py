import unittest
from pathlib import Path

import ci_measurements as measurements


def job(run, identifier, start, end, **extra):
    return dict({
        "id": identifier,
        "run_id": run,
        "run_attempt": 1,
        "status": "completed",
        "conclusion": "success",
        "runner_id": 42,
        "created_at": "2026-01-01T00:00:00Z",
        "started_at": "2026-01-01T00:00:%02dZ" % start,
        "completed_at": "2026-01-01T00:00:%02dZ" % end,
        "steps": [{"name": "Start the job budget clock"}],
    }, **extra)


def api(records):
    def get(path):
        run = int(path.split("/")[2])
        if path.endswith("/attempts/1"):
            return {"id": run, "run_attempt": 1, "status": "completed"}
        # Return one job per page to exercise the attempt-specific pagination.
        index = int(path.split("&page=")[1]) - 1
        return {"total_count": len(records[run]), "jobs": records[run][index:index + 1]}
    return get


class MeasurementTests(unittest.TestCase):
    def test_joint_peak_and_acquisition_across_attempts(self):
        runs = {
            10: [job(10, 1, 1, 16), job(10, 2, 16, 31, conclusion="failure"),
                 job(10, 3, 0, 1, conclusion="skipped"),
                 job(10, 4, 2, 3, runner_id=None, conclusion="cancelled")],
            20: [job(20, 5, 8, 38, steps=[{"name": "Build"}])],
        }
        result = measurements.measure(["10/1", "20/1"], api(runs))
        self.assertEqual(result["all"], {
            "assigned_jobs": 3, "runner_minutes": 1.0, "peak_concurrency": 2,
            "median_acquisition_seconds": 8, "max_acquisition_seconds": 16,
        })
        # The native jobs touch but never overlap. A failed run still uses time.
        self.assertEqual(result["native"]["peak_concurrency"], 1)
        self.assertEqual(result["native"]["runner_minutes"], 0.5)
        self.assertEqual(result["native"]["median_acquisition_seconds"], 8.5)

    def test_reject_wrong_attempt_partial_and_duplicate_data(self):
        for bad in ({"run_attempt": 2}, {"run_id": 11}, {"status": "queued"}, {"id": 1}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                measurements.measure(["10/1"], api({10: [job(10, 1, 0, 1), job(10, 2, 2, 3, **bad)]}))

    def test_native_step_markers_are_present_in_the_workflows(self):
        workflows = Path(__file__).resolve().parents[1] / ".github/workflows"
        sources = "".join(path.read_text(encoding="utf-8") for path in workflows.glob("*.yml"))
        for name in measurements.NATIVE_STEPS:
            self.assertIn("- name: " + name + "\n", sources)


if __name__ == "__main__":
    unittest.main()

"""The platform windows-ceph job imports its WSL fixture distribution, runs
every Windows fixture of tools/windows_interop.py and keeps its WSL removal
and evidence upload within a budget that covers each phase.

The reusable workflow .github/workflows/platform-checks.yml runs the fixed
check `windows-ceph` for the periodic run and for `/ci run`. Its one
windows-2025 row runs, in this order:

- the import of the dedicated WSL2 distribution, bounded by its own step
  limit (a stalled download or import once consumed the whole job);
- tools/windows_interop.py, which starts one fixture per row of PROFILES in
  turn, runs that row's fixed Windows tests and confirms each cleanup;
- the removal of the WSL distribution, which holds the only Docker engine,
  and the evidence upload, whatever happened before.

The job limit is the bound of the import step plus the bound of the driver
step plus a reserve for every other step (checkout, the cache locator,
setup-go, the Go cache restore and the scheduled save, the fixture module
download, the WSL removal, the evidence upload and the post steps). The
driver step has a bound of its own, so a stalled fixture ends that step and
the removal and upload still run inside the job limit. Each part must exceed
its duration by HEADROOM. Before this check the job ran one fixture under
one 30-minute limit.

Durations, from the step timestamps of the jobs API:

- the import step: 34 and 35 s (windows-ceph jobs 142888326858 at c3068f4
  and 143232940845 at ad1710a, periodic 46814375651);
- the driver step with the MON/MGR fixture alone, test binary builds
  included: 323 and 327 s in the same jobs;
- every other step together: 48 and 62 s in the same jobs, which predate
  the cache locator and the explicit Go cache restore; those steps have no
  observation here yet;
- the OSD and MDS sessions fixtures have no Windows observation yet. Their
  durations below are estimates from the Linux host-runtime rows they reuse
  in periodic 46814375651: osd.aes256k.ip4.host started its suite 81 s
  after its run step began and its five Windows tests took 31 s together
  (job 143232956147); the mds-sessions row started its suite after 142 s,
  TestCephMDSSessionsIntegration took 474 s and the finish and teardown
  about 60 s (job 143232948882).

Replace an estimate with the first hosted observation, and raise a bound
with new observations; do not lower HEADROOM to fit one. A new Windows
fixture needs its duration here before the bounds can admit it.
"""
import unittest

import test_platform_unit_budget as unit_budget
import windows_interop

WORKFLOW = unit_budget.WORKFLOW
DRIVER = "python tools/windows_interop.py"
IMPORT = "name: Import dedicated WSL2 development fixture"
REMOVAL = "wsl.exe --unregister $env:CEPH_MSGR_WSL_DISTRO"
EVIDENCE = "path: ${{ runner.temp }}/ceph-windows-diagnostics/"

# Seconds per Windows fixture row: observed for the first, estimated from
# the Linux row for the others (see the module documentation). The first
# includes the driver's test binary and fixture builds.
FIXTURE_SECONDS = {
    "mon-mgr.aes256k.ip4.host": 327,
    "osd.aes256k.ip4.host": 300,
    "mds-sessions.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-mdssessions": 720,
}
OBSERVED_IMPORT = 35
OBSERVED_OTHER_STEPS = 62
HEADROOM = unit_budget.HEADROOM


def driver_seconds(rows):
    """The driver step time to budget for these fixture rows, or the rows
    that have no duration."""
    missing = [row for row in rows if row not in FIXTURE_SECONDS]
    return missing, sum(FIXTURE_SECONDS.get(row, 0) for row in rows)


def problems(text, rows):
    """Why the windows-ceph job of a platform workflow text misses a phase or
    its budget for these fixture rows; [] when it does not."""
    windows = unit_budget.job(text, "windows-ceph")
    if windows is None:
        return ["no windows-ceph job"]
    result = []
    if "continue-on-error" in windows:
        result.append("a windows-ceph step may fail without failing the job")
    phases = [
        ("the WSL import", lambda s: IMPORT in s),
        ("the Windows driver", lambda s: DRIVER in s),
        ("the WSL removal", lambda s: REMOVAL in s),
        ("the evidence upload", lambda s: "uses: actions/upload-artifact@" in s and EVIDENCE in s),
    ]
    all_steps = unit_budget.steps(windows)
    position = -1
    found = {}
    for what, matches in phases:
        indexes = [index for index, step in enumerate(all_steps) if matches(step)]
        if len(indexes) != 1:
            result.append("%s runs %d times, not once" % (what, len(indexes)))
            continue
        if indexes[0] <= position:
            result.append("%s runs out of order" % what)
        position = indexes[0]
        found[what] = all_steps[indexes[0]]
    for what in ("the WSL removal", "the evidence upload"):
        if what in found and "if: always()" not in found[what]:
            result.append("%s does not run always()" % what)

    job_limit = unit_budget.minutes(windows, 4)
    bounded = [index for index, step in enumerate(all_steps) if unit_budget.minutes(step, 8)]
    import_limit = unit_budget.minutes(found.get("the WSL import", ""), 8)
    driver_limit = unit_budget.minutes(found.get("the Windows driver", ""), 8)
    if len(job_limit) != 1 or not isinstance(job_limit[0], int):
        return result + ["the job has no fixed timeout-minutes"]
    for limit, what in ((import_limit, "the WSL import step"), (driver_limit, "the Windows driver step")):
        if len(limit) != 1 or not isinstance(limit[0], int):
            return result + ["%s has no fixed timeout-minutes" % what]
    if len(bounded) != 2:
        result.append("steps other than the WSL import and the Windows driver carry their own bound")
    missing, driver = driver_seconds(rows)
    for row in missing:
        result.append("the Windows fixture %s has no observed or estimated duration" % row)
    reserve = job_limit[0] - import_limit[0] - driver_limit[0]
    for what, seconds, observed in (("the WSL import step", import_limit[0] * 60, OBSERVED_IMPORT),
                                    ("the Windows driver step for %d fixtures" % len(rows), driver_limit[0] * 60,
                                     driver),
                                    ("the reserve of the other steps", reserve * 60, OBSERVED_OTHER_STEPS)):
        if seconds < HEADROOM * observed:
            result.append("%s has %d s, less than %.1f x the observed %d s" % (what, seconds, HEADROOM, observed))
    return result


ROWS = [row for row, _ in windows_interop.PROFILES]

# The windows-ceph job before this check, reduced to the steps this check
# reads: one 30-minute limit for the job, a bound on the import only.
OLD_WINDOWS = """jobs:
  windows-ceph:
    if: contains(fromJSON(inputs.matrix).fixed, 'windows-ceph')
    runs-on: windows-2025
    timeout-minutes: 30
    steps:
      - uses: actions/checkout@v
      - name: Import dedicated WSL2 development fixture
        timeout-minutes: 12
        run: wsl.exe --import
      - name: Execute Windows binaries against real MON and MGR
        run: python tools/windows_interop.py --distro $env:CEPH_MSGR_WSL_DISTRO
      - name: Remove dedicated WSL fixture
        if: always() && env.CEPH_MSGR_WSL_DISTRO != ''
        run: |
          wsl.exe --unregister $env:CEPH_MSGR_WSL_DISTRO
      - name: Preserve Windows interoperability evidence
        if: always()
        uses: actions/upload-artifact@v
        with:
          path: ${{ runner.temp }}/ceph-windows-diagnostics/

  ceph:
    runs-on: ubuntu-latest
"""
BOUNDED_WINDOWS = OLD_WINDOWS.replace("    timeout-minutes: 30\n", "    timeout-minutes: 60\n").replace(
    "against real MON and MGR\n", "against real MON and MGR\n        timeout-minutes: 40\n")


class PlatformWindowsBudgetTest(unittest.TestCase):
    def test_the_workflow_windows_job_passes_for_every_windows_fixture(self):
        self.assertEqual(problems(WORKFLOW.read_text(encoding="utf-8"), ROWS), [])

    def test_the_bounded_example_passes(self):
        self.assertEqual(problems(BOUNDED_WINDOWS, ROWS), [])

    def test_the_old_single_limit_is_refused(self):
        self.assertEqual(problems(OLD_WINDOWS, ROWS), ["the Windows driver step has no fixed timeout-minutes"])
        one_fixture = OLD_WINDOWS.replace("against real MON and MGR\n",
                                          "against real MON and MGR\n        timeout-minutes: 15\n")
        # The old limit had room for the MON/MGR fixture alone.
        self.assertEqual(problems(one_fixture, ROWS[:1]), [])
        self.assertEqual(problems(one_fixture, ROWS), [
            "the Windows driver step for 3 fixtures has 900 s, less than 1.5 x the observed 1347 s"])

    def test_a_short_bound_or_reserve_is_refused(self):
        driver = BOUNDED_WINDOWS.replace("MGR\n        timeout-minutes: 40\n", "MGR\n        timeout-minutes: 33\n")
        self.assertEqual(problems(driver, ROWS),
                         ["the Windows driver step for 3 fixtures has 1980 s, less than 1.5 x the observed 1347 s"])
        self.assertEqual(problems(BOUNDED_WINDOWS.replace("    timeout-minutes: 60\n", "    timeout-minutes: 53\n"),
                                  ROWS), ["the reserve of the other steps has 60 s, less than 1.5 x the observed 62 s"])
        expression = BOUNDED_WINDOWS.replace("    timeout-minutes: 60\n", "    timeout-minutes: ${{ inputs.minutes }}\n")
        self.assertEqual(problems(expression, ROWS), ["the job has no fixed timeout-minutes"])

    def test_a_fixture_without_a_duration_is_refused(self):
        self.assertEqual(problems(BOUNDED_WINDOWS, ROWS + ["rgw.aes256k.ip4.host"]),
                         ["the Windows fixture rgw.aes256k.ip4.host has no observed or estimated duration"])
        self.assertEqual(sorted(FIXTURE_SECONDS), sorted(ROWS))

    def test_a_bound_on_another_step_is_refused(self):
        checkout = BOUNDED_WINDOWS.replace("      - uses: actions/checkout@v\n",
                                           "      - uses: actions/checkout@v\n        timeout-minutes: 1\n")
        self.assertEqual(problems(checkout, ROWS),
                         ["steps other than the WSL import and the Windows driver carry their own bound"])

    def test_lost_cleanup_or_evidence_or_a_soft_failure_is_refused(self):
        removal = BOUNDED_WINDOWS.replace("        if: always() && env.CEPH_MSGR_WSL_DISTRO != ''\n",
                                          "        if: success()\n")
        self.assertEqual(problems(removal, ROWS), ["the WSL removal does not run always()"])
        upload = BOUNDED_WINDOWS.replace("        if: always()\n        uses:", "        if: success()\n        uses:")
        self.assertEqual(problems(upload, ROWS), ["the evidence upload does not run always()"])
        soft = BOUNDED_WINDOWS.replace("MGR\n        timeout-minutes: 40\n",
                                       "MGR\n        timeout-minutes: 40\n        continue-on-error: true\n")
        self.assertEqual(problems(soft, ROWS), ["a windows-ceph step may fail without failing the job"])
        removed = BOUNDED_WINDOWS.replace("python tools/windows_interop.py", "python tools/other.py")
        self.assertEqual(problems(removed, ROWS)[0], "the Windows driver runs 0 times, not once")


if __name__ == "__main__":
    unittest.main()

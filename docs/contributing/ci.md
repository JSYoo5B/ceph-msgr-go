# Continuous integration

This page explains what GitHub Actions runs for a change, how to ask for more
and how to investigate a failure. How to run and add the same tests is described
in [Testing](testing.md).

## Overview

Native tests start real Ceph clusters. They are chosen by area or by test name.
One script, `.github/scripts/tests.py`, does this in CI and on your machine:

1. A workflow decides which tests to run, on which Ceph release.
2. `tests.py plan` makes a job of each topic, such as `osd erasure copyfrom`.
3. Each job runs `tests.py job`, which starts one cluster per declared case, runs
   its tests and reports what failed.

| Workflow | File | Runs |
| --- | --- | --- |
| Code checks | `code.yml` | Everything that needs no Docker, for every pull request. The vulnerability scan also runs weekly |
| Tests | `tests.yml` | Native tests for every pull request, a weekly ARM64 sample, and any selection by hand |
| CI command | `ci-command.yml`, `ci-command-run.yml` | Tests that a `/ci` comment names |
| Periodic | `periodic.yml` | Three times a day, up to two hours of the tests and Ceph patches that ran least |
| Weekly | `weekly.yml` | Unit tests on macOS and Windows, Windows programs with a real cluster, and fuzzing |
| Structural review, Benchmark comparison | `structural-*.yml`, `benchmark-*.yml` | Reports that block nothing |

None of these workflows runs after a merge. The pull request has tested the
commit that it merges, and Periodic finds what appears later.

## What a pull request runs

To see what your branch would run, which file selected each case and what the plan leaves out:

```sh
python3 .github/scripts/tests.py list --changed origin/develop
```

Apart from [mixed cases](#mixed-releases), a pull request to `develop` uses the default release, the first of the
[tested releases](#tested-releases). The changed paths decide:

| Changed path | Tests |
| --- | --- |
| Any code | Smoke: a short test of every area, about 20 minutes |
| Files of native tests with up to 25 cases beyond smoke | Also every such case. A test without its own `//ceph:` line runs where a `run=` names it, or else in the suites of its area |
| More than 25 cases beyond smoke | Also one of them. Plan reports how many there were |

The sample favors a single test over a suite, then a job that can run alongside
smoke, then a cluster without extra OSD replicas. The case name breaks ties,
so rerunning the same plan gives the same sample.

The Plan summary lists affected areas with cases outside the plan, the number
left out and a `/ci require` line for each. These are suggestions. They use the
package and the areas of native tests that import it directly. Shared lower
layers can affect every product area. A test file can define helpers for any
area in its package, even if its name mentions just one. Plan suggests the
whole package for such changes. The fixture can affect every area,
including the fixture-only RGW tests. These estimates describe the plan and
cannot tell which paths a test actually exercised.

A push does not run the area of the code that it changes, because an area takes up to
16 hours of tests. If the change can break more than smoke shows, require the tests
that matter once, when the change is ready: [`/ci require osd`](#asking-for-more-tests)
or, better, a name such as `/ci require TestCephOSDErasure*`. What nobody asks for
runs in [Periodic](#periodic-runs) and in the
[release pull request](#release-pull-requests).

The area of a file is the first word of its path that names one, the file name first,
so `integration/osd_upmap_test.go` belongs to `osd`. Manual tests never run by
themselves.

Pull requests to `main` and `support/*` run every tested release with all its areas
(see [Release pull requests](#release-pull-requests)).

A new push cancels the runs of the previous commit.

### Documentation-only changes

A pull request to `develop` that changes only `*.md` files and `LICENSE` runs
Unit tests and CI scripts, which read some documents, and no native test. The
other required checks report success without doing any work.

## Asking for more tests

Write a comment on the pull request. Collaborators can use these commands, one
per line:

```text
/ci run osd                          run it; the result is only information
/ci require TestCephOSD* on 20.2.4   run it, and block the merge until it passes
/ci run rbd on 19.2.8 18.2.7         run it on these releases
/ci retry osd                        run it again on the newest commit
/ci retry                            run every required one that has not passed
/ci drop osd                         stop requiring it
```

- A selection is `smoke`, `mixed`, `all`, an area (`mon`, `mgr`, `osd`, `mds`, `rbd`,
  `rgw`), a test name or a name pattern. Patterns also reach manual tests, such
  as the 60-minute soak runs. The name of a test that only runs with others
  chooses every cluster that runs it.
- A command starts its line. Text in a code block, indented text and quotes are
  examples and do nothing.
- `on` takes [tested releases](#tested-releases), [later patches](#later-patches) of
  them, or `all` for the tested ones. Without it the default release, 20.2.6, runs.
- A command with a mistake is refused as a whole, with the reason in a reply.
  Naming a release that does not run the selected area or test is such a mistake,
  also as part of `all`: name the releases for `rgw` instead. So is naming a test
  that [starts with a later release](testing.md#declaring-the-cluster), also with a
  pattern that reaches others: name the area, which leaves it out. The five tests that
  compare with a C++ client run only on the default release, for which it is built.
- The same holds for `/ci drop` and `/ci retry` of something that is not required.
  What is required can be dropped even if its test no longer exists.
- Each selection and release has its own commit status that links to its run:
  `ci run: osd on 20.2.6`, or `ci require: osd on 20.2.6` if it is required.
  The first never changes the second.
- Pull requests from forks get no `/ci` run.

The status `Required requested CI` is part of the branch rules. It passes when
nothing is required or when everything required has passed on the newest commit.
A failed, cancelled, skipped or unfinished job never counts as passed. If a
selection ran several times on that commit, the run that started last decides,
even when an earlier one ends after it. A new push cancels the `/ci` runs of
earlier commits and keeps the requirements, so use `/ci retry` when the change is
ready.

A comment is checked at once. The tests of one pull request's comments then run one
comment after another. One that waits takes the newest commit when its turn comes, so
a push cancels only the run that had already started. Up to 100 can wait.

GitHub keeps this status on the commit. Open pull requests with the same newest
commit therefore share it, and each waits for what any of them requires.

What is required is read from the comments themselves, in order. There is no
other record, so deleting a command takes back what it changed, and the status
follows. Do not edit a command. `Required requested CI` fails while there is an
edited one: delete it and write a new comment.

If GitHub fails while the comments or results are read, the status becomes an error,
even if it had passed. It links to the run that failed: run its failed job again.

## Mixed releases

`/ci run mixed on 21.2.2` chooses all automatic mixed cases whose MONs
run that patch. Use `python3 .github/scripts/tests.py list mixed --release 21.2.2`
to see their names. A selection with no matching pair fails. The comment
planner uses the base branch's script, so it understands this keyword only
after the planner change reaches that branch.

A change to a declaring file or a test in its shared `run=` adds the
affected mixed cases beyond smoke. A fixture change adds all automatic
pairs. Periodic samples them under their full case names. A pull request
to `main` runs all automatic pairs and release evidence requires their job
titles. The runner pulls both pins. Automatic cases follow the full CI
patch of each family. Manual cases keep their declared patches.

The table gives job counts from the release plan and elapsed times from
a Linux amd64 run with cached images. Times include cluster setup and
teardown and sum the cases in a job. The release plan can run jobs in
parallel.

| MON or source | Other build | Jobs | Measured time per job |
| --- | --- | ---: | --- |
| 21.2.2 | 19.2.8 peers | 4 | Control 94 s, OSD about 100 s, MDS 134 s, RBD 127 s |
| 19.2.8 | 17.2.8 peers | 4 | Control 84 s, OSD about 80 s, MDS 121 s, RBD 121 s |
| 21.2.2 | 20.2.6 peers | 4 | OSD 459 s, MGR 148 s, MDS 288 s, MON 162 s |
| 19.2.8 | 20.2.6 mirror site | 1 | 486 s |
| 20.2.6 | 19.2.8 gateway | 1 | 57 s |

For the upgrade, use `python3 .github/scripts/tests.py run TestCephRollingUpgradeIntegration --release 17.2.8`
or select source 19.2.8 for the upgrade to 21.2.2. To reverse the mirror,
list `TestCephRBDMirrorPathRecoveryIntegration` on 20.2.6 and pass the full
quoted case name to `run` with the same `--release`.

## Reading a failing run

The name of a job says what it ran:

```text
Tests / 20.2.6 / osd erasure copyfrom (secure)
Tests / 20.2.6 / rbd journal (crc)
Tests / 20.2.6 / osd suites ipv6 replicated failures (secure)
```

These are tests on Ceph 20.2.6. The topic is the start of the names of their
files, `integration/osd_erasure_copyfrom_*_test.go`, if at least three files share
it. Files that share less are together in the job of their area, such as `osd`.
A file named `*_long_test.go` is a job of its own, named after the rest of its name. The `//ceph:suite` lines of an
area are its `suites`, one job for each kind of cluster: `aes` keys, `mixed ciphers` (the
service tickets use another cipher than the keys), `ipv6`, tests that run on the `host`
instead of in a container, the `race` detector, `replicated` on three OSDs, `soak`. A
replicated suite has [two parts](testing.md#splitting-a-suite), `failures` and
`operations`. The last word is the connection mode of the clusters.

A job should take about 20 minutes, in every workflow and however large the run is.
The longest is a single suite, which takes up to 23. Give some files of a longer job a
common name of their own, or name a long one `*_long_test.go`. After 170 minutes the
remaining cases fail, and so they do when it runs again.

Open the failed job. Its annotation names the case, and the job summary shows
the end of the output and the command that runs it again:

```sh
python3 .github/scripts/tests.py run 'TestCephMapWaitIntegration key_type=aes' --release 20.2.4
```

| Message | Meaning |
| --- | --- |
| `TestX: fail` | An assertion failed. Read the output from the first error. |
| `TestX: skip` | The test skipped itself on a cluster that was declared for it, or in a suite of its area. If the suite cannot serve it, [declare its cluster](testing.md#declaring-the-cluster). |
| `no test passed` | Every test of the cluster skipped. If they need a later release, the cluster lacks `since=`. |
| `TestX: no result` | The process ended first: a panic, a timeout or a cancelled job. |
| `left behind: container ...` | The tests ended, but something was still there a minute later. |
| `cannot pull ...` | The registry did not answer four times. Run the job again. |

The job summary names each test that a cluster left out because its release is too
early for it, such as `without TestX, which needs Ceph 20`.

Run a failed job again only to learn whether the failure repeats. A test that
passes on the second attempt is flaky and needs an issue.

Each job saves an artifact with its own name, such as
`20.2.6 osd role (crc)`, for 14 days. It holds `results.json` with the result and
time of every case, and one directory per case with the logs and observations
that the fixture kept.

## Tested releases

CI tests the [first supported patch](../../SPEC.md#reference-and-release-admission) of
every release: Umbrella 21.2.2, Tentacle 20.2.4, Squid 19.2.8, Reef 18.2.7 and Quincy
17.2.8.

| Release | Areas |
| --- | --- |
| Tentacle 20.2.6, the default and the reference of [SPEC.md](../../SPEC.md#reference-and-release-admission) | All |
| Tentacle 20.2.4 | All |
| Umbrella 21.2.2 | All |
| Squid 19.2.8 | All, without the tests that start with Tentacle, such as those of the daemon roles and of optimized erasure-coded pools |
| Reef 18.2.7 | All but `rgw`, without the tests that start with Squid or Tentacle, such as those with v9 requests. All `rgw` tests start with Squid |
| Quincy 17.2.8 | All but `rgw`, without the tests that start with Reef, Squid or Tentacle |

On a release that does not run every area, `all` and `smoke` mean their tests in its
areas, and a selection that names another area or test is refused. So is a pattern that
reaches one. `RELEASES` in `.github/scripts/tests.py` holds this table. Each area runs every
cluster that its tests declare, except those that start with a later release.
`tests.py list rbd --release 19.2.8` shows what is left.

Reef and Quincy use AES for both keys and service tickets.

On Reef and Quincy, `smoke` runs the smoke tests of `mon`, `mgr`, `osd` and `mds`. The
MDS of these releases knows fewer CephFS features, so some tests leave out a step
there. They ask the MON of the cluster which features exist.

### Later patches

A patch that Ceph publishes after a tested one can be chosen without a change of this
repository, in a `/ci` command, in the workflow Tests and on your machine. It runs the
areas of the last tested patch before it. The tags in the Ceph registry tell which
patches exist, and the fixture checks that the image has the version of its tag.
`all` does not include these patches, so a release pull request does not wait for them.

A patch that the registry does not have is refused. If the registry cannot be read, the
answer says so, and only the tested releases can be chosen until it can.

### Earlier patches

A patch before the first supported one of its release is refused. The library may work
there, but no test covers it, and some tests fail for reasons of their own: they expect
what Ceph added to the release in a later patch.

The native tests also need Python 3.9 or later and `ceph-dencoder` in the Ceph image.
The image of 17.2.8 has Python 3.9 but lacks `ceph-dencoder`, so a test that decodes
stored structures or encodes maps with it cannot run there. The tests in `mon`, `mgr`,
`osd` and `rbd` that need it start with Reef, or leave out that comparison on Quincy.
No `mds` test needs it. The other first patches that CI tests and the later ones
published so far have both. The images of 18.2.0 to 18.2.4 and 19.2.0 lack
`ceph-dencoder` too, and those of 18.2.0 to 18.2.2 have Python 3.6.

## Native vector comparisons

When a pull request changes an encoder, run **Native vectors** on its
branch with the suite and producer from a `compare` row of
`python3 tools/native_vectors.py list`. The same
[command](testing.md#native-vectors) works locally. On Wednesdays the
workflow rotates through the declared pairs, one per week. A missing pair
fails before compilation. A byte mismatch names the first differing segment,
offset, lengths and bytes.

Cold Linux amd64 Docker builds took 7 min 47 s for allocation hints (20.2.4),
7 min 50 s for v8 requests (17.2.8), 9 min 24 s for the OSD role (20.2.4)
and 12 min 9 s for IgnoreCache (20.2.6). A cold MON role run (20.2.4) on
12 cores took 20 min 19 s just to reach the verifier. The compilation step
includes the Boost download and has a 30-minute timeout. The 35-minute job
limit also covers package installation, configuration and the comparison.

Weekly also runs `python3 tools/ceph_diff.py --weekly` and writes the
comparison of the newest supported stable tag with Ceph main and the
latest patches of earlier supported lines to its job summary. It reads source
files without building Ceph. Neither workflow gates pull requests.

## Periodic runs

Periodic runs three times a day, each time one job for each tested release and each later
patch, one after another, so it uses one runner at a time. If the registry cannot be
read, a warning says so and the later patches wait for the next run.

It covers every automatic case in the areas of the release. That is far more than a day
allows, so each job takes the cases with the fewest runs on its patch, then those with
the fewest runs anywhere, until 20 minutes of tests are planned. The remaining ties are
broken by a shuffle that depends on the date.

New patches and tests have run zero times, so they come first by themselves. With more
than six patches, the six with the fewest runs per case get the jobs of a run.

The branch `scenario-history` holds the counts in `periodic.json` and
[the same numbers as a table](https://github.com/JSYoo5B/ceph-msgr-go/blob/scenario-history/README.md).
Do not delete the branch. A test that fails there needs an issue. Periodic opens
none.

## Release pull requests

A pull request to `main` or `support/*` runs every automatic test on every
tested release in its areas. Its required check is `Release tests` instead
of `Integration tests`, so the smaller run of a pull request to `develop` with the
same commit cannot satisfy it.

GitHub accepts 256 jobs in one matrix. Each release is a matrix of its own, and so is
each selection of a `/ci` comment (`native-jobs.yml`), so even this run or
`/ci require all on all` has the same short jobs. All of them together take up to 32
runners at a time, which each release shares by its number of jobs. That decides how
long the whole takes.

The matrices get only the names of the jobs. The artifact `Plan` of the run has their
cases, because GitHub limits the outputs of a job to 1 MB. A `/ci` comment that needs
more jobs than one run can have is refused.

After the merge nothing runs again. `git_flow.py evidence` proves that this pull
request tested the tree of the merge, with every job of every release (see
[Check the evidence](releasing.md#check-the-evidence)).

To rehearse, run the workflow Tests by hand with `all` and release `all`.
Manual and scheduled runs report `Selected tests`. Code checks prefixes the
names of jobs that run on these events with `Extra`. A skipped job may show
its unexpanded name. On documentation-only pull requests, Race detector, Lint
and the vulnerability scans start so their names expand, then skip their steps.
Only a pull request reports the check names that branch rules require.

## Code checks

| Job | Runs |
| --- | --- |
| Unit tests | `make test`, the library with Go 1.25.0, the oldest supported release |
| Race detector | `make race` |
| Lint | `make vet`, `make compile-check` and golangci-lint |
| CI scripts | `make python` and `make actionlint` |
| Vulnerabilities (oldest Go), (latest Go) | `make vulncheck` with the oldest Go that gets security fixes and the latest one |

golangci-lint is the release that `tools/quality/lintcalibration/tools.json`
pins by version and archive SHA-256. The same file pins actionlint and
govulncheck. Weekly checks all three against their latest Go module releases.
The library minimum follows go.mod. The two maintained Go lines follow
setup-go's oldstable and stable aliases.

`make vulncheck` scans the library and its tests with govulncheck for Linux amd64
and arm64, Windows amd64 and macOS arm64, and the development modules for Linux
amd64. `check_vulns.py` decides the result, because govulncheck's JSON mode exits 0
on findings: a vulnerable symbol or package that the code reaches fails, one only
in a required module is listed, and an incomplete stream fails. A weekly run
catches new advisories without a source change.

## Changing the workflows

`test_workflows.py` checks the rules that keep CI cheap and safe:

- No workflow has a `push` trigger or starts when a pull request is merged.
- No workflow uses `pull_request_target`. `ci-command.yml` learns of a new commit
  from the start of Code checks.
- Only Periodic saves the Go caches and the C++ clients, from the default branch.
  Every other job restores them.
- `ci-command.yml` and the two workflows that comment reports hold write
  permissions and run only code of the default branch. The single job that runs
  the pull request has a read-only token and `cache-mode: read`.
- A workflow that starts on a schedule or by hand tests only its own commit,
  because its caches reach every pull request.
- Every job has a short name that does not repeat its workflow, because GitHub
  shows both.
- The names of the required checks exist. `git_flow.py verify` compares the branch
  rules with the same names.

`RUNNERS` in `tests.py` is how many of the account's runners one run of native tests takes.
Every group of its jobs gets a share, the `max-parallel` of `native-jobs.yml`.

A change to `ci-command.yml` or `ci_command.py` takes effect after it reaches the
default branch, because GitHub reads comment workflows from there.

## Advisory reports

Structural review collects type and lint deltas, and Benchmark comparison
measures the packages whose benchmark binary a pull request changes. Each has a
read-only workflow that collects and a second one that runs only code of the
default branch and updates one comment on the pull request. Neither affects the
required checks. An unlinked fork gets no comment; its evidence run has the same
report.

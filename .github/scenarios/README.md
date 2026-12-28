# Native scenarios and CI requests

[CONTRIBUTING.md](../../CONTRIBUTING.md#pull-request-checks) describes
the cluster-free checks. This guide covers native selection, execution and review.

Every pull request gets the `Native baseline` check in `native-baseline.yml`.
The `develop` and `main` rulesets require this check. Both the change plan and the baseline
batch on the pull request's test merge must succeed.

The baseline is `mgr-service.aes256k.ip4.container.managers-0.t-mgrservicecoldbootstrap`.
Its [95-second job](https://github.com/JSYoo5B/ceph-msgr-go/actions/runs/49143548227/job/151174086411)
and the [84-second secure MON ping](https://github.com/JSYoo5B/ceph-msgr-go/actions/runs/49143548227/job/151174090246)
both passed on `9f953f75` in attempt 1 of the same failed periodic run.
These are elapsed job times including setup, from one run.
Cold bootstrap covers MON ticket renewal, cancellation before sending,
MGR activation, service registration and acknowledged close without an OSD.
Its exact test selector makes a missing or skipped test fail.

The baseline and the advisory [ARM64 checks](#runner-architectures) run in
separate workflows so one cannot supply results for the other.
Both keep the plan of `automated-native.yml` for 30 days, run the
standard native test gate and check every result against the plan and
commit with `tools/native_verdict.py` in `automated-native-verdict.yml`.
After a base change, follow the [retarget procedure](#required-pull-request-checks)
to start fresh runs.
Basic CI and Code quality keep their cluster-free checks.
Request other native coverage with `/ci run`.

## Adding a native test

A pull request that adds a native test edits only the files below. It edits
no list, count or file of another area:

- `integration/<name>_test.go`: the native test `TestCeph<Name>Integration`
  and any cluster-free helper test. The doc comment of the native test ends
  with its declarations: one `//scenario:row <id> <name>=<value> ...` line per
  row (the identifier of a row of one test ends in `.t-<name>`), one
  `//scenario:covers <Path>` line per path of SPEC.md's environment scope
  table the test gives native evidence for (or a single `//native:no-path`
  for a fixture-only control that establishes no product path), and last its
  `//fixture:shareable <reason>` or `//fixture:isolated <reason>` line.
  Keep the fixture-only marker outside the `//scenario:` namespace. The
  trusted base planner rejects unknown directives in that namespace even
  when the pull request updates its own validator.
- `integration/fixture/<name>.go`: the capability of a test-specific fixture
  mode, `defineCapability` beside the mode, which the row declares as
  `capabilities=<name>`. On a fixture with its own default selection the row
  also declares the one capability that admits its test there: an existing one
  (`osd-erasure-width` on the four-OSD topology), or a new
  `defineExclusiveCapability`. The public receipts the control writes are
  declared in the same file with `collectDiagnosticFiles`, and so is every
  receipt the test writes into the control directory, by its exact name.
- `tools/osd_pool_mode_<name>_oracle.py`: a new mode of the owned-pool
  oracle, the handler `mode_<name>` marked `@oracle_mode`. The test reads its
  result with `nativePoolResult` into a type of its own.
- `tools/test_ci_rows_<group>_<name>.py`: the row's own checks, when it needs
  more than `validate`, on `ci_row_catalog.RowsTestCase`.

What a row checks belongs in the doc comment of the test that declares it.

## Adding other registrations

Work that comes with a native test, or on its own, is registered the same
way, in files of its own:

- `integration/fixture/<name>.go`: a fixture control, declared beside its
  function with `defineControl("<name>", controlAfterRanked, ...)` or
  `defineRequestControl` (`integration/fixture/control.go`).
- `integration/fixture/<name>.go`: a fixture input, declared beside the code
  that reads it with `var <name>Input = defineInput("<name>", "<fallback>")`
  and read with `p.input(<name>Input)` (`integration/fixture/input.go`); a
  row sets it as `<name>=<value>`, and the native workflow forwards it as
  `CEPH_MSGR_TEST_<NAME>` by rule (`tools/native_env.py`).
- `tools/scenario_checks/<name>.py`: a validation of the catalog, a module
  with `check(context)`, which `scenario_plan.py validate` runs.
- `tools/test_scenario_check_<name>.py`: the tests of that check.
- `tools/native_evidence_<name>.py`: a successful-evidence family
  (`tools/native_evidence.py`).
- `tools/test_native_<name>_evidence.py`: the tests of that family.
- `integration/fixture/rgw_native_<name>_test.go`: a routed RGW checkpoint,
  a `TestRGWNative<Name>Integration` test of the fixture module with its
  `//scenario:row ... rgw_native=1` declaration. A checkpoint that owns two
  managers declares `managers=2` so the routed job summary reports its actual
  fixture size; existing single-manager checkpoints omit it.
- `tools/rgw_native_gate_<name>.py`: that checkpoint's receipt check
  (`tools/rgw_native_gate.py`).
- `tools/test_rgw_native_gate_<name>.py`: its tests, with the accepted receipt
  line as `SAMPLE`.

`tools/test_merge_proof.py` makes branches that each add every file of both
sections and requires them to merge without conflicts and pass the
validators. A local run of the tools suite includes it. Basic CI runs it in
the job `Fixture build and unit checks without a cluster` instead of the job
`Build, lint and unit tests`, which runs the rest of the suite, so the two
required jobs share its time.

## Declarations

Omitting `ceph` selects Tentacle. Set `ceph=umbrella`, `ceph=squid` or `ceph=reef`
on a row with an explicit test and include the matching `ceph-<family>`
component in its ID. The `family` parameter still selects IPv4 or IPv6.
The planner supplies the pinned image. Select these rows by exact ID.
Broad selectors, periodic coverage and release qualification stay on
the reference family. ARM64, Windows, native OSD clients, RGW checkpoints,
patch discovery and successful-evidence collectors remain reference-only.
These observations do not
expand product support.

```go
// TestCephOSDCopyFromSnapTruncateIntegration checks ...
//
//scenario:row osd.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-replicated-pg-reply-v8.t-osdcopyfromsnaptruncate key=aes service=aes mode=crc family=4 stress= runtime=host osd=1 osd_store=bluestore osd_replicas=1 osd_profile=replicated-pg-reply-v8
//scenario:covers CLIENT to OSD
//fixture:isolated ...
func TestCephOSDCopyFromSnapTruncateIntegration(t *testing.T) {
```

- Rows, suite rows and covered paths: `tools/scenario_declarations.py`, their
  one reader. A row selects the test it is declared beside unless it gives
  an explicit `test_run`; a `//scenario:suite` row runs its whole fixture
  configuration. Default coverage (`all`) excludes long rows and rows
  that declare another Ceph family.
- Suite parts: `integration/fixture/suite_part.go`. A suite row whose
  selection outgrows one native job is declared as rows that differ only in
  `suite_part=K/N` (identifier suffix `.suite-part-K-of-N`), one job each;
  part K runs the K-th contiguous slice of the selection Go lists, so the
  parts together run each test once. `TestSuitePartsCoverTheirSelectionOnce`
  (fixture module) requires the parts 1..N, no whole row beside them, and at
  most `suitePartMaxTests` tests per part; a part over that bound needs
  another part on every row of the configuration.
- Fixture sharing: `tools/fixture_sharing.py`. The planner runs selected
  shareable rows of one fixture configuration as one fixture sequence job.
- Capabilities: `integration/fixture/capability.go`.
- Fixed check suites: the jobs of `.github/workflows/platform-checks.yml`
  (`unit`, `fixture-tools`, `race`, `fuzz`, `windows-ceph`).
- Fuzz targets: `fuzz-targets.json` (`tools/fuzz_targets.py`). The `fuzz`
  job runs every registered target for 20 s, one after another;
  `tools/test_platform_fuzz_budget.py` sizes its runner step bound by the
  number of registered targets, so a registration past that bound raises
  the step and job limits instead of shortening the fuzz time.
  In the `fuzz-results` artifact, each `results.json` row lists new corpus
  files from a failed or timed-out target under `inputs`. Copy a listed file
  to the same path in the checkout and run the replay command from the log.
  Existing seeds stay in the checkout. Failed jobs retain results for 14 days
  to allow a second week for replay. Other jobs keep the usual 7 days.
- Windows fixtures: `PROFILES` in `tools/windows_interop.py`. The
  `windows-ceph` job starts one fixture per listed catalog row, in turn,
  inside a dedicated WSL2 distribution; `integration/windows-fixture.sh`
  gives it the row's environment from `scenario_plan.py env`, and only
  host-runtime IPv4 rows qualify. Windows test executables then run that
  row's fixed tests through the loopback relay, so the Linux row of the same
  identifier is their control. A further fixture starts only after the
  previous cleanup was confirmed. `tools/test_platform_windows_budget.py`
  sizes the job and driver step bounds by the listed rows.

### Adding a release pin

Add the stable version, release number, full tag commit and matching
multi-platform image digest to `tools/ceph_releases.json`. Check the
image's source label and daemon version against the tag. Copy the file to
`integration/fixture/ceph_releases.json` and run planner validation,
the release definition tests and the fixture tests. Add the selected
source's submodule commits to `tools/native_builder.py` before encoding.
Keep previous receipts and their digests intact. When the definitions change,
review the complete file and set `approved` in `automated-native.yml` to its
SHA-256 (`shasum -a 256 tools/ceph_releases.json`). Automatic PR checks use
the base tools with that verified data for planning, execution and verdict.

Every other controller takes the image from its own definitions. It refuses
native rows of a revision that pins another version, commit or image for
the row's family. `/ci run` and every mode of the release workflow refuse
before dispatch. Every native job repeats the comparison with
`tools/release_pins.py` before it pulls an image. Check a pin change with
the automatic PR checks, then run qualification once the change is on the
default branch. A revision that is
behind the default branch's pins needs a merge first.
The verdict requires the planned image in every result and lists the images
of the accepted jobs.

From the repository root run:

```sh
go -C integration/fixture run . encode-osd-alloc-hint -ceph umbrella -cache /tmp/sdk -output /tmp/alloc-hint-native-provenance.json
```

The runner separates caches by source commit. Store the proof and hex
files in the package's `testdata/<family>/`. Reference vectors stay in
their existing locations. Check the producer, source and byte digests
separately from product parity. Another family's MDS encoding requires
its own reviewed archive digest first.

## Local commands

For a release observation use either
`mon-mgr.aes256k.ip4.ceph-umbrella.t-ceph` or
`mon-mgr.aes.ip4.ceph-squid.t-ceph` as `ID` below.
The terminal record compares
`planned_ceph` with `observed_ceph` from the manifest and stores `ceph_check`.
Another family's result requires a matching daemon version, commit and image.

```sh
python3 tools/scenario_plan.py validate
python3 tools/scenario_plan.py list
python3 tools/scenario_plan.py rows
python3 tools/scenario_plan.py sharing
python3 tools/scenario_plan.py plan --select group:rbd --select windows-ceph
python3 tools/fuzz_targets.py verify
```

`validate` also runs the fixture's admission tests, so the tools need the
fixture module's Go (1.26 or later). Docker integration runs on an
authorized Linux runner. A reproduction runs one row (identifier `ID`) with
the environment the catalog gives it. This command only runs the fixture.
Exit zero can include a skipped or missing test. For evidence, use the CI
snapshot and verify steps in `native-scenarios.yml` as well.

```sh
(
  env_lines=$(python3 tools/scenario_plan.py env ID) &&
  eval "$env_lines" &&
  sh integration/run.sh
)
```

The assignment keeps a failed lookup's status, so the runner never starts
with the shell's own environment; `validate` refuses a documented `env`
lookup in any other form.

## Fixed commits, release qualification and replay

### Automatic qualification

The automatic routes in `release.yml` are opt-in. Leave the repository
variable `QUALIFICATION_STAGE` unset until the trusted workflow is installed.
Use the [branch policy](../../docs/contributing/releasing.md#check-branch-eligibility-offline).
Set `QUALIFICATION_SUPPORT` to space-separated registered maintenance
branches only. The default list is empty. Before registering a branch,
account for fork PRs into that branch. At the full stage a workflow
request can trigger the entire matrix without waiting for the signal
job to run or pass.

1. Set the stage to `plan` after verifying protection of each publication
   branch. Open, reopen or synchronize a promotion or maintenance PR, or
   retarget one to a publication branch. Check the plan artifact against
   the PR number, target, base SHA, head SHA, workflow SHA and test merge.
   Verify that the merge parents are the target branch tip resolved at
   planning and the event head, in that order. The PR's recorded base SHA
   can lag behind the branch. Only the test merge SHA is tested.
   For a protected publication push, check the previous and pushed commits
   against `before` and `after`. This stage runs no test matrix.
2. Set the stage to `full` for independent trial runs. Compare the native
   and platform coverage with a full plan even for documentation changes.
   Exercise a retarget and overlapping updates. The controller checks the
   current PR and resolves the target branch again at verdict time.
   Discard the run if the tip, target, head or test merge changed. If GitHub
   is computing the merge, the controller retries four times over 15 seconds
   and rechecks both refs each time. If no matching merge is available,
   resolve any conflict and reopen
   or push to get a fresh event. Each push keeps its own exact revision.
3. Unset the stage to stop new automatic plans. Neither stage changes a
   ruleset, authorizes a release or replaces the manual evidence command.
   Verify full results before considering any separate enforcement change.

The default branch listens for the completion of
[PR target](../workflows/pr-target.yml). This separate `pull_request`
workflow needs no permissions or checkout. Its run name suggests the
activity, target and PR number. A `requested` event still carries the PR
title in place of that name. Rerunning a signal starts no controller job. A title or body edit signals `text` and
starts no controller job. The controllers share no cancellation group. After validating the live
PR, the check publisher requests cancellation of older active release
controllers for that PR with a different head. The verdict still
rechecks the live refs if cancellation races with completion.

Treat the signal as untrusted. The release controller checks the source
workflow path and event, then matches the run's head repository, branch
and SHA and the proposed target against the live PR at planning and
verdict. It also checks the PR association when GitHub supplies one.
The plan records the signal run ID separately from the controller run ID.
No artifact, job output or success from the signal selects a commit.
Pushes use the protected publication workflow revision. The controller
reads candidate declarations as Git objects. Candidate checkout is
explicitly enabled for the pinned merge only in planning and isolated
read-only test jobs. Test jobs inherit no secrets, persist no credentials
and cannot save shared caches. The separate summary checks out only the
controller. It treats result artifacts as data and withholds the issue
token from PR verdicts.

The full PR controller opens `Release candidate validated (main)` or
`Release candidate validated (support/0.1)` (substitute the registered
target) on the exact test merge. Inspect the merge commit's check runs
for that literal name, GitHub Actions app ID 15368 and the controller
run link. Pin the context and integration ID in the target ruleset.
The app ID identifies Actions, so also review the trusted workflow and
its token grants. Keep all basic and requested checks independent.
The controller completes its own check ID only after matching the plan
digest, current PR, native verdict and every expanded platform and native
job. An interrupted run can leave an unfinished check. Run a fresh
qualification before merging. A manual run cannot refresh this check.

GitHub lists that check on the test merge, not among the PR's checks. To
follow a run from the PR, open `Release qualification progress (main)`
(or the registered target). [qualification-progress.yml](../workflows/qualification-progress.yml)
posts it on the PR head when the controller starts and ends and refreshes it
about every 15 minutes in between, subject to GitHub's schedule delays. It names the test
merge, run and attempt, counts the native and platform jobs by state, and
links each failed job with its scenario ID as soon as a refresh sees it.
Skipped, cancelled and missing jobs are listed apart and never count as passed.
If the plan of a finished run is missing, expired (PR plans are kept for 30
days) or not the published one, the check fails and says so.
Each attempt has its own check. The current run is the newest one for the PR's
present head and target. Unfinished checks of any other run or an earlier
attempt are closed and can no longer be updated. The check is a report. No ruleset
or verifier reads it, and only `Release candidate validated` admits a merge.

The PR summary retains `promotion-<run>-<attempt>` for 90 days.
`receipt.json` binds the execution, merge tree, ordered parents, plan
and coverage to the SHA-256 of canonical `jobs.json`. The check summary
contains the receipt digest. Job IDs are from the latest listing.
Start times identify carried jobs across attempts of the same plan.
The receipt also keeps the first failed workflow attempt per job, even
when it ended before recording a native result. The pre-tag summary
reports that investigation separately from a retry inside a job.
Missing early cleanup evidence is marked unobserved.
Native entries include observed image and Go versions, cleanup and
recovered parent names. Platform entries use the declared toolchains
and job conclusions. Raw failure logs stay in separate artifacts.

A full protected push computes fresh coverage before comparing the
unique merged PR, ordered parents, both trees and its latest matching
candidate among the most recent 100 signal controllers. The decision
checks the GitHub artifact digest, check summary, execution windows and
complete job listing. Missing data or a failed comparison dispatches
the full matrix. The push summary verifies reuse again before accepting
two skipped suites. If evidence changes after dispatch, rerun all jobs.
The push artifact records either the source receipt digest or fresh jobs.

### Manual qualification and observations

Dispatch `release.yml` on `main`. Pass a full lowercase Git commit SHA.
The workflow and verdict code come from the dispatcher commit.
The tested checkout and the catalog rows come from the selected commit.
Before first use, run a rehearsal, record its run ID, attempt and outcome
in the release preparation issue, and inspect both MON/MGR results.

```sh
sha=$(git rev-parse HEAD)
gh workflow run release.yml --ref main -f mode=rehearse -f sha="$sha"
gh workflow run release.yml --ref main -f mode=qualify -f sha="$sha"
python3 tools/release.py evidence --sha "$sha" --run "$run" --attempt "$attempt"
```

Choose one dispatch at a time.
Only `qualify` accepts a release candidate, which must be reachable from
the dispatch commit on main. Run `evidence` with authenticated GitHub CLI,
the controller checkout and the candidate Git objects available locally.
The expected job names come from that checkout.
It compares the workflow, event, run, latest attempt, candidate and complete
job set with the API. GitHub lists carried successes in the latest attempt
when only failed jobs run again. The verifier requires that listing to be
complete. It never fills gaps from earlier attempts. The verifier reads
the platform workflow at the run's controller SHA. Older controllers
require the platform and per-batch allocation jobs. Current controllers
reject these extra jobs. Offline dispatch reconciliation ignores historical
allocation jobs when matching scenarios.

The native verdict uses the planning attempt recorded in the frozen plan.
Retries can reuse earlier results under that plan. Rerunning the plan
excludes artifacts from before the new planning attempt, even when the
candidate is unchanged. A changed candidate, including a
documentation edit, needs a new qualification.
Rehearsal, replay and representative campaigns only record observations.

`tools/release.py` owns the release scope.
It schedules every reference-family row on Linux amd64, including long rows,
and the representative MON/MGR, OSD and MDS rows on Linux arm64.
Each row gets its own fixture so a failure cannot truncate another row.
All five platform suites run, including the Windows IPv4 relay profiles.
The qualification verdict checks the frozen plan, each native result and
the platform workflow. A skipped, canceled or missing job blocks acceptance.

The qualification artifact stores a version 1 `coverage` manifest and
`coverage_sha256`. Hash the compact, ASCII-escaped JSON with sorted object
keys and no trailing newline. Native rows sort by architecture and scenario.
Each carries the dispatch parameters, planned Ceph family, resolved image and selector.
An empty `test_run` selects the fixture default for those parameters.
The manifest also records the platform jobs, ordered Windows suite selectors
and pinned candidate and controller images. The candidate SHA, planning
attempt and batch layout stay outside the digest. Compare the full manifest
and its digest against a fresh qualification plan. Equal coverage alone
does not authorize publication or reuse a successful run on another SHA.

Only qualification gives a native scenario a second job budget.
After runner exit 1, a final Go FAIL and a complete set of parent results,
`tools/release_retry.py` checks the first cleanup and waits for the reaper
to disappear. On the same runner, a fresh fixture runs just the failed
parents once. A panic, signal, build failure, skip, incomplete result,
ambiguous selector, missing cleanup proof or routed RGW stream failure
refuses the retry. Platform checks never retry automatically.
The original log, test report, diagnostics and cleanup inventory remain
in `first-failure-<run>-<attempt>-<batch>-<index>`.
A passing retry determines the test outcome, subject to the ordinary
evidence and cleanup gates. For manual qualification and
publication pushes the summary must also record a Bug issue for the
recovered job identifying every failed parent. For PR trials, inspect
the retained failure and record the issue manually before relying on it. Investigate it
independently. A repeat failure blocks qualification.
An environment failure requires replacement evidence on the same candidate.
Cancel a run with a confirmed blocking defect and qualify the corrected
candidate afresh. A documented known issue cannot turn a failed job green.

For diagnosis, supply native row IDs or native groups and an optional
architecture as for a reviewer request. Repetition takes 1 to 10 rounds,
at most 100 native jobs and 3000 planned native job-minutes in total.
Each repetition counts the full build allowance for jobs staging OSD clients,
even if the cache later supplies them.
Each round is an independent batch in `qualification-plan-<run>`, with
one-based `repetition_id`. Its zero-based batch number identifies the
corresponding scenario artifacts. No round substitutes for another.

```sh
gh workflow run release.yml --ref main -f mode=replay -f sha="$sha" \
  -f selectors='mon-mgr.aes256k.ip4' -f repetitions=3
```

### Representative campaign

To compare the same three Linux amd64 scenarios across fresh fixtures,
dispatch `representative` explicitly. Omit selectors. The trusted planner
reads the literal `EXTENDED` dictionary in `tools/automatic_native.py` at
the requested SHA without importing it. Each of `control`, `osd` and `mds`
must name one distinct scenario declared at that SHA. A missing declaration,
duplicate key, shared ID or unknown row stops planning. The recovery row
and change-based PR selection do not participate.

```sh
sha=$(git rev-parse HEAD)
gh workflow run release.yml --ref main -f mode=representative -f sha="$sha" -f repetitions=3
```

The Plan job shows the SHA, total jobs and reserved job-minutes, then
each repetition's batch, job index, area, matrix, image and selector
before native jobs can start. To preview without dispatching, run
`python3 tools/release.py plan --mode representative --sha "$sha" --repetitions 3 --output plan.json`
in a checkout at that SHA with the campaign tooling. The same replay
limits apply, including the cold build allowance.

Each batch repeats all three rows in separate jobs without qualification
retries. Match `r1/a2` (round 1, attempt 2) to batch 0 in
`scenario-<run>-2-0-<index>-<scenario>`. Check `result.json` and
`cleanup-inventory.json` together. Both must confirm verified cleanup.
The Observation summary groups each scenario by architecture, Go version
and pulled image ID after checking the pinned image and both commits.
An unmatched configuration, missing job or failed round fails the campaign.
A later pass under the same frozen plan leaves the failure visible.
These observations cannot qualify a release or update scheduled history
and its sampling counters.

## Requesting native CI

Every native job is named by `.github/scripts/native_job_names.py`: the test
first, then the settings that set the row apart, such as
`CephFS held flock split cut · CRC IPv4 host`. A name omits the settings most
rows share: AES256k secure mode over IPv4 in a container, BlueStore outside OSD
rows, one OSD and the legacy PG profile. `CRC` implies an AES key unless the
name says otherwise. `+2 tests` counts the further tests of a suite, and a
fixture sequence shows its first test and row count. Two rows of a batch that
would share a name also show their scenario IDs.

The name is for reading. The job's `Scenario` step is titled with the exact
scenario ID and prints every row of a sequence, and the job summary repeats
them. Use those IDs to request or replay a row. A qualification plan freezes
its names as `names` in each batch, where the verifiers and the
[PR report](#automatic-qualification) find each job.

```
/ci run [arch:arm64] <scenario-id | group:<group> | unit | fixture-tools | race | fuzz | windows-ceph | all> ...
```

One command per comment, on its own line, with at most 20 selectors
(`arch:arm64` counts as one; see "Runner architectures"). Only
owners, members and collaborators are accepted; quoted and fenced lines are
ignored. `group:checks` selects the five check suites. Dispatch manually only on
the default branch. Use the repository default, `develop`, for `--ref`.
This selects the trusted controller. With no PR, the controller
resolves the tip of `develop` at admission unless you specify `branch=main`.
An unavailable branch fails the request. A PR number selects its current head and base branch,
just like a comment. Supplying both inputs is refused. The summary records
the target and exact tested commit.

```sh
gh workflow run ci-command.yml --ref develop \
  -f selectors='mon-ping.aes.ip4.crc.host.t-monping'
gh workflow run ci-command.yml --ref develop -f branch=main -f selectors=unit
gh workflow run ci-command.yml --ref develop \
  -f pull_request=123 -f selectors='unit fixture-tools'
```

### Periodic coverage

Dispatch `gh workflow run periodic.yml` on the repository default branch
for the default catalog (reference rows except long rows) and every check suite.
Every day at 03:17 UTC, the workflow keeps every fixed check and samples
up to 21 default native rows there.
With six parallel jobs, 21 rows take four waves before fixture sharing.
Eight of 21 slots go to the least observed rows, with random tie breaking.
The remaining 13 are drawn uniformly without replacement from the rest.
An absent history branch starts all counts at zero. Read errors stop planning.

The source follows the repository default, `develop`. A default other than
`develop` or `main` and any non-default ref are ineligible. Plan and History check the
current default again before writing because a rerun retains its event.
Read-only recovery still uses the original run ID and commit. An old-source
rerun cannot publish observations after the switch.

Before [changing the default](../../docs/contributing/releasing.md#switch-or-restore-the-default-branch),
drain periodic runs and make sure both branches contain these guards.
Check the next scheduled run's ref and commit. Keep the same protected `scenario-history` branch, plans,
attempt files and counters. Never reset or copy the history. Start a fresh
run on the active branch if an old writer was refused.

Attempt one hands the selection to the Plan job through the 30-day
`native-plan-<run>` artifact. A full rerun can remove that artifact.
Before dispatch or deferral, Plan freezes the selection on the protected
`scenario-history` branch in `plans/<run>.json`, bound to the run ID and
source commit. Both scheduled and manual runs use this store. A rerun reads
the original plan without drawing or uploading again. A missing or conflicting
plan fails the run. If the first attempt failed before persistence, start a
new run. Verdict and History independently retrieve the plan and compare
its SHA-256 digest with the dispatched selection.

A scheduled run defers both matrices for active manual `release.yml`
dispatches, including rehearsals, replays and representative campaigns.
Full automatic candidate and publication runs count from queue entry,
including reruns regardless of creation date. The title is an early
scheduling hint only. For older runs without a marker, a non-skipped matrix job
in any attempt signals demand, even before the rerun creates jobs.
Ignored edits and plan-only trials with no such jobs do not defer a sample. A deferred run supplies no verdict or history. Rerun all jobs to
resume the same plan. Each scheduled fixture job checks again before launch.
A late conflict fails that job so a partial run cannot pass. Already running
fixtures finish normally. Manual runs do not yield. Both paths keep the
ordinary failure annotations, diagnostics and aggregate verdict.

### Requiring requested CI before a merge

Use a separate PR comment for each command. The same authorization, selector
limits and same-repository restriction apply as for an advisory `/ci run`.
Manual scenario dispatches and advisory runs never change a requirement.

1. Post `/ci require group:checks mon-mgr.aes256k.ip4` to require that set
   of selectors together. The trusted planner validates the entire selection
   on the captured head before the bot records it. Selector order and
   duplicates do not matter. Repeating an active requirement starts no run.
2. Wait for the bot's acknowledgement with the selection, commit and run.
   A command waiting in the PR queue has no effect yet. The fixed commit
   status `Required requested CI` goes pending before registration. If a
   request ends without an acknowledgement, check the run and the PR
   comments before posting again.
3. After a push, retarget or unsuccessful run, post `/ci retry` without
   arguments. It runs the least recently attempted selection still missing
   a pass on the current base branch and head SHA. Repeat for other
   outstanding selections.
   Separate requests keep architecture limits and long-row opt-ins intact.
   A GitHub job re-run cannot replace a reviewer retry. If a selector was
   removed, require its replacement first.
4. To withdraw a requirement, explain why and include the exact selector
   set on its own line, for example
   `/ci drop mon-mgr.aes256k.ip4 group:checks`. A subset or a new selector
   cannot remove it. The original registered names remain valid for removal
   even if the current catalog no longer has them.
5. Before merging, check that all requests were acknowledged and the
   current head shows a successful `Required requested CI`. Read the latest
   bot records for this PR. Only the current attempt of each selection on
   this PR, base branch and head SHA counts. A retarget leaves the
   requirement pending, even on the same head.
   Retry older requirements recorded without a base. A run-specific
   `ci-command/run-*` status alone never clears this gate.
   All open PRs sharing a head must qualify for its single status.
   A pending status with a finished run
   means a result may be missing. Retry the selection. An unreadable or
   edited bot record fails the gate. Investigate it before retrying.

The gate runs from the default branch when Basic CI, Code quality or
PR native is requested for a PR.
If no open PR still uses the signaled head, the gate logs that result
and leaves the status unchanged. A manual refresh requires an open PR.
A failed lookup still triggers the error status on either path.
A manual base change runs PR target with `edited` in its run name. The gate
reads that name when the signal completes, so the old status can remain for
as long as the signal waits for a runner.
The gate takes only the head SHA from the run and checks the live target
history. PR target never counts as one of the three required runs.
Like other PR workflows, the signal can be absent during conflicts, on
branches missing the workflow or when fork approval is needed. In that
case reject the old status and use the refresh below. Confirm the new
status ID and target history before merging.
On branch deletion the gate checks open PRs still targeting the deleted branch and
those whose latest automatic move was from that branch. The gate marks
affected heads pending before reevaluating them. This path does not
depend on delivery of an edit event for an automatic move. Title and
body edits leave the shared status unchanged. Every publisher checks
the latest successful manual or automatic base change on each PR
sharing the head. Even without requested selections
the status stays pending until all three workflows have fresh PR runs
linked to that PR, target and head after the change. An old rerun keeps
its original creation time. A missing PR association or a creation time
in the same second as the change cannot establish freshness.
A maintainer can refresh a head after a missed event or a shared PR closes
with `gh workflow run requested-ci-gate.yml --ref develop -f sha=<full-sha>`
(substitute the full head SHA). The `develop` and `main` rulesets require this status,
including on Dependabot PRs with no requested selections.

### Long rows

An ordinary native attempt has 45 minutes and a fixture sequence 120.
A job staging native OSD clients reserves another 35 minutes once per job
for a possible build. The ordinary job limit is then 80 minutes, or 125
for qualification with its second 45-minute window. The fixture deadline
includes the extra 35 minutes only if the clients were rebuilt. A verified
cache hit keeps the original deadline. Both paths still charge other setup
and reserve time for cleanup and reporting.

Within that 35-minute step, package installation has a 25-minute limit
and can download up to ten packages concurrently. This leaves at least
ten minutes of the step budget before container overhead for fetching
sources, configuring Ceph, compiling and verifying the four clients.
A package timeout reports the last observed phase and fails preparation
before the fixture starts. It cannot trigger a test retry.

A row whose measured interval exceeds the ordinary window is a long row.
The trusted `tools/scenario_plan.py` lists its parameter value in
`LONG_ROW_MINUTES`, and
`native-scenarios.yml` honors exactly the listed budgets. Today these are the
two 60-minute OSD soak rows (`osd_soak=60m`), 90 minutes each:

```
/ci run osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.osd-soak-60m.t-osdsoak
```

```
/ci run osd.aes256k.ip4.osd-store-bluestore.osd-replicas-3.osd-soak-60m.t-osdsoakfailover
```

Release qualification includes both long rows. Outside qualification,
a long row runs alone on its own fixture and is planned only when a request
names its identifier: `all` and `group:` leave it out and say so, so neither
the periodic run nor a broad request starts it. Requests on one pull request
are served one at a time, so the two commands above run the workloads one
after another, at most 180 job-minutes in all. No row sets its own budget
(`job_minutes` is the planner's), and a pull request cannot add a budget,
because the planner and the workflow are the default branch's.

GitHub generates at most 256 jobs from one matrix, so both controllers cut
the planned native jobs, in order, into batches of at most 256
(`scenario_plan.py plan` prints each job once, in its batch) and call
`native-scenarios.yml` once per batch, one batch after another. A fixture
sequence never spans two batches. Their conditions and the platform checks
read only the small outputs of `scenario_plan.py outputs` (`native`,
`has_checks`, `checks`); the plan itself stays in a file, one job output and
one batch per workflow input, never in a step's environment, where Linux
limits one string to 128 KiB.
A job's artifacts are named by its batch and its index within the batch
(`scenario-<run>-<attempt>-<batch>-<index>-<scenario>`, and likewise
`ceph-diagnostics-` and `native-success-`), and only the first job of the
first batch writes the scheduled run's shared image cache. A read-only
verdict job reads every `scenario-*` result and the dispatched plan. It
uses the `native-plan-<run>` artifact for requests and the protected branch
for periodic runs. `tools/native_verdict.py` requires exactly one accepted
result on the requested commit for every planned job. A missing, failed,
skipped or canceled job fails the request or the periodic run.

### Native failures and retention

Start with the native job summary and its `scenario-*` artifact.
In `result.json`, `preparation` records each step's outcome and conclusion.
A failed optional cache restore or load can have a successful conclusion
when a registry pull or a local build can replace it.
The aggregate verdict reports a blocking preparation failure separately
from a failed native test.
The fixture and reaper pull histories show each attempt.
Only transport errors and HTTP 5xx permit another attempt.
An HTTP 4xx or an unrecognized failure stops the pull immediately.
For an `other` outcome, the job log and `pulls.<role>[].diagnostic` in
`result.json` show up to three distinct known error phrases per stream.
`redacted` means the stream contained no recognized phrase. `no output`
means both streams were empty. Raw Docker output is never copied into
these diagnostics. The phrases do not determine retries.
An interrupted attempt may have only a start record.
If the runner dies before the recorder can run, the missing result fails
the aggregate verdict.

The dispatched native plan and scenario results stay for 30 days,
covering the failed-job re-run window.
The failed diagnostics and reviewed success bundles have separate,
shorter lifetimes of 14 and 7 days respectively.
Each qualifying native job also keeps a compact
`native-qualification-<run>-<attempt>-<batch>-<index>` record for 90 days.
It includes the tested and controller commits, image, phases, cleanup,
retry details and SHA-256 hashes of available logs and reports.
A missing hash means the corresponding file was unavailable.
An expired artifact is no longer verifiable evidence.
The permanent summary belongs in the GitHub Release notes.

To check failed-test retention, run `gh workflow run diagnostics-proof.yml`
on the [repository default](../../CONTRIBUTING.md#default-branch-automation).
The workflow stages one test from `tools/testdata` only in
its disposable checkout and builds an independent reference binary.
The test deliberately fails after a real MON command reply.
The job compares the running binary and embedded test source hashes
with the reference build and checked-in source, checks the container
image identity and verifies cleanup.
It checks the diagnostic files before upload, downloads the same job's
archive, and verifies the complete entry list and each file hash again.
An incomplete original is a write failure.
A changed or missing downloaded file is a corrupt download.
The successful proof still records a failed native test and cannot
satisfy a native scenario request.

#### Inspecting retained files offline

Run `python3 tools/archive_audit.py ceph-diagnostics.zip` on one saved
Actions ZIP or substitute the directory containing `ceph-tests.log` and
`ceph-diagnostics/`. The command reads files in place and never extracts,
uploads or reruns anything. It refuses unsafe paths, links and duplicate
ZIP names. An unreadable archive appears as `.` in `unreadable`, which
records read, decompression and CRC failures. A readable metadata file
that fails JSON decoding or lacks a nonempty object appears separately
in `invalid_metadata`. It supplies no fields and does not change byte
integrity. A truncated JSON file can match the producer's original hash.

If available, add `--hashes diagnostics-hashes.json` with the original
write-time map of relative names to SHA-256 digests. The controlled proof
uses this file on the runner and does not upload it with the diagnostics.
Without an independent list the tool cannot establish missing or extra
entries or confirm integrity. A digest computed from the download itself
cannot establish what the producer wrote.

`integrity` compares the download with that list. `producer` describes
the provider and crash reports' own complete flags. A matching download
can contain partial reports. Unexpected and mismatched files supply no metadata.
`cleanup` comes from the bundled inventory when available. Supply
`--result result.json` from the matching scenario artifact (same run,
attempt, batch and index) to also display its reported `result_cleanup`
and `test_result`. These are separate statements from the supplied file.
The tool cannot bind a detached result to a ZIP or infer a test outcome
from a filename. Missing metadata stays unknown.

#### Reconciling a native dispatch offline

Save the periodic native plan or frozen history plan and the complete
REST jobs listing **for one attempt**. Combine all pages into one jobs
array. Keep `id`, `name`, `run_url`, `run_id`, `run_attempt`, `labels`,
`created_at` and `started_at`.
Do not combine listings from different attempts. For a qualification
plan use `--workflow qualification` to match the names frozen in the plan,
or the scenario IDs of an older plan without names.

This reduced example keeps the first three positions from periodic run
51033050630, attempt 1, and only one job. Repository and IDs are synthetic.
Run from the checkout with a temporary directory for inputs.

```sh
sample=$(mktemp -d)
cat > "$sample/plan.json" <<'JSON'
{"batch_ids":[0],"batches":[{"batch":0,"include":[
  {"scenario":"mds-cephfs-fcntl-recovery.t-mdscephfsfcntlrangerecovery"},
  {"scenario":"mds-sessions.t-mdssessions"},
  {"scenario":"mon-mgr.aes256k.ip4.crc.host"}
]}]}
JSON
cat > "$sample/jobs.json" <<'JSON'
[{"id":1,"run_id":7,"run_attempt":1,"labels":["ubuntu-24.04"],
  "run_url":"https://api.github.com/repos/example/client/actions/runs/7",
  "name":"ceph (0) / 2 mon-mgr.aes256k.ip4.crc.host"}]
JSON
python3 tools/dispatch_join.py example/client 7 1 "$sample/plan.json" "$sample/jobs.json"
rm "$sample/plan.json" "$sample/jobs.json"
rmdir "$sample"
```

Positions 0 and 1 are missing from the sample. Position 2 is observed
on the amd64 runner label. The planned entries refer to zero-based
positions in the output jobs array, which also retains unrelated jobs.
On reruns, GitHub can assign a new ID and `run_attempt` to a carried
job. The report keeps that number in `listed_attempt`. A start before
record creation indicates a carried execution. In attempt 2 it belongs
to attempt 1. On later attempts the listing alone cannot identify which
earlier attempt ran it. An unknown execution `attempt`, including one
with missing or invalid rerun timestamps, supplies no history evidence.
An explicitly earlier listing also counts as carried. Duplicate or ambiguous
matches cannot supply execution evidence. For a raw periodic plan add
`--sha` with the tested commit. A frozen plan already includes it.
Repeat `--history runs/RUN-ATTEMPT.json` for the relevant saved attempts
to display checkout and test fields from a unique matching native history
row. Use history from the same repository, as those rows omit repository
identity and Actions job IDs. The report makes no API calls, dispatches
nothing and never replaces the native verdict.

### Scheduled native history

The scheduled `periodic.yml` run on the default branch has a separate History job.
It records Linux native jobs (including fixture sequences), the race run
and each Windows relay fixture. Manual dispatches, pull requests and release
qualification do not publish observations. Verdicts never consult
observations or classifications.

Before the first periodic run, a repository administrator applies
[`scenario-history.json`](../rulesets/scenario-history.json) as a branch
ruleset. The writer checks the effective `rules/branches/scenario-history`
for deletion and non-fast-forward protection and refuses to publish if
either is missing. It creates the orphan branch on the first successful
push and retries racing pushes by reading the new tip and merging the data.
Only Plan and History receive repository write permission. Both use the
default branch workflow revision and check the same branch protection before
writing. A plan alone creates no observations and leaves counters unchanged.

On `scenario-history`, `runs/<run>-<attempt>.json` holds an immutable array
of `ceph-msgr-scenario-history/v1` rows. The key is the run ID, attempt,
job kind and first profile in execution order. The row keeps all profiles,
the tested commit and tree, workflow commit, phase outcomes, observed
suite/test results and input hashes. A repeated row is idempotent. A change
to an existing row fails publication. A retry of the writer can recover
earlier receipts from the same run and tested commit while they remain
available. The job retries each artifact download once from an empty
directory. After a second failure it publishes nothing and reports the
recovery, which is to rerun only the History job before the artifacts
expire. Platform snapshots must match the run, attempt and job in their
artifact name. Newly recovered failures get notices for their original
attempt, counting only earlier observations. Replaying stored rows adds
no notices. A missing job supplies no observation.

The writer rebuilds `periodic_counts` in `summary.json` from the unique
attempt records. Each complete native job with a parent pass or failure
counts once for each profile in its sequence, across source revisions.
Cancelled jobs, partial sequences and platform jobs contribute nothing.
These scheduling counts are separate from evidence of individual test success.

`summary.json` groups rows by the ordered profile set, job kind, architecture,
pinned image and resolved image ID, Go version, workflow revision and build
key (source tree, platform, toolchain and job configuration). Missing identity,
architecture mismatch and cancelled or unstarted tests cannot contribute.
Only terminal parent PASS and FAIL outcomes count. A notice for each failed
parent reports how often it failed in earlier comparable attempts that ran it.

For each suite/test, fewer than two observations yield `insufficient_samples`.
Only passes yield `confirmed_pass`. Failures only, with the same set of
failing parents each time, yield `deterministic_failure`. Differing failure
sets yield `confirmed_fail` when every observation failed. A mix of passes
and failures yields `suspected_intermittent`. These labels describe the
record. Even a deterministic pattern does not identify a cause. The first
failure stays visible after a later pass.

### Native runner budget

Each scenario matrix requests up to six runners at once. Controllers
with multiple batches dispatch one batch at a time. As soon as a matrix
place opens, the next eligible job can request a runner. No native job
holds a shared concurrency group and there is no repository-wide ceiling.
Once prerequisites finish, delay comes from the per-run limit or GitHub
runner availability. Concurrent runs can use the entire hosted capacity
shared with other repositories.

Automatic PR checks still cancel superseded runs. The request queue
orders commands per PR and the status queue serializes status writes.
Neither assigns runners. The planning step attaches indexed display
names to the matrix output and leaves the frozen plan unchanged.
Campaigns keep their exact scenario IDs.

Reproduce the equal-duration native cost model with
`python3 -m unittest discover -s tools -p test_release_scheduling.py`.
The command prints the current batch sizes, total job intervals and
elapsed waves. With equal job durations and no retries, serial and
six-wide execution consume the same total runner time, one interval
per job. To calculate elapsed time with six available runners, divide
each batch size by six, round up each result and add the results.
The next batch starts only when the previous one finishes.

For a single full qualification, add all expanded platform jobs to
the widest native wave. Include the concurrent check opener for a PR.
Plan finishes before these jobs and summary follows them. The test
checks that this peak leaves at least eight of 40 places available to
other triggers in an otherwise idle pool. Independent runs do not
coordinate their peaks.

Considering native jobs alone, two runs with six ready jobs each can
request 12 runners. Seven such runs can request 42, enough to fill
a 40-runner pool with two requests waiting. If peers already occupy
eight runners, the same demand can fill the other 32 with ten waiting.
The eight places in that example are already in use. Concurrent runs
have no guaranteed reserve. The wave model excludes platform jobs,
setup, retries and differences in row duration.

Measure completed attempts with an authenticated GitHub CLI.
Pass overlapping runs together to measure their joint peak.

```sh
python3 tools/ci_measurements.py 49143548227/1
python3 tools/ci_measurements.py 49204746657/1 49204743099/1
```

The tool counts assigned jobs, including failures, and identifies native
jobs by their workflow steps.
Runner minutes cover start to completion without billing multipliers.
Acquisition delay covers creation to start, including time waiting for
matrix capacity, and excludes time before GitHub created the job.

Historically, [periodic attempt 1](https://github.com/JSYoo5B/ceph-msgr-go/actions/runs/49143548227/attempts/1)
used 2,083.37 native runner minutes over 431 native jobs.
Median acquisition delay was 4,289 seconds.
The peak reached ten because eight scenario jobs overlapped both platform
fixtures.

### Discovering and adopting Tentacle patches

Run `gh workflow run patch-discovery.yml` on the
[repository default](../../CONTRIBUTING.md#default-branch-automation) for observations only.
`patches.json` beside this guide lists up to two additional upstream
Tentacle images by tag and immutable multi-platform index digest.
`tools/patch_discovery.py` selects the MON ping rows because each
compares named replies with independent native pings while MON and MGR
commands use the primary session.
Each patch gets a secure aes256k IPv6 container and a CRC aes IPv4 host
job. The jobs share neither results nor fallbacks.
Match each `discovery-plan-<run>-<attempt>` entry to its own `scenario-*`
artifact by scenario and attempt.
A pull failure records `artifact_unavailable` in
`result.json` under `patch_discovery_not_support`.
A missing manifest is unobserved.
A match requires the running daemon's patch and the actual image ID
to agree with the request and the pull.
Even a successful comparison leaves the supported image unchanged.

Adopt a patch in a separate decision and pull request.

1. Resolve the upstream tag to its index digest, check both platform
   manifests and compare the observed daemon commit with the source tag.
   Review the protocol and fixture changes listed in the module root
   `SPEC.md` under “Maintenance and sources”.
2. Update the Tentacle entry and fixture copy as described under
   [Adding a release pin](#adding-a-release-pin). Update workflow display
   names, remove the adopted patch from discovery and run the patch tests.
3. Audit other occurrences by purpose. Historical reproductions, negative
   controls, captured bytes and stored vector provenance retain the
   image that produced them. Regenerate affected vectors with their
   matching source, encoder and provenance together.
4. Repeat the affected native codec comparisons and the two discovery
   profiles with the adopted image. Run the complete release qualification
   including AMD64 catalog rows, ARM64 representatives and Windows relay
   profiles. Repeat separate capture or oracle workflows for claims that
   depend on them. Record the exact source, image, run, attempt, cleanup
   and any unverified configurations before updating support claims.

### Runner architectures

`native-arm64.yml` runs the three Linux arm64 rows below every Wednesday
at 03:41 UTC and on pull requests with platform-sensitive changes.
The result is advisory and stays separate from release qualification.
The selection in `tools/automatic_native.py` reads the full Git diff,
including removed paths, and runs all three rows if comparison fails.
It covers workflow and action definitions, tools, integration and fixture
sources, test cluster helpers, module files, scripts and native sources.
It also checks platform-specific Go filenames and both versions of changed
Go files for build constraints, architecture-dependent code and native
scenario declarations.

Native jobs run on `ubuntu-24.04` (Linux amd64) unless the request chooses
another runner architecture with one `arch:` selector. The architectures and
their limits are listed in `ARCHITECTURES` of the trusted
`tools/scenario_plan.py`; today that is `arch:arm64`, which runs the named
rows on GitHub-hosted `ubuntu-24.04-arm`. A row never declares an
architecture: the same row runs on either runner, from the same pinned
multi-platform image. The Linux arm64 set is one request:

```
/ci run arch:arm64 mon-mgr.aes256k.ip4 osd.aes256k.ip4.osd-store-bluestore mds-cephfs.aes.ip4.crc.host.osd-store-bluestore.osd-replicas-1.osd-profile-legacy-v6.t-suite-1c00e7
```

Manual dispatch takes the same selectors
(`-f selectors='arch:arm64 <scenario-id> ...'`).

- An `arch:arm64` request names row identifiers only. `all`, `group:`,
  check suites and long rows are refused with it, so neither a broad
  request nor the periodic run ever places a row on arm64, and an ordinary
  request never mixes the two architectures.
- Only rows whose job can record every architecture observation below are
  admitted. A routed RGW checkpoint (`rgw_native=1`) is refused because its
  backend writes no fixture manifest. A row on another image than the
  pinned index (`image=`) is refused because only the pinned index is known
  to carry linux/arm64.
- It plans at most 3 jobs, each one row on its own fixture (no fixture
  sequence) with 45 minutes each plus 35 minutes per job staging OSD
  clients. The three representative rows reserve 170 job-minutes including
  one build. Three staging jobs reserve at most 240 job-minutes.
  A larger arm64 selection is several requests, which the request
  queue serves one after another.
- Its jobs only restore the Go caches: entries are keyed by the runner's OS
  and architecture (`tools/go_cache.py`) and only amd64 default-branch runs
  save them, so an arm64 job builds without a cache entry. The fixture image
  cache is keyed the same way and written only by the scheduled amd64 run.
- `result.json` records `planned_arch`, the runner's `runner_arch`, the
  `pulled_image_arch` Docker pulled from the pinned index and the
  `fixture_image_arch` of the image the fixture's container actually ran
  (its `fixture-manifest.json`), with `architecture_check`
  (`tools/native_terminal.py`). A mismatched job is never accepted; an
  arm64 job is accepted only when all three observations are `arm64`, and
  the aggregate verdict requires that of every job planned on arm64.
- A row whose successful evidence a family collects
  (`tools/native_evidence.py`) keeps that requirement on arm64. Its bundle
  records the job's `architecture` and is refused unless the fixture's
  inspected image has that architecture; `job_minutes` and `arch` are the
  planner's job keys the collector admits.

### Request queue

Requests on one pull request are served one at a time, through one
concurrency group (`ci-command-<pull request>`; a manual selection with
`pull_request` shares that pull request's group, one without it uses
`ci-command-develop` or `ci-command-main`). The `serve` job of `ci-command.yml`
holds the group with
`queue: max` and `cancel-in-progress: false` for the whole request pipeline
(`ci-command-request.yml`), so one request runs and up to 100 more are
pending. Only comments that pass `serve`'s `/ci` filter (a body that starts
with `/ci` or contains `/ci `) enter the group; other comments skip `serve`
and take no place. A filtered comment that the parser then finds is no
command (quoted or fenced, for example) still takes a place until its
request job ends silently. Pending requests start first in, first out by the
time they entered the group, which need not be the order of their comments.

When the group already holds 100 pending requests, GitHub cancels the new
arrival. The workflow run still exists: its `notice` job runs outside the
group whenever `serve` ends canceled or failed without the request's own
final status, and posts a notice on the pull request (and in the run
summary) that names the selectors and the conclusion, says that nothing in
that run is a result, and asks for the command to be posted again. A
request canceled while pending, or stopped before its report, gets the same
notice; a refused request whose refusal could not be posted gets its reason.
A request is therefore accounted for by exactly one of: a refusal reply, the
`ci-command/run-<run>/attempt-<attempt>` status and summary comment of its
report, or the notice.

The tested commit is the pull request head captured after the request is
admitted, when its request job starts, not the head when the comment is
posted. A push while a request is pending is therefore tested by that
request; its summary comment and status name the commit it actually tested.
`tools/workflow_lint.py` checks the queue mapping itself before actionlint,
which (up to v1.7.12) does not know the `queue` key.

## Trust split

Copy `tools/ceph_releases.json` beside `tools/native_env.py` from the same
trusted checkout. Job and artifact IDs retain the explicit release component.

Automatic baseline and ARM64 checks on pull requests use the event base SHA
(`develop` for ordinary work) for change classification, planning, the
native result gate and the final verdict. The test merge supplies scenario
declarations and executable tests. Changes to planner and gate scripts take
effect after landing on the target branch. Scheduled ARM64 checks use their
own workflow revision. The PR can still edit workflow YAML and runs code in
the test job. Review workflow changes directly, including tool selection
and how results reach the verdict. These checks do not isolate hostile code.

The required `Native baseline` check blocks a merge if the base planner
cannot read the declarations, find the baseline row or match its exact
test selector. The same applies if the base gate rejects the fixture
output. Editing the planner or gate in the same PR cannot help. Stage
incompatible changes across PRs. For a baseline rename, first add the new
row and test alongside the old ones, then switch the planner, then remove
the old ones. For a declaration or output format change, first land a
reader that accepts both forms, then switch the producer, then retire the
old format.

The request controller runs trusted code from the default branch. It records
the PR base branch name and head SHA together. Tests run on the head,
so advancing the same base branch alone does not change request identity.
The planner reads that revision's rows from its Git objects
as text (`scenario_plan.py plan --revision`) without checking it out or
running its code, and refuses parameters its native workflow cannot forward.
Test jobs check out that exact SHA read-only, without persisted credentials,
and are judged by the calling revision's result gate
(`tools/native_test_results.py`): every test an explicit `test_run` selects
must PASS, and a skipped, missing or failed selected test fails the job. A
broad suite row requires at least one PASS and does not claim that its
optional tests passed; before its first suite runs, the fixture announces
the tests each suite run selects. Every announced top-level test needs a
PASS or SKIP so a truncated suite reports the tests it did not reach.
An indented subtest SKIP or FAIL rejects the run even if its parent passes.
Check profile eligibility before starting any cells. Separate trusted jobs
publish the request's status. A failed, canceled, skipped or missing selected
suite never becomes a pass.
A row's fixture inputs need no workflow change: the trusted
`tools/native_env.py` forwards each row parameter as `CEPH_MSGR_TEST_<NAME>`
to the runner step only, so a pull request's new input runs in that pull
request.

Five OSD tests (`STAGED_CLIENT_TESTS` of `tools/native_test_results.py`)
compare the Go client with an independent native client built from the
pinned Ceph source and skip without it. An OSD row whose selection includes
one of them sets `osd_native_clients=1`, which the fixture never receives;
`tools/scenario_checks/osd_native_clients.py` requires exactly that. The
row's job restores the four clients (`tools/osd_native_clients.py`) from a
cache entry keyed by their inputs, which only the scheduled run writes, or
builds them from the tested revision in a container of the pinned image,
checks them as the fixture checks a staged client and stages them through
the fixture inputs its run step sets (`native_env.RESERVED`). Its result gate
requires a PASS of every one of those tests the fixture announces.

Every native job also records what it still owns after its runner exits
(`tools/native_inventory.py`): the containers, networks and volumes of the
Testcontainers sessions announced by the runner and by any process it starts
that creates resources (a routed RGW checkpoint), the entries left in the
runner's private `TMPDIR` and the processes still carrying the run's token,
listed against a snapshot taken before the runner so that another run's
resources never count. `result.json` reports it as `native_cleanup`:
`verified`, `leaked` (the job is not accepted; `cleanup-inventory.json`
beside it lists what remained) or `inconclusive`. A test's own cleanup
assertions and an evidence family's cleanup fields are not this record.

[GitHub's job cache policy](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#jobsjob_idcache-mode)
uses scoped tokens. A caller's `cache-mode: read` allows restores and
prevents saves throughout the called workflow, including arbitrary commands.
A disallowed save logs a notice and continues. The request queue and both
test calls apply this cap. Their reusable jobs inherit it. The separate
periodic jobs run only on the default branch and pass the workflow's own commit to the
same runners with the default cache grant. The policy tests in
`tools/quality/workflowcheck` follow calls and reject grant escalation.

A request runs in the default branch's cache scope, so its jobs only read
Go module and build caches: every job restores them once, before any step
runs Go, and only a default-branch push, schedule or manual dispatch that
tests the default branch's own commit saves them (`tools/go_cache.py`,
checked by `tools/test_workflow_go_cache.py`). A requested revision never
writes an entry another pull request would read. The cache locator itself
comes from the controller's revision, like the result gate, so a requested
head from before the locator still runs; the entry's key hashes that head's
own go.mod and go.sum files.

The fixture family the native jobs read follows the default branch's
source. Basic CI's fixture job can save new outputs under that revision.
A newer push to the same branch can cancel the run before it saves.
After a save, a separate job prunes older entries.
A requested revision restores the newest entry
with its own go.mod and go.sum, or else the newest of the family, and
compiles only what differs. A default-branch push or a manual
dispatch on the default branch can rebuild a lost entry.
Each native job's summary reports, apart from its test time, the
module archives and build outputs its restore provided and what it
downloaded and compiled itself.

The request controller and the native workflow it calls are always the default
branch's, also for a manual dispatch, so a change to either is first
exercised by the first request after it lands; no pull request can run its
own copy. A revision from before rows were declared beside their tests (it
still has `.github/scenarios/catalog.d` or `catalog.json`) still gets the
check suites, which come from the trusted platform workflow, but no row: a
row, group or `all` selector is refused with a request to merge the default
branch. Conversely, a default branch from before that change cannot plan the
rows of a revision that declares them.

## Required pull request checks

See [the required checks and ruleset verification](../../CONTRIBUTING.md#pull-request-checks).
Only runs from a pull request event count for job contexts, including
Native baseline. Required requested CI is a separate [commit status](#requiring-requested-ci-before-a-merge).
A manual dispatch on the same commit cannot fill the job contexts
([GitHub required status checks](https://docs.github.com/en/pull-requests/how-tos/merge-and-close-pull-requests/troubleshooting-required-status-checks#checks-from-some-workflow-jobs-are-not-evaluated)).

Editing a title or body leaves the check workflows and their results alone
on every target. The separate [PR target signal](#automatic-qualification)
can appear with a skipped job. A manual edit or deletion of a merged stack base can
retarget a PR. For [unlinked forks](#fork-pr-recovery), replace the PR.
For a same-repository PR, push a new commit (an empty commit works) or close and
reopen the PR to start all PR workflows for the new test merge. Reject
earlier job results even if the context names and head still match.
Check the new run IDs, PR number, target branch and tested revision before
merging. Use the new shared status evaluation and retry outstanding
selections on the new base. A status refresh alone supplies no PR jobs.

When a head has no `pull_request` run of `Basic CI`
(`gh api "repos/{owner}/{repo}/actions/runs?head_sha=<sha>"`), first rule
out the reasons GitHub starts none while working normally
([`pull_request` event](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows#pull_request)):
a merge conflict (`mergeable: false`, `mergeable_state: dirty`; resolve it
instead of re-triggering), the trigger configuration of the pull request's
workflows (activity types, branch and path filters), a skip instruction such as `[skip ci]` in
the head commit message, and a fork pull request whose workflows still need
a maintainer's approval. A workflow GitHub cannot parse leaves a failed run,
and a concurrency group or a job condition leaves a canceled or skipped one,
so those show up in the list. Only with all of this ruled out is an
undelivered event a candidate; compare the time with GitHub's status page.
On 2026-12-02 one push and one newly opened same-repository pull request,
both mergeable, without filters or skip instructions, started no workflow
while a GitHub Actions and webhooks incident was open. That is a correlated
observation; GitHub has not published its cause.

To recover such a candidate, let GitHub report Actions processing as
recovered first, then deliver the event once: push one empty commit
(exercised on 2026-12-02: it started all three pull request workflows within
seconds), or close and reopen the pull request, which keeps the reviewed
head SHA (GitHub's default `reopened` activity type; not yet exercised
here). An empty commit changes the head, so a review pinned to the old SHA
has to be renewed for the new one. If that one attempt starts nothing,
record the cause as unresolved and go back to the checks above instead of
pushing again. Never create a status for a required context by hand or relax
the ruleset to get a merge through.

### Fork PR recovery

GitHub can return an empty `pull_requests` list for every workflow run
from a fork. After a retarget, pushing or reopening cannot clear the
hold while those associations are missing. A head SHA alone cannot
identify the PR and target.

Record the outstanding review and CI requirements. Close the retargeted
PR and open a new PR from the fork directly against the intended target.
Link the two PRs and carry the requirements into the new review. The old
PR must be closed because the status covers every open PR on the head.
Confirm fresh required checks and the shared status on the replacement.
A status refresh cannot substitute for those checks.

### Extended PR checks

The separate Extended native advisory workflow runs on PR test merges.
The event base's `tools/automatic_native.py` pins one ID per area in
`EXTENDED`. Its plan summary names each ID and the first matching reason.
Basic CI group suggestions and manual requests remain independent.
Neither the required baseline nor release qualification uses this filter.

| Example change | Extra selections | Extra scenario jobs | Runner minutes at timeout |
| --- | --- | ---: | ---: |
| Root README content | none | 0 | 0 |
| client/control or client/mgrservice, internal/proto/mon or mgr | MON/MGR stress | 1 | 45 |
| client/osd or internal/proto/osd | OSD object backoff failover | 1 | 45 |
| client/mds or internal/proto/mds | MDS sessions | 1 | 45 |
| MDS reconnect | sessions and CephFS fcntl recovery | 2 | 90 |
| Shared fixture, common dependency or unknown path | all four | 4 | 180 |

These are incremental Linux scenario job timeout budgets, excluding orchestration
and queueing. The previous baseline alone adds zero extended minutes. Actual
billed time depends on execution. Paths containing recover, reconnect, failover
or backfill add the recovery representative. Deletions use the old path and
renames contribute both paths. Only regular Markdown content edits are ignored.
An empty or unverifiable comparison selects all four.

### Advisory Go references

For modified integration test files, the change plan compares function
declarations with the base and follows identifiers back through callers
to tests and the rows declared beside them. The summary shows up to 50
entries, reserving up to 25 each for recommendations and unresolved cases.
Unused slots go to the other category. The JSON artifact retains every chain
and unresolved reason.
For example, changing `objectBackoffControl` in
`integration/osd_object_backoff_test.go` suggests every group by path.
The declaration report traces it to
`TestCephOSDObjectBackoffFailoverIntegration` and its two OSD rows
(IPv4 host and IPv6 container). Reviewers can request those IDs directly.

This is a syntax heuristic within the integration test package. Name
collisions can add edges. Tracing stops at methods and ambiguous declarations
and reports them as unresolved because names cannot identify receivers.
Dynamic dispatch, package initializers, other
packages and implicit suite membership can hide edges. File or declaration
moves, deletions, build tags and unresolved calls retain broad advice.
The base parser reads source as data without building PR packages. Parser
failure retains the path plan. These hints never control automatic checks.

# Contributing

| Change | Start here |
| --- | --- |
| Documentation | Check [placement and privacy](AGENTS.md) and render the affected package with `go doc`. |
| Public API | Check [scope and verification](SPEC.md), update Go doc and tests together, and run the checks below. |
| Native test | Follow [Adding a native test](.github/scenarios/README.md#adding-a-native-test) and verify the result against a disposable cluster. |
| CI failure | Start with the failed job's first error, run ID, attempt and commit. Check the job artifacts and reproduce its phase below. See [missing PR checks](.github/scenarios/README.md#required-pull-request-checks) and [native CI requests](.github/scenarios/README.md#requesting-native-ci). |

## Where changes go

`develop` is the default branch and takes all ordinary work, including fork
contributions and dependency updates. Branch from its tip and open the pull
request against it. `main` holds published and release candidate revisions.
It accepts only a promotion from this repository's `develop`. A compatible
patch for a published line goes to its registered `support/0.MINOR` branch.
See [branch eligibility](docs/contributing/releasing.md#check-branch-eligibility-offline).

Merge commits are the only merge method for `develop` and `main`. If a pull
request targets the wrong branch, change its base and follow the
[retarget steps](#branch-and-checkout-selection) to get fresh checks.

## Pull request checks

Run from a clean Git checkout on Linux amd64 with Bash, Python 3.12+, Git,
a C compiler for race tests, Go 1.27.x and the
[pinned golangci-lint](tools/quality/lintcalibration/golangci-lint.json) on PATH.
Set the scan toolchains to the latest available patch releases for their lines.
For example, to run everything locally:

```sh
CHECK_GO_1_25=go1.25.14 CHECK_GO_1_26=go1.26.12 bash tools/check.sh all
```

The same [entrypoint](tools/check.sh) takes one phase name for diagnosis.
It uses temporary output by default. Set `RUNNER_TEMP` to an existing,
private directory to keep logs. CI runs the merge proof separately in the
fixture job. A local `tools` run already includes it.

| Required Actions contexts | Phases |
| --- | --- |
| Build, lint and unit tests | `tools` runs Python tests and validates scenarios. Run `format`, `build` (including vet and the dependency policy), `unit`, `race`, `cluster-free`, `fuzz` (inventory) and `workflows` with `GOTOOLCHAIN=go1.25.0`. |
| Fixture build and unit checks without a cluster | `fixture-build`, `fixture`, `merge-proof` |
| Quality tooling tests | `tooling` vets and tests both capture modules and runs the quality module and the Actions scripts' tests. |
| Lint (module) | `lint .`, `lint integration/fixture`, `lint tools/quality` |
| Vulnerabilities (scan ID) | `scanner` installs govulncheck. With the same `RUNNER_TEMP`, run `python3 .github/scripts/scan_matrix.py` to replay every `scan` from [Code quality](.github/workflows/code.yml). |

The product scans cover Linux amd64 and arm64, Windows amd64 and macOS
arm64. The fixture runs on both supported compiler lines for that module.
Every scan includes tests and checks symbol reachability. Each job preserves the
scanner stream and [policy](AGENTS.md#quality-checks) report.
Only pull request runs supply the job contexts in the table.

### Branch and checkout selection

Basic CI and Code quality use the same job names on each route. The full
set is the build, fixture and tooling jobs above, all three lint modules
and every vulnerability scan in [the context list](.github/rulesets/main.json).
Branch eligibility for publication is a [separate decision](docs/contributing/releasing.md).

| Event | Tested checkout (event SHA) | Basic and quality jobs |
| --- | --- | --- |
| Work branch into `develop` | PR test merge | Full set |
| `develop` into `main` | PR test merge | Full set, with [reusable lint](#lint-reuse-in-promotions) |
| Work branch into `support/0.MINOR` | PR test merge | Full set |
| First push or reopen after retarget | New target's test merge | Full set |
| Push to `develop`, `main` or `support/*` | Pushed tip | Full set |

All PR targets run the full set and the native baseline, including for
documentation changes. ARM64 selection checks platform-sensitive changes
independently. Both native workflows use the event base's tools.

Basic CI, Code quality, PR native, ARM64, extended native, structural
collection and benchmark collection start on open, synchronize and reopen. Editing a title or body
starts none of them and preserves their results. A separate
[PR target signal](.github/scenarios/README.md#automatic-qualification)
distinguishes text edits from base changes for the default-branch gate
and release planner. It supplies no check evidence. Basic CI keeps push,
schedule and manual dispatches separate.

After a manual target change or an automatic move following deletion of a
stacked base, push a new commit or close and reopen a same-repository PR.
For an unlinked fork, follow [fork PR recovery](.github/scenarios/README.md#fork-pr-recovery).
Do not merge until the [fresh runs and status](.github/scenarios/README.md#required-pull-request-checks)
cover the new target. The same head can still display old green checks.
Required requested CI holds the shared head pending until all three
required workflows have been requested for the new target, even if no
reviewer requested any extra tests.

Only a push, schedule or dispatch testing the repository default branch's
own revision can publish shared Go caches. The verified linter archive also
follows the default branch on those three events. Other branch pushes, PRs and
jobs testing a different revision can restore caches only.

Two more contexts cover [native CI](.github/scenarios/README.md).
The Native baseline job runs on the pull request. The trusted gate posts
Required requested CI as a commit status shared by open PRs on the same head.

### Lint reuse in promotions

A push to `develop` and an open promotion PR often check the same tree. The
push always lints. Each promotion lint job waits in the concurrency group of
the push's job for that module, without a runner, then passes on that job's
result if all of these hold:

- The PR test merge has the tree of the pushed commit.
- The push run's latest attempt linted that module successfully and
  preserved its receipt of the commit, tree, module and Go toolchain.
- The `1.27.x` toolchain the promotion resolves is the one in the receipt.

Otherwise the same job lints independently. The configuration, linter pin and
workflow belong to the tree. The job summary, a notice and the
`lint-<index>` artifact name the source run, attempt and job.
[tools/lint_reuse.py](tools/lint_reuse.py) makes the decision. No other check
is reused, and pushes and other PRs always lint.

### Default branch automation

These consumers follow the repository default, `develop`. The publication
target stays `main`. See [release eligibility](docs/contributing/releasing.md).

| Consumer | Controller | Revision examined or tested |
| --- | --- | --- |
| Dependabot (daily Go modules, weekly Actions) | `develop` configuration | The same default branch for manifests and update PR targets. Neither entry sets `target-branch`. |
| Periodic coverage (daily 03:17 UTC) | `develop` | Default tip at the scheduled event. |
| ARM64 advisory schedule (Wednesday 03:41 UTC) | `develop` | Default tip at the scheduled event. Selection is unconditional and the plan and native jobs use that SHA. PR routing remains as above. |
| Tentacle patch discovery | Dispatch ref, normally `develop` | Plan, image list and native tests at the selected event SHA. Observations never change the support pin. |
| Diagnostics proof | Dispatch ref, normally `develop` | Probe, reference build and archive checks at the selected event SHA. |
| Qualification progress (every 15 minutes, and each candidate run) | `develop` | No checkout of a candidate. The publisher reads the release controller's runs and plan as data and writes one advisory check on the PR head. |
| Structural review evidence | PR test merge | Tools from the merge measure the merge base against the PR head. The receipt records the event target branch and tip separately. |
| Structural review comment | `workflow_run` default SHA on `develop` | No PR checkout. The publisher reads the completed run and its artifact as data. This applies even to a promotion targeting `main`. |
| Benchmark comparison evidence | PR test merge | As for the structural review evidence. |
| Benchmark comparison comment | `workflow_run` default SHA on `develop` | As for the structural review comment, with a comment of its own. |

For the [manual checks](.github/scenarios/README.md), omit `--ref` to
follow the default. Use `--ref main` only to examine the
production revision deliberately. The workflow must exist on the default
and the selected ref. Compare the run's head SHA with both controller and
tested SHAs in the scenario result (`controller_sha` and `commit`). An explicit dispatch stays on its
selected revision even if the default changes.

The structural and benchmark reports are advisory. Collection has read access
only. Only the trusted publisher has comment write access. It requires one
GitHub PR association, including for forks with a source named `main`.
An unlinked fork gets no comment. Check the evidence run directly.
The publisher checks the source repository, branch, head and target
against the open PR and rechecks the run and attempt before writing.
A retarget alone leaves an existing comment historical. Push or reopen
to measure the new target, even if both branches point to the same SHA.
Older artifacts without a target branch cannot be published. If only
the associated target commit changed, the publisher verifies the archive
and digests and withdraws an older report without reposting stale data.

Keep one ARM64 cron and one Dependabot entry per ecosystem. Do not add
parallel schedules. Maintainers change or restore the default with the
[branch switch runbook](docs/contributing/releasing.md#switch-or-restore-the-default-branch).

### Checking the main ruleset

[main.json](.github/rulesets/main.json) lists the exact contexts and permits
merge commits only. A maintainer with authenticated `gh` can compare the
effective rules with `python3 .github/scripts/main_rules.py verify`. The
command exits nonzero on drift. The definition alone changes no live rule.

Before updating the existing ruleset, run
`python3 .github/scripts/main_rules.py ready` and confirm every open pull
request receives every context, including Dependabot updates. For each head,
match the reported run, attempt, job and result to the latest pull request
run of Basic CI, Code quality or PR native, respectively
from `ci.yml`, `code.yml` or `native-baseline.yml`. A job from another
workflow cannot fill a gap. The separate Required requested CI entry
shows the latest commit status ID, state and description. Its publisher
must be github-actions[bot].
An unrelated job with that name cannot satisfy the status check. A pending
or failed status demonstrates delivery only. Review results separately,
including success on a Dependabot head with no requests. Verify a grouped
update moves every pin of each action together. If no such update has
arrived, record that grouped delivery remains unverified.
After applying the reviewed definition to the existing rule, run `verify` again.

## Allocation coverage

Add a checked Go benchmark for each new product package and update it
when changing allocation-sensitive paths. Name the operation and size,
cover small and bulk inputs where applicable, use SetBytes for throughput
and exclude setup from timing. Bound retained results and keep allocation
refusal tests. Document declarations-only and test helper exclusions in
`tools/benchmarks.py` and remove them when product behavior appears.

Run `python3 tools/benchmarks.py --iterations 32 > ../before.json` with
the tooling Go version. Repeat into `../after.json` under the same load
and build constraints. The report separates integration and development
modules. The Basic CI tools step logs a one-iteration report and fails
for missing, wholly skipped or failed product packages. Compare like cases
across repeated runs without timing gates.

A pull request that changes library code also gets a benchmark comparison
comment if it changes the benchmark binary of any package. Only those packages
are measured, merge base against head on one runner. The comment lists what
differs beyond the noise and never gates the merge. A later head that affects
no benchmark removes it. Use the same tool for two local commits:

```sh
python3 .github/scripts/benchmark_comparison.py --base BASE_SHA --head HEAD_SHA --output ../comparison
```

```sh
jq '.packages.message.measurements[] | [.name, ."ns/op", ."B/op", ."allocs/op"]' ../before.json ../after.json
```

### Integrated client measurements

On Linux or macOS with `ps`, run `python3 tools/client_profile.py ../client-results`
in a clean checkout. Compare `environment.json` and `trace.json` by mode
and GC setting. The synthetic TCP peer runs separately. Client profiles
include the harness and runtime. Check repeated changes in CPU per request,
p99 and post-GC heap before attributing a regression. Use a fresh directory
with `--profiles` for CPU, block and mutex attribution. Keep profiles private.

```sh
go tool pprof -top -alloc_space ../client-results/secure-default/allocs.pprof
go tool pprof -top -inuse_space ../client-results/secure-default/connected.pprof
go tool pprof -top -inuse_space ../client-results/secure-default/heap.pprof
```

Compare estimated GC and assist CPU seconds with `runtime_total_cpu_s`
from the same runtime clock. Assist is part of GC. These estimates can
include scheduling delays and cannot be compared with process `cpu_s`
from getrusage. Use `connected.pprof` after idle GC and `heap.pprof`
after disconnect GC. Check that the 12 MiB soft limit increases collections
relative to the default on the same workload before interpreting its effect.

### Buffer and batching contracts

Before proposing a lower-copy, batched or completion-based request API, run
the consumer shapes on the target platform:

```sh
GOMAXPROCS=2 go test -run '^$' -bench '^BenchmarkConsumerShapes$' -benchtime 1600x -count 7 ./client/osd
```

Show which cost the owned contract imposes, separately from costs an internal
change or an existing operation vector removes. Measure the proposal in the
complete request path. Consider a new contract when it saves at least 10% of
client CPU per operation at the sizes and depths of a real consumer trace,
with ranges that do not overlap. The 10% is a review threshold and never a
CI gate. State buffer lifetime, cancellation, partial completion, late
replies and reuse, and test them under the race detector.

### Latency and runtime activity

To see whether slow requests meet GC pauses, mark assist, scheduling delay
or their own queue, run `python3 tools/client_latency.py ../latency-results`
in a clean checkout. It takes about a minute on Linux or macOS and uses the
same synthetic peer. Requests follow a fixed schedule, so latency includes
the time a request waited behind a stall. A late timer of the generator is
reported apart as `wake`. `--help` defines every reported time.

- Compare each `traced` run with its `plain` pair first. The difference is
  the cost of observing. Use `--runs` to see the variation between pairs.
- Compare `slowest_service_percent` with `all` in `summary.json` by their
  `service_*` times, and `slowest_percent` by the times from arrival. A pause
  that overlaps both groups equally often does not explain the slow ones.
  An overlap alone never shows a cause.
- `timeline.json` holds the pauses, mark phases and slowest requests on one
  clock. Open `runtime.trace` with `go tool trace` for the surrounding events.

### Stock OSD measurements

`TestCephOSDLoadIntegration` measures the client against stock OSDs on a
disposable fixture. Run one of its rows on an authorized Linux runner as in
the [scenario guide](.github/scenarios/README.md#local-commands) and set
`CEPH_MSGR_TEST_DIAGNOSTICS` to a directory that receives
`osd-load-results.json`. Set `CEPH_MSGR_TEST_OSD_LOAD` up to 20 after the
row's environment for a longer run. Compare revisions on the same idle host
over several runs. The test doc states the workload and what the numbers
leave out. Only incorrect results fail the test, never a measurement.

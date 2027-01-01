# Contributing

| Change | Start here |
| --- | --- |
| Documentation | Check [placement and privacy](AGENTS.md) and render the affected package with `go doc`. |
| Public API | Check [scope and verification](SPEC.md), update Go doc and tests together, and run the checks below. |
| Native test | Follow [Testing](docs/contributing/testing.md#native-tests) and verify the result against a disposable cluster. |
| CI failure | Follow [Reading a failing run](docs/contributing/ci.md#reading-a-failing-run). |

## Where changes go

`develop` is the default branch and takes all ordinary work, including fork
contributions and dependency updates. Branch from its tip and open the pull
request against it. `main` holds published and release candidate revisions.
It accepts only a promotion from this repository's `develop`. A compatible
patch for a published line goes to its `support/0.MINOR` branch.
See [Branches](docs/contributing/releasing.md#branches).

Merge commits are the only merge method. If a pull request targets the wrong
branch, change its base, then push a commit or close and reopen it to get fresh
checks. A changed title, body or base starts no run by itself.

## Pull request checks

Run `make pre-push` before you push. It needs no Docker. The
[local checks](docs/contributing/testing.md#checks-without-docker) list its
stages and prerequisites.

A pull request also runs smoke and up to 25 changed native cases on the default
Ceph release. Above that limit it samples one changed case. A comment such as
`/ci run osd on 20.2.4` runs others, and `/ci require` makes them block the merge. See
[Continuous integration](docs/contributing/ci.md).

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
modules. `make compile-check` runs one iteration and fails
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
disposable fixture. On an authorized Linux host, load the
environment of one of its cases with
`eval "$(python3 .github/scripts/tests.py env '<case>')"`, set
`CEPH_MSGR_TEST_DIAGNOSTICS` to a directory that receives
`osd-load-results.json` and run `sh integration/run.sh`. Set
`CEPH_MSGR_TEST_OSD_LOAD` up to 20 for a longer run. Compare revisions on the same idle host
over several runs. The test doc states the workload and what the numbers
leave out. Only incorrect results fail the test, never a measurement.

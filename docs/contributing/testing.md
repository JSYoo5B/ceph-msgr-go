# Testing

This page explains how to run the tests locally and how to add native tests that
CI picks up. What the workflows do with these tests is described in
[Continuous integration](ci.md).

## Checks without Docker

Run `make pre-push` from the repository root. It starts no container and stops at
the first failed stage. To diagnose a failure, rerun its stage:

```sh
make test           # unit tests of every module, the library with the oldest supported Go
make race           # offline tests of the library and fixture under the race detector
make vet            # gofmt and go vet
make compile-check  # dependency policy, fuzz inventory and one benchmark iteration
make lint           # golangci-lint
make python         # tests of the CI scripts and the tools
make actionlint     # syntax of the workflows
```

`make check` runs the first four. `make vulncheck` runs the
[vulnerability scan](ci.md#code-checks) separately.

They need GNU make, Go 1.26 or later (it downloads Go 1.25.0 for the library),
Python 3.12 or later, a C compiler for the race detector, and the
[pinned golangci-lint](../../tools/quality/lintcalibration/tools.json) on
PATH.

## Native tests

A native test is named `TestCeph...Integration` or `TestRGWNative...Integration`
and talks to stock Ceph daemons. Run them on an authorized Linux host with Docker,
which needs pull access to `quay.io/ceph/ceph`:

```sh
make integration TESTS=smoke
make integration TESTS='TestCephMapWait*' RELEASE=20.2.4
python3 .github/scripts/tests.py list osd
python3 .github/scripts/tests.py run osd --release 20.2.4
```

`tests.py --help` explains the words of a selection. Every case starts a cluster of
its own and removes it. Each local case gets a fresh 40 minutes
(170 for manual cases). Only CI jobs share a deadline across cases. What the tests save is in a new directory of `artifacts/` for
each run and release.

### Declaring the cluster

The doc comment of a native test names the clusters it needs. One line is one run:

```go
// TestCephOSDNameIntegration checks ...
//
//ceph:cluster key_type=aes osd=1 osd_store=bluestore
//ceph:cluster ip_family=6 osd=1 osd_store=bluestore
//scenario:covers CLIENT to OSD
func TestCephOSDNameIntegration(t *testing.T) {
```

- `//ceph:cluster` runs this test on a single release.
- `//mixed:cluster` declares [a pair of releases](#declaring-a-mixed-cluster).
- `//ceph:suite` runs every test that such a cluster can serve. A test without a
  line of its own runs only there, or where `run=` names it. Its name chooses all
  of those cases. On a release that starts none of the clusters that name it, the
  suites have to run it.
- A suite fails if it skips a test of its area that has no line of its own. If a test
  needs more than those suites have, such as an OSD for a `mon` test, declare its
  cluster. Tests that need the same one share it with `run=`. `partial=1` marks a suite
  that may skip some, such as one with a single OSD.
- A word `name=value` reaches the fixture as `CEPH_MSGR_TEST_NAME=value`. The
  fixture owns the defaults, so write only what differs.
- `since=20` starts a cluster with that Ceph release. A test that others start, such
  as one in a suite, says the same with `testcluster.NeedsCeph(t, 20)` as its first
  statement. Write the reason beside either one: what the earlier release lacks.
  On an earlier release, a name chooses the other clusters of the test. It is refused
  if there are none, and a suite leaves the test out.
- A file that imports a package of `daemon/`, or lies in one, needs no `since=20`: its
  clusters start with Tentacle, because SPEC.md supports the daemon roles from there
  on. A test that uses a role through a helper of another file says `since=20` itself.
  One that also passes in the plain suites needs `NeedsCeph` for them.
- A test that creates an erasure-coded pool with `allow_ec_optimizations` has
  `ErasureOptimized` in its name. Its clusters start with Tentacle, the first release
  with that option, without `since=20`. One without a cluster of its own needs
  `NeedsCeph`.
- `manual=1` keeps a long run out of every choice except its own name.
  `osd_native_clients=1` compares the Go client with C++ clients that are built
  from the Ceph source.
- `//scenario:covers <Path>` names a path of the environment scope table in
  [SPEC.md](../../SPEC.md) that the test gives native evidence for.
  Count a daemon path when the test checks an exchange or independently
  observes its result, such as a quorum change or a heartbeat failure report.
  Waiting for peering before a client read does not establish that path.
  Use `//spec:reference` for stock-only observations and `//spec:live` for
  interoperability with Go. See [the evidence index](../../SPEC.md#implementation-and-evidence).
  `//native:no-path` marks a control of the fixture that establishes none.

Name the file after what the test is about, because the start of the name becomes
the [name of the job](ci.md#reading-a-failing-run). A job should take about 20 minutes.
If the cases of the file make it longer, name the file `*_long_test.go`: it is then a
job of its own. If the file alone takes longer, divide it by
what its tests are about.

`tests.py list` shows a new test at once. No list of tests needs an update.
`TestEveryDeclaredClusterIsAdmitted` in `integration/fixture` checks that the
fixture accepts every line, and `TestEveryClusterHasATestOnItsFirstRelease` that the
`since=` of a cluster fits the tests it runs.

### Declaring a mixed cluster

Use `//mixed:cluster` for one MON patch and a second patch for its peers.
Reserve `//ceph:cluster` for a single release. For example,
this line starts a replicated pool on Squid under Umbrella MONs.

```go
//mixed:cluster ceph=21.2.2 osd_ceph=19.2.8 osd=1 osd_store=bluestore osd_profile=replicated-pg-reply-v8
```

`peers_ceph` selects MGRs, OSDs and all MDSs. An explicit `mgr_ceph`,
`osd_ceph` or `mds_ceph` overrides it. The native client follows the MONs
unless `oracle_ceph` selects the other build. The fixture refuses unknown
pins, peers newer than the MONs and gaps larger than two releases. The two
sites of the mirror use `ceph` and `destination_ceph`. The gateway uses
`rgw_ceph`. Only the manual rolling test accepts `upgrade_ceph`.

Read `testcluster.ReleaseOf(t, "osd.0")` for an individual daemon,
`"mds"` for a role on one build or `"oracle"` for the native client.
Missing or ambiguous observations fail the test. `ObservedReleases` reads
the initial daemon inventory and both map policies from `daemon-releases.json`.
Check each receipt against its producer. Shard captures and copy controls
use the OSD commit. The fresh filesystem start record pairs the MON
`source_commit` with the rank's `mds_source_commit`. Subsequent MDS receipts
use the rank's commit as `source_commit`. The `mds-metadata-failover` and
`mds-data-failover` cases start one standby on the other build. The active
rank starts on `peers_ceph` unless `mds_ceph` selects the MON build for
the reverse direction. Check each daemon by name. The adoption receipt
switches to the promoted standby's commit and retains its original GID.
The native client determines
whether `rados listsnaps` prints `seq`, even when it queries an older OSD.
The rolling test records each transition in `rolling-upgrade.json`.
Use [the mixed selection](ci.md#mixed-releases) to check the resulting jobs.

### Adding to the fixture

A new test edits no list or file of another area. Its parts live in files of their
own:

| Part | File | Registration |
| --- | --- | --- |
| Fixture mode that one test needs | `integration/fixture/<name>.go` | `defineCapability`, or `defineExclusiveCapability` on a cluster with its own default selection. The test declares `capabilities=<name>` |
| Fixture input | the file that reads it | `defineInput("<name>", "<fallback>")` |
| Action of the test on the cluster | `integration/fixture/<name>.go` | `defineControl` or `defineRequestControl` |
| File to keep after a run | beside the control that writes it | `collectDiagnosticFiles` |
| Native observation of a pool | `tools/osd_pool_mode_<name>_oracle.py` | `@oracle_mode` on `mode_<name>` |

What a test checks belongs in its doc comment.

### Splitting a suite

A suite that outgrows one job is declared in two parts, which differ only in
`suite_part=failures` and `suite_part=operations`. The first runs the tests whose names
match `failureTest` in `integration/fixture/suite_part.go`, such as failovers, crashes
and resubmits. The second runs all the others, so a new test always runs in one of them.
`TestSuitePartsAreDeclaredCompletely` checks that both parts are declared.

### Native vectors

Run these commands from the checkout root. The first two need only Python.
Use Linux amd64 with Docker and Go for a fresh build.

    python3 tools/native_vectors.py list
    python3 tools/native_vectors.py check
    python3 tools/native_vectors.py compare osd_ignore_cache tentacle
    python3 tools/native_vectors.py compare osd_request_v8 quincy
    python3 tools/native_vectors.py compare osd_role 20.2.4

Each row of `list` gives the command, suite, producer and result path.
`compare` builds the matching `tools/<suite>_native_encoder.py` and C++
wrapper in a disposable container and compares the deterministic segments
without writing into the checkout. For randomized CephX exchanges,
it compares the MON verdicts at each step and the fixed MGR and OSD keys.
The native launchers check the exchange outcomes during the build.
`check` verifies all stored receipts, including captures, decoder inputs
and projections that cannot be regenerated by a C++ encoder. A missing
suite/producer pair is an error. `tentacle` selects the reference pin.
`20.2.4` explicitly selects the retained producer, including its earlier
MON and OSD ticket handling and MGR session key timestamp.
Never relabel an older receipt after a pin change. A source tag in an
oracle comment identifies where the expected layout was read. The selected
producer controls the SDK and image used for a new build. A wrapper hash
in a retained receipt covers the original source, including its comments.

To add a suite, place its receipt in the consuming package's `testdata`,
in a family subdirectory for a second layout. Set `suite` to the driver
stem without `_native_encoder` and `producer` to the pin. Keep the observed
`ceph_version`, `ceph_release`, `ceph_commit`, `image` and build inputs.
For an identical layout, add the new producer's evidence under `comparisons`
on the existing receipt. Use `native_vectors.segments(proof, path.parent)`
to enumerate keys and bytes. Record SHA-256 of each byte string under
`segments_sha256`, then `native_vectors.receipt_digest(proof)` under
`receipt_sha256`. The latter covers the canonical JSON without that field.
`files` names any additional binary or hex inputs beside the receipt.
Keep reviewed historical source hashes in `tools/retained_inputs.json`
when retiring a producer. A change to the live builder alone leaves these
records untouched.

### Adding a Ceph release

Before adopting a patch or family, compare it with the previous pin. For example,

    python3 tools/ceph_diff.py --wire --base v20.2.4 v20.2.6
    python3 tools/ceph_diff.py --check-layouts

The first command reports changed versions and feature bits separately for
client and daemon-only files. Inspect every listed file, even if the report
also recognizes a version change there. For versions selected via a local
`v` or `target_v`, the report includes the numeric choices and their maximum.
Record a known change with its exact path, field, before and after values and issue number in
`tools/wire_changes.json`. The second reads the pinned sources and checks
[the layout table](../../tools/wire_layouts.json). To reuse extracted trees,
add `--source-root DIR` with `DIR/<producer>/ceph-<commit>/src` for each pin.
`default` is the head/compat pair unless a family overrides it. `alternates`
names the suite/producer for a different pair. Structure versions follow the
scope's family order. The `opaque` rows track the source versions of the
OSDMap client sections and pool records carried inside raw map blobs. The
client preserves those blobs without decoding their contents, so these rows
have no structure vectors. Profiles also account for negotiated features. Add a
representative vector for each new layout and rerun the checks.


1. Add the version, number, full tag commit and multi-platform image digest to
   `tools/ceph_releases.json`. Check the image's version output against the tag.
2. Copy the file to `integration/fixture/ceph_releases.json`.
3. Add the submodule commits of that source to `tools/native_builder.py` before
   using a native encoder. Keep earlier vectors and their provenance.
4. Follow the [patch selection rule](ci.md#tested-releases). Update
   `FIRST` in `.github/scripts/tests.py` for a new support floor. The full
   list comes from the release pins with any CI overrides.
5. Run `make test python`, then start the Tests workflow on the branch with `all` and
   the new version. `/ci` knows a new release or area only after the merge, because it
   reads `RELEASES` from the default branch. A
   [later patch](ci.md#later-patches) of a tested release needs none of this to run.

## Other platforms

The Weekly workflow runs the unit tests on macOS arm64 and Windows amd64. Its
Windows job also starts clusters in WSL2 and runs Windows test programs against
them. `PROFILES` in `tools/windows_interop.py` names those cases. The weekly ARM64
run of the workflow Tests takes the smoke tests.

## Fuzzing

`make compile-check` fails when a fuzz target is missing from
`tools/fuzz_targets.json`. The Weekly workflow runs every target for 20 seconds. To
replay a failure, copy the input that `results.json` names from the artifact to the
same path in your checkout and run the command from the log.

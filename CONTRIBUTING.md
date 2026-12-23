# Contributing

| Change | Start here |
| --- | --- |
| Documentation | Check [placement and privacy](AGENTS.md) and render the affected package with `go doc`. |
| Public API | Check [scope and verification](SPEC.md), update Go doc and tests together, and run the checks below. |
| Native test | Follow [Adding a native test](.github/scenarios/README.md#adding-a-native-test) and verify the result against a disposable cluster. |
| CI failure | Start with the failed job's first error, run ID, attempt and commit. Check the job artifacts and reproduce its phase below. See [missing PR checks](.github/scenarios/README.md#required-pull-request-checks) and [native CI requests](.github/scenarios/README.md#requesting-native-ci). |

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
Only pull request runs supply the job contexts in the table. A documentation
exemption records a skip and supplies no test evidence.

### Branch and checkout selection

Basic CI and Code quality use the same job names on each route. The full
set is the build, fixture and tooling jobs above, all three lint modules
and every vulnerability scan in [the context list](.github/rulesets/main.json).
Branch eligibility for publication is a [separate decision](docs/contributing/releasing.md).

| Event | Tested checkout (event SHA) | Basic and quality jobs |
| --- | --- | --- |
| Work branch into `develop` | PR test merge | Full set unless the documentation exemption applies |
| `develop` into `main` | PR test merge | Full set |
| Work branch into `support/0.MINOR` | PR test merge | Full set |
| First push or reopen after retarget | New target's test merge | Recompute for the new target |
| Push to `develop`, `main` or `support/*` | Pushed tip | Full set |

All PR targets receive feedback. Only a same-repository PR into `develop`
can qualify for the [documentation exemption](.github/scenarios/README.md#required-pull-request-checks).
The native baseline uses the same decision. ARM64 selection still checks
platform-sensitive changes independently. Both use the event base's tools.

Basic CI, Code quality, PR native, ARM64, extended native and structural
collection start on open, synchronize and reopen. Editing a title or body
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

The structural report is advisory. If only the target commit changed, the
publisher checks the archive and digests, withdraws an older report and
publishes nothing from the obsolete measurement. A fresh pull request
event measures the current target. A separate manual republish path would
reuse stale evidence and is unnecessary.

Two more contexts cover [native CI](.github/scenarios/README.md).
The Native baseline job runs on the pull request. The trusted gate posts
Required requested CI as a commit status shared by open PRs on the same head.

### Enabling the main ruleset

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
arrived, leave enforcement pending. After applying the reviewed definition
to the existing rule, run `verify` again.

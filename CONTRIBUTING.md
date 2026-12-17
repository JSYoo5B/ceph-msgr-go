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

Basic CI, Code quality and structural collection run on open, synchronize,
reopen and edit. This repeats both change plans and all applicable work
after a base change, at the cost of repeating it on title and body edits
too. A newer run can cancel an older run for that pull request. Basic CI
keeps push, schedule and individual manual dispatches separate.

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
run of Basic CI, Code quality or Pull request interoperability, respectively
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

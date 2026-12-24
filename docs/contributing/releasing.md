# Releasing the Go module

Publish a single annotated `v0.MINOR.PATCH` tag at the repository root.
The four development modules under `integration/fixture` and `tools`
receive no tags. During v0, increment the minor version for new capabilities
or incompatible changes. Reserve patch releases for compatible fixes.
Maintain the newest published minor line. Decide exceptions for older lines
case by case. A broken release needs a new version.

## Check branch eligibility offline

This policy models the promotion workflow. It does not switch the default
branch, enforce live rules or authorize publication. Use short branch names
from the PR and the exact head repository full name. The base repository
is always this project.

- Send ordinary work branches (including fork contributions) to `develop`.
- Promote only this repository's `develop` to `main` for a feature release.
- Send compatible fixes from work branches based on the maintenance tip
  to a registered `support/0.MINOR`. Return applicable fixes to `develop`
  through separate reviewed PRs. Keep next-version work off the patch line.

Supply each approved line with a separate `--registered` from the maintainer's
reviewed list, never from PR input. Register the newest published minor when
a patch is needed. Record an explicit exception before registering an older
line. Registration here is an offline input and creates no ref.

```sh
python3 .github/scripts/main_rules.py classify-pr develop feature/topic contributor/fork
python3 .github/scripts/main_rules.py classify-pr main develop JSYoo5B/ceph-msgr-go
python3 .github/scripts/main_rules.py classify-pr support/0.1 fix/topic JSYoo5B/ceph-msgr-go --registered support/0.1
python3 .github/scripts/main_rules.py patch-base support/0.1 releases.json --registered support/0.1 --patch-needed --proposed v0.1.0
```

For a new maintenance branch only, supply a complete, current JSON array
of this repository's GitHub releases across all pages. Include `tag_name`,
`draft`, `prerelease` and `published_at`. The command prints the stable tag
with the highest numeric patch in that line. Omit `--proposed` to derive
it or supply the intended tag to check it. Start the line at that tag once.
Continue an existing line from its tip.

Use the promotion or patch PR as the candidate. Reserve `release/*` and
avoid permanent candidate branches. Freeze unrelated changes to the source
and target through publication. Record both tips and the candidate SHA.
For a defect, record the failed attempt and correct the source through
reviewed commits (a reviewed PR into `develop` for promotion, or reviewed
updates to the patch PR). Review the revised candidate and repeat qualification
for any changed commit, including a different publication merge.

## Prepare the candidate

1. Record the full candidate commit and previous published tag. For the
   first release record the starting commit used for comparison.
2. Read the diff of guides and snippets since that baseline. Check local
   links and anchors, build the snippets, and run changed Go examples.
   Reconcile README limits with package docs, SPEC, verified profiles,
   dependency notices and the intended version. Run the
   [client API review](#review-the-client-api) against the checkout.
3. Qualify that exact commit. Follow the [native CI guide](../../.github/scenarios/README.md)
   and require the candidate run, attempt and all required jobs to match.
   Keep the run link, counts, first failures, investigations and cleanup
   results. A change to the candidate requires a new qualification.
4. Confirm that the active tag ruleset matches
   [version-tags.json](../../.github/rulesets/version-tags.json). A maintainer
   installs it once through the repository rulesets API before publishing.
   Allow creation and prohibit update and deletion with no bypass actors.
   Inspect the live rule and matching pattern before every release.
5. Prepare the notes in the GitHub Release draft. Apply the
   [privacy review](../../AGENTS.md#privacy-review) to the notes and each
   attachment, including archive contents, filenames and embedded paths.
   Obtain explicit publication approval for the version and commit.

## Review the client API

Compare the exported client types and examples with the previous tag.
Record incompatible calls and their replacements in the draft. Check the
following cases against the candidate's Go doc and tests before describing
what callers can rely on.

| Path | What to check |
| --- | --- |
| `osd.Connection.Request` | Keep the operation vector, Data and Omap inputs unchanged until return, including during admission. Preserve Reply.Submission on error. A canceled wait after transmission starts can leave the mutation outcome unknown. Submission alone cannot establish whether the OSD executed the request. |
| `osd.WatchMaps` and `Connection.WatchObject` | Canceling the map watch context stops the stream. Canceling a Next wait leaves the stream available. Canceling registration after a successful object watch leaves the watch active. Confirm removal with Unwatch. |
| `mds.Session.Submit` | After successful submission, a bare wait deadline allows another Wait or WaitSafe on the same call. Check for a wrapped messenger.OutcomeUnknownError before interpreting a deadline as local. |
| `mgrservice.Service.Report` | Check that nil preserves each status map and an empty map clears it. The call retains neither input map. Success means queued. |

Keep placement, reconciliation and retry decisions with the consumer.
Distinguish frame sizes, call counts and stream limits from a total memory
bound. Record only buffer reuse guarantees supported by the checked API.

In a new directory outside the checkout, set `source` to the absolute path
of the clean candidate checkout and `version` to the intended tag. Build
this consumer with the minimum product toolchain. For a maintenance line,
use the API of that line. For example, v0.1 uses
`service.Report(ctx, status, task)`. The local replacement
checks source compatibility only. Repeat the build from the public proxy
[after publication](#verify-consumption).

```sh
set -eu
export GOWORK=off CGO_ENABLED=0
module=github.com/JSYoo5B/ceph-msgr-go
go mod init example.org/consumer
go mod edit -require="$module@$version" -replace="$module=$source"
cat > consumer.go <<'GO'
package consumer

import (
    "context"

    "github.com/JSYoo5B/ceph-msgr-go/client/control"
    "github.com/JSYoo5B/ceph-msgr-go/client/mds"
    "github.com/JSYoo5B/ceph-msgr-go/client/mgrservice"
    "github.com/JSYoo5B/ceph-msgr-go/client/osd"
)

var Dial = control.Dial
var Open = osd.Open
var Request func(*osd.Connection, context.Context, osd.Request) (osd.Reply, error) = (*osd.Connection).Request
var WaitSafe func(*mds.RequestCall, context.Context) (mds.Reply, error) = (*mds.RequestCall).WaitSafe

func Report(ctx context.Context, service *mgrservice.Service, status, task map[string]string) error {
    return service.Report(ctx, mgrservice.Report{Status: status, TaskStatus: task})
}
GO
go mod tidy
go build .
```

## Dry run before tagging

For the automatic publication path use a clean checkout of the protected
push SHA, authenticated read access to Actions, checks and release drafts,
and the push run ID and latest attempt. Use the appropriate command.

```sh
python3 tools/release.py evidence --target main --version v0.2.0 --sha "$candidate" --run "$run" --attempt "$attempt"
python3 tools/release.py evidence --target support/0.1 --registered support/0.1 --version v0.1.1 --sha "$candidate" --run "$run" --attempt "$attempt"
```

The verifier reads the current tip, tag refs and matching drafts.
Pin any existing draft to the exact commit. It checks the push's
qualification and both push code workflows, reconstructs coverage and
checks fresh job evidence or verifies promotion reuse again. The push plan
and receipt request 90 days of retention. Rechecking a reused promotion
looks up the recorded run directly, even after it leaves the discovery
window. A changed attempt or missing evidence fails verification. Copy the
summary and investigation links into the notes. Review all recovered
failures, verify the tag rules separately and repeat after any change.
Neither this command nor the workflow writes a tag or publishes notes.
Manual qualification evidence alone cannot certify a publication push.

## Publish the checked commit

From a clean checkout with the verified candidate and an unused version,
set `candidate` to the full commit ID and `version` to the approved tag.
Stop on any error. Investigate an existing tag without moving it.

```sh
set -eu
test "$(git rev-parse --verify "$candidate^{commit}")" = "$candidate"
ref="refs/tags/$version"
existing=$(git ls-remote --refs origin "$ref")
test -z "$existing"
git tag -a "$version" "$candidate" -m "$version"
git push origin "$ref:$ref"
remote=$(git ls-remote origin "$ref^{}")
test "$(printf '%s\n' "$remote" | cut -f1)" = "$candidate"
```

Publish the GitHub Release against the verified tag. Keep notes only in
that release, with the net changes since the baseline.

- **Changes** covers new capabilities, fixes and migration from earlier APIs.
- **Compatibility and limits** identifies breaking changes, Go and Ceph
  versions, supported profiles and unverified paths.
- **Validation** records the candidate SHA, run and attempt links, job and
  scenario counts, failures on first attempt and evidence boundaries.
  This is the durable summary. Expired artifacts cannot establish evidence.
- Link a GitHub comparison from the baseline to this tag.

## Verify consumption

Start with an empty directory outside the repository and a fresh module cache.
Copy only `consumer.go` from the [client API review](#review-the-client-api)
into it. Check the public proxy and compile that consumer. Keep publication and
successful consumption separate in the report. If the proxy has not
indexed the tag yet, record that and retry the check later.

```sh
set -eu
export GOWORK=off GOPROXY=https://proxy.golang.org GONOPROXY=none
GOMODCACHE=$(mktemp -d)
export GOMODCACHE CGO_ENABLED=0
module=github.com/JSYoo5B/ceph-msgr-go
go mod init example.org/consumer
go mod download "$module@$version"
go mod edit -require="$module@$version"
go mod tidy
test "$(go list -m -f '{{.Version}}' "$module")" = "$version"
go build .
```

## Review branch protection before cutover

The read-only policy commands derive branch rules from the current
`main.json` template and `publication-policy.json`. Supply every approved
support line consistently. Omit the example line if unregistered.

```sh
python3 .github/scripts/main_rules.py policy snapshot --registered support/0.1 > "$before"
python3 .github/scripts/main_rules.py policy plan --registered support/0.1
python3 .github/scripts/main_rules.py policy ready --registered support/0.1
python3 .github/scripts/main_rules.py policy verify --registered support/0.1
python3 .github/scripts/main_rules.py policy rollback --registered support/0.1 --before "$before"
```

Keep the private snapshot outside the checkout. Confirm default branch,
branch tips, staged variables, open PR destinations and workflow revisions
separately. Review the plan and require representative open PRs before
activation. The candidate producer admits only same-repository develop
promotions to main. Main can contain merge commits absent from develop,
so strict freshness there would force a backmerge. Maintenance branches
require strict freshness. Development requires no release check.
Readiness checks delivery, not approval. After an independently authorized
cutover verify both the named rulesets and effective branch rules.
If delivery fails, stop merges, compare the rollback diff with the saved
snapshot and restore the affected rules, default and PR bases under
maintainer control. Recheck delivery before resuming. Never remove
history or version protections or rewrite branch tips to roll back.

## Rehearse on a disposable target

1. Before changing anything, record the default, tips, open PRs, ruleset
   snapshot, repository variables, tag refs and release IDs privately.
   Install the reviewed controllers on the default branch first. Keep
   publication enforcement off. For the separate automatic rollout,
   follow the [plan and full trials](../../.github/scenarios/README.md#automatic-qualification)
   for a protected push and a PR, checking ordered parents, retargets
   and superseded signals. Do not substitute the bounded trial for them.
2. Under separate maintainer authorization create `rehearsal/qualification`
   from the reviewed revision, protect it temporarily for merge commits
   and enable `PUBLICATION_TRIAL=enabled`. Use only reviewed same-repository
   changes. Never register the ref as a publication target.
3. Retarget a temporary PR to it. Record the PR number, `signal_run`, controller run and
   attempt, `Rehearsal observation`, test merge, tree and parents from
   `trial-<run>-<attempt>/trial.json`. Edit the title. Confirm the text
   signal leaves the observation untouched. Push two corrections in
   succession and confirm the older merge cannot pass the final live
   comparison and the newer one has fresh evidence.
4. Merge the reviewed trial PR. Compare the protected push SHA and tree
   with the trial. Expect the source run, attempt and digest in `reuse`
   and skipped native suites. Repeat with `PUBLICATION_TRIAL_MISMATCH=true`
   before the second merge. Use a second reviewed PR with a fresh
   observation. The push must first find equivalent evidence. It then
   changes the comparison scope and records that original reference in
   `control`. Expect empty `reuse` and both native jobs. Missing or changed
   control evidence fails this exercise. Leave the variable unchanged
   through verification. For each case, match the source run and attempt
   to the successful observation job and its controller SHA. Compare
   `tested` separately with the PR test merge or push SHA. A successful
   matrix after an ordinary lookup failure proves neither reuse nor the
   controlled mismatch.
   The bounded campaign uses only the existing MON/MGR rehearsal row
   on amd64 and arm64. It creates no publication check. Run
   `python3 -m unittest discover -s tools -p test_publication_trial.py`
   to inject missing evidence and stale outcomes without deleting proof.
5. On a mismatch or missing proof, stop cutover, retain run links, fix
   routing or evidence and rerun the entire affected trial. Restore both
   trial variables, remove only the temporary rule and trial refs, and
   compare rules, refs, tag list and releases with the snapshot. Record
   cleanup, no publication and the two-row limit in the rehearsal report.
   Resolve any drift before continuing to the branch protection review.

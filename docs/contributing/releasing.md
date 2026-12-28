# Releasing the Go module

Publish a single annotated `v0.MINOR.PATCH` tag at the repository root.
The four development modules under `integration/fixture` and `tools`
receive no tags. During v0, increment the minor version for new capabilities
or incompatible changes. Reserve patch releases for compatible fixes.
Maintain the newest published minor line. Decide exceptions for older lines
case by case. A broken release needs a new version.

## Check branch eligibility offline

These commands model the promotion workflow. They change no branch, enforce
no live rules and authorize no publication. Use short branch names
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
   dependency notices and the intended version.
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

## Dry run before tagging

Use a clean checkout of the merge commit, authenticated read access to Actions,
checks and release drafts, and the ID and latest attempt of the promotion PR's
release matrix. The merge itself starts no checks. Use the appropriate command.

```sh
python3 tools/release.py evidence --target main --version v0.2.0 --sha "$candidate" --run "$run" --attempt "$attempt"
python3 tools/release.py evidence --target support/0.1 --registered support/0.1 --version v0.1.1 --sha "$candidate" --run "$run" --attempt "$attempt"
```

The verifier reads the current tip, tag refs and matching drafts.
Pin any existing draft to the exact commit. It requires the merge to have the
tree and parents that the promotion tested, reconstructs coverage and checks
every job against the receipt, which is kept for 90 days. Basic CI and Code
quality must have passed on the same PR. If the target moved before the merge,
promote again. A changed attempt or missing evidence fails verification.

The command prints an `Investigate` line for each job that passed only on a
retry. The promotion files no issue for them. Before tagging, open each retained
failure and file a Bug issue that names the job and every failed parent. Copy the
summary and issue links into the notes. Verify the tag rules separately and
repeat after any change.
Neither this command nor the workflow writes a tag or publishes notes.
Manual qualification evidence alone cannot certify a publication.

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

From an empty directory outside the repository, with a fresh module cache,
check the public proxy and compile a consumer. Keep publication and
successful consumption separate in the report. If the proxy has not
indexed the tag yet, record that and retry the check later.

```sh
set -eu
export GOWORK=off GOPROXY=https://proxy.golang.org GONOPROXY=none
export GOMODCACHE="$PWD/modcache" CGO_ENABLED=0
module=github.com/JSYoo5B/ceph-msgr-go
go mod init example.org/consumer
go mod download "$module@$version"
go get "$module/client/control@$version"
test "$(go list -m -f '{{.Version}}' "$module")" = "$version"
printf '%s\n' 'package consumer' "import \"$module/client/control\"" 'var Dial = control.Dial' > consumer.go
go build .
```

## Review branch protection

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
change verify both the named rulesets and effective branch rules.
If delivery fails, stop merges, compare the rollback diff with the saved
snapshot and restore the affected rules, default and PR bases under
maintainer control. Recheck delivery before resuming. Never remove
history or version protections or rewrite branch tips to roll back.

## Switch or restore the default branch

A maintainer applies these steps under separate authorization. They never
rewrite a branch tip, delete a tag or touch the version and history rules.

1. Record the default, branch tips, open PRs with their bases, variables,
   releases and tags privately. Save the `policy snapshot` output with them.
2. Drain periodic runs. Confirm both tips contain the same workflows,
   rulesets and Dependabot configuration. Fast-forward `develop` to `main`
   if `main` is ahead and `develop` has no commits of its own.
3. Change the default branch. Retarget only open PRs carrying ordinary work.
   Confirm that each move sets Required requested CI to pending. Then push to
   or reopen the PR and check its fresh runs. Leave promotion and maintenance
   PRs on their targets.
4. Create `Protect develop` from the `policy plan` output once a PR into
   `develop` has delivered every required context. The repository deletes
   merged head branches, and `develop` is the head of every promotion, so
   its deletion rule must be active before the first one.
5. Require `Release candidate validated (main)` on `main` only after an open
   promotion PR shows that context as the last job of its release run. Set
   `QUALIFICATION_STAGE` to `plan`, check the plan, then use `full`. A full
   candidate run defers scheduled coverage while it is active. Until this
   rule is active, a maintainer checks promotion eligibility by hand.
6. Run `policy verify`. Check a requested CI run, the revision of the next
   scheduled periodic run and its history record, and the base of the next
   Dependabot PR.

To restore the previous state, stop merges and drain periodic runs. Compare
`policy rollback --before "$before"` with the live rules. Restore `main` as
the default, then restore the changed rulesets, unset `QUALIFICATION_STAGE`
and return the bases of the PRs moved in step 3. Remove a ruleset only if
the snapshot does not contain it. Keep `develop` and its commits. Repeat the
delivery checks before merging again. A prior run keeps its original
revision, so start a fresh run on the active default.

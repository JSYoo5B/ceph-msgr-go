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
5. On a mismatch or missing proof, stop the rollout, retain run links, fix
   routing or evidence and rerun the entire affected trial. Restore both
   trial variables, remove only the temporary rule and trial refs, and
   compare rules, refs, tag list and releases with the snapshot. Record
   cleanup, no publication and the two-row limit in the rehearsal report.
   Resolve any drift before continuing to the branch protection review.

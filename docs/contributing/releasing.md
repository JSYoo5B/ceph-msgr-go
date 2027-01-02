# Releasing the Go module

Publish a single annotated `v0.MINOR.PATCH` tag at the repository root.
The four development modules under `integration/fixture` and `tools`
receive no tags. During v0, increment the minor version for new capabilities
or incompatible changes. Reserve patch releases for compatible fixes.
Maintain the newest published minor line. Decide exceptions for older lines
case by case. A broken release needs a new version.

## Branches

| Branch | Change path | Purpose |
| --- | --- | --- |
| `develop` | Default branch and base of every ordinary pull request, including forks and dependency updates | The next feature release |
| `main` | A promotion pull request from this repository's `develop` | Published feature releases |
| `support/0.MINOR` | Pull requests from work branches that start at its tip | Compatible fixes of a published line |
| `release/*` | None. The names are reserved | The promotion or patch pull request is the candidate |

Merge commits are the only merge method. A pull request needs resolved
conversations and the [required checks](ci.md): Code checks and
`Required requested CI` everywhere, `Integration tests` on `develop`, and
`Release tests` on `main` and `support/*`. A pull request to `support/*` must also
be up to date. One to `main` need not be, because the merge commits of `main` are
not on `develop`. The [evidence](#check-the-evidence) refuses a merge whose tree
was not tested.

The rules are written in `.github/scripts/git_flow.py`, which uses authenticated
`gh`. `plan` and `verify` only read. `apply` needs repository administration:

```sh
python3 .github/scripts/git_flow.py plan
python3 .github/scripts/git_flow.py apply
python3 .github/scripts/git_flow.py verify
```

To change a rule, edit the script through a pull request, then run `plan` and
`apply` from the merged commit.

### Open a maintenance line

Open a line only when its latest published release needs a patch. An older line
needs the maintainer's decision for that case. The new branch starts at the latest
stable tag of the line, and its rules are installed before the branch exists:

```sh
python3 .github/scripts/git_flow.py plan --line support/0.2
python3 .github/scripts/git_flow.py apply --line support/0.2
```

Continue an existing line from its tip. Land an applicable fix on `develop` first
and bring it over with `git cherry-pick -x`. Keep next-version work off the line.

## Prepare the candidate

1. Freeze unrelated changes to the source and target through publication. Record
   both tips, the full candidate commit and the previous published tag.
2. Open the promotion from `develop` to `main`, or the patch pull request to the
   maintenance line. Its checks run every automatic native test on every tested
   release (see [Release pull requests](ci.md#release-pull-requests)). A manual run
   cannot replace them. They fail for a pull request to `main` from any other branch.
3. If a defect blocks the candidate, record the failed run and attempt and correct
   the source through a reviewed pull request. The new commit runs every check
   again. An unexpected update of the source is also a changed candidate.
4. Read the diff of guides and snippets since the previous tag. Check local links
   and anchors, build the snippets and run changed Go examples. Reconcile README
   limits with package docs, SPEC, verified profiles, dependency notices and the
   intended version. Check the support floors and tested patches in README,
   SPEC and [CI](ci.md#tested-releases) separately. List the actual patches,
   advisory results and verified mixed combinations in the notes.
   Compare exported declarations and field types with the previous tag.
   Update [Upgrades](../../SPEC.md#upgrades) for changes to Quincy client (17)
   or Tentacle daemon (20) admission, peer requirements and failover actions.
   Require successful Weekly (including macOS, Windows and fuzzing) and
   Tests with `smoke`, reference release and `ubuntu-24.04-arm` on the
   candidate commit. Dispatch both on its source branch, verify each run's
   head SHA and link each attempt in the notes. Repeat after any change.
   Windows interoperability covers only reference clients.
5. Review every failed attempt, also one that a later attempt passed. File a Bug
   issue for each and link it from the notes.
6. Prepare the notes in the GitHub Release draft. Apply the
   [privacy review](../../AGENTS.md#privacy-review) to the notes and each
   attachment, including archive contents, filenames and embedded paths. Obtain
   explicit publication approval for the version and commit.
7. Merge the reviewed head with
   `gh pr merge <number> --merge --match-head-commit <reviewed-head-sha>`.

## Check the evidence

Check out the exact merge commit at the tip of the publication branch and run the
command for that branch:

```sh
python3 .github/scripts/git_flow.py evidence --branch main --sha "$candidate"
python3 .github/scripts/git_flow.py evidence --branch support/0.2 --sha "$candidate"
```

It requires that the commit is the tip of the branch and the merge of one pull
request, which for `main` comes from `develop` of this repository, that the newest runs of that pull request passed every required job and
every planned job on every tested release, and that the tree they tested is the
tree of the merge. If the target moved after the last run, the trees differ and
the command refuses. Merge the target back and promote again. It also refuses if the
newest run of that commit ended before it noted what it tested: run that one again.

The command writes no tag and publishes nothing. Record its output in the notes.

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
  List incompatible API changes since the baseline with their replacements.
  For upgrades from v0.2.0 include the move of `ObjectStatSum` and
  `StoreStatfs` from `ceph/mgr` to `ceph`.
- **Compatibility and limits** identifies breaking changes, Go and Ceph
  versions, supported profiles and unverified paths. Check the first
  supported patches against the tables in README.md and SPEC.md. List
  the patches actually tested on this candidate, the mixed pairs and
  incompatible operations separately. Identify the source and target of
  any manual upgrade run.
- **Validation** records the candidate SHA, run and attempt links, job and
  case counts, failures on first attempt and evidence boundaries.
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

After publishing from `main`, merge `main` into `develop` through a pull request,
so that the tag is an ancestor of ongoing development. After a patch of the newest
line, do the same with its tip while its changes still apply.

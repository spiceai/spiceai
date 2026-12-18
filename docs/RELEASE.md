# Spice.ai Release Process

Spice.ai releases once per week.

## Release Branch Management

### Branch Structure

The `trunk` branch serves as the primary development branch containing the latest code. Changes to release branches must originate from `trunk` through cherry-picking when direct fast-forwarding isn't possible. Release branches accept only version number updates as direct commits. The release DRI is responsible to ensure all required changes are present on the release branch before the release is cut.

### Major and Minor Releases

1. Create the release branch from trunk one day before the scheduled release (or use an existing branch from a pre-release)
2. Name the branch `release/X.Y` (excluding patch version)
3. Execute all testing procedures on this branch
4. Apply fixes/changes:
   - First commit to `trunk`
   - Fast-forward/cherry-pick to release branch

### Pre-releases (Release Candidates)

Pre-releases follow the format `vX.Y.0-rc.N` where `N` is the RC number (e.g., `v1.0.0-rc.1`).

1. Create/use the corresponding minor release branch (e.g., `release/1.0` for `v1.0.0-rc.1`)
2. The latest release branch should always be fast-forwarded from `trunk`.
3. Older release branches should have changes cherry-picked from `trunk` as needed.
4. Update version number in `version.txt` and `Cargo.toml` to include the new RC version (e.g., `v1.0.0-rc.1`). For the latest release branch, this is done in trunk and fast-forwarded to the release branch. Older release branches should have the version number updated directly.
5. All RC releases for a given version (`vX.Y.0`) happen on the same branch.

Example:

- RC releases for `v1.0.0` (e.g., `v1.0.0-rc.1`, `v1.0.0-rc.2`, etc.) → `release/1.0` branch.
- If `release/1.1` exists, changes to `release/1.0` must be cherry-picked from `trunk`.

### Patch Releases

For version `vX.Y.Z`:

1. Use existing minor release branch (`release/X.Y`)
2. Cherry-pick required fixes from `trunk`. No new features are allowed in patch releases, only bug/security fixes.
3. Update patch version number.

The open-source release supports only the latest release for security updates (see [`SECURITY.md`](../SECURITY.md)), so open-source security patches are cut only from the latest minor release branch.

## GitHub release publishing setup

Install a GitHub App on `spiceai/spiceai` with repository permissions `Contents: write` and `Workflows: write`. In the `github-publish` environment, set `RELEASE_APP_CLIENT_ID` to the App's client ID and store its private key as the `RELEASE_APP_PRIVATE_KEY` environment secret. After a reviewer approves the `publish` job, it mints a short-lived token for this repository and uses it to publish at the built commit. [GitHub's release API documents the workflow permission requirement.](https://docs.github.com/en/rest/releases/releases#update-a-release)

## Endgame issue

Create a [Milestone Endgame](https://github.com/spiceai/spiceai/issues/new?assignees=&labels=endgame&projects=&template=end_game.md&title=v0.x.x-alpha+Endgame) issue to track the checklist needed for a specific milestone release.

## Version update

- Major and minor updates can drop the patch in documentation and release notes. i.e. `v0.3` not `v0.3.0`. The actual version number in version.txt and Cargo.toml needs to be the full semver.
- Ensure the release notes at `docs/release_notes/v{version}.md` exist
- Check that the release branch head passed the full post-merge suite: its commit carries a green `trunk-tests` status. The scheduled `trunk_tests.yml` run tests each release branch head that changed; to test it now, run `gh workflow run trunk_tests.yml -f branch=release/{major.minor}` and wait for it.
- Run [build_release](https://github.com/spiceai/spiceai/actions/workflows/build_release.yml) on the release branch with `release_version` set to `{version}`. It builds the binaries without publishing them. Don't push the release tag. Its first job, `Release health`, refuses a commit without a green `trunk-tests` status (a commit that predates `trunk_tests.yml` is exempt, since its merge queue ran the full suite). For a known flake or infrastructure fault, set `unhealthy_reason`; the run summary records it.
- Create a [draft GitHub release](https://github.com/spiceai/spiceai/releases/new) with the new tag `v{version}`, targeting the release branch.
- Run [publish_release](https://github.com/spiceai/spiceai/actions/workflows/publish_release.yml) on the release branch with `release_version` set to `{version}`. Someone other than the person who started it approves the `publish` job, which publishes the release and creates the tag, and then the two Docker image publish jobs.
- When the release is the latest release, pin it on install.spiceai.org. The site serves the install scripts of one release, pinned in the install.spiceai.org Worker's repository, so it keeps serving the previous release until the pin moves. Follow "Updating the scripts" in the Worker's README, and merge the pull request once its checks pass. Merging starts the Worker's deploy, which waits for a second person to approve it ("Deploying" in the same README); the pin is live once that deploy finishes. Until then, the `Check install.spiceai.org` job of the publish_release run warns with the pin to make.
- Run [E2E Test Release Installation](https://github.com/spiceai/spiceai/actions/workflows/e2e_test_release_install.yml) with no inputs. Its `install.spiceai.org serves the latest release` job fails unless, on every path the site serves:
  - `X-Spice-Install-Release` names the latest release (`spiceai/spiceai@v{version}` once it is pinned) and `X-Spice-Install-Commit` is the commit its tag points at;
  - `ETag`, `Content-Digest` and `Repr-Digest` are the sha256 of the script received;
  - the script is byte-identical to `install/` at that commit and, from v2.5.0, is the release asset that the release's `SHA256SUMS` lists.

  Each install job runs only the script it fetched and verified the same way. `.github/scripts/verify_install_site.py` runs these checks, and can be run by hand.

## Post-release version bumps

After a **stable** release is published (not a release candidate), open PRs so later builds on the release branch (and, for a minor release, on `trunk`) do not still report the version just shipped. This is the same file set used when bumping `release/2.4` from `2.4.3` to `2.4.4-unstable`. After a release candidate, leave `release/X.Y` on the next `vX.Y.0-rc.N` version; all RCs for `vX.Y.0` stay on that branch.

- After a **stable** release, on `release/X.Y`, bump to the next patch `-unstable` version (e.g. after `v2.4.3`, bump to `2.4.4-unstable`). Update all of:
  - `version.txt`
  - `[workspace.package] version` in `Cargo.toml`
  - `Cargo.lock` (workspace crate versions and any workspace-crate dependency refs)
  - Helm `deploy/chart/Chart.yaml` `version` and `deploy/chart/values.yaml` `image.tag`
  - `.schema/openapi.json` `info.version`
- After a **minor** release, also bump `trunk` to the next planned minor `-unstable` version (e.g. after `v2.4.0`, bump `trunk` to `2.5.0-unstable`) in `version.txt` and `Cargo.toml` (and the same companion files as needed). The trunk Helm chart keeps the nightly image tag (`latest-models`).

## Acknowledgements update

- Run the `generate-acknowledgements` target and commit the result

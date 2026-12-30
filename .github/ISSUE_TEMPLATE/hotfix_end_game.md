---
name: Hotfix
about: Ship a hotfix release for Spice.ai Open Source!
title: 'v1.x.x Hotfix'
labels: 'kind/hotfix'
assignees: ''
---

## DRIs

| Role           | DRI          |
|----------------|--------------|
| Primary        |              |
| QA + Secondary |              |

**Note**: Until this issue is closed, whenever Primary DRI goes offline, he/she should clearly handoff control of the release to the Secondary DRI in the
release coordination channel. Secondary DRI should positively acknowledge the handoff.

## Hotfix Branch Creation

- [ ] Create `release/X.Y.Z-prep` from `release/X.Y`
- [ ] Cherry-pick hotfix commits onto release branch
- [ ] Update version (patch)
- [ ] Prepare and finalize release notes

## Pre-Release Testing & Validation

1. **Build Validations**
   - [ ] Ensure all builds (including CUDA) pass on **Linux and Windows**.
   - [ ] Verify all CI workflows complete without warnings or errors.

1. **Unit/Integration Tests**
   - [ ] Confirm local and CI tests pass without major failures.
     - [ ] Verify [integration](https://github.com/spiceai/spiceai/actions/workflows/integration.yml) tests (which include the `run_all_tests` flag) is green on the release branch.

## Final Updates

- [ ] Verify `version.txt` and version in `Cargo.toml` using [docs/RELEASE.md](https://github.com/spiceai/spiceai/blob/trunk/docs/RELEASE.md#version-update).
- [ ] **QA DRI sign-off** confirming readiness and completeness.

## Release Publication Steps

For release lines 2.4 and earlier, follow the release steps in that branch's copy of this template instead.

In these steps, `{version}` is the version in `version.txt` on the release branch, without a leading `v` (for example `1.0.1`).

- [ ] Cherry-pick the release notes (`docs/release_notes/v{version}.md`) onto the release branch. Without them, `publish_release` prints a command that publishes a stable version as a pre-release.
- [ ] Check the release branch head has a green `trunk-tests` status, the full post-merge suite. If it has none yet, run `gh workflow run trunk_tests.yml --ref release/{major.minor} -f branch=release/{major.minor}` and wait for it.
- [ ] Run [build_release](https://github.com/spiceai/spiceai/actions/workflows/build_release.yml) on the release branch with `release_version` set to `{version}`. Don't create or push the release tag: the command that `publish_release` prints creates it. Its `Release health` job refuses a commit without a green `trunk-tests` status; set `unhealthy_reason` only for a known flake or infrastructure fault.
  - [ ] Wait for the [build_release run](https://github.com/spiceai/spiceai/actions/workflows/build_release.yml) to finish successfully.
- [ ] Create a [draft GitHub Release](https://github.com/spiceai/spiceai/releases/new) with the new tag `v{version}`, targeting the release branch. Leave the description empty to use the checked-in release notes, or paste the notes. Don't set the pre-release or latest options: the command that `publish_release` prints sets them.
- [ ] Run [publish_release](https://github.com/spiceai/spiceai/actions/workflows/publish_release.yml) on the release branch with `release_version` set to `{version}`. If commits that don't change the release were merged to the release branch after the build, set `commit` to the full SHA that `build_release` built.
  - [ ] Wait for the `upload` job. It needs no approval. It attaches the binaries to the draft release and leaves it a draft. Its log and job summary show the `gh release edit` command for this release, with the pre-release and latest options and the built commit.
  - [ ] Run that command. It publishes the release and creates the tag at the built commit. It marks an RC as a pre-release, and a stable version as the latest release when it's the highest stable version released.
  - [ ] Have a release approver other than the person who started the run approve the `publish` job. Approve it only after the command was run: approving means that the release is published. The job changes nothing. It checks that the release is published, has the correct pre-release and latest options, has its tag at the built commit, and holds exactly the assets of the build. If it fails, its message lists every problem and how to fix it. Fix them, then re-run the failed jobs.
  - [ ] Monitor the [publish_release run](https://github.com/spiceai/spiceai/actions/workflows/publish_release.yml) for the Docker image builds. When they finish, approve the Docker image publish job. It pushes the `{version}` image tag, and moves `latest` automatically when the release is the latest release. Open source releases publish no CUDA image.
  - [ ] Check the [Docker Hub](https://hub.docker.com/r/spiceai/spiceai/tags) and [GHCR](https://github.com/spiceai/spiceai/pkgs/container/spiceai) image tags.
  - If a job fails, re-run the failed jobs of the same run.
- [ ] **Latest release only:** Pin `v{version}` on install.spiceai.org. Follow "Updating the scripts" in the install.spiceai.org Worker's README, and merge the pull request once its checks pass. Merging starts the Worker's deploy, which waits for a second person to approve it ("Deploying" in the same README); the pin is live once that deploy finishes. Until then, the `Check install.spiceai.org` job of the publish_release run warns with the pin to make.
- [ ] Perform a final test pass on the released binaries and Docker images.
- [ ] Run [E2E Test Release Installation](https://github.com/spiceai/spiceai/actions/workflows/e2e_test_release_install.yml) with no inputs. Its `install.spiceai.org serves the latest release` job checks the release, commit and sha256 the site serves against GitHub, and fails until the pin above is live.
- [ ] Notify that the OSS release is complete and ready for communications in the release coordination channel.

## Post-Release Housekeeping

- [ ] Bump `release/X.Y` to the next patch `-unstable` version (e.g. after `v2.4.3`, bump to `2.4.4-unstable`). Update all of:
  - `version.txt`
  - `[workspace.package] version` in `Cargo.toml`
  - `Cargo.lock` (workspace crate versions and any workspace-crate dependency refs)
  - Helm `deploy/chart/Chart.yaml` `version` and `deploy/chart/values.yaml` `image.tag`
  - `.schema/openapi.json` `info.version`
- [ ] Update `SECURITY.md`: the latest open-source release, and the versions Spice.ai Enterprise currently supports (pre-release, latest, previous minor release line, LTS).

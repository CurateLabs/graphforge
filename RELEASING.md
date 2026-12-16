# Releasing

One workflow, `.github/workflows/publish.yaml`, builds, publishes, and checks a
release. GraphForge ships one version across 21 crates (crates.io), the
`graphforge` wheels and sdist (PyPI), and 9 npm packages (five native addons,
`@curatelabs/graphforge`, `-cli`, `-agent-skills`, `-protocol-wasm`).

## What the workflow does

| Trigger                                                                      | Result                                                                                                                                                                            |
| ---------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Push of a `v*` tag                                                           | Builds everything, smoke-tests it, waits for approval of the `release` environment, publishes, creates the GitHub Release, then installs from PyPI and npm and runs a smoke test. |
| Manual run (`workflow_dispatch`); do one for a pull request touching the release path | Dry run: builds, packs, and smoke-tests everything. Nothing is uploaded.                                                                                                          |

Build jobs: 3 wheels (Linux x86_64 manylinux 2_17, macOS arm64, Windows
amd64), the sdist, 5 Node addons, the 9 npm tarballs, and a dry-run package of
every crate. Cargo extracts and builds every `.crate` before any upload, using
its temporary package registry for dependencies in the same publish set.
The publish job needs all of them and runs crates.io, then PyPI,
then npm, then the GitHub Release. Every registry step skips a version that is
already published. A tag run fails before any upload if the tag is not
`v<workspace version>`.

Every Node addon is loaded and exercised on its target architecture. The Linux
arm64 lane uses Clang for C compilation with napi's glibc-2.17 sysroot and linker;
the archived GCC 4.8.5 toolchain produces incorrect certificate-signature
verification in ring (#2260). The existing ELF check still enforces the ABI floor.
The arm64 lane also invokes Core clone against a fresh absent public Hub identity,
requiring a verified HTTPS response with `hub.not_found` and no destination. This
tests TLS independently of the fixture namespace and requires access to
`graphforge.sh`; transport failures fail the smoke test. It does not replace
successful clone/open/reopen acceptance against an actual published project.

## Prerequisites

Registry and repository settings are outside this repository; the workflow
requires them but nothing here proves they are set.

- Every job runs on Groundbox runners (#2417), whose GitHub OIDC tokens carry
  `runner_environment: self-hosted`.
- crates.io and PyPI name this repository, workflow file `publish.yaml`, and
  environment `release` in their trusted publishing settings. Renaming the file
  or the environment breaks publishing until those settings change. Neither
  registry's trusted publishing documentation restricts the runner type, and
  neither verifies `runner_environment`: PyPI lists it among the unchecked
  claims of its GitHub publisher, and crates.io does not read it. Both keep
  trusted publishing on Groundbox.
- npm accepts trusted publishing and provenance only from GitHub-hosted
  runners (<https://docs.npmjs.com/trusted-publishers>), so npm packages are
  published **without provenance**, with a token: the `release` environment
  secret `NPM_TOKEN` must hold an npm granular access token with read and write
  access to the `@curatelabs` packages (all nine, including any not yet
  published) that can publish without an interactive 2FA prompt. The workflow
  passes it as `NODE_AUTH_TOKEN`. The npm trusted publisher settings are no
  longer used.
- The `release` environment has the reviewers who approve a publish. The publish
  job pauses for that approval only if reviewers are configured.
- Trusted Publishing on crates.io cannot create a crate. A crate name that has
  never been published is uploaded with the repository secret
  `CARGO_REGISTRY_TOKEN` (passed to the script as `CARGO_REGISTRY_TOKEN_NEW_CRATES`).
  It must hold a valid crates.io token before a release that adds new crates.
  After a crate's first release, add this repository as its trusted publisher
  on crates.io so later releases use OIDC.
  Five names had never been published when this workflow was written:
  `graphforge-discovery`, `graphforge-filesystem`, `graphforge-observability`,
  `graphforge-portable-oci`, and `graphforge-value`. `graphforge-hub-publish` was
  added later and is also new to crates.io. New crates are rate limited to one per ten minutes;
  the script sleeps until the time crates.io names (at most two hours in total).

## The WebAssembly protocol package

`@curatelabs/graphforge-protocol-wasm` (`packages/protocol-wasm`) is built in the
`npm-packages` job from `crates/graphforge-protocol-wasm` with the `wasm-bindgen`
CLI whose version `scripts/ci/install-wasm-bindgen.sh` reads from `Cargo.lock`,
so a `wasm-bindgen` bump in `Cargo.lock` needs no workflow edit. The crate is not
published to crates.io. The package version moves with the release through
`set_release_version.py`. It is published last, after the CLI and agent-skills, and is
verified by `scripts/ci/protocol-wasm-packaged-smoke.mjs` against the packed
tarball and again against the registry. Its first publication needs the
`NPM_TOKEN` to cover the package name before the first release candidate is
uploaded (#1095 owns that registry operation).

## Development version

Keep `main` on the next release's development version between releases. For the
v0.7.0 development cycle, use `python3 scripts/set_release_version.py 0.7.0-dev`
and `make release-version-check`. This sets Cargo to `0.7.0-dev`, Python to
`0.7.0.dev0`, and npm packages to `0.7.0-dev.0`.

Portable packages and the Hub fixture declare the exact Core version that
produced them (`producing_core_version`), so changing the version, including
`set_release_version.py`, makes `crates/graphforge-cli/tests/hub_fixture.rs` fail
until the fixture and its verification receipts are regenerated from the new
build (`tests/fixtures/hub/README.md`). A release candidate's fixture is never
relabeled as the final version's data.

Subsequent commits keep that development version until the release preparation
change sets an explicit candidate such as `0.7.0-rc.1`. The development version
does not identify a unique build; record the source commit when reporting local
results. Do not create or push a release tag for a development version.
After a final release, advance `main` to the next planned development version
before further feature work. When starting a new release series, review the skills
compatibility ranges in the agent-skills package and native project-skill validator,
and regenerate packaged project skills with `python3 scripts/sync_project_skills.py --write`.
The version setter updates package identities, not supported API compatibility.

## Cut a release

1. Set the version and merge it to `main` through the normal PR flow:
   `python3 scripts/set_release_version.py X.Y.Z`, then
   `make release-version-check`. The command updates Cargo, the lockfile,
   Python, and the Node, CLI, and skills packages together.
2. On the merged commit, run every local lane with `make pre-push ARGS=--all`,
   and the native Windows tests with
   `gh workflow run windows-storage.yml --ref main`. Optionally check crate
   packaging with `make publish-dry-run`.
3. Dry run the merged commit: `gh workflow run publish.yaml --ref main`. Wait
   for it to pass.
4. Tag the merged commit and push the tag. The tag must equal `vX.Y.Z`:

   ```bash
   git switch main && git pull --ff-only origin main
   git tag -a vX.Y.Z -m "GraphForge vX.Y.Z"
   git push origin vX.Y.Z
   ```

5. When the run reaches the publish job, review and approve the `release`
   environment deployment.

## Prerelease

A prerelease version is `X.Y.Z-rc.N` (lowercase `rc`, a dot, no leading zero);
`set_release_version.py` refuses other spellings. Tag it `vX.Y.Z-rc.N`. PyPI
receives the PEP 440 form `X.Y.ZrcN` of the same version. npm publishes it
under the `next` dist-tag and a release under `latest`; the script derives the
tag from the version and refuses a contradicting one. The GitHub Release is
marked as a prerelease.

## After a partial failure

Re-run the failed tag run from the Actions UI; do not move or re-push the tag.
Versions already on a registry are skipped, so only the missing ones upload.
Artifacts from the build jobs are kept for 7 days. After that, use "Re-run all
jobs" so the workflow rebuilds from the same tag; PyPI files are skipped by
file name, so rebuilt wheels are not re-sent. If a published version is
wrong, yank or deprecate it on the registry and release a later version. Never
move a tag.

## Verify

The last job, `verify-published`, waits up to 15 minutes for PyPI and npm to
serve the version, installs `graphforge` from PyPI and the npm packages
`@curatelabs/graphforge` and `@curatelabs/graphforge-cli` from npm, and runs
smoke tests. It also runs `cargo install graphforge-cli --version <version>
--locked` outside the workspace and checks the installed `gf --version`.
It also installs `@curatelabs/graphforge-protocol-wasm` and validates the
openalex fixture's manifest with it. It does not install the agent-skills
package. Confirm by hand that all 21
crates.io pages render their README, docs.rs builds `graphforge-api` and
`graphforge-cli` at that version, and the GitHub Release exists. Record these
publication results on the release issue (#1095).

Crate READMEs come from `scripts/templates/crate-readme.md` and Cargo package
descriptions. After changing either, run
`python3 scripts/ci/crate-publish-plan.py write-readmes`; the publish-plan check
rejects missing or stale pages. The CLI's package-local `project-skills/` is
generated from the canonical root bundle by
`python3 scripts/sync_project_skills.py --write`; its parity check rejects drift.

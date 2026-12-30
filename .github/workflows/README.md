# GitHub Actions Workflows

Tests run on the contributor's machine, in the
[pre-push gate](../../docs/development/agent-environment.md#pre-push-gate)
(`make hooks`, `make pre-push`). CI is deliberately minimal: one required job,
no builds or tests on a pull request, and no schedules.

| Workflow | Runs on | Does |
| --- | --- | --- |
| `test.yml` | Pull request, merge queue | `CI Gate`: `make check-static` |
| `docs.yml` | Push to `main` that changes docs; manual | Builds the Starlight site and deploys it to GitHub Pages |
| `publish.yaml` | `v*` tag; manual (dry run) | The whole release path; see below |
| `windows-storage.yml` | Manual | Native Windows locks, handles, NTFS admission and publication faults |
| `coverage-baseline.yml` | Manual | The `make coverage-rust` ledger and floors on a clean machine |
| `codspeed.yml` | Manual | CodSpeed simulation, macro-runner walltime and peak-RSS measurements of `main` |
| `fuzz.yml`, `concurrency-stress-gate.yml`, `durability-certification-gate.yml`, `visualization-limits-stress.yml` | Manual | Diagnostics; never merge or publish blockers |

`CI Gate` is the one required status, enforced by repository ruleset
**19988544** on the default branch; the context name must not change.
`config/gate-registry.json` is the inventory of workflow and operator gates, and
`make check-static` validates it.

Do not add a build, a test or a schedule here. A check that can run on a
contributor's machine belongs in `scripts/pre-push.sh`.

Every job except CodSpeed's `codspeed-macro` runs on a fixed-size Groundbox
runner (#2417). Pick sizes deliberately; do not use an auto-sized
`groundbox-auto-*` label. `.github/actionlint.yaml` lists the labels in use.
macOS minutes cost about seven times 4 vCPU Linux minutes, so only
`publish.yaml` uses a macOS runner.

## Operator gates — no workflow

`progressive-ladder`, `fly-tiny-qualification`, `fly-tiny-recovery`, and
`native-local-admission` are registered under `operator_gates` in
`config/gate-registry.json` and have no Actions workflow. Actions holds no
provider credential, spend authority, or deletion authority, and hosted runners
are disqualified as BenchExec admission hosts by design, so a wrapper could only
print the command. Render a gate's command with:

```bash
python3 scripts/ci/gate-registry.py command <gate>
```

The Fly gates run only through the Python + Pulumi ESC control plane. All
controller flags are passed after `ARGS=`; the Python operator requires the
exact SHA, an explicit live mode, and disposable confirmation before it opens
the named ESC environment:

```bash
make -C benchmarks qualification-operator \
  GATE=fly-tiny-qualification \
  ESC_ENVIRONMENT=curatelabs/graphforge/qualification \
  ARGS='--expected-sha <sha> --execute --confirm-disposable <remaining-controller-args>'
```

Receipt-bound orphan cleanup uses `GATE=fly-tiny-recovery` through the same
operator. Native admission runs on the designated benchmark host with
`make -C benchmarks local-admission`.

## `publish.yaml` — Publish

One workflow builds every artifact from one commit and publishes it. The
registries' trusted-publishing settings name this file and the `release`
environment; do not rename either. Steps for a release are in `RELEASING.md`.

- **Triggers.** A `v*` tag push publishes. `workflow_dispatch` is a dry run:
  everything is built, packed, and smoke-tested; nothing is uploaded. Dispatch one
  on the branch of a pull request that changes the release path.
- **Jobs.** `version` checks one version across Cargo, Python, and Node and,
  on a tag, that the tag is `v<workspace version>`. `wheels` builds three abi3
  wheels (Linux x86_64 inside the manylinux2014 container with `--manylinux
  2_17`, macOS arm64, Windows amd64), checks the wheel tag, and clean-installs
  and runs the Python tests. `sdist` builds the source distribution. `addons`
  builds five Node addons (the Linux targets with `--use-napi-cross`, checked
  against a glibc 2.17 floor), loads and runs each where the runner can execute
  it, and package-validates the cross-built aarch64 Linux addon.
  `npm-packages` builds the WebAssembly protocol package, packs the 9 npm
  tarballs, and installs four of them in a clean project. `crates` packages all 20 crates in publish order and verifies
  LICENSE and NOTICE in each package.
- **Publish.** `publish` runs only on a tag push, needs every job above, uses
  the `release` environment (`id-token: write`, `contents: write`), and runs
  crates.io (`publish_crates.py`), PyPI (`uv publish --check-url`), npm
  (`publish_npm.py`, dist-tag `latest` for a release or `next` for a
  prerelease), then creates the GitHub Release. Each registry step skips a
  version that is already published, so a failed run is re-run as-is.
- **Verify.** `verify-published` waits up to 15 minutes for PyPI and npm to
  serve the version, installs it in a clean environment, and runs smoke tests.
- Concurrency group `publish-<ref>` never cancels a run in progress.

### Artifact and cache policy

Cache only the Cargo registry and the uv and pnpm stores, keyed on lockfiles;
never `target/`. Keep artifact retention short (`publish.yaml` keeps build
artifacts 7 days).

## CodeRabbit

CodeRabbit automatic review is disabled to preserve its limited quota. When a
pull request is otherwise ready to merge, request the final review explicitly
with `@coderabbitai review`.

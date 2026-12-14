# GitHub Actions Workflows

GraphForge uses one stable required `CI Gate`. Live default-branch enforcement
is repository ruleset **19988544** (required status check context exactly
`CI Gate`); workflow job naming alone is not sufficient.
A deterministic classifier runs only the policy, language, and binding jobs
relevant to the pull request.

`config/gate-registry.json` is the authoritative inventory for workflow and
operator gates. It records class, owner, canonical command, evidence contract,
freshness, and SHA binding. `scripts/ci/gate-registry.py` validates the registry
in the CI Lint job and renders commands for Make or operators.
Every gate belongs to exactly one of four classes: required PR check, scheduled
health/stress, operator qualification, or release certification. Supporting
automation is inventoried with a non-gate role because it produces no gate
decision. Only `github-status/CI Gate` is a required PR check.

Provider-backed qualifications are Python operator commands entered through
`pulumi env run`; Pulumi ESC owns secret projection and output filtering.
GitHub workflow files are compatibility wrappers and evidence viewers, not the
operational control plane.

**Speed is a first-class value alongside honesty.** Surfaces shed work that is
not required for their objective. The **Coverage** workflow runs
`llvm-cov` nightly against `main` and enforces the floors there; it never runs
in a pull-request-triggered workflow.
Wall-clock targets live in
[`docs/engineering/TESTING.md`](../../docs/engineering/TESTING.md).

`publish.yaml` is the whole release path: one workflow builds, publishes, and
verifies a release. See `RELEASING.md` and the `publish.yaml` section below.

Jobs run on fixed-size groundbox.dev runners (the `groundbox-dev` GitHub App):
Linux `groundbox-{4,8,16}vcpu-ubuntu-2404`, Windows Server 2025
`groundbox-windows-{4,8}vcpu`, and macOS arm64 `groundbox-macos` (12 vCPU). Use
fixed sizes, never the `groundbox` / `groundbox-auto-*` labels. Every label a
workflow uses is listed in `.github/actionlint.yaml`. Exceptions stay on
GitHub-hosted runners: the npm publish job (npm trusted publishing and
provenance refuse self-hosted runners) and the `ubuntu-24.04-arm` addon lane;
CodSpeed's `codspeed-macro` runner hosts the walltime storage benchmarks. The
CI Gate Rust test lane is Cargo with nextest (`Rust Tests`, ADR 0048).

### CI runner and cache policy

| Allowed | Purpose |
| --- | --- |
| `Swatinem/rust-cache` for dependency build products | Restores third-party `target/` units; prunes workspace members before saving |
| Upstream `actions/cache` for `~/.cargo/registry` + git (and pnpm/uv) | Exact lockfile keys; groundbox serves the cache locally on Linux |
| Larger fixed groundbox sizes for compile-heavy lanes | Linux 8/16 vCPU; Windows 8 vCPU and `groundbox-macos` for release build cells |

| Forbidden | Why |
| --- | --- |
| Blacksmith runners and actions (`useblacksmith/*`) | Retired from CI |
| Auto-sized `groundbox` / `groundbox-auto-*` labels | Job sizes are pinned so timings and timeouts stay comparable |
| Putting a whole `target/` (workspace members included) into `actions/cache` | Multi-GB blobs evict every other cache; use `Swatinem/rust-cache` |
| Maturin-action `sccache: true` (GHA-integrated) | Cache churn without a measured win |
| Unbounded artifact uploads | Keep consumer-driven retention (`publish.yaml` keeps build artifacts 7 days) |

Every Linux Test Suite job that compiles the workspace (Rust Tests, the
harness/doc/feature job, the feature boundary, the bindings, and the benchmark
harness) restores its own `Swatinem/rust-cache` entry, keyed by job, toolchain,
and lockfile. Pull-request runs save it; merge-queue runs only restore, since
no later run can read a merge-group ref's cache. The Windows storage job and the
`publish.yaml` build lanes use the registry cache only.

macOS runners cost far more per minute than Linux runners, so no recurring
workflow uses one. `publish.yaml` builds the macOS wheel and addons only on a
release tag or a pull request that touches the release path.

## Pull-request contract

- A newer commit cancels obsolete Test Suite, Documentation, and auto-label
  runs for the same pull request. Pushes to `main` are never cancelled.
- Repository policy always validates workflow syntax, the classifier itself,
  ADR 0014 domain-dependency directions, and license compliance.
- Documentation and packaging-metadata-only changes do not compile Rust or
  native bindings.
- Rust changes run the `Lint` job (Cargo formatting/Clippy) and the Cargo
  test lane (`Rust Tests`: `cargo nextest run --workspace --locked`, then the
  `bdd` and `disabled_allocations` custom-harness targets and the doctests under
  `cargo test --workspace --locked`). Rust test data (TCK features, goldens,
  snapshots, fixtures, reference docs) also runs `Rust Tests`. The
  same Rust classification also runs native filesystem publication/admission
  tests on `groundbox-windows-4vcpu`, including the project-root lock
  tests. The Windows lane also exercises mapped semantic routes, legacy CAS
  translation, reserved-route adjacency/deletion, lazy stream isolation, and full
  and projected portable export/import/reopen through the Rust facade. Linux
  Rust Tests cannot execute those host-specific contracts. There is no macOS
  lane (#1760): the `target_os = "macos"` admission code in
  `graphforge-storage` compiles in the release wheel and addon lanes and is
  otherwise unexercised in CI.
- Python, Gherkin, public binding, agent-skills, Pulumi static-validation, and
  Terraform static-validation gates run only when their owned surfaces change.
  Shared GraphForge configuration and infrastructure contract fixtures run both
  IaC gates. Pull requests classify from their base SHA; pushes classify from
  the event's prior SHA. Missing Git history fails safe by enabling every gate.
- Ordinary binding PRs build one same-SHA Linux Python wheel and Node addon,
  and run the full binding suites (`Python and Node Bindings` job).
  They never use committed binaries or binding-side algorithm substitutes.
- Checkpoint and non-Cypher surface checks run in the ordinary workspace and
  binding suites; there is no separate gate dispatch. Close
  issues on acceptance-criteria outcomes, merged work, and green checks for the
  changed surface (see `AGENTS.md` § Issue close).
- `CI Gate` accepts intentionally skipped, non-applicable jobs but fails for
  every failed or cancelled applicable job.

## Workflows

### `test.yml` — Test Suite

Jobs: **Classify Changes**, **Lint** (`make check` and the script
self-tests), **Rust Tests** (nextest over the workspace), **Rust Harness, Doc,
and Feature Tests** (custom-harness targets, doctests, feature-gated tests),
**API and Executor Feature Boundary**, **Python and Node Bindings** (full
binding suites on Linux, same-SHA wheel and addon), **Windows Storage**,
**Benchmark Harness**, **Agent Skills**, **Pulumi Static Validation**,
**Terraform Static Validation**, and **CI Gate**.

Pull-request native binding acceptance is Linux-only and uses Cargo's `dev`
profile for maturin/napi assembly; `Python and Node Bindings` builds, installs,
and runs the full binding suites against the same-SHA wheel and addon. The Rust
test lane is `Rust Tests` (Cargo with nextest, dev/test profile, so debug
assertions and overflow checks stay on). `Benchmark Harness` runs the benchmark
harness tests and the tiny and ownership-growth lifecycle producer against a
Cargo-built `gf`. When any crate changes, `Windows Storage`
runs the native project-root lock, exact filesystem primitive, NTFS admission,
and real publication-kill/fault-oracle cross-checks on
`groundbox-windows-4vcpu`. Linux executes the same storage unit suite
through `Rust Tests`. These platform jobs record actual subprocess/handle
observations; the simulator does not stand in for native evidence.

### Behavioral acceptance

Rust runs the engine API features and TCK as part of the workspace test.
Python and Node each run one bounded native smoke suite against the same-SHA
wheel and addon built in their binding jobs.

### `docs.yml` — Documentation

Builds the Astro Starlight docs site (`docs-site/`) via `pnpm docs:build`.
Content is synced from allowlisted `docs/**` pages into the Starlight content
collection at build time. Pull-request runs are cancellable; `main`
deployments remain serialized to GitHub Pages.

### `codspeed.yml` — CodSpeed

Runs once nightly against the exact latest `main` SHA, plus explicit manual
dispatch. Pull requests and pushes do not trigger CodSpeed. The latest
successful scheduled workflow SHA skips the nightly benchmark runners when
`main` has not changed; missing or unsuccessful prior evidence fails closed to
running the suite. The `codspeed-macro` walltime job runs only on the Monday
schedule and on manual dispatch, and the Monday run is never skipped: one run
takes about 56 macro runner minutes, and CodSpeed's free plan includes 600 a
month. Its Cargo
build is a diagnostic path, not part of CI Gate.
Comparable-run and measurement-floor triage is documented in
[`docs/development/benchmarking.md`](../../docs/development/benchmarking.md).
Pure storage kernels use simulation on the ordinary pinned CI runner; durable
open/recovery/commit/GC/compaction use CodSpeed's isolated bare-metal
`codspeed-macro` ARM64 runner. Manual runs also retain exact-SHA replay and
compaction peak-RSS artifacts while CodSpeed memory mode is unavailable for
this project.

### Operator gates — no workflow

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

### Scheduled and manual lane health

A scheduled lane that has been red for seven days is fixed or removed; a lane
nobody reads is cost without signal. A manual lane is dispatched once when it
is added, so it is known to work before anyone depends on it. `fuzz.yml` was
red for 51 days and `concurrency-stress-gate.yml` had never passed when #1671
took the first census.

### CodeRabbit

CodeRabbit automatic review is disabled to preserve its limited quota. After
the required `CI Gate` is green and a pull request is otherwise ready to merge,
request the final review explicitly with `@coderabbitai review`.

### `publish.yaml` — Publish

One workflow builds every artifact from one commit and publishes it. The
registries' trusted-publishing settings name this file and the `release`
environment; do not rename either. Steps for a release are in `RELEASING.md`.

- **Triggers.** A `v*` tag push publishes. `workflow_dispatch` and a pull
  request that touches the release path (`publish.yaml`, `publish_crates.py`,
  `publish_npm.py`, `set_release_version.py`, and four helper files; see the
  `paths:` filter) are dry runs: everything is built, packed,
  and smoke-tested; nothing is uploaded.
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
- Concurrency group `publish-<ref>` never cancels an in-flight tag run; only
  pull-request dry runs are cancellable.

### Concurrency tests in `test.yml`

When Rust or binding surfaces change, the `Python and Node Bindings` job runs
the full binding suites, which include concurrency test cases with bounded
timeouts. The scheduled `concurrency-stress-gate.yml` runs the longer mixed
workload.

### `concurrency-stress-gate.yml`

Scheduled weekly and available via `workflow_dispatch`. Runs the published-seed
bounded-resource stress lane, uploads case/reproduction/resource evidence, and
never substitutes for the required short concurrency matrix. Stress retries are
diagnostic only.

### `visualization-limits-stress.yml`

Maintainer `workflow_dispatch` only. Runs the #299 visualization limits harness
(Plotly, Plotly.js, Jaal, PyVis, Cytoscape.js, Sigma.js) on a standard hosted runner,
uploads machine-readable evidence, and is never a PR, push, scheduled, required,
or release gate. See [`examples/visualization/stress/`](../../examples/visualization/stress/).

## Local equivalents

Default maintainer loop is `make check` (~30s). Run `make coverage-rust`
when claiming coverage floors; PR CI does not enforce full llvm-cov. The Coverage
workflow runs the same ledger on every merge to `main` and enforces all floors.

```bash
make check                          # all static checks (mirrors CI Lint)
make test-rust                      # CI Rust lane (narrow: make test-rust ARGS="-p <crate>")
make test-python                    # Python binding suites
make test-node                      # Node binding suites
make test-scripts                   # scripts/ci self-tests
```

Cross-platform native matrices and release artifact builds remain CI-only. Run
`publish.yaml` as a dry run from the Actions UI
(`gh workflow run publish.yaml --ref <branch>`) to build and smoke-test every
release artifact without uploading. `make publish-dry-run` packages every crate
in publish order locally.

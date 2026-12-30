#!/usr/bin/env bash
# The quality gate. Every test that can run on a contributor's machine runs
# here, before the push; CI runs only `make check-static`.
#
#   scripts/pre-push.sh [--all] [commit]    (default commit: HEAD)
#
# The paths changed since origin/main select the lanes; --all runs every lane.
# A tree that passed is recorded, so pushing it again runs nothing.
# Set CARGO_TARGET_DIR to share build output between worktrees.
set -euo pipefail
cd "$(dirname "$0")/.."
root="$PWD"

all=false
if [[ "${1:-}" == --all ]]; then
  all=true
  shift
fi
# One gate at a time per clone: two at once would exhaust memory and disk.
if command -v flock >/dev/null; then
  exec 9>"$(git rev-parse --path-format=absolute --git-common-dir)/pre-push.lock"
  flock -n 9 || { echo "pre-push: waiting for another gate in this clone." >&2; flock 9; }
fi

commit="$(git rev-parse --verify "${1:-HEAD}^{commit}")"
tree="$(git rev-parse "$commit^{tree}")"
passed="$(git rev-parse --path-format=absolute --git-common-dir)/pre-push-passed"

if [[ "$all" == false ]] && grep -qsx "$tree" "$passed"; then
  echo "pre-push: this tree already passed."
  exit 0
fi

# The lanes test the files on disk, so those must be the files being pushed.
if [[ "$tree" != "$(git rev-parse 'HEAD^{tree}')" ]]; then
  echo "pre-push: check out $commit first; it is not the current HEAD and has not passed." >&2
  exit 1
fi
if [[ -n "$(git status --porcelain)" ]]; then
  echo "pre-push: commit or stash local changes first, so the tested tree is the pushed tree." >&2
  git status --short >&2
  exit 1
fi

base="$(git merge-base origin/main "$commit")"
files="$(git diff --name-only --no-renames "$base" "$commit")"
changed() { [[ "$all" == true ]] || grep -Eq "$1" <<<"$files"; }
# Changing the gate itself runs all of it.
if changed '^(scripts/pre-push\.sh|\.githooks/pre-push)$'; then all=true; fi

# Prose is documentation pages and top-level Markdown. Markdown under crates/,
# project-skills/, packages/, or tests/ ships in a package or is read by a test.
# The product suites read the three pages in `tested_docs`.
prose='^(docs/.*\.mdx?|[^/]+\.md|\.github/.*|docs-site/.*)$'
tested_docs='^docs/(reference/cli-errors|guide/agent-automation|guide/quickstart)\.md$'
code_files="$({ grep -Ev "$prose" <<<"$files"; grep -E "$tested_docs" <<<"$files"; } || true)"
# Nothing in the product reads the benchmark harness or the IaC components.
product_files="$(grep -Ev '^((benchmarks|iac)/.*)?$' <<<"$code_files" || true)"
# These crates are the top of the dependency graph: no other crate uses them.
engine_files="$(grep -Ev '^(crates/graphforge-(cli|bindings-py|bindings-node|protocol-wasm)/.*)?$' <<<"$product_files" || true)"
code=false product=false engine=false
if [[ "$all" == true || -n "$code_files" ]]; then code=true; fi
if [[ "$all" == true || -n "$product_files" ]]; then product=true; fi
if [[ "$all" == true || -n "$engine_files" ]]; then engine=true; fi

# When every product change is inside a crate, only that crate and the crates
# that depend on it can behave differently. Anything else runs the workspace.
affected='all()'
if [[ "$all" == false && "$product" == true ]] && ! grep -Evq '^crates/graphforge-[^/]+/' <<<"$product_files"; then
  affected="$(sed -E 's#^crates/([^/]+)/.*#rdeps(=\1)#' <<<"$product_files" | sort -u | paste -sd+ -)"
fi

need() {
  local tool missing=()
  for tool in "$@"; do command -v "$tool" >/dev/null || missing+=("$tool"); done
  if ((${#missing[@]})); then
    echo "pre-push: this change needs ${missing[*]}; see docs/development/agent-environment.md" >&2
    return 1
  fi
}

# Durable-project tests need native storage; the launcher picks and checks it.
in_env() { python3 "$root/scripts/test_environment.py" -- "$@"; }

rust() {
  # The binding crate's tests link libpython, which uv keeps off the loader path.
  local libpython
  libpython="$(uv run --no-sync python -c 'import sysconfig; print(sysconfig.get_config_var("LIBDIR"))')"
  export LD_LIBRARY_PATH="$libpython${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
  export DYLD_FALLBACK_LIBRARY_PATH="$libpython${DYLD_FALLBACK_LIBRARY_PATH:+:$DYLD_FALLBACK_LIBRARY_PATH}"
  # The custom-harness targets cannot answer nextest's --list protocol, so
  # they run under `cargo test`.
  in_env cargo nextest run --workspace --locked --no-fail-fast \
    -E "($affected) and not ((package(graphforge-api) and binary(bdd)) or (package(graphforge-observability) and binary(disabled_allocations)))"
  if [[ "$engine" == true ]]; then
    in_env cargo test --workspace --locked --test bdd --test disabled_allocations
  fi
  in_env cargo test --workspace --locked --doc
  # Targets whose required features are outside their package's default set.
  if [[ "$engine" == true ]]; then
    in_env cargo nextest run --locked --no-fail-fast \
      -p graphforge-exec --features differential-testing --test differential_traversal
  fi
}

# The lean feature sets are shipped configurations and compile different code.
lean() {
  in_env cargo nextest run --locked --no-fail-fast -p graphforge-api --no-default-features -E 'not binary(bdd)'
  in_env cargo test --locked -p graphforge-api --no-default-features --test bdd
  in_env cargo test --locked -p graphforge-api --no-default-features --doc
  cargo check --locked -p graphforge-api --no-default-features --features portable,discovery --lib
  in_env cargo nextest run --locked --no-fail-fast -p graphforge-exec --no-default-features --features algorithms-core
  in_env cargo test --locked -p graphforge-exec --no-default-features --features algorithms-core --doc
}

# One wheel and one addon built from this tree, then every binding suite.
bindings() {
  need pnpm node wasm-bindgen
  local dist="$work/dist" native="$work/native" wheel
  uvx maturin build --manifest-path crates/graphforge-bindings-py/Cargo.toml \
    --profile dev --features hub-test-support --out "$dist"
  pnpm --filter @curatelabs/graphforge exec napi build --platform --features hub-test-support
  wheel="$(echo "$dist"/*.whl)"
  uv pip install --reinstall "$wheel"

  # The wheel installs and runs without the repository.
  uvx --from "$wheel" graphforge --version
  GRAPHFORGE_UVX_WHEEL="$wheel" in_env python3 crates/graphforge-bindings-py/tests/cli_lifecycle.py
  uv venv "$native" --python 3.13
  uv pip install --python "$native/bin/python" "$wheel"
  "$native/bin/python" -c 'import importlib.util as u; assert not (u.find_spec("networkx") or u.find_spec("igraph"))'
  in_env "$native/bin/python" crates/graphforge-bindings-py/tests/smoke.py
  in_env "$native/bin/python" crates/graphforge-bindings-py/tests/visualization_example_projection.py

  make test-python
  GRAPHFORGE_WHEEL_SHA="$commit" in_env uv run --isolated --no-project --with "$wheel" \
    python scripts/ci/run-native-consumers.py
  in_env uv run --isolated --no-project --with "$wheel" --with nbclient==0.11.0 --with ipykernel==7.3.0 \
    python scripts/ci/run-native-notebook.py
  make test-node
  make test-protocol-wasm

  # One scenario through Rust, the CLI, Python, and Node gives one report.
  parity GRAPHFORGE_MULTI_ONTOLOGY_PARITY_REPORT "$work/parity" \
    "--lib writes_canonical_rust_semantic_parity_report_when_requested" \
    emit_authenticated_parity_report multi_ontology.py multi-ontology.test.mjs \
    compare-multi-ontology-parity.py
  parity GRAPHFORGE_MULTI_ONTOLOGY_CERTIFICATION_REPORT "$work/certification" \
    "--test multi_ontology_certification retained_data_migrates_atomically_and_exact_identity_reopens" \
    emit_retained_data_certification_report multi_ontology_certification.py \
    multi-ontology-certification.test.mjs compare-multi-ontology-certification.py
}

parity() {
  local var="$1" out="$2" rust_target="$3" cli_test="$4" py="$5" node="$6" compare="$7"
  mkdir -p "$out"
  # shellcheck disable=SC2086 # the target is several arguments
  in_env env "$var=$out/rust.json" cargo test -q -p graphforge-api $rust_target
  in_env env "$var=$out/cli.json" cargo test -q -p graphforge-cli --test multi_ontology "$cli_test"
  in_env env "$var=$out/python.json" uv run --no-sync python "crates/graphforge-bindings-py/tests/$py"
  in_env env "$var=$out/node.json" node --test "crates/graphforge-bindings-node/tests/$node"
  python3 "scripts/ci/$compare" --rust "$out/rust.json" --python "$out/python.json" \
    --node "$out/node.json" --cli "$out/cli.json"
}

# The benchmark harness is its own Cargo workspace and Python project. Its
# tests read binaries from benchmarks/target and target.
benchmarks() {
  # The BenchExec supervisor's control tests need an interpreter that still
  # hangs on an orphaned pool worker; CPython fixed that in later 3.13 releases
  # (gh-146313).
  export UV_PYTHON=3.12
  local manifest=benchmarks/Cargo.toml bin="$root/benchmarks/target/debug" gf="$root/target/debug/gf" package growth
  env -u CARGO_TARGET_DIR cargo build --locked --manifest-path "$manifest" --bins
  env -u CARGO_TARGET_DIR cargo build --locked -p graphforge-cli --bin gf
  (cd benchmarks && PYTHONPATH=harness in_env env -u CARGO_TARGET_DIR uv run --locked python -m unittest discover -s tests -t . -p 'test_*.py')
  python3 benchmarks/runners/graph500-generator/tests/reference/verify_vectors.py
  for package in graph500-generator gdc-scorecard gdc-snb-bi gdc-snb-interactive gdc-finbench-transaction; do
    in_env env -u CARGO_TARGET_DIR cargo test --locked --manifest-path "$manifest" -p "graphforge-benchmark-$package"
  done
  in_env env -u CARGO_TARGET_DIR cargo test --locked --manifest-path "$manifest" -p graphforge-benchmark-certify --lib
  for growth in "" --growth; do
    in_env uv run --project benchmarks --locked python benchmarks/scripts/test-tiny-lifecycle-certification.py \
      ${growth:+"$growth"} --gf "$gf" --certify "$bin/graphforge-benchmark-certify" \
      --generator "$bin/graphforge-benchmark-graph500-generator" --workspace-root "$work"
  done
}

licenses() {
  need cargo-deny cargo-about
  cargo deny check licenses
  make third-party-notices-check
}

agent_skills() {
  pnpm test:agent-skills
  pnpm format:agent-skills
  pnpm smoke:agent-skills
}

pulumi_component() {
  need npm pulumi
  (cd iac/pulumi/typescript && npm ci && npm test && npm run format:check)
  (cd iac/pulumi/python && uv sync --extra test --locked && uv run pytest && uv run ruff check . && uv run ruff format --check .)
  iac/pulumi/tests/preview_acceptance.sh
}

terraform_provider() {
  need go terraform
  (cd iac/terraform/provider && test -z "$(gofmt -l .)" && go test -race ./... && go vet ./...)
  terraform fmt -check -recursive iac/terraform
  GO=go TERRAFORM=terraform iac/terraform/tests/plan.sh
}

lane() {
  local name="$1" start=$SECONDS
  shift
  echo "pre-push: $name"
  # A function called in a condition loses `set -e`, so run it in a subshell.
  set +e
  (set -e; "$@")
  local status=$?
  set -e
  if ((status)); then
    failed+=("$name")
    echo "pre-push: $name FAILED ($((SECONDS - start))s)" >&2
  else
    echo "pre-push: $name passed ($((SECONDS - start))s)"
  fi
}

# The workspace links hundreds of test executables. Without debug info and
# symbols they are about a third smaller; panics still name file and line.
export CARGO_PROFILE_DEV_DEBUG="${CARGO_PROFILE_DEV_DEBUG:-0}"
export CARGO_PROFILE_DEV_STRIP="${CARGO_PROFILE_DEV_STRIP:-symbols}"

failed=()
work="$(python3 scripts/test_environment.py -- sh -c 'mktemp -d "$TMPDIR/pre-push-XXXXXX"')"
trap 'rm -rf "$work"' EXIT

if [[ "$code" == true ]] || changed '^(docs/|docs-site/|package\.json$|pnpm-)'; then
  need pnpm node
  pnpm install --frozen-lockfile
fi
uv sync --locked --all-extras

if [[ "$code" == true ]]; then
  # The Rust tests link libpython, so name the interpreter the project locks.
  PYO3_PYTHON="$(uv run --no-sync python -c 'import sys; print(sys.executable)')"
  export PYO3_PYTHON
  lane "static checks" make check
  lane "script self-tests" make test-scripts
  if [[ "$product" == true ]]; then
    lane "Rust, $affected" rust
    if [[ "$engine" == true ]]; then lane "lean features" lean; fi
    lane "Python and Node bindings" bindings
  fi
else
  lane "static checks" make check-static
fi
if changed '^(docs/|docs-site/|package\.json$|pnpm-)'; then lane "documentation site" make docs-build; fi
if changed '^(benchmarks/|crates/|Cargo\.(toml|lock)$|rust-toolchain\.toml$)'; then lane "benchmark harness" benchmarks; fi
if changed '^(Cargo\.lock|deny\.toml|about\.toml|scripts/generate_third_party_notices\.py|THIRD_PARTY_NOTICES\.md)$'; then
  lane "licenses" licenses
fi
if changed '^(packages/agent-skills/|project-skills/|package\.json$|pnpm-lock\.yaml$|pnpm-workspace\.yaml$)'; then
  lane "agent skills" agent_skills
fi
iac='docs/contracts/|crates/graphforge-cli/src/lib\.rs$|crates/graphforge-api/src/repository\.rs$'
if changed "^(iac/pulumi/|$iac)"; then lane "Pulumi" pulumi_component; fi
if changed "^(iac/terraform/|$iac)"; then lane "Terraform" terraform_provider; fi

if ((${#failed[@]})); then
  printf 'pre-push: failed: %s\n' "${failed[@]}" >&2
  exit 1
fi
if [[ -n "$(git status --porcelain)" ]]; then
  echo "pre-push: the checks changed tracked files; commit or discard them:" >&2
  git status --short >&2
  exit 1
fi
if [[ "$tree" != "$(git rev-parse 'HEAD^{tree}')" ]]; then
  echo "pre-push: HEAD moved while the gate ran, so the result is not for $commit; run it again." >&2
  exit 1
fi
echo "$tree" >>"$passed"
echo "pre-push: passed in ${SECONDS}s."

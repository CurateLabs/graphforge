# External benchmark workspace

Repository-wide measurement policy (BenchExec vs Divan vs diagnostic-only
timings) lives in [`docs/development/benchmarking.md`](../docs/development/benchmarking.md).

This directory contains two deliberately independent benchmark toolchains:

- Python owns orchestration, fixture discovery, evidence validation, ReFrame,
  and BenchExec integration.
- Rust owns benchmark-specific command-line runners that call GraphForge only
  through published public interfaces.

The Python and Rust dependency locks in this directory are independent of the
repository root. Benchmark-only dependencies must never be added to GraphForge
product crates or bindings. Product-only behavior, feature flags, and benchmark
hooks are prohibited.

Live Rust runners may depend on this checkout's `graphforge-api` public facade.
The Rust dependency check permits its transitive engine dependencies under
`crates/` and keeps benchmark packages unpublishable. Workload runners cannot
depend directly on engine internals. The existing certification runner retains
its storage-attribution and filesystem primitives, and the generator retains
its filesystem test helper; those dependencies are allowed only for their
specific package and manifest paths. Unrelated local paths are rejected.

The existing `algorithms/` scripts and benchmark documents predate this
workspace and remain unchanged. Migration or retirement of that legacy harness
belongs to issue #959, after parity is proven.

Scale-orchestration parity work lives under `fixtures/parity/` with the
`graphforge_bench.scale_parity` comparator. The index is
[`scale-parity-index.md`](scale-parity-index.md). The first slice compares
tiny/local shadow fixtures only. Completed #900 ladder bundles may be ingested
read-only for parent #952 (`fixtures/parity/ladder-bundle/README.md`); they are
not a #959 closure prerequisite.

## Layout

- `harness/` — Python orchestration and fixture discovery.
- `profiles/` — execution-environment profiles; no credentials.
- `suites/` — benchmark-suite declarations.
- `fly/` — disposable-provider adapter definitions only.
- `schemas/` — sanitized evidence contracts.
- `tests/` — no-cost workspace and fixture-discovery tests.
- `runners/` — unpublished Rust benchmark runners.

## GDC identity contracts

`graphforge_bench.gdc_contracts` pins shared GDC/LDBC identities, dataset
checksum provenance, reference digests, and sanitized suite evidence without
embedding workload semantics. Each suite remains independently selectable via
`suites/gdc-*.json`. Bulk datasets are not committed; acquisition fixtures only
carry tiny checksummed stand-ins. Validation rejects incomplete provenance,
checksum mismatch, missing assets, reference mismatch, and identity drift.

The harness index is [`gdc-suite-index.md`](gdc-suite-index.md). SPB remains
`inventory_only` (RDF/SPARQL outside the Cypher product surface); see #965.

Graphalytics (#961) is a separate executable suite: Rust owns six-algorithm
parameter mapping, Graphalytics tolerance rules, and reference validation in
`runners/gdc-graphalytics`, while Python orchestration reuses shared GDC
identity contracts. Graphalytics keeps two pinned identity profiles:
`static` for historical `wiki-Talk` marker fixtures and `live` for the
checksummed synthetic `ga-tiny` proof. Suite declarations and acquisitions
select the matching profile; the generic validator checks each pairing and
rejects cross-use. The Rust live runner independently checks the compiled live
identity, actual edge/reference checksums, and all six pinned job contexts;
relocated identical assets remain valid. Both jobs and evidence require each
algorithm exactly once. `run-live` loads the `ga-tiny` edge fixture into
`GraphForge::new(None)` and invokes the published Rust analyst surface; the
separate `run-suite` command remains explicitly classified as static replay. The fixture is edges-only (no official Graphalytics `.v` vertex
file); isolated vertices are outside this synthetic engineering scope.
Unsupported official semantics (fixed-iteration PageRank,
synchronous CDLP, and GraphForge's non-Graphalytics directed-LCC normalization)
fail closed with typed `semantic_incompatibility` instead of approximating.
PageRank remains typed incompatible; the committed `ga-tiny` PR reference is the
independently computed official v1.0.5 2-iteration `d=0.85` vector, not the
uniform `PR_0=1/|V|` initialization. Evidence is engineering proof with
`certification: false`. The retained
`wiki-Talk` file is a legacy stub and is neither executed nor proof authority.

The SNB Interactive suite adapter is `graphforge_bench.gdc_snb_interactive`
(runner `graphforge-benchmark-gdc-snb-interactive`). It maps LDBC SNB Interactive
operations (complex reads IC1–IC14, short reads IS1–IS7, updates IU1–IU8) onto the
public Cypher / analyst-verb surface, separates load/warmup/execution/validation
phases, and fails closed with typed causes on update-stream and IC14 weighted-path
semantics the public surface does not expose. `run_tiny_suite` is explicitly a
legacy static-replay lane over committed `.out` files. `run_live_is1` is the
thin Python orchestrator for the trusted Rust `run-live-is1` command. That
command embeds and checksum-binds the committed synthetic fixture, job,
reference, acquisition, and identity; creates `graphforge_api::GraphForge`
in memory; loads through the public construction API; warms and executes IS1
with fixed typed `personId`; and normalizes and validates Arrow rows itself.
It accepts only an evidence output path, never caller rows or identities.
`run_live_queries` orchestrates the Rust `run-live-queries` command, which loads
the committed `snb-interactive-query-synthetic-v1` fixture through public Cypher,
runs every runnable read (IC1–IC13, IS1–IS7) from `src/queries.rs`, and
validates the rows against expected results that
`graphforge_bench.gdc_snb_interactive_reference` derives from the fixture data
without GraphForge. `list_query_definitions` returns those definitions as data.
None of these fixtures is official Datagen scale-factor output. Evidence records
`certification: false` and never masquerades as an audited GDC certification.

The FinBench Transaction suite adapter is `graphforge_bench.gdc_finbench_transaction`
(runner `graphforge-benchmark-gdc-finbench-transaction`). It maps LDBC FinBench
Transaction operations (complex reads TCR1–TCR12, simple reads TSR1–TSR6, writes
TW1–TW19, read-writes TRW1–TRW3) onto the public Cypher surface, separates
load/warmup/execution/validation phases, validates read outputs (exact and
normalized) against pinned references, and fails closed with typed causes on
write/read-write transaction semantics the public surface does not expose. Every
read, `truncationLimit` included, is a query definition the `list-queries`
command prints as data. Its evidence keeps correctness, resource, and harness
failures in distinct statuses and sections, records `certification: false`, and
never masquerades as an audited GDC certification. The `run-queries` Rust
command loads `fixtures/gdc/finbench-transaction-queries` through the public
GraphForge facade and runs every read's bindings against rows that
`graphforge_bench.gdc_finbench_transaction_reference` derives from the fixture
without GraphForge; `run-live` keeps the pinned TCR10 seed lane.

```bash
PYTHONPATH=harness uv run --locked python -m unittest tests.test_gdc_contracts
PYTHONPATH=harness uv run --locked python -m unittest tests.test_gdc_spb_inventory
CARGO_TARGET_DIR=target cargo test --locked -p graphforge-benchmark-gdc-graphalytics
PYTHONPATH=harness uv run --locked python -m unittest tests.test_gdc_graphalytics
PYTHONPATH=harness GRAPHFORGE_GDC_SNB_INTERACTIVE_BIN=target/debug/graphforge-benchmark-gdc-snb-interactive \
  uv run --locked python -m unittest tests.test_gdc_snb_interactive
CARGO_TARGET_DIR=target cargo test --locked -p graphforge-benchmark-gdc-finbench-transaction
PYTHONPATH=harness GRAPHFORGE_GDC_FINBENCH_TRANSACTION_BIN=target/debug/graphforge-benchmark-gdc-finbench-transaction \
  uv run --locked python -m unittest tests.test_gdc_finbench_transaction
```

### GDC dataset acquisition and conversion

`graphforge_bench.gdc_dataset_cache` downloads a pinned archive from
`datasets.ldbcouncil.org` to `<name>.partial`, checks its SHA-256 against the
suite's identity profile, and renames it into place atomically. A mismatch is a
typed `checksum_mismatch`, is never retried, and leaves no partial file; a
cached archive that no longer matches its pin is reported the same way and left
for inspection. LDBC publishes `.tar.zst`, `.tar.gz` and `.zip` assets: tar
archives are extracted with system `tar`, zip archives with `zipfile` after
every member path is checked to stay inside the destination (an escaping member
is `extraction_failed`). The cache root must be on the same device as `/`,
outside the repository, and disjoint from the ladder work root. A parameter set
is a dataset pin with role `parameter`, requested by id like a dataset. A pinned
reference is acquired, verified and extracted (once per archive, under
`<suite>/references/`) whenever its dataset is requested. The emitted
`graphforge-gdc-acquisition/1` document lists every acquired asset and
reference and is validated by `gdc_contracts.validate_acquisition` against the
requested datasets of the selected profile.

```bash
make -C benchmarks gdc-acquire DATASET_CACHE=<cache> WORK_ROOT=<work root> DATASETS="wiki-Talk"
make -C benchmarks gdc-acquire SUITE=snb-bi DATASET_CACHE=<cache> WORK_ROOT=<work root> \
  DATASETS="bi-sf1-composite-projected-fk ldbc-snb-bi-parameters-sf1-to-sf30000"
```

LDBC publishes no checksum sidecars, so the `scorecard` identity profile
(`profiles/gdc/graphalytics-scorecard-identity.json`) records each archive's
SHA-256 from its first download. Reproduce a pin with `sha256sum` on the
downloaded archive. `profiles/gdc/graphalytics-scorecard-ladder.json` carries
the LDBC-published vertex and edge counts (source:
<https://ldbcouncil.org/benchmarks/graphalytics/datasets/>), each equal to the
`graph.<name>.meta.vertices/edges` keys in the archive's `.properties` file. The
`.v` line counts match all four, and the `.e` line counts (`listed_edges`) match
all but `cit-Patents`, whose `.e` file lists 16,518,947 edges against the
published 16,518,948; the ladder records that difference. Undirected datasets store one
edge per listed pair, in the listed direction, so the stored edge count equals
the published count; queries over `directed: false` datasets must match
relationships without direction.

`runners/gdc-scorecard` (`graphforge-benchmark-gdc-scorecard convert`) turns
LDBC pipe-delimited CSV and Graphalytics `.v`/`.e` files into the Parquet layout
`gf import-session register-parquet` accepts, driven by a declarative
`graphforge-gdc-load-mapping/1` document (see `fixtures/gdc/load-fixture/`,
`fixtures/gdc/ldbc-csv-fixture/` and `profiles/gdc/*-load-mapping.json`):

- one node file per node table (`node_uuid`, `label`, properties) and one edge
  file per edge table (`edge_uuid`, `rel_type`, `source_uuid`, `target_uuid`,
  properties), registered nodes first;
- a file entry may use `*` and `?` in any path component; matches are read in
  byte order of their path, a wildcard never matches a leading `.` (Hadoop
  `.crc` side files), a pattern matching nothing is `input_missing`, and a
  file matched twice in one table is `invalid_mapping`. A file ending in `.gz`
  is gzip-decompressed, so Spark's `part-*.csv.gz` files are read as written;
- a repeated CSV header name gets a `.1`, `.2`, ... suffix on its later
  occurrences (Interactive v1's `Person.id|Person.id` reads as `Person.id`,
  `Person.id.1`);
- property columns are written in lexicographic name order, which import
  requires, in GraphForge's canonical persisted types: `string`, `int64`,
  `float64`, `boolean`, `date` (`Struct{epoch_day}`), `datetime` (the struct a
  Cypher `datetime()` is stored in: local date, time, offset, null zone) and
  `list` (`List<Utf8>`, split on a declared one-character `separator`).
  Narrower integers are excluded because storage cannot read them back. A date
  or datetime declares its `format`: `iso8601` (default; a datetime needs an
  offset), `naive-utc` (`YYYY-MM-DD HH:MM:SS[.f]`, read as UTC) or
  `epoch-millis`; a value that does not parse exactly, a date that is not
  midnight, and an empty list item are `invalid_value`. Empty fields are null;
- a node table may take each row's stored label from `label_column` through a
  closed `label_values` map (LDBC `Place.type` becomes `City`, `Country` or
  `Continent`); a value outside the map is `invalid_value`. The table's
  `label` stays the identity label that derives UUIDs and that edge endpoints
  name, and is not itself stored;
- node UUIDs derive from SHA-256 of (identity label, id), shaped as UUIDv7, so
  the same input always yields the same identities; edge UUIDs derive from
  (table, row ordinal);
- a duplicate (label, id), an edge endpoint no node table defines, a malformed
  value or a missing column fails with a typed `cause` on stderr and exit code
  2, and no manifest is written;
- `conversion-manifest.json` records every input and output with row counts and
  SHA-256, the mapping digest, the converter version and the spill statistics;
  a node output also records its rows per stored label (`labels`).
  Tables are written to `*.partial` and renamed only after the identity checks
  pass, and the output directory must start empty.

Conversion runs out of core. Endpoint UUIDs are computed from (label, id), so
no identity map is kept. The two identity checks run over 24-byte
`(label, id, file, row)` keys buffered up to `--memory-budget-bytes` (default
256 MiB, minimum 72 bytes), sorted, and spilled as runs under
`<output-dir>/.spill/`: a k-way merge of node keys finds duplicates and a merge
join of edge-endpoint keys against node keys finds dangling endpoints. Runs
beyond the merge fan-in are merged in groups first, so the key buffer or the
open run buffers fit the budget at every phase. The spill directory is removed
on success and on failure. Reserve up to 48 bytes per node plus 48 bytes per
edge endpoint (96 bytes per edge), in addition to the Parquet output: merges
retain their input runs until the output run is complete. Deduplication can
reduce actual usage. On Unix, the fan-in also respects the process's open-file
limit, reserving eight descriptors for other files and process bookkeeping.
The input batch and the Parquet
writer's row group are fixed-size and outside the budget.

Row-level errors are reported as rows are read. A duplicate is reported after
every node table is read and a dangling endpoint after every edge table is
read, so a row-level error anywhere in a phase's tables is reported ahead of
a duplicate or dangling endpoint in the same phase. Each reports its earliest occurrence in input order
(mapping table order, file order, row, then source before target), so the
duplicate and dangling endpoint named are independent of the budget. The
manifest's `spill` object records the budget, merge fan-in, and per key kind
the records, records spilled, runs, peak buffered records and intermediate
merges.

```bash
PYTHONPATH=harness uv run --locked python -m unittest tests.test_gdc_dataset_cache tests.test_gdc_scorecard_load \
  tests.test_gdc_ldbc_csv_scorecard
CARGO_TARGET_DIR=target cargo test --locked -p graphforge-benchmark-gdc-scorecard
```

#### LDBC CSV suite pins

The `scorecard` identity profiles of SNB BI, SNB Interactive v1 and FinBench
Transaction pin the SF1 and SF10 archives, their parameter sets and, where LDBC
publishes one, the reference output (BI: Umbra SF10 validation; Interactive:
Neo4j v1 validation parameters for SF0.1-SF10; FinBench: none). Each suite's
`profiles/gdc/<suite>-load-mapping.json` maps every entity file of the archive,
and `profiles/gdc/<suite>-scorecard-ladder.json` (schema
`schemas/gdc-ldbc-csv-scorecard-ladder.json`) records per mapped table the
LDBC-published count, cited to an LDBC table at a fixed commit, and the record
count of the pinned archive (`listed`), which the loaded graph must equal.
Where the two differ the entry carries `held_back` (rows the archive keeps in
its update or incremental files), `residual` and the explanation:

- SNB BI: the initial-snapshot table matches the archive exactly. LDBC also
  publishes an md5 per archive member; every extracted member of both pinned
  archives passes `md5sum -c` against `bi-composite-projected-fk-md5sums`
  (`member_md5_manifest`), so the SHA-256 pin and LDBC's md5 list name the
  same bytes. The archive's own md5 is recorded as `archive_md5`.
- SNB Interactive v1: LDBC's per-type table counts the whole generated network;
  the archive's bulk-load files hold the initial snapshot, whose node and edge
  totals equal LDBC's exact snapshot totals (`published_snapshot_totals`).
- FinBench: LDBC's table counts `raw/`; the loaded graph is `snapshot/`, with
  `incremental/` as the write workload. `snapshot/` datetimes are
  `naive-utc` because the generator formats them in GMT
  (`spark.sql.session.timeZone`).

Reproduce `listed` by converting the extracted rung with its mapping and reading
`rows` from `conversion-manifest.json`; reproduce `archive_md5` and the pins
with `md5sum` and `sha256sum` on the archive.

`tests.test_gdc_scorecard_load` builds `gf` and the converter when
`GRAPHFORGE_GF_BIN` and `GRAPHFORGE_GDC_SCORECARD_BIN` are unset.

### GDC per-operation query driver

`graphforge-benchmark-gdc-scorecard query` runs a suite's queries against a
loaded durable project and owns per-operation latency
(`docs/development/benchmarking.md`, GDC per-operation query latency):

```bash
graphforge-benchmark-gdc-scorecard query --project <project> \
  --workload <workload.json> --expected-counts <counts.json> --output <evidence.json>
```

A suite plugs in with two documents and no driver change (see
`fixtures/gdc/query-fixture/`):

- `graphforge-gdc-query-workload/1` lists query variants. Each has an `id`, an
  `operation`, its `bindings` and `ordered`: `true` when row order is part of
  the answer (the query sorts), `false` to digest rows order-independently. An
  operation is `cypher` (`text`, run through
  `execute_with_params`) or an analyst verb: `rank` or `cluster` (`label`,
  `by`, `directed`, optional `via`), or `paths` (`by`, `directed`, optional
  `via` and `weight`, and a `source` selecting `(:label {property: $param})`).
  Binding `params` use the tagged `IrLiteral` JSON encoding, for example
  `{"type": "Int", "value": 3}`.
- `graphforge-gdc-expected-counts/1` gives the total node and edge counts,
  every label's node count and every relationship type's edge count, and cites
  their `source`. Type counts must sum to the edge total.

The driver refuses a path without a project rather than creating one. After
reopen it reads every count back through Cypher count probes and
`GraphForge::labels`. Any difference, including an undeclared label, exits 2
with `count_mismatch` before any query runs, and writes no evidence. Document
and project refusals (`invalid_workload`, `project_missing`, ...) exit 2 the
same way, as one JSON object on stderr.

A call that fails during the measured pass does not stop the run. It is
recorded as a failed sample, with `cause` (`query_failed` or
`result_unrenderable`), the product's `error_code` and at most 1 KiB of error
text, and no latency. The remaining bindings and variants still run. The
evidence is then written with `status: failed` and every failure listed in
`failures`, and the driver exits 3 with `query_failed` on stderr.

The `graphforge-gdc-query-evidence/1` output
(`schemas/gdc-query-evidence.json`) records the reconciliation, the declared
clock, the run status and failures and, per variant, the excluded warm-up
binding, each sample's binding id and outcome (latency, row count and result
digest when measured), and nearest-rank p50/p95 over the measured samples.
`gdc_measurement_policy.assert_query_latency_authority` validates it.

With `--results-dir <empty dir>` the driver also writes each measured result as
one `graphforge-gdc-query-result/1` file (query and binding ids, ordering flag,
digest, column names and Arrow types, and every cell's Arrow display text,
`null` for null), after the clock stops. The cells are the digest's input, so a
reference check recomputes the measured digest from the file before trusting it.

```bash
PYTHONPATH=harness uv run --locked python -m unittest tests.test_gdc_scorecard_query tests.test_gdc_measurement_policy
```

### GDC scorecard ladders

`graphforge_bench.gdc_rung` climbs one suite's scorecard ladder on the
OVHC-AGENCY work root: per rung, acquire, then convert, load and query under
BenchExec, check the reference, reclaim the workspace and require an empty
work-root inventory, stopping at the first rung that does not pass. When the
ladder finishes it renders the suite's card in #952's format. The method, the
ladder spec, the typed failure causes and the card's authorities are in
[`gdc-suite-index.md`](gdc-suite-index.md#scorecard-ladders).

```bash
make -C benchmarks gdc-acquire SUITE=<suite> DATASET_CACHE=<cache> WORK_ROOT=<work root> DATASETS="<ids>"
make -C benchmarks gdc-scorecard-run LADDER=<ladder spec> OUTPUT_DIR=<evidence dir> \
  WORK_ROOT=<work root> DATASET_CACHE=<cache> [THROUGH=<rung id>]
make -C benchmarks gdc-scorecard-render LADDER=<ladder spec> OUTPUT_DIR=<evidence dir>
make -C benchmarks gdc-scorecard-inventory WORK_ROOT=<work root>
```

`OUTPUT_DIR` must be outside `WORK_ROOT`. Raw output attaches to #952, not the
repository. Each query call is bound by the ladder spec's `query_timeout_seconds`:
the driver runs every variant in its own process and kills it past the bound, so
a runaway query fails its samples and not the four-hour rung wall.
`DIAGNOSTIC=1` skips the quiet-host wait for iteration; its results are
`diagnostic_only` and no card is built from them. The SNB ladders are
`LADDER=profiles/gdc/snb-bi-scorecard-ladder-spec.json` and
`LADDER=profiles/gdc/snb-interactive-scorecard-ladder-spec.json`; their
workloads and references are built at rung time from the pinned parameters
([`gdc-suite-index.md`](gdc-suite-index.md#snb-bi-and-interactive-v1-scorecard-ladders-1904)).

#### Host core profiles

`CORE_PROFILE` (`run --core-profile`) names how many CPU cores BenchExec gives
each phase. Only the core count differs; the 4 GiB phase limit, the four-hour
rung wall, every `query_timeout_seconds`, the selections and the references are
the same for both.

| Profile | BenchExec definition | Host |
| --- | --- | --- |
| `16-core` (default) | `definitions/graphforge-gdc-rung-phase-v1.xml` | 16 or more available CPUs |
| `8-core` | `definitions/graphforge-gdc-rung-phase-8-core-v1.xml` | 8 or more available CPUs |

Every rung result, card and run summary records `core_profile`, and the card's
hardware line ends with it. Results of different profiles measure different
hardware and are never compared as like for like: a climb refuses to resume
over another profile's results (`ladder_core_profile_mismatch`) and a card
refuses a ladder whose rungs mix profiles (`core_profile_mixed`). Before it
resolves, writes or launches anything, `run` compares the profile's cores with
the CPUs the harness may run on (`sched_getaffinity`); a shortfall exits 2 with
`host_cores_insufficient`, naming the profiles that fit, and leaves the work
root and the evidence directory untouched.

Choose the profile by the comparison it serves; a before/after comparison holds
it fixed. The #2178 baseline and its first rerun ran on a 16-CPU host under
`16-core`, so only `16-core` results compare with them. On an 8-CPU host both
sides of a comparison (the baseline commit and the candidate) run under
`CORE_PROFILE=8-core` and form their own `8-core` series:

```bash
make -C benchmarks gdc-scorecard-run CORE_PROFILE=8-core LADDER=<ladder spec> \
  OUTPUT_DIR=<evidence dir> WORK_ROOT=<work root> DATASET_CACHE=<cache> [THROUGH=<rung id>]
```

Host preparation for a GDC ladder is the native admission below: the
`prepare-ovhc-agency-host.sh` delegation, then
`systemctl --user start benchexec.slice` as the benchmark user before the
`+cpuset +io` delegation write and before admission (see the next section).

Per-suite adapters own workload semantics through their own Rust runner and
harness module. The SNB BI suite (`gdc_snb_bi`) maps the 20 `BI*` analytical
reads onto the public Cypher / analyst-verb surface and fails closed on weighted
shortest-path reads and the `INS*`/`DEL*` batch maintenance stream. The
`snb-bi-tiny` fixtures are legacy static validator-contract fixtures: their
historical `snb-bi-sf0.003` identifier is not an official SF0.003 dataset, their
`.graph`/`.out` bytes are synthetic replay inputs, and they provide no live
engine evidence.

The `snb-bi-queries` lane runs every mapped BI read as real Cypher. The query
definitions are data in `runners/gdc-snb-bi/src/queries.rs` (operation, Cypher
text, typed parameter names, result columns, the upstream LDBC query each one
follows, and any exact rewrite GraphForge needs), so a driver can iterate them.
`run-queries` loads the fixture's LDBC-shaped CSV files into
`GraphForge::new(None)` through public Cypher, runs the 17 runnable reads
through `execute_with_params`, and compares each result with rows that
`graphforge_bench.gdc_snb_bi_reference` derives from the CSV files with plain
Python, following the upstream Umbra SQL rather than the Cypher text. BI15,
BI19 and BI20 stay refused. After editing the fixture, rewrite the expected rows
with:

```bash
PYTHONPATH=benchmarks/harness python3 -m graphforge_bench.gdc_snb_bi_reference \
  benchmarks/fixtures/gdc/snb-bi-queries --write
```

The fixture is synthetic and LDBC-shaped; this lane does not claim LDBC
datagen output, official parameters, or certification. It replaced the earlier
BI2-only `snb-bi-live` lane, which used integer day windows.
All evidence stamps `certification: false`:

```bash
PYTHONPATH=benchmarks/harness uv run python -m unittest \
  benchmarks.tests.test_gdc_snb_bi
```

## Public-interface certification runner

`runners/certify` owns the admission through reopen-proof lifecycle. A profile
declares a typed benchmark-owned generator action for `generate` and ordinary
`gf` public command actions for every product phase, in order. Ingest, recount,
query, and imported reopen proof use ordered multi-command actions; the runner
executes each child directly, stops on the first failure, and aggregates phase
duration and peak RSS. Runtime validation binds each product phase to its real
command family and rejects global help/version no-ops. The runner does not link product crates, call
storage internals, provision a host, or enforce CPU, memory, disk, or time
limits. BenchExec or another outer orchestrator owns deadlines and may terminate
the runner; the certification binary does not silently convert a policy timeout
into product evidence.

```bash
cargo run --locked --manifest-path benchmarks/Cargo.toml \
  --bin graphforge-benchmark-certify -- \
  run PROFILE.json benchmarks/outputs/evidence.json
```

Tiny fixtures exercise every phase and first-failure behavior, including one
executable scale-1 fixture that opens a real project and completes the ordinary
source/export/verify/clean-import/reopen lifecycle. Graph500 profiles supply the
real generate, ingest, recount, query, portable export/verify/import, and reopen commands in #956; a placeholder
profile that merely labels no-op commands as lifecycle work is intentionally not
shipped.

Required native-Linux CI builds the real generator and certification runner,
uses the Cargo-built public `gf`, and executes that scale-1 profile through all
ten phases. The test requires exactly one closed lifecycle storage receipt in
the assembled evidence and does not invoke BenchExec or a provider.

Evidence contains only phase names, typed pass/fail state, exit codes, elapsed
milliseconds, and observed peak RSS bytes. Command arguments and child output
are intentionally excluded so graph contents, credentials, and sensitive paths
cannot be emitted. Missing RSS is represented as `null`; this runner records
resource evidence but never enforces a resource policy. Certification stops at
the first failed phase. One sanitized JSON phase event is written to standard
output as each public command finishes; the final typed evidence document is
written only to the requested output file.

Phase RSS is an observation, not a memory budget. Ladder orchestration must
compare the same phase across scales and treat sustained edge-count-linear RSS
growth as an architectural failure signal. This runner does not infer that
cross-profile trend or convert the M5 certification ceiling into a requirement.

Legacy JSON can be converted into the same sanitized contract:

```bash
cargo run --locked --manifest-path benchmarks/Cargo.toml \
  --bin graphforge-benchmark-certify -- \
  normalize legacy-evidence.json benchmarks/outputs/normalized.json
```

The accepted legacy shape is `{profile, phases}` with each phase containing
`name`, `ok`, `duration_secs`, optional `max_rss_kib`, and optional
`exit_code`. Normalization is fail-closed and stops after the first failure.

## Linux resource authority

`definitions/graphforge-certification-v1.xml` is the versioned BenchExec entry
point for Linux certification. Its tool-info adapter invokes only the public
certification binary. BenchExec owns the complete process tree, limits,
termination, wall/CPU time, peak RSS, and read/write byte evidence; the Rust
runner's per-phase telemetry remains preserved as the product-side account.

`graphforge_bench.benchexec_authority.normalize_run` fails closed unless all
mandatory process-tree resource fields and a correctness verdict are present.
It reports timeout, OOM, non-zero exit, signal, harness termination, and
correctness failure as distinct typed outcomes. Status or wall-time disagreement
between BenchExec and GraphForge is retained explicitly instead of choosing the
more favorable value. Provider provisioning is outside this layer.

Generated datasets, credentials, execution outputs, and local environments are
ignored. Fly execution is forbidden until the complete benchmark stack is
merged and has passed local and hosted qualification.

## Disposable Fly adapter

`graphforge_bench.fly_adapter` is an offline command planner, not another
benchmark controller. It requires merged #955/#956/#957 attestations, a full
commit, an immutable `registry.fly.io/...@sha256:...` image, a fixed region,
an explicitly measured Machine class, and an explicit maximum authorized
scale. It accepts the controller's lifecycle argv and checked-in profile
identity unchanged. It cannot select a rung, alter a threshold, or retrieve
anything except allowlisted sanitized JSON evidence.

The planned provider lifecycle is one remotely built image, one private app,
one encrypted volume, and one Machine with no services. The Machine remains
alive only so evidence can be retrieved from its attached volume; restart and
Fly Proxy autostop are disabled. Teardown uses a persisted ownership ledger and
is safe to repeat. Static tests launch nothing:

```bash
make -C benchmarks fly-adapter-static
```

The adapter remains disabled until #956 is complete. The tiny provider
qualification and independent post-teardown inventory are separate live
acceptance evidence and are not claimed by these fixtures.

### Tiny Fly environment qualification

After #955, #956, and #957 are merged, the separate
`graphforge_bench.fly_tiny_qualification` executor closes that live acceptance
gap without pretending the smoke is S18. It remotely builds the existing #882
filesystem-smoke image at one clean exact commit, resolves the same-app image
to its immutable digest, and launches the smallest currently advertised Fly
performance preset in one fixed, currently admitted region. The attached 10
GiB encrypted volume has scheduled snapshots disabled. The Machine has no
service, uses restart/autostop disabled and Fly's `--rm` auto-destroy
semantics, and is bounded by the smoke's 930-second timeout, 30-second kill
grace, and 300-second evidence acknowledgement window.

The remote build uses the checked-in
`containers/fly-filesystem-qualification/fly.build.toml` explicitly. That
build-only config contains no app identity, service, or public port: the unique
disposable app is supplied only by the executor's `--app` argument, while the
Dockerfile and build context are passed as absolute paths so invocation does
not depend on the caller's working directory.

Dry-run performs source and read-only live-capacity admission but creates
nothing. Supply unique disposable names and an existing output directory:

```bash
PYTHONPATH=benchmarks/harness uv run --project benchmarks python -m \
  graphforge_bench.fly_tiny_qualification \
  --expected-sha "$(git rev-parse HEAD)" \
  --org personal --app gf-q958-UNIQUE --region dfw \
  --volume-name gf_q958_unique --machine-name gf-q958-machine \
  --prerequisite-certification-runner merged --prerequisite-qualification-ladder merged --prerequisite-benchexec-limits merged \
  --ledger /tmp/gf-q958-ledger.json \
  --evidence-out /tmp/fly-qualification-evidence.json \
  --result-out /tmp/fly-qualification-result.json
```

Only after that exact plan is accepted, append `--execute
--confirm-disposable`. Execution owns exactly one app, one image attachment,
one volume, and one Machine. It persists the local ownership ledger immediately
after every create. Before starting the one remote build, bounded
deadline/backoff polling requires the new app to be visible and empty through
the same Fly Machines authority used by deploy. A permanently unready app
returns typed `readiness_timeout` evidence, tears down, and never retries the
build. The executor retrieves only the existing closed sanitized evidence and
always runs child-first teardown. Before deleting the app it independently
requires empty Machine, volume, and secret inventories; afterwards it requires
the app absent and leaves a cleared ledger. The logged-in `flyctl` credential
is used directly: the executor creates no secret or temporary token material.

Remote-build failures emit only a closed provider cause code: billing
unavailable, remote builder unavailable, invalid build configuration,
Dockerfile/build-step failure, timeout, or unknown. Provider output is inspected
only through a bounded in-memory window and is never copied into the result;
unknown or sensitive text collapses to `provider_build_unknown`. The build
image's Rust major/minor version is kept in parity with `rust-toolchain.toml`.

The tiny smoke records phase peak RSS but authorizes no scale run. Its
`performance-1x` selection is not an S18 sizing result. Subsequent ladder
Machines must use same-phase RSS plateau evidence and measured headroom;
continued material memory growth is an architectural failure. Persistent graph
size remains expected to be disk/I/O-bound, with Fly's 500 GiB/425 GiB usable
storage envelope evaluated only by the real ladder.

If Fly's provider builder is unavailable, the `fly-tiny-qualification`
operator gate may select `hosted-docker`. That mode
executes the same owner/controller on a Linux GitHub Actions runner, uses the
runner's Docker daemon with `flyctl deploy --local-only --build-only --push`,
and resolves the same immutable `registry.fly.io/<app>@sha256:...` identity
before creating a volume or Machine. Runtime admission refuses hosted Docker
outside Linux GitHub Actions so the disk-constrained Mac cannot accidentally
become the image builder. A separate recovery job uses a durable pre-creation
app/commit ownership receipt with a fresh 128-bit app-name nonce and an
independent timeout; cleanup refuses to delete a present app without that exact
binding. The `fly-tiny-recovery` operator gate can replay the same receipt
manually after
runner loss or cancellation. Uploaded artifacts are one-day, closed results,
the credential-free ownership receipt, and qualified evidence when present.

## Smoke

From the repository root:

```bash
make -C benchmarks smoke
```

The smoke installs only the locked benchmark environment, imports ReFrame and
BenchExec, discovers the checked-in fixtures, runs the Python unit tests, and
checks the Rust runners and their public-facade dependency boundary. This includes
the bounded in-memory Graphalytics, SNB BI2, SNB Interactive IS1, and FinBench
TCR10 fixtures through the real GraphForge API. It does not start a provider or
execute the host scale ladder.

## Native local admission

`make -C benchmarks local-admission` uses ReFrame's local scheduler and local
launcher to run the admission probe. The probe admits only native Linux with
cgroups v2 and the required namespace controls. BenchExec's supported `runexec`
entrypoint must then account for CPU, wall time, peak memory, reads, writes, and
pressure while terminating a detached descendant tree at the wall-time limit.

Unsupported hosts return sanitized typed disqualification evidence. In
particular, macOS and Docker Desktop do not prove native Linux admission and
must not be used as substitutes. This probe creates no Fly resources and does
not authorize a Graph500 scale run.

## OVHC-AGENCY host ladder (`local-linux-cgroups-v2`)

Issue #900/#745 certify on dedicated host **OVHC-AGENCY** under BenchExec
cgroups v2. Disposable Fly execution remains optional offline tooling and is
not the close path.

Prepare controllers once (root), then admit and run as the unprivileged user.
On a fresh host the user manager has not created `benchexec.slice` yet, so start
it first as the benchmark user: otherwise the `+cpuset +io` delegation write
into the slice has no systemd-managed slice to act on, and admission is
disqualified with `benchexec_cpuset_delegation_unavailable`.

```bash
systemctl --user start benchexec.slice   # as the benchmark user, before the root step
sudo benchmarks/scripts/prepare-ovhc-agency-host.sh
# After first install, reboot or recreate the user manager so Delegate=yes applies;
# then start benchexec.slice again and rerun the root step before admission.
mkdir -p "$HOME/graphforge-ladder"/{evidence,workspace,tmp}
WORK_ROOT=$HOME/graphforge-ladder
OUTPUT_DIR=$WORK_ROOT/evidence
# Admission (must pass before ladder execution):
GRAPHFORGE_ADMISSION_EVIDENCE=$PWD/benchmarks/outputs/local-admission-evidence.json GRAPHFORGE_EXPECTED_UID=$(id -u) GRAPHFORGE_SYSTEMD_SCOPE_MODE=user GRAPHFORGE_SYSTEMD_SCOPE=gf-admit.scope   systemd-run --user --scope --slice=benchexec -p Delegate=yes --unit=gf-admit   "$PWD/benchmarks/scripts/run-delegated-local-admission.sh"
```

Run the sequential ladder to the chosen maximum with one command. `WORK_ROOT`
must share the process-root filesystem device with `/` (ext4 on OVHC-AGENCY);
`/tmp` is tmpfs on this host. The command builds the three executables once in
an isolated `HOST_TARGET_DIR`, resolves them once, and advances
S18 → S19 → S20 → S22 → S24 → S25 → S26. Each rung uses native admission and
ordinary BenchExec lifecycle/reopen evidence. A typed failure stops advancement
and retains its artifacts; accepted rung datasets are reclaimed automatically.

```bash
make -C benchmarks progressive-host-ladder-run \
  MAXIMUM_SCALE=26 OUTPUT_DIR="$OUTPUT_DIR" WORK_ROOT="$WORK_ROOT" \
  RESERVED_HEADROOM_BYTES=80530636800
```

BenchExec stops a rung on elapsed wall time only. The definition sets no CPU
time limit, so a rung that uses several cores is never killed for its CPU
seconds; process-tree CPU time is still measured and reported. S24, S25 and S26
are staged with no wall limit either, and run until they finish or fail;
their plans record `limits.wall_seconds: null`.

For S18–S22 the 4 h wall envelope is the certification ceiling, not a stop
condition. Pass `REFERENCE_EVIDENCE_DIR` (a prior ladder's evidence directory) to stage
each rung with that rung's accepted `s<scale>-rung.json` wall plus
`WALL_MARGIN` (default `0.10`), capped at the envelope. A rung that regresses
from minutes to hours then stops as `rung_wall_exceeded` within the margin
instead of holding the host for four hours; rungs without a reference keep the
envelope. The staged wall and its reference are recorded in the rung plan's
`limits.wall_seconds` and `wall_policy`.

Each rung launch first waits for a 60 s quiet window on the host: no `cargo`,
`rustc`, `cargo-nextest`, `bazel`, `maturin`, `gf`, BenchExec or benchmark
executable running, at most 0.5 busy cores on average and no 5 s sample above 2.
The window and how long the launch waited are recorded in the plan's
`launch_host`. A launch that finds no quiet window within
`QUIET_HOST_WAIT_SECONDS` (default 3600) stops as `host_not_quiet` before
writing any rung file, and the ladder resumes from its passed prefix when rerun.
A dry run neither waits nor records a window.

```bash
make -C benchmarks progressive-host-ladder-run \
  MAXIMUM_SCALE=22 OUTPUT_DIR="$OUTPUT_DIR" WORK_ROOT="$WORK_ROOT" \
  REFERENCE_EVIDENCE_DIR=/path/to/last-clean-ladder-evidence WALL_MARGIN=0.10
```

A rung that ran and died inside a certification phase stops as
`rung_phase_failed`. Its `s<scale>-result.json` names the phase in
`failed_phase` and carries the failing child's own bounded error text in
`error_tail` (the last JSON error object when the command ran with `--json`,
otherwise the last 4 KiB of its standard error, reduced to at most 1024
characters). The same text appears in the retained certify stream under
`s<scale>-failure-raw/` — in the failed phase event and in the closing
`graphforge-public-certification/1` document, as the phase outcome's
`error_tail`. `staging_failed` now means only that the rung never started;
`benchexec_failed` means BenchExec itself failed before any phase reported.

Swap by the rung's own pages during a rung invalidates its performance
measurements, even when BenchExec exits successfully. The controller reads the
swap counters of BenchExec's run cgroup (`benchmark_*`: `pswpout` in its
`memory.stat` and `memory.swap.peak`), which the supervisor samples while the
run is alive, and stops as `host_swapped` when either is above zero. It
retains them in `s<scale>-failure-raw/phase-cgroup-swap.json`. The host-wide
`/proc/vmstat` is not read: on a shared host another process's swap-out is not
this rung's memory (#1914). A known phase or timeout failure remains the
primary cause when swapping also occurred. `host_swap_unavailable` means a run
that exited cleanly left no reading of its cgroup, so whether it swapped is
unknown; raw output is retained and the rung is rejected. Occupied swap
without a page-out does not fail a rung.

The reserve is 75 GiB by default. Before each launch, admission measures free
space available to the current user on the actual work-root filesystem.
S20+ projects storage and work from the declared adjacent completed rungs;
throughput comes from their measured counters and elapsed time. No manual
rate certificate or fixed provider volume limit applies. Product RSS remains
the 4 GiB process VmHWM envelope, including its plateau check; the separate
BenchExec cgroup kill ceiling accommodates durable page cache. A refused RSS
projection is a real fix to investigate, not permission to relax that envelope.

With existing binaries, `progressive-host-ladder-plan` previews the next rung
without creating plans, projections, or an evidence directory. It accepts the
same arguments as the run command, so preview → run works unchanged. Later
rungs require actual measurements and cannot be fabricated by planning.
`RUNG=S20` remains available to execute only the next selected rung. Existing
passed evidence is validated before continuation; failed attempts are retained
for diagnosis. Native execution has no Fly image, spend, or provider teardown
requirement.

### Retain the evidence before reporting the run (#1530)

The work root is scratch. Before a completed clean ladder's numbers are
reported anywhere, copy its rung JSON, result JSON, receipts, and the
controller summary into an out-of-tree archive, and record the archive path
and its `MANIFEST.sha256` digest on the citing issue next to the result tables.
Raw run output is never committed under `docs/` (#1625): the repository keeps
the method and the digests, the issue keeps the results.

```bash
make -C benchmarks retain-ladder-evidence \
  EVIDENCE_DIR=$OUTPUT_DIR SUMMARY_LOG=/home/ubuntu/gf-clean-ladder-<sha>.log \
  DESTINATION=/path/to/ladder-archive/<full-sha> [INCLUDE_BENCHEXEC=1]
```

Every rung receipt is verified against the digests in its `s<scale>-result.json`
before anything is copied, and the destination is append-only. The archives
retained before this rule are indexed on
[#1478](https://github.com/CurateLabs/graphforge/issues/1478) and at the
[permalinked index](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/ladder/README.md).

Terminal teardown proof:

```bash
make -C benchmarks progressive-host-ladder-inventory   OUTPUT_DIR=$OUTPUT_DIR WORK_ROOT=$WORK_ROOT
```

This emits `graphforge-host-work-root-inventory/2` from an actual filesystem
inventory and binds it automatically to the existing native result receipts.
It checks the whole work root, including `tmp/`, failed staging directories,
unexpected files, and dangling links. Only the explicitly retained evidence
directory and empty `workspace/` / `tmp/` scaffolding are excluded; the scope is
recorded in the document. Keep evidence outside the work root or in one direct
child directory. An unreadable tree is an error, never an empty inventory.

Ingest that same output directory with `ingest-ladder-bundle`; native receipts
need no Fly image, provider teardown, or additional manifest. Plans, results,
phase artifacts, admission projections, and cleanup inventory must agree by
identity and digest. Historical provider bundles remain readable as migration
fixtures. Legacy unbound native inventory v1 cannot establish full completion.

`parity-gate` reports structural retirement, bounded tiny parity, and
`full_ladder_evidence_complete` separately. **#959 closes on bounded tiny/shadow
parity and measurement-policy outcomes**; it does not require ingested #900 ladder
bundles or live GDC suite runs. Full ladder completion (all seven native rungs
through S26 and empty terminal work-root inventory) is tracked for parent #952
and must not block #959 closure.

## Progressive Graph500 qualification

**Graph500-compliant generated input; GraphForge lifecycle measurements; no
Graph500 performance/TEPS claim.** The
[streaming generator contract](runners/graph500-generator/README.md) preserves
exactly `16 × 2^SCALE` raw tuples, including self-loops and repeated endpoint
pairs, with scrambled vertex labels. GraphForge stores one distinct `EDGE`
record per tuple and its directed queries use the emitted source/target
orientation. Stored edge counts are not unique undirected-pair counts.
Corrected-generator runs need fresh comparable baseline rungs; older S18/S19
receipts remain diagnostic evidence, not evidence for the corrected input.

`profiles/graph500/` contains distinct declarative S18 and S19 local profiles
and S20, S22, S24, S25, and S26 provider profiles. They pin the GraphForge generator,
edge factor 16, seed, the same ten-phase public certification lifecycle, and a
closed sanitized evidence contract. Provider profiles describe environment
classes only; they contain no app, machine, volume, account, region, or secret
identifier.

The Python qualification policy consumes completed, correct ordinary-lifecycle
evidence and stops at the first failed rung. Each provider rung projects from
the preceding two ladder rungs: S20 from S18/S19, S22 from S19/S20, S24 from
S20/S22, S25 from S22/S24, and S26 from S24/S25. S26 is separately refused
unless those adjacent S24/S25 observations came from the canonical ladder.
Projections preserve
wall time, peak RSS, retained and transient storage, logical and physical I/O,
reader calls, and publication work as independent dimensions.

The provider ceiling is four hours, 4 GiB RSS, and 500 GiB storage. Admission
reserves 20% time and RSS headroom and 15% storage headroom (425 GiB usable),
which covers runtime variance and filesystem/package transients without
turning the M5 ceiling into a sizing target. S20 and S22 are refused when the
projected time or RSS exceeds that headroom. S24, S25 and S26 run to completion:
their time and RSS projections and checks are recorded, and only storage
headroom can refuse them. The evidence names the checks that decided admission
in `enforced_checks`. Logical and physical I/O, reader calls and publication
work are projected and recorded; none of them gates admission. These are
engineering qualification claims only, never official Graph500 submission
claims.

The ReFrame cases are manual execution entry points and are deliberately
excluded from normal CI and `smoke`; list them with:

```bash
make -C benchmarks progressive-qualification-list
```

Actual Linux resource execution remains under the versioned four-hour wall
BenchExec definition and public certification runner. Provider cases are not
valid on the local ReFrame system. Provider provisioning is a later, separate
operation; listing these profiles launches nothing.

The reproducible controller builds and hashes the three exact executables,
binds the checked-out commit and profile identity, stages the BenchExec XML in
a private directory, and writes only closed sanitized documents to the explicit
evidence directory. Planning is safe on unsupported hosts and executes no rung:

```bash
make -C benchmarks progressive-qualification-plan \
  RUNG=S18 OUTPUT_DIR=/admitted-volume/graphforge-evidence
```

The real one-command entry point is intentionally manual and outside normal CI:

```bash
make -C benchmarks progressive-qualification-run \
  RUNG=S18 OUTPUT_DIR=/admitted-volume/graphforge-evidence
```

It accepts only S18 followed by S19, refuses duplicate or out-of-order evidence,
requires native Linux cgroups-v2 BenchExec admission, and never provisions a
provider. S19 consumes the schema-valid passed `s18-rung.json` from the same
directory. After both local rungs pass, the existing progressive projection
policy consumes them as the adjacent S20 sources with one sanitized command:

```bash
make -C benchmarks progressive-qualification-project-s20 \
  OUTPUT_DIR=/admitted-volume/graphforge-evidence
```

The sequential provider ladder has a separate no-spend control-plane planner.
It verifies a contiguous, commit-bound evidence prefix (including the exact
checked-out repository commit and profile digest), applies the checked-in
projection gate, and emits only the next profile and sanitized projection:

```bash
make -C benchmarks progressive-provider-plan \
  COMMIT=$(git rev-parse HEAD) MAXIMUM_SCALE=26 \
  OUTPUT_DIR=/admitted-volume/graphforge-evidence \
  PLAN_OUT=/admitted-volume/graphforge-evidence/provider-plan.json \
  IMAGE_DIGEST=registry.fly.io/graphforge-bench@sha256:<64-hex-digest>
```

An admitted S20--S26 plan can be consumed by the offline provider runner inside
the dedicated `containers/graphforge-progressive-qualification` image. The
runner requires the image's read-only build manifest, matches the immutable
`registry.fly.io/...@sha256:...` identity supplied by the admitted plan and
provider transport, and revalidates the canonical profile, projection, source
tree, native executables, and BenchExec identity before starting BenchExec. It
does not self-attest its OCI digest: the trusted provider transport must read
the provider-observed Machine image digest and supply that matching value.
It accepts only fixed in-image executable paths, an admitted plan and evidence
directory below `/work`, no pre-existing files for the selected rung, and a
real `/work` mount. The host
must separately pass native Linux cgroups-v2 admission. The runner has no
laptop fallback and never calls a provider API.

Build the optional provider image explicitly from the repository root when
preparing provider execution:

```bash
set -euo pipefail
source_sha=$(git rev-parse HEAD)
image="graphforge-progressive-qualification:${source_sha}"
docker build --platform linux/amd64 \
  --build-arg "GRAPHFORGE_COMMIT=${source_sha}" \
  --file containers/graphforge-progressive-qualification/Dockerfile \
  --tag "$image" .
test "$(docker image inspect --format '{{ index .Config.Labels "org.opencontainers.image.revision" }}' "$image")" = "$source_sha"
```

This builds and verifies a local image. Provider publication and execution use
the existing operator authorization. Required PR CI retains the static image
contract, offline provider tests, and real tiny lifecycle through ordinary
executables; it does not build an unused provider image. OVHC-AGENCY uses those
native executables directly.

A successful rung emits exactly `sN-plan.json`, `sN-benchexec.json`,
`sN-graphforge.json`, `sN-rung.json`, and `sN-result.json`, all scoped to
engineering evidence. The canonical order remains S18, S19, S20, S22, S24,
S25, S26; the first failed or missing gate stops the planner.

The provider-free whole-attempt controller core is exercised with:

```bash
make -C benchmarks progressive-provider-attempt-static
```

It requires a schema-valid, commit-bound S18/S19 prefix; validates a closed
five-hour, integer-micro-USD spend authorization; binds the first admitted plan
before any provider mutation; advances one rung at a time; accepts only the
canonical five-file bundle; and persists an fsync-backed ownership ledger for
cleanup-only recovery. Its transport is injected, so this proof makes no
provider calls and spends nothing.

The production-shaped Fly boundary and isolated ESC input capsule are exercised
offline with:

```bash
make -C benchmarks progressive-fly-transport-static
```

The transport accepts only an already-published immutable image, emits fixed
shell-free Fly commands through an injected boundary, applies the attempt
deadline to every operation, converges Machine readiness within
`min(attempt_deadline, readiness_cap)` with bounded backoff, replaces unbounded
idle sleep with the authorized finite Machine lifetime, validates
provider-observed Machine identity, retrieves the result before the remaining
canonical artifacts, and returns only sanitized teardown counts. Before any
provider mutation the controller persists a credential-free recovery lease
receipt; an expired-lease janitor core can reconstruct an owner-confined
transport through an injected factory without the local attempt ledger. The ESC
capsule consumes the fixed projected token and spend-authorization variables
once, removes them from the ambient process, and constructs a minimal child
environment with fresh credential state. These components remain import-only:
these tests perform no provider operation.

Provider credentials belong to Pulumi ESC rather than GitHub workflow inputs or
the caller's ambient shell. Populate `curatelabs/graphforge/qualification` from
`config/pulumi/graphforge-qualification.esc.yaml.example`, then verify the
projections before any live attempt:

```bash
make -C benchmarks esc-readiness \
  ESC_ENVIRONMENT=curatelabs/graphforge/qualification \
  GATE=progressive-ladder
```

Live operator commands are rendered from
`config/gate-registry.json` and run through the Python control plane:

```bash
make -C benchmarks qualification-operator \
  GATE=fly-tiny-qualification \
  ESC_ENVIRONMENT=curatelabs/graphforge/qualification \
  ARGS='--expected-sha <sha> --execute --confirm-disposable <controller-args>'
```

The operator uses the shell-free form `pulumi env run <environment> -- <argv>`;
secret values are never copied into its command line or evidence. The
`progressive-ladder` gate uses the same ESC boundary and invokes
`progressive_ladder_qualification`, which consumes protected spend authorization
and runs the whole-attempt Fly transport offline-tested in CI. That transport now
converges Machine readiness with bounded backoff, uses a finite authorized
Machine lifetime, and persists a credential-free recovery lease before provider
mutation so expired cleanup can reconstruct an owner-confined transport without
the local attempt ledger. Protected/versioned ESC configuration, immutable image
publication, a durable receipt backend with an independently scheduled recovery
owner, short-lived scoped run/janitor token policy, and the separately reviewed
spend authorization remain prerequisites for a successful live attempt.

The controller derives bulk-ingest capability from the same run's bounded
ordinary `gf import-session commit --json` receipt: its construction evidence
must identify a configuration of at least 65,536 rows, accepted bulk chunks,
and the single committed publication. There is no separately plantable
capability file. BenchExec XML is the sole wall/RSS/physical-I/O authority.
Ordinary `storage-attribution --json` receipts preserve source and clean-import
allocated and logical-EOF components separately. Construction evidence owns
logical I/O, reader-call, transient-construction, and publication-work
components; it is not relabeled as a whole-lifecycle storage peak. Passed rung
evidence therefore also requires a `graphforge-lifecycle-storage/2`
owner-union receipt for retained and transient lifecycle maxima, including raw
reference, logical-EOF, physical-object, and allocated-byte facts for all 15
published, private, control, and artifact owner views. The source denominator
remains the authenticated published-project union. The controller
fails closed while that ordinary receipt is absent rather than summing project
owners or treating portable logical payload bytes as allocated storage.
Newly assembled rungs identify `graphforge-progressive-rung-assembly/3`; for
that provenance the rung schema requires the lifecycle receipt's authoritative
`source_project_current_allocated_bytes` and the complete closed
`storage_attribution` payload. Process `peak_rss_bytes` comes from GraphForge
certify VmHWM phase observations (`graphforge_process`), not BenchExec cgroup
`memory.peak` (which includes durable page cache on host NVMe mounts). A
two-run instrumented attribution of that figure at the S18 rung
([evidence](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/rung-rss-1473.md)) measured the tool
scope's peak as 74.6% page cache and 21.9% anonymous, with process VmHWM 3.2x
below the cgroup peak. That
payload copies the source and imported ten-category snapshots, committed
construction application-I/O phases, portable-writer allocation, lifecycle
unions, and reopened counts from the ordinary sanitized receipts. Historical
version-1 rungs remain schema-readable but cannot supply #951 adapter
evidence. The controller rejects any missing, malformed, or non-reconciling
authority before emitting a new passed rung.
The Rust certification runner owns that allocation session: it deduplicates
stable native identities for the generated inputs, source project, result
sinks, portable package, and clean-imported project; consumes writer-owned
construction and portable-import transient peaks; and appends exactly one
identity-free closed receipt after `reopen_proof`. Python only validates and
assembles the receipt. Missing owners, cleanup contradictions, unstable files,
or a second finalization fail closed.

Ordinary result-sink receipts independently own scalar counts, fixed-hop result
cardinality, query evidence, and source/import logical-result digests. Missing
or contradictory storage, construction, or query receipts cause a typed first
failure; the controller never manufactures values from command counts,
recursive file scans, portable payload size, or synthetic labels.

Each read phase opens its project once per process rather than once per
receipt: one `gf query` carries every `--cypher`/`--output` pair of `recount`,
`query`, and the `reopen_proof` statements, emitting one result-sink receipt
line per statement whose `application_io` covers only the I/O since the
previous line, and `gf storage-attribution --recovery` emits the reopen
phase's recovery receipt ahead of its attribution receipt from the same first
open. The receipts the controller consumes are unchanged in count, order, and
content; `reopen_proof` still runs against the clean import in its own phase
and its digests must still equal the source phases' byte for byte. The
storage-attribution reopen-agreement comparison is never skipped.

Two complete adjacent S20/S22 or S22/S24 `/2` rungs can be adapted to the
versioned `/3` storage qualification without restoring retired root
orchestration:

```bash
make -C benchmarks progressive-storage-qualification \
  LOW_RUNG="$OUTPUT_DIR/s20-rung.json" HIGH_RUNG="$OUTPUT_DIR/s22-rung.json" \
  EVIDENCE="$OUTPUT_DIR/g500-ladder-qualification.json" \
  WORK_ROOT="$WORK_ROOT" RESERVED_HEADROOM_BYTES=80530636800
```

Each native rung path is accompanied by its plan, BenchExec, GraphForge, and
passed result documents. The consumer verifies result-owned artifact digests,
matching execution identities, and ordinary receipts, and checks that the two
rung workspaces were reclaimed. Capacity is measured on `WORK_ROOT` with the
specified reserve. The terminal inventory remains the independent whole-work-root
cleanup record. Historical provider bundles retain the module's explicit
image/result-anchor mode as optional tooling; native results require no external
manifest or manual SHA certificate.

## Native local admission deployment

The command is fail-closed: only `passed` exits successfully. A typed
`disqualified` result exits with status 2 and an execution failure exits with
status 1. The dedicated `Native Local Admission` workflow is manual because
ordinary pull-request runners do not promise this host topology. When explicitly
dispatched it requires ReFrame to report `passed`, validates the closed evidence
schema independently, and uploads the sanitized document even when admission
fails. An uploaded disqualification is diagnostic evidence, never a green
qualification or a masked workflow success.

The retired hosted workflow evaluated bare Blacksmith and GitHub-hosted Ubuntu
24.04 as separate explicit authorities; hosted runners, Groundbox included, are
now disqualified as admission hosts and the gate has no workflow
(`.github/workflows/README.md`). Both installed BenchExec from the official
SoSy-Lab Ubuntu PPA so its package-managed one-time cgroup setup is the system
authority. A
hard `python3 -m benchexec.check_cgroups` preflight runs before the identical
ReFrame check, and the measured fixture uses that same system interpreter. Per
BenchExec's cgroups-v2 installation guidance, both commands execute in one
`systemd-run --scope -p Delegate=yes` user scope. Two separately named system
authorities also use transient system services that explicitly delegate
`cpu cpuset io memory` while executing as the original unprivileged runner UID.
The service uses systemd's `DelegateSubgroup=init.scope` so its process does not
occupy the delegated unit root. The in-unit driver proves the live unit's
delegation controllers, initial subgroup, and process UID before admission; it
never writes cgroup control files or runs the benchmark as root.
Each job is independently strict and uploads a provider-labelled evidence
document; one provider is never a fallback that hides the other's
disqualification. The workflow does not disable namespace containers, bypass
cgroups, or add custom permission/systemd workarounds.

For a dedicated native Linux authority, provision the administrator-owned user
manager delegation before qualification:

```bash
sudo benchmarks/scripts/provision-benchexec-user-delegation.sh
sudo reboot
```

The tracked drop-in sets `Delegate=yes` on `user@.service`, as prescribed by
BenchExec's cgroups-v2/systemd installation guide. A reboot (or complete user
manager termination and fresh login) is mandatory; editing the unit does not
retroactively change an already-running user manager. The benchmark and both
strict checks still run as the unprivileged user.

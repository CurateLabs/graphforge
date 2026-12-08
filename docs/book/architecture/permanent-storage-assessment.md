# Permanent storage assessment (#1196)

This assessment measures one authoritative published graph. Construction inputs,
private staging, the portable package and the clean import are separate owners.
It uses `GraphForge::storage_attribution`, including physical-object deduplication,
and executes exact UUID, endpoint, label, relationship and nullable-property
queries after reopen and after export → full verification → clean import.

## Reproduction

The fixture is `crates/graphforge-api/tests/permanent_storage_budgets.rs`.
The integrated runtime source is `83a153f164faa2f7dc276e593719ec71e7e0bc9e`,
based on merged lifecycle main `0539c8eed0be6c5de9b5a7ef83b265e5f3dc0f79`.
All five tests passed on OVHC-AGENCY, Linux 7.0.0-30, process-root ext4.
The measurement used that source's historical pins, Rust 1.96.0 (`ac68faa20`)
and Arrow/Parquet 58.4.0; `main` has since moved to Arrow/Parquet 60.2.0 (#2362).
[Raw aggregate evidence](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/permanent-storage-1196.json)
records each numerator, denominator and semantic fingerprint. The standalone
serial test binary took 449.10 seconds; `/usr/bin/time -v` measured 268,780 KiB
maximum RSS, 397.56 user seconds and 31.65 system seconds. These include the
entire construction/query/export/import assessment, not codec-only memory or CPU.
The binary was built with `cargo test ... --no-run` before timing, so compilation
is excluded. The initial pre-lifecycle baseline reproduced the same permanent
bytes and exact semantic fingerprints.
Run on an admitted native filesystem with 4096-byte allocation blocks:

```sh
CARGO_TARGET_DIR=/path/to/isolated-target TMPDIR=/path/on/native-root \
  cargo test -p graphforge-api --test permanent_storage_budgets -- --nocapture --test-threads=1
```

All fixtures contain 65,537 edges. Sequential IDs use an explicit domain byte
and increasing integer; random IDs use all 128 bits from a deterministic SHA-256
prefix, without a UUID version mask. Construction chunks contain 1,024 records,
merge fan-in is two, and the maximum run contains 4,096 records. Routes alternate
by row, including parallel edges and self loops. Properties include nullable
integers, repeated categorical strings and distinct strings. The heterogeneous
case alternates chunks that omit a property field entirely. These definitions
cross chunk, merge and route boundaries and preserve external identities.

## Measured permanent ownership

Bytes are raw bytes, not MB. Adjacency is absent except in the explicitly indexed
case. The indexed publication currently changes manifest representation; its
smaller total despite adding CSR is therefore not a claim that indexes are free.

| Fixture | Nodes | Routes | Permanent allocated | Physical logical | Parquet bytes | Zstd level 1 candidate |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Sequential, no properties | 4,097 | 1 | 8,388,608 | 7,813,955 | 5,262,627 | 973,925 |
| Random, no properties | 8,193 | 1 | 8,929,280 | 8,266,084 | 5,318,519 | 4,015,814 |
| Random, properties, CSR built | 4,097 | 8 | 20,840,448 | 17,962,542 | 10,231,116 | 7,845,372 |
| Random, heterogeneous properties | 4,097 | 4 | 14,929,920 | 11,219,825 | 8,357,272 | 6,398,839 |

The eight-route case before CSR is 21,446,656 allocated bytes. Its indexed
categories are topology nodes 135,168; topology edges 7,307,264; properties
5,488,640; UUID/surrogates 2,523,136; adjacency 5,050,368; manifests/catalog
335,872. The executable report emits every category's logical bytes, physical
logical bytes, allocated bytes, references and unique objects for every fixture.
No graph values or UUIDs are included in that aggregate report. The indexed
case has 37 adjacency references and 37 physical objects, establishing that its
18 CSR shard files are physically distinct. The codec experiment sums shard-file
bytes; the separate attribution report remains the authority for permanent allocation.

## Authority and access contracts

| Representation and source | Meaning and consumer | Retention requirement |
| --- | --- | --- |
| Node/edge Parquet, `graph_construction_encoding.rs` | Canonical external UUIDs, endpoint UUIDs, runtime label/type IDs, surrogates and property routing; scan and hydration readers | Preserve exact values, schema and nulls. Runtime catalog IDs are not ontology IDs. |
| Property Parquet, same encoder | Typed values and routing/tombstone metadata; selective property hydration | Similar identity columns provide joins and are not proven redundant. |
| Membership v3, `uuid_membership.rs` | UUID16 + kind1 + reserved7 + surrogate8; sorted membership and conflict probes, including tombstones | SHA, ordering, full-width surrogate and kind remain authoritative for bounded reopen/probes. |
| Ordinal v4, `ordinal_identity_v4.rs` | UUID→ordinal records (24 bytes), ordinal→UUID (16 bytes), tombstones | Forward and reverse probes serve different access directions; do not delete either based on repeated UUID bytes. |
| CSR shard v1, `adjacency.rs` | Arrow IPC lists of full-width u64 edge/neighbor IDs and offsets; per-relation and union in/out traversal | Whole bounded shard is authenticated and decoded on cache miss. Union and relation indexes serve distinct queries. |
| Patricia node v2, `graph_manifest.rs` | SHA-addressed path→full file metadata; authenticated lookup and copy-on-write publication | Every entry digest, length, kind and path remains protected; active generations retain old nodes. |

## Candidate decisions

The maintainer explicitly waived backward compatibility on 2026-09-10 because
GraphForge is pre-v1. The selected repairs do not require legacy codecs or
migration machinery. Current-format authentication, active snapshots, exact
semantics, recovery and bounded resource use remain required.

Experiments rewrite identical Arrow batches and assert exact decoded equality.
They do not publish a candidate production format. Normalized uncompressed
Parquet matches measured source bytes in these fixtures, but codec comparisons
are explicitly against the normalized baseline. Elapsed encode/decode times are
single-run exploratory observations, not performance acceptance thresholds.

| Candidate | Quantified evidence and bounded follow-up | Tradeoffs and compatibility |
| --- | --- | --- |
| Parquet Zstd level 1 (#1202) | Random fixtures save 23–25% of Parquet bytes; sequential fixture saves 81.5%. Production follow-up must reproduce these fixture reductions and exact public round trips. | Lower storage/read I/O; additional encode/decode CPU. Keep bounded row groups, existing checksums and reader codec support. Level 3 is slightly worse for random fixtures. |
| Remove membership reserved padding (#1203) | 69,634 actual records: 2,228,288→1,740,850 bytes, saving exactly 487,438 raw bytes; 73,730 records save 516,110. | This is a 25-byte candidate, not a narrower identifier. Requires consistent current-format readers/writers, full u64/kind/tombstone boundaries, recovery and bounded binary search. Physical savings depend on file rounding. |
| Bounded manifest buckets (#1204) | Heterogeneous fixture: 750 node objects / 3,072,000 allocated bytes versus 238 candidate objects / estimated 974,848 bytes at 4 KiB. All 544 file entries resolve with SHA-authenticated lookup. | Fewer small-file reads/allocations; a lookup decodes up to eight entries. Production must bound serialized bytes as well as entry count, split/update/delete correctly, reject corruption and preserve active snapshots. Estimate excludes root metadata and history. |
| CSR IPC compression (#1205) | 18 shards: 4,920,564 bytes uncompressed, 2,320,564 LZ4, 1,324,020 Zstd. Estimated allocated bytes: 4,972,544→1,363,968 with Zstd. Largest decoded batch arrays: 3,322,008 bytes (not process RSS). Exact schemas and values match. | Cold lookup gains lower read I/O but incurs decompression CPU and temporary buffers; warm decoded cache behavior remains similar. Preserve full u64 fields and shard boundaries; budget decode memory before changing writes. |
| Delete repeated identity or directional indexes | No change: distinct access and recovery contracts remain in use. | No evidence that removal preserves bounded membership, reverse hydration or relation/union traversal. |

## Regression ceilings

These are fixture-specific ceilings, not universal bytes-per-edge promises.
Let N/E be fixture rows and R its routes. The test allows at most
`ceil(N/1024)*R` node fragments and `ceil(E/1024)*R` edge fragments, an intentionally
conservative upper bound from construction's chunk/route partitioning.
Topology logical ceilings allow 48 bytes/node and 96 bytes/edge plus 2 KiB per
possible fragment; this covers the fixed-width identity/surrogate columns and
these fixtures' Parquet framing/dictionaries. Property rows allow 64 bytes plus
the same fragment framing allowance, covering their fixed integer and bounded
string payloads. These allowances must be reconsidered if fixture schemas change.

UUID bytes allow 32 per identity, 64 per node for forward/reverse authorities,
and 128 KiB for manifests. At most 32 UUID objects allows bounded run and ordinal
fragments for these configurations. CSR allows 80 bytes/edge plus 16 bytes/node
and 8 KiB per route/union: u64 edge/neighbor pairs occur in in/out relation and
union paths, with room for offsets and framing. Manifests allow 2 KiB per payload
object plus 64 KiB controls and at most twice the payload count plus 32 objects.
These ceilings detect representation amplification while allowing format compaction.

Allocated bytes are separately bounded by physical logical bytes plus 4096 bytes
per unique object. The 4-KiB rounding assumption belongs to the measured host;
it is not a portable guarantee for arbitrary allocation units. Each category is
checked independently, so added CSR cannot hide growing topology or manifests.
Final production repairs also require recovery, snapshot, corruption and resource
budgets appropriate to their changed surface. Larger-scale confirmation reuses
#900's admitted ladder; this assessment does not authorize S24/S26 execution.

## Construction Parquet repair (#1202)

New permanent construction payloads use Zstd level 1, including the runtime
catalog produced during shaping and copied into the publication. Row-group,
dictionary, schema, hashing, cache-release and durability behavior stay as before.
Accepted input and private merge Parquet are outside this permanent-output policy.
This repair does not yet change mutation or delta replay writers; their separate
resource admission requires the publishing-policy follow-up requested under #1194.

[Repair measurements](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/permanent-parquet-1202.json)
record source `87a5b19f` on the same host and toolchain as the assessment. All five
facade tests passed, including exact reopen/query/export/full-verify/clean-import
oracles and every production column's codec. Random-ID Parquet payloads remain
below 80% of their same-layout uncompressed control.

| Fixture | Baseline permanent allocation | New permanent allocation | New Parquet payload | New Parquet allocation |
| --- | ---: | ---: | ---: | ---: |
| Sequential | 8,388,608 | 4,112,384 | 973,925 | 1,097,728 |
| Random | 8,929,280 | 7,585,792 | 4,015,814 | 4,145,152 |
| Eight property routes, CSR built | 20,840,448 | 18,644,992 | 7,845,372 | 10,743,808 |
| Heterogeneous properties | 14,929,920 | 13,086,720 | 6,398,839 | 7,467,008 |

The serial assessment took 393.65 seconds and peaked at 270,208 KiB RSS, versus
449.10 seconds and 268,780 KiB before the repair. These are exploratory whole-test
measurements, not isolated codec costs or proof of a timing improvement. Raw
results include per-fixture encode/decode times and process filesystem I/O;
process I/O includes queries and portable copies and is not a publication-only
byte counter.

The paired lifecycle test also passes at 1x/2x/4x. Compression moves the maximum
allocation into shaping: the reclaimed and retained controls can now tie at that
phase. The test verifies both measured phase peaks when they tie, no increase
against the compressed retained control, strict reduction against the frozen
pre-compression control, and the original strict retained-allocation reduction.
Compression does not retroactively remove a historical shaping peak.

## Delta and compaction ownership repair (#1219)

Construction publishes mapped CAS roots. Delta preparation and compaction had
assumed generation-owned graph directories, so direct construction → composite
property mutation failed before replay. Current production emits both ownership
forms. The repair resolves the declared authority, authenticates CAS payloads,
and links immutable inputs into a private workspace. A delta seals its new run
into the shared manifest. Compaction seals changed files and removes delta-run
entries while retaining unchanged objects, capabilities and other participants.
Publication retains its CAS lease through CURRENT and releases it before cleanup.

Runtime catalog persistence now replaces the private alias through the existing
durable rewrite protocol. Catalog and label-encoding marker commit together.
Composite deltas include observed runtime names in their candidate; introducing
a property can legitimately change the catalog digest. Node/property payloads
remain byte-identical when appending a delta. The catalog writer retains its
previous Parquet defaults; shared encoding policy remains #1213.

[Measured ownership evidence](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/cas-delta-ownership-1219.json)
uses runtime source `36bc94505baef9125ad254c4b707aac2383ea090`. Two compiled API
regressions pass public construction, composite and direct storage publication,
reopen/query, cancellation before publication, active query snapshots,
idempotent retries, compaction, export, full verify and clean import. Node-only
fixtures isolate ownership from the multi-relationship replay repair in #1218.
The existing delta/compaction integration suites also pass (26 tests), alongside
10 unit/crash tests, 19 composite tests and 30 bulk-construction tests. A focused
storage test installs real CAS catalog/marker objects and verifies that durable
persistence replaces both private aliases while preserving the original objects;
the Windows native CI lane runs this exact test.

| Nodes | Base logical bytes | Reused payload bytes | Private controls + run allocated |
| ---: | ---: | ---: | ---: |
| 33 | 14,018 | 11,460 | 24,576 |
| 4,097 | 545,130 | 379,901 | 188,416 |

Both allocation fixtures assert identical CAS/private file identities for node
and property payloads, unchanged parent inventories, a run no larger than 4 KiB,
and private control/run allocation no larger than 256 KiB. They use seven-row
batches and the existing 2 MiB logical replay limit. Mutable membership controls
still require private copies, so their allocation grows with the fixture.
These are scoped preparation budgets, not total temporary-disk or process-memory
bounds. Fingerprinting still materializes a replay view; compaction now publishes
its existing private replay output without making a second complete staging copy.

The untraced serial binary took 5.38 seconds (4.10 user, 0.98 system), with
142,932 KiB peak RSS. Kernel filesystem accounting reported 54,064 input and
28,672 output blocks of 512 bytes. A separate syscall trace counted 60,252,083
returned read bytes and 10,211,682 returned write bytes, including startup,
authentication, both fixtures, queries and the portable round trip. These are
observations, not portable CPU/I/O thresholds; cache-dependent physical I/O and
syscall byte counts are different quantities. Compilation is excluded. Reproduce
with the prebuilt `permanent_storage_budgets` binary and
`cas_ --nocapture --test-threads=1`, using native-root `TMPDIR`; run `/usr/bin/time -v`
separately from `strace -f -e trace=read,pread64,readv,preadv,write,pwrite64,writev,pwritev,copy_file_range,sendfile,fsync,fdatasync`.

## Workspace publication ownership (#1222)

Source `47505945dcdcf4711aa6710ac192b2616e20558a` fixes two CAS ownership
assumptions in workspace operations: publication now selects a generation tree
only for a generation-owned graph participant, and composition preflight reads
the manifest-selected CAS runtime catalog. CAS publication retains its lease
through CURRENT. Catalog decoding uses the existing authenticated file reader
with a fixed 1 MiB authentication buffer and a retained read lease; it does not
allocate a whole encoded-catalog copy or materialize the graph.

The public fixture constructs 33 nodes and 129 exploratory edges, adopts a
URI-identified Advisory ontology with disjoint new names, retries adoption,
clears and re-adopts before any qualified bindings exist, and reopens. It then
uses public composition preview/publication to establish bindings, constructs
33 new qualified nodes and 129 edges, updates graph directedness, and proves
exact query results through export, full verification and clean import.
The original 18 graph files (20,842 bytes) retain their inventory entries and
inode identities across adoption; no original graph payload is re-encoded.
The test independently binds the stored relation route to its qualified symbol.

| Measurement | Result |
| --- | ---: |
| Prebuilt public test elapsed / user / system | 2.03 / 1.12 / 0.61 s |
| Peak process RSS | 129,120 KiB |
| Syscall read / write bytes | 10,162,546 / 1,396,254 |
| Kernel input / output blocks (512 bytes) | 14,360 / 8,048 |
| Successful fsync calls in separate trace | 2,259 |

The separate trace takes 11.65 s with instrumentation. Process I/O includes
startup, verification, import and test output; kernel I/O is cache-dependent.
These measurements do not establish portable CPU/RSS or temporary-disk peak
budgets. Encoding-policy resource assessment remains #1213. The focused public
test, 53 ontology-related API tests, production workspace Clippy, fast pre-push
and gate-registry checks pass. Commands and raw measurements are in
[`workspace-cas-ownership-1222.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/workspace-cas-ownership-1222.json).

Same-name ontology promotion changes graph and ordinal authorities after
workspace publication, and clearing authority for retained typed data can
leave semantic bindings without their composition. Both are recorded under
#1221 with public reproducers. This ownership-only repair does not claim those
complete graph-contract failures are resolved.

## Composite property ownership (#1224)

Composite property operations now resolve physical owners during the existing
validation scan. Nodes use their immutable primary identity, as ordinary Cypher
mutation does; runtime nodes use `_untyped`, and qualified nodes use the retained
semantic binding. Edges use the authenticated physical relation route (including
logical relation names in exploratory storage). Same-request creates resolve the
same qualified identities. Both canonical staging and GFDR encoding consume this
operation plan, including optimistic conflict baselines. Qualified properties
must resolve against their declared owner before publication; a missing or wrong
owner never silently selects `_untyped`.

A first write to an absent qualified property route uses canonical staging:
GFDR carries values but cannot establish the route's semantic schema authority.
The property inventory seeds that authority from authenticated property bindings,
without decorating an existing malformed fragment. Canonical CAS replacement
reuses the existing compaction object-difference helper and holds its publication
lease through CURRENT. Later supported property updates use GFDR. Hydrated
property and semantic validation share the authenticated materialized inventory;
replay advances property/search counters so subsequent ordinary mutations cannot
reuse a fragment generation. Optimistic CAS publication authenticates the final
installed directory after promotion, before CURRENT.

Five public fixtures at source `df3a707d` cover declared-property refusal,
qualified create-then-set for nodes and edges, edge removal through portable
import, qualified node GFDR/compaction at 33 and 4,097 nodes, and a mixed graph
with 33 exploratory plus 33 qualified nodes and 129 edges of each kind through
canonical optimistic publication. Exact values, active snapshots, reopen,
export, full verification, clean import and later removals are checked. The
mixed canonical fixture has no GFDR run and explicitly checks compaction refusal
without changing CURRENT; actual mixed-edge GFDR compaction remains #1218's
integration test. These are distinct proofs, not interchangeable substitutes.

The first property write changes 4,393 Parquet bytes on both node-only sizes,
and 4,494 bytes on the mixed graph. Each fixture enforces a 64 KiB changed-Parquet
budget and exact reuse of unchanged topology payload inventory entries. No
encoding defaults change in this repair. The owner maps retain only requested
identities and same-request creates, and use existing binding/catalog authority.
The existing validation snapshot still reads complete topology batches and
retains full identity sets; this repair adds no second topology scan, but the
whole transaction is **not** request-sized. Hydration, canonical staging,
manifest capture, portable verification and import also retain their existing
I/O and temporary-workspace costs. The changed-Parquet ceiling is not a bound on
those costs, native codec memory, peak RSS or total temporary disk. Their
cross-path admission and encoding-policy budgets remain #1213.

The five prebuilt fixtures take 12.51 s elapsed (8.70 s user, 2.62 s system),
with peak RSS 139,224 KiB and kernel input/output of 126,224/53,288 blocks of
512 bytes on the admitted native ext4 host. These are source-bound observations,
not portable resource ceilings; the separate syscall trace includes startup,
query, verification, import and test output. Raw evidence and commands are in
[`composite-property-ownership-1224.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/composite-property-ownership-1224.json).

Validation includes 734 API unit tests, 45 publication tests, the unequal-route
property generation regression, production workspace Clippy and fast pre-push.
The storage-wide run passed 1,074 tests with two existing ignored tests; its one
failure is an unchanged test hard-coding `/tmp`, which is tmpfs on this host and
fails filesystem admission before its hostile-file assertions. Required PR CI
remains the merge authority. Composite topology creation on an already
constructed CAS parent still exposes the UUID authority defect tracked in
#1221; no authentication check was relaxed to admit that operation.

## Exploratory construction and replay layout (#1218)

Source `13699caebd45a97e2da2cbb4575a91be1fe9f9e9` coalesces logical
relationship groups into their physical route inside each existing bounded
construction ID window. Previously two exploratory logical types produced
individually sorted fragments with overlapping ID ranges in `_exploratory`;
replay correctly rejected their concatenation. The encoder now sorts only the
selected window's indexes and preserves each row's relationship name. It does
not introduce a full-graph sort or a compatibility reader.

Replay retains the authenticated source schema for both node and edge output,
including qualified route/composition metadata. Exploratory rows retain the
physical `rel_type_name` column; typed rows retain their physical route. Resource
charges include variable relationship names. Full-width IDs, UUIDs, endpoints,
replacement identity, duplicate rejection and strict cross-fragment ordering
remain enforced. Encoding defaults are unchanged here; replay compression is
still the policy repair in #1213.

Four public fixtures cover retained-parent construction with 66 nodes and 4,097
random-ID edges across two logical relationships, property delta publication,
actual compaction, active snapshots, subsequent mutation, exact query, reopen,
export, full verification and clean import. The mixed fixture contains 33
exploratory and 33 qualified nodes, with 129 edges in each domain. It establishes
qualified property authority, publishes a second update, asserts exactly one
GFDR run, compacts, and checks both physical edge schemas and the exact value
123 through reopen and portable import. A separate long-route fixture admits
small input chunks but rejects the oversized coalesced Arrow batch before
publication, preserving CURRENT and the exact parent graph.

The retained-parent fixture has two first-generation edge fragments and three
additional child fragments, each at most 1,024 rows. The reader check uses
seven-row batches and verifies strictly increasing IDs across fragments.
Deterministic ceilings and observed counters are:

| Counter | Ceiling | Parent | Child |
| --- | ---: | ---: | ---: |
| Peak Arrow batch bytes | 131,072 | 103,396 | 103,396 |
| Accounted live bytes | 4,194,304 | 2,805,218 | 2,805,232 |
| Temporary allocated peak bytes | 2,097,152 | 1,224,704 | 1,302,528 |
| Encode read bytes | 1,572,864 | 927,188 | 1,042,455 |
| Encode write bytes | 524,288 | 302,218 | 363,917 |
| Total construction read bytes | 16,777,216 | 5,827,068 | 7,319,877 |
| Canonical output bytes | 262,144 | 160,479 | 189,915 |
| Staged plus retained logical bytes | 655,360 | 479,256 | 476,148 |

Batch rows stay at most 1,024, run bytes at most 4,096, merge fan-in at most two,
and prior topology payload decoding is zero. These counters describe the
construction subsystem. Retained logical groups and the selected physical
Arrow batch coexist inside the bounded window; the Arrow counter alone is not
a whole-process RSS measurement. The full public fixture process takes 14.86 s
elapsed (10.57 s user, 2.77 s system), peaks at 146,584 KiB RSS, and records
148,784 input / 84,416 output kernel blocks of 512 bytes. Startup, query, replay,
portable verification and import are included. Raw syscall I/O and commands are
in [`exploratory-replay-1218.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/exploratory-replay-1218.json).

Validation: four public regressions, 99 construction tests, 23 replay-focused
tests, ten delta/compaction tests, production workspace Clippy, fast pre-push,
formatting and gate-registry checks pass. Independent review verifies the
retained #1224 property-generation repair and real mixed GFDR coverage. #1221
still owns unsupported topology-journal authority and constructed-parent
composite topology mutation; this repair does not broaden that support.

## Permanent Parquet publishing policy (#1213)

The production audit follows publication ownership, not temporary filenames.
There are fourteen storage constructor sites and two API constructor sites.
`permanent_parquet::writer_properties` selects Zstd level 1, Parquet V1,
page statistics and offset indexes, 1 MiB page/dictionary targets, 20,000 page
rows, 1,024-value write batches and 64-byte statistics/index truncation requests.
These are Parquet's own writer defaults, set explicitly, with the codec changed
where necessary. The policy was chosen under Parquet 58.4 (historical pin); the
Parquet 60.2.0 defaults that `main` now pins are the same for every setting
listed. Statistics truncation is a request: an unincrementable maximum can
retain its original value. A footer identifies Zstd but does not encode its
compression level; the shared builder establishes level 1.

| Permanent producer | Publishing path | Retained resource/lifecycle choices |
| --- | --- | --- |
| `graph_construction_encoding::write_parquet` | Resumable topology, properties and controls | Existing bounded construction windows, cache advice and publication leases |
| `graph_construction::intake::write_parquet_with_properties` | Privately shaped runtime catalog, then published unchanged | Permanent caller explicitly supplies policy; accepted construction batches remain private |
| `writer::replay_topology::stream_replay_nodes` | Canonical replay and compaction nodes | Dictionaries off, row groups at most `max_batch_rows`; bounded decoder strategy below |
| `writer::replay_topology::stream_replay_edges` | Canonical replay and compaction edge routes | Dictionaries off, same row-group bound, authenticated physical route/schema |
| `writer::replay_properties::open_replay_property_fragment` | Immutable property/tombstone fragments | Dictionaries off, chunk flushes, same row-group bound, route/generation metadata |
| `staging::restage_append` | Mutation replacement later owned by `RewriteBatch` | 65,536-row groups; private file ownership and atomic replacement |
| `staging::stage_parquet_temp` | Mutation and catalog replacement | Same row-group bound and publication lifecycle |
| `staging::stage_parquet_batches_temp` | Streaming mutation replacement | Same row-group bound; separate reader/writer lifetime |
| `graph_projection::write_parquet` | Belief and portable projected graph payloads/catalog | Existing collection/sort behavior; no new whole-process memory claim |
| `semantic_bindings::rewrite_legacy_route` | Supported current-format route composition | Existing 8,192-row reader batches and semantic metadata |
| `semantic_bindings::materialize_semantic_migration` | Supported current-format multi-ontology composition | Existing file/row/input-byte limits and cancellation checkpoints |
| `vector_store::write_vector_snapshot` | Vector-search participant | Dimension, vector, cell and encoded-file limits; complete Arrow batch remains |
| `project_checkpoints` restoration encoder | Restoration-transition participant | `graphforge-restoration-transition/1` creator marker and restoration lifecycle |
| `runtime_entity_labels::persist_runtime_catalog` | Bulk/composite runtime catalog publication | Existing private staging and catalog authority |
| API `knowledge::ledger::write_parquet` | Assertion/evidence/confidence/reasoning participants | Existing serialized-Vec ownership and atomic participant publication |
| API `provenance::write_parquet` | Provenance participant | Existing serialized-Vec ownership and atomic participant publication |

Separate writer implementations remain. The policy does not own files,
leases, authentication, durability, recovery, cancellation or commit authority.
No permanent writer has an uncompressed-policy exception. Current semantic
composition remains included despite old function names containing “legacy” or
“migration”; this change adds no compatibility or migration machinery.

Private accepted construction chunks, shape/merge streams, the bounded replay
IPC stream and test fixtures are excluded. The user-selected Parquet result
sink in `graphforge-io` is an external result artifact, not a graph generation.
Standalone ontology persistence has eight Parquet tables but no verified graph
publication caller; it remains a separate public API, not a test fixture. The
source audit found no production `SerializedFileWriter` constructor.

### Baseline and paired experiments

The baseline source is `60ffdca983ed1ad4b2acd4edfe2605f3e85d6e7e`.
[`permanent-parquet-1213-baseline.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/permanent-parquet-1213-baseline.json)
records actual public construction, mutation, compaction, reopen, query, export,
full verification and clean import. At 1,025 nodes and 4,097 random edges with
heterogeneous properties, construction published 353,548 Parquet bytes; mutation
published 377,487; compaction increased that to 537,467. The respective column
codec counts were 99/0, 92/10 and 52/21 Zstd/uncompressed. This demonstrates the
production regression rather than inferring it from a writer helper.

That baseline process took 12.48 s elapsed, 11.89 s user and 0.84 s system,
with 156,284 KiB peak RSS. Its separate syscall run read 179,612,114 bytes and
wrote 42,717,623 bytes, including file-copy syscalls, startup, queries and portable
operations. A third run sampled a peak of 8,749,056 allocated bytes across the
workspace, deduplicating hard links. Sampling excludes unlinked open files and
can miss short-lived peaks; it includes retained generations and portable
artifacts, so it is neither an exact temporary-only peak nor an admission limit.

Paired encodes retain each path's schema, dictionary and row-group settings,
changing only the codec. Cases include a materialized one-row fragment, 257
wide/nullable/heterogeneous rows with a 256 KiB string, and 65,537 random UUID /
full-width integer rows crossing both replay and staging row-group boundaries.
The independent pair-process run took 1.31 s elapsed, 1.27 s user and 0.04 s
system, with 58,604 KiB peak RSS; its syscall run read 22,263,859 and wrote
12,610,549 bytes. These are codec experiments, not whole-publication admission.
Small fragments can grow with Zstd; the one-row dictionaries-on case grew from
10,017 to 10,722 bytes. Wide replay-profile output fell from 502,549 to 26,794
bytes; the narrow random replay profile fell from 1,576,490 to 1,119,732 bytes.

The codec tradeoff is measurable even where storage improves. In the paired
wide replay case, encoding elapsed time rose from 4.711 to 6.419 ms and decoding
from 2.272 to 2.889 ms. For 65,537 narrow random rows, encoding rose from 36.107
to 44.281 ms and decoding from 3.198 to 6.286 ms. These are single-run elapsed
measurements, not CPU guarantees or benchmark distributions. The raw evidence
retains per-profile results and whole-process user/system CPU observations;
Zstd is selected for durable storage despite these measured codec costs.

Deterministic codec-test ceilings are 2 MiB per output, 8 MiB combined temporary
allocation per pair, and 8 MiB of `ArrowWriter::memory_size()`. The latter omits
native codec allocation and completed metadata, so it is deliberately not used
as a replay memory proof. Timing/RSS/kernel-I/O observations are host-dependent;
row, page, byte and explicit reservation ceilings provide repeatable regressions.

### Replay resource composition

The old estimate omitted native codecs, physical nested leaves, decoder page
buffers and retained page indexes. Source inspection and safe context-size
measurements under the historical Parquet 58.4/Zstd 1.5.7 pins (see below for
60.2/1.6.0) established separate reservations for schemas, writer structures,
completed metadata/indexes, active encoded chunks and native contexts. Decoder
admission inspects authenticated raw page headers before allocating the decoder,
includes compressed and decompressed buffers, and bounds returned values
across pages and row-group boundaries. Variable/repeated leaves
conservatively reserve the contributing row groups; this can refuse small reads
from very large groups. These are allocation-component/logical estimates, not a
process-RSS or allocator-fragmentation guarantee. The native context envelopes
are re-measured on every Zstd upgrade by
`cargo nextest run -p graphforge-storage -E 'test(replay_zstd_context_memory_assessment)' --no-capture`,
which pins the library version, asserts each context against its envelope and
prints a `REPLAY_ZSTD_MEMORY` record. The envelopes hold for Parquet 60.2 and
Zstd 1.6.0, whose DCtx and empty CCtx are each eight bytes larger than 1.5.7's;
Parquet 60's codec creates each context on first use, so the dormant context
the envelopes still charge is never built.

Dictionaries remain disabled for replay. Below both page thresholds, no page is
compressed during writes; row-group close consumes leaf writers sequentially.
Only one compressor becomes active alongside the other dormant codec pairs.
Larger groups reserve all active codec contexts. Completed compressed chunks
remain charged until flush. Property decoder and encoder phases are separate,
while metadata from previously flushed property chunks remains resident.

The 2 MiB, seven-row topology replay fixture remains supported. When direct
node decoding plus encoding does not fit but each separate phase does, replay
selects a private uncompressed Arrow IPC stream **before** encoding. One
self-deleting stream is capped at 64 MiB per replay invocation; cumulative writes
are checked before reaching disk. Both phases are admitted independently.
The normal direct strategy incurs no stream I/O. This is private staging, not
an uncompressed permanent-output fallback.

At 260 and 516 nodes the fixture uses direct replay. At 1,028 nodes the private
stream is 207,496 bytes / 208,896 allocated bytes, below its deterministic
256 KiB fixture ceiling. Successful replay writes and reads that stream once;
its permanent node Parquet file is byte-for-byte identical to the direct
strategy with the same seven-row bound. Separate tests cover exact byte-limit
acceptance, one-byte-below rejection, schema/full-width values, row order,
row-count authority, cleanup and unchanged source bytes. Reader admission also
covers seven one-row large-string pages, repeated values and batches spanning
several tiny row groups, with rejection immediately below the computed bound.

### Integrated result and regression gates

Implementation source `c16397d2cd7aeb01411f5cbb51c433154d3c3ef9` was measured
with the same prebuilt public fixture after other builds/tests finished.
[`permanent-parquet-1213.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/permanent-parquet-1213.json)
retains actual column-codec/encoding counts, output inventories and process observations.

| Published stage | Baseline Parquet bytes / allocated bytes | Shared policy bytes / allocated bytes |
| --- | ---: | ---: |
| Construction | 353,548 / 389,120 | 353,548 / 389,120 |
| Mutation | 377,487 / 413,696 | 371,901 / 409,600 |
| Compaction | 537,467 / 569,344 | 303,718 / 335,872 |

Every published column uses Zstd (99 construction, 102 mutation and 73
compaction columns). Changed compaction files retain dictionaries-off encoding
and at most 8,192 rows per group. The public fixture enforces logical/allocated
ceilings of 400/448 KiB for construction, 416/480 KiB for mutation and 352/400 KiB
for compaction, in addition to exact values after reopen and portable round trips.

The final process took 12.99 s elapsed, 12.41 s user and 0.83 s system, with
159,492 KiB peak RSS, versus baseline 12.48/11.89/0.84 s and 156,284 KiB. Separate
syscall observations fell from 179,612,114 to 163,149,583 read bytes and from
42,717,623 to 40,187,215 write bytes; both had 3,109 successful fsync calls and
no traced syscall errors. OS filesystem output fell from 90,752 to 85,904
512-byte blocks; input remained 50,640 blocks. Sampled unique-inode workspace
allocation fell from 8,749,056 to 7,798,784 bytes. These single-host observations
include startup, queries, authentication, portable operations and test output;
the candidate additionally inspects pre-compaction inventory and prints file
digests. They are not CPU, RSS or temporary-disk guarantees. The separately
bounded low-memory IPC stream is measured directly, since pathname sampling
cannot see its unlinked file on Unix.

Validation covers all 20 public publishing fixtures; 734 API unit tests; three
public retained-data semantic-composition certification tests; ten compaction
and 16 journal integration tests; and 20 replay-focused unit tests. The API
fixtures inspect published knowledge, epistemic, provenance, vector, projection
and restoration output, including the restoration `created_by` marker. Existing
recovery, cancellation, active-snapshot, authentication and exact retry tests
remain active. Targeted native certification/journal/compaction tests,
workspace Clippy, formatting, fast pre-push and gate-registry checks passed.
The full local storage aggregate passed 1,081 tests with two existing ignores;
one unchanged test hardcodes `/tmp`, where this host's tmpfs fails filesystem
admission. Required native CI remains the merge gate.

## CAS UUID mutation ownership (#1228)

The integrated publishing-contract census reproduced ordinary and qualified
CREATE failures on a constructed CAS parent. Hydration shared the mutable v5
UUID manifest and receipt, but mutation planning correctly required private
control-file ownership. Those controls now use the existing authenticated,
bounded private-copy path. Immutable identity and surrogate runs remain shared;
retained reads accept extra links only while readonly, with unchanged named-file
identity, manifest digest/generation and full-run/per-block authentication.
Private construction ownership guards remain single-link. No encoding changes,
compatibility format or generic writer abstraction are introduced.

Public regressions exercise flat 33-node and sharded 4,097-node exploratory
parents with 129 edges. Nine successive CREATEs, DELETE and another CREATE
preserve prior UUID/surrogate mappings and never reuse the deleted surrogate.
Qualified node/edge creation and property changes retain the constructed parent
and semantic owners. Both paths check exact query values, reopen, export, full
portable verification and clean import. An active pre-mutation stream retains
its exact ordered values; all original CAS inode identities and digests remain
unchanged. Adversarial tests reject writable shared runs, readonly-to-writable
transitions, mutated blocks and extra manifest aliases. Unix replacement fails
retained identity checks; Windows retained handles prevent replacement itself.

Eight subprocess cases cover process exit and returned errors before private
intent, after durable intent, before CURRENT and after CURRENT. A returned error
after durable UUID intent is authenticated and rolled forward before normal
publication; a process exit there leaves the selected parent intact. Tests
assert these distinct outcomes, reopen exact selected data, perform another
mutation and complete a portable round trip. Existing storage tests continue to
cover cancellation and unfinished private artifact cleanup.

The public hydration fixtures cap applicable mutable controls at 2 KiB logical and
8 KiB allocated, all private hydration writes at 192 KiB, and the existing copy
buffer at 64 KiB. Fresh construction has the manifest; the mutation receipt is
created by the first topology mutation. The control-copy unit test exercises
both. Immutable UUID payloads must have the original readonly CAS
inode: zero payload copying or reencoding. The buffer is reused serially across
files; control file size changes copy I/O and disk use, not this buffer size.
These are fixture/component bounds, not a whole-process RSS guarantee. Existing
v4 ordinal private artifacts remain included in total hydration writes; they
are not attributed to this repair. The control-specific unit test checks exact
read/write bytes, calls and file/directory synchronization counts.
The existing 1x/2x/4x lifecycle qualification subtracts these exact authenticated
control lengths before enforcing the ordinal-copy growth policy. On the fixed
node / growing edge axis, decimal counts in control JSON may grow while ordinal
copy bytes remain exactly fixed. The regression still rejects one unaccounted
write byte and refuses absent or oversized control accounting.

Source `ad7a867bc836bf3c7381f3a1f70a71914237b349` and raw observations are in
[`cas-uuid-ownership-1228.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/cas-uuid-ownership-1228.json).

| Constructed nodes / edges | New control bytes / allocated | Shared immutable UUID bytes | All private hydration writes |
|---|---:|---:|---:|
| 33 / 129 | 1,429 / 4,096 | 3,810 | 4,093 |
| 4,097 / 129 | 1,440 / 4,096 | 202,946 | 166,775 |

The complete canonical fixture took 18.12 s elapsed, 15.91 s user and 2.30 s
system, with 153,872 KiB peak RSS. Separate syscall tracing recorded 297,801,224
read bytes, 38,792,187 write bytes and 8,052 successful fsync calls, with no
traced errors. OS filesystem input/output were 39,592/101,216 512-byte blocks.
A separate 1,317-sample scan observed 21,532,672 bytes of unique-inode workspace
allocation (maximum sample interval 24.2 ms). This includes retained generations,
private workspaces and portable artifacts; unlinked files and shorter peaks can
be missed. These whole-fixture observations are not control-copy-only costs or
process admission limits. The baseline fails its first CREATE, so there is no
valid baseline runtime comparison and no performance improvement claim.

Validation passed all 24 public publishing tests, 54 membership and 38
object-store tests, the final writable-transition regression, and all 734 API
unit cases (733 in the aggregate and the exact-control assertion after its
focused update). Workspace Clippy, formatting, fast pre-push and gate-registry
checks passed. Independent review corrected the Windows replacement test;
required exact-head native CI remains the platform/merge authority.

This ownership repair does not make same-name adoption atomic (#1229), define
bound-composition removal (#1230), refresh a facade after compaction (#1231), or
complete the canonical publishing-contract gate (#1221).

### Composition authority removal boundary (#1230)

A workspace generation may not remove its composition while retaining a
`graph/semantic_bindings` participant. This includes an empty binding list:
current-format authentication pins that participant to its composition
fingerprint regardless of whether qualified rows exist. Workspace publication
now returns `GfError::Validation` before participant staging or publication
journals if either retained or candidate bindings lack a composition. Staged
inventory validation independently checks the cross-participant requirement.
No binding or graph data is discarded. Unbound ontology clear remains supported.

Public fixtures construct 33 and 4,097 exploratory nodes with 129 edges, adopt
a disjoint ontology and publish its composition, then attempt clear before and
after constructing two qualified nodes with non-null/null Int64 properties.
Repeated refusal preserves CURRENT, every participant, facade configuration and
ontology state, retained query results, every durable file digest/allocation and
original readonly CAS inode identities. Exact graph and qualified properties
survive reopen, export, full portable verification and clean import. Each
refusal has deterministic zero-new-file, zero-changed-file-byte and
zero-new-allocated-file-byte budgets. Source inspection establishes refusal
before staging; file snapshots alone do not detect transient files or directory
allocation. The operation still performs the existing authentication reads.

Four subprocess cases cover process exit and returned error immediately before
and after CURRENT replacement for eligible unbound clear. Reopen selects the
expected old or cleared generation, exact retry succeeds, unchanged graph
payloads retain their CAS identities, and a subsequent public CREATE survives a
complete portable round trip. Unit tests cover empty candidate bindings,
zero/nonzero binding row counts in staged metadata, and cancellation before
publication. Existing composition certification verifies stale parents and
forged plans without weakening reader authentication.

Source `f1cf815577d07a697ce1ad505aa3fd2cd6db1cb0` and raw observations are in
[`bound-ontology-clear-1230.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/bound-ontology-clear-1230.json).
The full refusal fixture took 9.83 s elapsed, 6.67 s user and 1.77 s system,
with 136,936 KiB peak RSS. Separate syscall tracing recorded 132,373,775 read
bytes, 16,648,242 write bytes and 5,862 successful fsync calls with no traced
errors. OS filesystem input/output were 140,000/46,504 512-byte blocks. These
include construction, composition, file hashing, queries and portable work;
they are not isolated refusal costs or whole-process admission budgets.

A separate 978-sample scan observed 6,479,872 bytes of unique-inode workspace
allocation, with a maximum sample interval of 15.3 ms and 27 vanished-file
races. It includes retained generations, private workspaces and portable
artifacts; unlinked files and shorter peaks can be missed. This is not an exact
temporary-only ceiling. The baseline publishes an unreadable project, so no
valid complete-runtime baseline comparison or performance improvement is
claimed. Compression, dictionary, row-group and streaming policies remain
unchanged. Same-name promotion (#1229), post-compaction facade refresh (#1231)
and the canonical publishing-contract close gate (#1221) remain separate.

## Facade authority after compaction (#1231)

A successful storage compaction previously left the calling facade's private
workspace and generation UUID at the old parent. Its next SET failed, and
updating only the UUID would risk republishing the pre-compaction graph.
Compaction now prepares a fresh private workspace and all authenticated reader
state before installing the selected generation, runtime catalog and semantic
bindings. Rust compaction takes `&mut self`; Python, Node and CLI remain thin
callers. Independent publishers still require reopening a stale facade.

The existing lifecycle admission and writer guards remain authoritative. The
storage entrypoint checks the facade's expected parent before preparing replay.
After an error immediately following CURRENT replacement, the authenticated
manifest's transaction, generation and parent identify the committed operation
even before its journal reaches Published. Normal transaction recovery then
completes the receipt, making an immediate same-facade exact retry idempotent.
Uncommitted errors leave the facade
unchanged. A changed workspace administration contract is refused rather than
silently replacing the facade's ontology configuration.

Bare lazy streams retain their original private workspace. The inner reader
and its identity handles drop before the last workspace owner, including on
Windows where the identity capabilities deny deletion. Refresh drops old cached
UUID membership handles before releasing the old workspace. No recovery epoch
is incremented on a normal rotation, so old streams remain usable.

Public fixtures cover 33 and 4,097 randomly identified nodes, 129 edges, two
logical routes, 1,024-row construction shards, nullable properties and both CAS
and adjacency-backed generation-owned publication. A separate mixed
exploratory/qualified fixture performs same-facade qualified SET and CREATE
after compaction, preserving route schemas and portable results. They exercise node SET and
property removal, full compaction, exact retry, same-handle SET/CREATE/DELETE,
non-reused surrogates, a partially consumed old stream, reopen, exact query,
export, full verify and clean import. Current-format partial compaction remains
an explicit refusal; the two-delta fixture verifies refusal followed by full
compaction. Four subprocess cases distinguish crash recovery from same-handle
continuation after returned errors before/after CURRENT replacement. Existing
exploratory edge-property ownership work remains tracked by #1224.

The CAS refresh reuses immutable payloads and copies existing private controls:
4,093/166,775 bytes for the two sizes, with 38,546/741,133 application read bytes
and 16 fsyncs. Its deterministic fixture ceilings are 192 KiB writes, 1 MiB
reads, eight copied files and 16 fsyncs. The adjacency-backed path has actual
generation-owned payloads and retains the existing streaming private-copy rule:
59,655/790,203 writes, 59,934/790,482 reads and 74/96 fsyncs. Its separate ceilings
are 1 MiB writes, 2 MiB reads, 64 copied files and 128 fsyncs. These ownership
costs are not compression exceptions. Every inspected permanent Parquet column
remains Zstd after compaction and subsequent mutation.

Both paths cap fixture staged output and later Parquet payload at 1 MiB,
reported logical compaction state at 4 KiB and reported spill at zero. The state
report is not total process memory: it does not substitute for reader/native
codec accounting or observed RSS. Existing bounded hydration and replay buffer
policies are unchanged. Live snapshots can retain old private controls until
their consumers release them; filesystem sampling must count overlapping
owners and deduplicate shared immutable inodes.

Source `269fa1dcb74db73555d0a79975c56b099dd34cb9` and raw observations are in
[`facade-compaction-authority-1231.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/facade-compaction-authority-1231.json).
A frozen test executable ran `facade_compaction_ --nocapture --test-threads=1`
for each separate observation. Untraced elapsed/user/system times were
63.58/60.11/6.51 seconds and peak RSS was 160,248 KiB. Syscall tracing recorded
697,969,055 successful read bytes, 126,544,483 successful write bytes and
19,952 fsync calls; six `read` EAGAIN results remain explicit in the raw census.
OS filesystem input/output were 140,976/306,752 512-byte blocks. These figures
include construction, queries, authentication, fault subprocesses and portable
operations, not only the refresh.

The 4,819-sample scan observed 16,953,344 bytes of unique-inode allocation and
14,558,966 path-logical bytes, with a maximum 23.1 ms interval and 74 vanished
file races. Directory allocation, unlinked files and shorter-lived peaks are
not established by this scan. The baseline fails the first post-compaction
mutation, so there is no valid complete baseline runtime comparison or claimed
speed improvement. Earlier diagnostic runs were excluded after adding immediate
post-error retry coverage and fixing the measurement harness to retain a stable
executable for its child processes. Required CI additionally runs the native
Windows/macOS lifetime regression; #1221 retains the wider publication close gate.

### Composite edge property ownership (#1224)

The current production writers intentionally have different exploratory property
owners: construction uses `_exploratory`, while ordinary CREATE uses the logical
relationship name. Qualified topology carries its authenticated semantic route.
The composite publisher resolves each requested existing edge against its logical
or qualified route and `_exploratory`, intersected with admitted property schemas.
It groups target UUIDs by candidate and reads each selected route once. It retains
row presence even when the newest row is tombstoned or has no live properties;
multiple candidate owners refuse before publication. Edges with no property-row
authority and same-request creations retain ordinary writer ownership. Public
unnamed CREATE is rejected by binding and is outside this publishing inventory.
Both canonical staging and GFDR use the resolved owner map. This changes no
compression, dictionary, row-group, streaming or durability defaults.

The targeted reader's existing full authentication, UUID ordering, schema and
tombstone-value checks remain in place. Presence is derived from its unresolved
UUID set; existing live snapshot and replay readers retain their result semantics
and do not allocate an additional presence set. Probe routes execute serially and
drop decoded values between routes. Candidate names are retained once, and the
resolved map borrows those names until installing the existing owner map. There
are at most two candidate memberships and one resolved entry per requested edge;
the existing 100,000-entry transaction cap still applies. These container counts
are not allocator-byte or RSS estimates. The existing per-route 64 MiB decoder
admission does not include all transaction identity containers.

The added read cost is proportional to authenticated fragments in selected routes,
not all property routes. Validation currently decodes values to check malformed
tombstones, followed by selected target decoding; this repair does not claim a
UUID-only scan. Optimistic baseline capture retains its existing per-field reads.
The existing composite validation topology scan and identity sets also remain;
the complete transaction is not request-sized. Probe counters report cumulative
read/authentication/snapshot work and serial decoder peaks separately from route
and identity counts. Full-fixture CPU, I/O, RSS and overlapping disk observations
must include those other costs.

Removing the last string value in one route also exposed a query union error:
the first route's Null type could mask another route's Utf8 type. Fixed and
variable traversal now retain the first concrete union type and treat Null-only
route contributions as nulls. All-Null values remain null; incompatible concrete
types still fail. Returned relationship structs omit a property once no live
owner advertises it; explicit property selection yields Arrow logical nulls.

Regression fixtures combine public construction, ordinary CREATE with and without
properties, composite SET/removal, exact fixed/variable Arrow query results,
compaction, retained streams, reopen, export/full verification, clean import,
subsequent mutation, exact retry and a second reopen.
The fixtures use 33/4,097 original nodes, 129 constructed edges and two newly
created edges. Published Parquet is capped at 1 MiB logical and 2 MiB allocated;
compaction output is capped at 1 MiB, reported logical state at 16 KiB and reported
spill at zero. The logical-state report is not total memory. All inspected
permanent columns must retain the shared Zstd policy.

A separate deterministic ownership probe checks 1/16/129 targets, two selected
routes and 33/4,097 unrelated property rows. Its two-fragment ceilings are 64 KiB
reads, 16 KiB authentication/snapshot writes and 32 KiB decoded row state. The
same selected payloads must have identical counters despite unrelated growth.
An eight-fragment case caps total reads at 256 KiB, authentication/snapshot writes
at 64 KiB, peak snapshot size at 16 KiB and decoded row state at 32 KiB. This
explicitly admits increasing work when fragments are added within a selected
route. Authenticated tombstone corruption and ambiguous ownership fail closed.

Source `d30ac7553a6825246333d7f815d6b8fa680b5914` and observations are in
[`composite-edge-property-ownership-1224.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/composite-edge-property-ownership-1224.json).
The two-fragment probes read 16,231/18,153 bytes for 1/16–129 targets, with
4,164 authentication/snapshot bytes, 401/481 read calls and a 2,104-byte peak
snapshot. Eight fragments required 58,796 read bytes, 15,747 authentication/
snapshot bytes and 1,378 read calls; peak snapshot size stayed 2,104 bytes.
Both unrelated-route cardinalities have identical counters. The decoder reports
408 peak row-state bytes and 2,257 page-reservation bytes in these small fixtures;
these are deliberately not described as complete process memory.

The frozen public lifecycle test ran separately for runtime, syscall tracing and
filesystem sampling. Untraced elapsed/user/system times were 14.46/14.36/1.62
seconds, with 156,492 KiB peak RSS. The traced run recorded 232,819,358 read bytes,
42,417,574 write bytes and 5,942 fsync calls, with no failed traced calls.
Successful `copy_file_range` transfers are included in both read and write totals.
OS filesystem input/output counters were 32,608/99,408 512-byte blocks.
These whole-fixture costs include construction, authentication, queries, retained
generations, mutation, compaction and portable work, rather than just the probe.

The 1,324-sample filesystem observation found a 10,649,600-byte unique-inode
allocation peak and 9,048,977 path-logical bytes, with a maximum 19.8 ms sample
interval and 28 vanished-file races. This scan cannot prove peaks of unlinked
or shorter-lived files or directory allocations. The baseline fails the required
value assertion, so no complete baseline runtime comparison or speed improvement
is claimed. An earlier successful measurement preceding the subsequent-import
mutation assertion was superseded by this final workload.

## Atomic ontology promotion (#1229)

Same-name ontology adoption now stages labels, relationship routes, property
ownership and identity receipts alongside the ontology/composition/configuration
participants. Authenticated property, ordinal and adjacency readers are prepared
before CURRENT changes. Promotion runs on a private authenticated workspace;
ordinary reopen does not run its property/relationship moves. Changed files use
the shared permanent Parquet policy, preserving the existing dictionary and
row-group settings. Unchanged immutable objects remain shared.

Advisory named relationships use per-name topology/property routes, including
names absent from the ontology. Tagged unknown node labels remain runtime
identities. Old shared exploratory property occurrences are retired only for
UUIDs actually transferred into new destination fragments; ambiguous destination
ownership is refused. Topology remapping/splitting batches and property-transfer target sets contain
at most 4,096 rows. Property probes retain their existing authenticated decode
limits. These limits are not a whole-process memory bound.

Retries identify the authored request rather than regenerated physical files.
An interrupted pre-CURRENT attempt recovers without changing the prior facade;
a selected candidate is rehydrated from its authenticated generation after a
post-CURRENT error. A stale handle cannot report successful retry while retaining
old readers. Replaying an operation after a subsequent mutation does not rewind
CURRENT. Replacement ontologies that reorder or remove existing numeric entity
or relationship identities are refused before publication. This preserves the
current representation without adding migration or compatibility machinery.

The tests exercise 33/4,097 nodes, 129/4,097 edges, two/four mixed routes, nullable
integer/string properties, Advisory and Strict adoption, exact UUID/endpoints,
active streams, repeat adoption, ordinary CREATE, reopen, export, full package
verification, clean import and subsequent ordinary/composite SET/REMOVE. A
storage test separately seeds node IDs near `u64::MAX` and edge IDs above
`u32::MAX`, proving exact promotion, authenticated membership and subsequent
allocation. Unlabelled node-property reads in ontology mode remain the existing
lowerer's unsupported multi-table-union case; the promotion oracle uses the
correctly labelled public queries required by #1229.

[Source-bound resource evidence](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/ontology-promotion-1229.json)
records measured implementation `b7197fdb`, the frozen executable digest, source
hashes, complete Parquet inventories,
control-file inventories, CPU/RSS, selected syscall I/O and allocation sampling.
The pre-repair baseline fails its first post-adoption query with unauthenticated
ordinal authority. It is not a complete comparative performance baseline, and
this correctness repair claims no speed or storage improvement from it. The
subsequent conflicting-retry error-code correction affects a refusal branch
outside this measured successful workload and has its own regression.

| Mixed fixture | Before Parquet bytes | After Parquet bytes | Changed Parquet bytes | Changed non-Parquet graph bytes |
| --- | ---: | ---: | ---: | ---: |
| 33 nodes / 129 edges / 2 routes | 23,720 | 35,823 | 28,616 | 7,591 |
| 4,097 nodes / 4,097 edges / 4 routes | 565,549 | 684,810 | 572,555 | 274,504 |

Promotion creates per-route framing and source tombstone/control records. Its
identity receipt refresh remains a correctness cost. Repeat adoption on these
mixed graphs reencodes no Parquet, and the existing disjoint metadata-only
fixture retains all 18 immutable files (20,842 bytes) with zero payload
reencoding. The tests retain exact old object identity/content and enforce
representation-derived payload/allocation/control ceilings. These budgets do
not cap the number of retained historical generations.

The frozen mixed-route executable completes both full lifecycle fixtures in
47.42 seconds: 42.21 user / 2.42 system CPU seconds and 140,664 KiB maximum RSS.
Linux reports 91,752 input and 173,312 output filesystem blocks (512 bytes each).
A separate trace observes 476,600,039 bytes returned by `read`/`pread64` and
65,772,431 by `write`/`pwrite64`, with 7,083 successful `fsync` calls. These include
metadata and repeated authentication; they are not unique payload bytes and
exclude untraced kernel-copy/vectored I/O.

A separate 5 ms allocation observer sees a 13,410,304-byte peak, deduplicated by
device/inode across all retained generations, private workspaces and portable
artifacts under one TMPDIR. Its longest observed interval is 125.3 ms; brief and
unlinked-open allocations can be missed. This is a sampled simultaneous owner
peak, not a hard temporary-space bound. Do not add it to the overlapping
permanent-object inventory. Runs used warm caches and could overlap validation;
no comparative timing claim follows from these observations.

Reproduce on an admitted native filesystem, with an isolated Cargo target:

```sh
cargo test -p graphforge-api --test permanent_storage_budgets --no-run
# Copy the reported executable before tracing or subprocess measurements.
cp /path/to/reported/executable /path/to/frozen-promotion-tests
TMPDIR=/path/on/native-root /usr/bin/time -v /path/to/frozen-promotion-tests \
  ontology_promotion_preserves_mixed_routes_and_reencoding_scope \
  --exact --nocapture --test-threads=1
cargo test -p graphforge-api --test ontology_adoption_retry
cargo test -p graphforge-storage --lib reader_preparation_failure
```


### Named traversal ownership follow-up (#1224)

Named fixed and variable traversals now discover both the logical relationship
property route and the authenticated `_exploratory` construction route. Ordinary
and constructed edges of the same relation retain their separate current owners.
Provider hydration reads requested values and tombstone-inclusive owner presence
in one authenticated target read per candidate. Multiple owners refuse as
`GF_PROJECT_CORRUPT`; tombstones never revive values. Unrelated named routes are
not added to the candidate set. Already-bound traversal coverage exercises
provider hydration followed by bound-edge constraints; the relational join is a
differential-testing reference path, not the normal project execution path.

Target batches use the existing canonical property encoder, preserving tagged
scalars, temporal components and schema metadata. Null-only and empty selections
have explicit Arrow handling. Direct tests cover those cases, tagged Null/Int/Str,
negative timestamps and signed durations, while incompatible concrete owner types
still refuse. Exact named queries and nullable filters extend the existing
33/4,097-node public lifecycle through compaction, reopen, portable full
verification/import, subsequent mutation and retry.

The combined-reader test requires identical work counters to the existing single
snapshot/presence read. Existing N/2N/4N targeted tests retain one result and at most
two decoded rows while checking exact authentication and read accounting. These
are decoder and selected-work budgets, not a complete query memory bound. Target
snapshots, tombstone presence sets, projected value clones and Arrow output can
overlap; the decoder's logical peak excludes these retained owners. Projection
avoids cloning unrequested fields, but selected snapshots still contain their
full property maps. Native process measurements must include that overlap.


The named-reader review exposed quadratic memory-charge computation in the
existing target decoder: each two-row batch serialized all retained property
maps twice even when replay admission ignored that charge. Retained bytes are
now accumulated once per accepted live UUID across fragments, with checked
overflow and unchanged admission. A test-only independent sum verifies the
counter. The N/2N/4N test now selects both one UUID and all 128/256/512 UUIDs;
serialization calls must stay within `3 * stored_rows + 2 * targets`,
including the test-only final audit. This deterministic CPU-work ceiling rejects
the previous quadratic computation without timing thresholds.


A frozen, unchanged common wildcard fixture (66 nodes, 4,097 edges, two routes,
construction windows and portable round trip) completed on all three sources.
Merged-main control `c481cc15` took 4.15 seconds elapsed / 3.11 seconds user CPU;
the unmerged repeated-charge implementation `a55ed14d` took 83.91 / 82.89;
linear accounting `260445ce` took 3.96 / 2.94. Peak RSS was respectively
137,996 / 138,984 / 140,584 KiB. These are single serial observations with
uncontrolled cache state, not statistical evidence of a speedup over main.
They quantify removal of the introduced quadratic cost. The named-query
correctness failure on main remains separate and supplies no valid full named
lifecycle timing baseline.


The complete named-query lifecycle was measured separately with frozen source
`260445ce`: elapsed/user/system time 36.30/47.89/2.60 seconds, peak RSS 158,604 KiB,
and OS input/output 32,608/300,952 512-byte blocks. A separate traced run recorded
481,987,200 read bytes and 140,358,591 write bytes, including successful
`copy_file_range` in both totals, with 6,212 fsync calls and no traced errors.
These totals include the additional exact named queries throughout the lifecycle;
they are not comparable to the earlier wildcard-only lifecycle timing.

A third run sampled 10,899,456 peak allocated bytes after deduplicating shared
inodes across retained/project/private/portable files. Its maximum observed
sampling interval was 20.13 ms; unlinked open files, directory allocation and
shorter-lived peaks can be missed. This is neither a temporary-only total nor a
hard admission bound. Full provenance, process/native observations, decoder
budgets and limitations are in
[`named-edge-property-ownership-1224.json`](https://github.com/CurateLabs/graphforge/blob/29a7b34ebe441a85ffb9274164d58aaeeb68dc8a/docs/development/evidence/named-edge-property-ownership-1224.json).

Final validation passed all 41 frozen public publishing tests, all 24
property-overlay unit tests, ten compaction integration tests, workspace clippy,
formatting, fast checks and gate registry validation. An earlier broad run passed
737 API unit tests but its integration process was invalidated by concurrent
executable replacement; it reported subprocess failures and was later interrupted
at the superseded quadratic large fixture. That integration run is not green
and contributes no performance evidence. All recovery cases passed in the final
immutable executable run.

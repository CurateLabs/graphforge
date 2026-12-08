---
title: "ADR 0058: Initial builds run on a bulk builder derived from the published generation"
adr: "0058"
status: "Accepted"
date: "2026-10-07"
superseded_by: null
revisit_when: "A published artifact stops being a projection of the three ranked inputs, appends adopt the builder as a delta build and merge, or a build on an adequate budget cannot hold its node tables once out-of-core node identities (#1929) have landed"
---

# ADR 0058: Initial builds run on a bulk builder derived from the published generation

**Status:** Accepted

**Implementation:** epic #1881. Merged: #1883 (the builder), #1900 (edge and
adjacency scratch), #1916 (property scratch), #1898 (sources read in place),
#1899 (direct-to-CAS writes), #1901 (chunk-API initial builds), #1902 (no UUID
membership index) and #1928 (no allocated-block comparison of unsynced encoded
artifacts), #1929 (out-of-core node tables), #1918 (bounded source decoding,
#1956), #1938 (parallel scratch passes, #1960) and #1964 (the staged
initial-build machinery deleted). Pending: the integrated acceptance audit and
ladder. The epic's throughput close gate is #1387.

**Related:**
- ADR 0013 (project generation protocol; the `CURRENT` swap is unchanged)
- ADR 0038 (determinism at the publication boundary; property 1 is amended below)
- ADR 0046 (construction keeps its own sorting and partitioning)
- ADR 0047 (one construction CPU budget)
- ADR 0056 (shaping stays serial within stages; this record removes shaping for initial builds instead, and appends keep it)
- ADR 0057 (superseded: the staged node-index endpoint resolution was deleted with the staged initial-build path; the builder uses its own index)
- #1387 (ingest floor), #1881 (epic)

## Context

An initial import stages every row, shapes it by routing it through range
partitions, sorts it, resolves endpoints, and only then encodes the published
generation. At Graph500 S22 the published project is 55 B/edge, while
construction writes about 600 B/edge of intermediates, performs about 270,000
fsyncs, and runs at 1.1–1.25 effective cores on a 16-thread host (#1881,
measured). Each removal measured under #1387 stayed below its 10% adoption gate
because the cost is spread over every stage (ADR 0056).

For an initial build the published artifacts are projections of three things:

1. the node UUIDs in sorted order, where `node_id` is a node's rank;
2. the edge UUIDs in sorted order, where `edge_id` is an edge's rank;
3. `(src_id, dst_id)` per edge.

Nodes Parquet, the ordinal v4 blocks, the node surrogates, the edge tables, the
runtime catalog, and both CSR directions all follow from them. The stages
between the input and those three arrays exist to compute them out of core.

## Decision

An initial build computes the three arrays once, in memory, with dense `u32`
ids, and emits every canonical artifact from them. It produces exactly the
artifact inventory the staged encoder produces, so the publisher cannot tell
the builds apart.

### Passes

0. **Plan.** Row counts and tasks come from the source footers. The plan
   decides, from the sources' columns, whether a kind carries properties.
1. **Nodes.** Row groups decode in parallel. Each batch passes the same intake
   normalization an append gets. The builder checks sortedness (sorted input
   skips the sort), sorts otherwise, rejects duplicates, and ranks.
2. **Edges.** Row groups decode in parallel. Endpoints resolve through an
   open-addressing index from node UUID to rank (a refinement of ADR 0057's
   index). Edges sort and rank the same way. A missing endpoint, an endpoint
   that names an edge, an edge UUID that equals a node UUID, and a repeated edge
   UUID are refused.
3. **Emit.** Catalog, node and edge Parquet windows, property overlays, the
   v4 ordinal artifacts and the adjacency CSR are built from the ranked arrays.
   No UUID membership index is emitted (#1902): a later append asks the
   published Parquet instead. Windows and CSR shards are independent once
   ranks exist and encode in parallel. Each entry of a CSR direction is
   `key << 32 | edge_id`; sorting those orders every node's list by `edge_id`.
   Shard boundaries follow the streamed writer's rule, so shard bytes match.
4. **Publish.** The existing publication path installs the artifacts into the
   CAS and swaps `CURRENT` (ADR 0013). It is unchanged.

Published bytes are hashed (SHA-256 and XXH64) from the bytes about to be
written. Intermediates are never synced or hashed. Routing is explicit and
decided at plan time: property-bearing and typed-ontology input take the same
passes, through the staged encoder's own per-batch property and ownership
functions.

### Scope

- The builder serves `import-session` initial builds (Parquet and Arrow IPC
  sources) and initial builds made through the chunk API
  (`GraphConstructionSession::append_*`, see *Chunk-API initial builds*).
  Appends keep the staged path.
- An initial build whose estimated peak memory fits the plan-time budget keeps
  everything resident. One that does not runs the same passes through scratch
  files (below), bounding normalized builder workspace within its reservation.
  The registered-source decoding and normalization boundary is described below
  (#1918). The budget is
  three fifths of the process's cgroup-aware memory headroom, or the bytes in
  `GF_BULK_BUILD_MEMORY_BUDGET_BYTES`. The headroom is the smaller of
  `MemAvailable` and, at every cgroup level from the process's own (found
  from `/proc/self/cgroup`) to the root, on v2 and on the v1 `memory`
  controller, the level's limit minus its usage that is not reclaimable page
  cache; with nothing readable the budget is a fixed 4 GiB. A v2 level's limit
  is the smaller of `memory.max` and `memory.high` (`max` in either means none
  from that file), because above `memory.high` the kernel throttles the process
  into direct reclaim, so a resident build planned past it stalls instead of
  taking the scratch-file route (#2368); v1 has no such threshold and uses
  `memory.limit_in_bytes`. Usage includes the
  page cache charged to the level, so without that correction the budget
  shrank with whatever the host had cached (#2360). Reclaimable cache is the
  per-cgroup analogue of `MemAvailable`'s page-cache term, read from the
  level's hierarchical `memory.stat`: both file LRU lists (`active_file` and
  `inactive_file`, v1 `total_*`) less dirty, writeback and mapped pages.
  Both lists, because the active/inactive split is an ageing heuristic (with
  the multi-generational LRU, just the youngest generations) and a warm cache
  is nearly all active, so `inactive_file` alone leaves a cache-filled cgroup
  without headroom. Not all of `file`, because it includes shmem, which only
  swap can reclaim, and the subtracted pages need I/O or would fault straight
  back in. A missing or partial `memory.stat` reclaims nothing. The budget is a
  function of those readings alone. Routing is a function of the footers and
  the budget, never of the data, and the bytes are the same on every route.
- The staged path remains for appends only. When the identity tables, labels,
  endpoint index and degree arrays (a conservative 56 bytes per node alongside
  the fixed workspace) do not fit, node identities, endpoint resolution,
  degrees and CSR key ranges use bounded node-UUID range partitions on scratch.
- No plan sends an initial build to the staged path, and the code that only
  that path used is deleted (#1964): the staged route reasons, the chunk-spool
  replay, the staged node index (ADR 0057) and its budget, the staged adjacency
  publication, the format-2 copied-source import sessions and the persisted
  build route. The maintainer's 2026-10-09 decision removed compatibility for
  staged initial-build sessions from unreleased 0.6.0-dev builds: a session
  with parent generation zero that holds staged chunks is refused with an
  instruction to restart its import. The facade refuses
  `begin_staged_graph_construction` on an empty project with a validation
  error; the storage-level engine still stages on an empty project, which its
  tests use. The staged-versus-bulk test oracle is retired. Bulk correctness is
  established by reading each generation back against its input, byte identity
  across resident, scratch and node-scratch routes, forced worker counts, kill
  and rerun, and exact node and edge counts.
- The route is a function of durable state, never of free memory: a session
  whose parent generation has no topology is an initial build and runs the
  bulk builder; any other session is an append and stages. No route is stored.
  A refused, cancelled or killed bulk attempt therefore cannot be re-routed by
  a change in free memory, and a retry is the same build. Whether the bulk
  route then runs in memory or on scratch is decided again on each attempt from
  the live budget; either produces the same bytes. Since #1929 the node tables
  belong to that scratch workspace instead of being a residency requirement: a
  budget that can no longer hold the bulk route's minimum scratch workspace
  returns a resource-limit refusal before loading data, and the build can retry
  when the budget is sufficient.

## Maintainer decisions (2026-10-07, epic #1881)

1. **Initial builds restart instead of resuming.** A crash, cancellation or
   error discards the build's scratch and the next `validate` reruns from the
   sources; objects already installed are content-addressed and skipped. This
   amends ADR 0038 property 1 for initial builds (below). Publication
   atomicity and the preservation of the prior `CURRENT` are unchanged.
   Implemented by #1883.
2. **Registered sources are read in place.** `register-parquet` no longer
   copies and fsyncs the whole source. It records the file's canonical path,
   native identity, size, modification time and footer. Every read
   re-establishes that pin, and the whole-file SHA-256 is folded from the bytes
   the build's own read pass decodes, so a source that is deleted, replaced,
   resized or touched is refused. The pin is the change detector and the digest
   is provenance: a rewrite that preserves the whole pin is not detected.
   Sessions that copied sources under an earlier version still resume, validate
   and append. Implemented by #1898.
3. **Each published object is written once, with one file barrier.** The
   encoded file is hashed while it is written, and its producer syncs it, once,
   before the checkpoint that pins the inventory and so lists it in the encoded
   ledger (the bulk installer seals each object it writes, in parallel). It is
   then linked into the content-addressed store; it is not copied or read back
   at install, and linking an object whose authenticated inventory records the
   producer-seal protocol (`seal_protocol`, part of the digest that pins the
   inventory) runs no second file barrier; the install counts a producer-sealed
   install. An inventory an earlier binary wrote carries no record and is sealed
   at install, as are objects the ledger does not list, the copy where the
   filesystem cannot link, and Windows. Exact length and XXH64 are checked on
   first read (ADR 0049). Implemented by #1899 and #1965.
4. **Initial builds only.** Appends keep the staged path. The builder does not
   read a parent generation, and the CSR is still published only by initial
   builds. Appends can adopt the builder later as a delta build followed by a
   merge, which this record does not decide.
5. **The UUID membership index is no longer produced or read.** It duplicated
   the UUID columns of the published Parquet at 17-25 B per edge. Append
   validation probes the published Parquet with page-index pruning. Under the
   pre-v1 policy the format changed in place: projects that still carry the
   files open, export and verify them as ordinary entries and never read them.
   Implemented by #1902 (see [UUID identity authority](../book/architecture/uuid-membership-index.md)).

## Pending work

No code slice of #1881 is pending. The integrated acceptance audit and the
ladder remain.

The throughput floor (1,000,000 edges/s at every ladder rung) and the
multicore criterion are gated by the integrated ladder under #1881 and #1387.
This record claims neither.

## Scratch route

When the estimate exceeds the budget:

- Pass 2 decodes the edges once, resolves endpoints through the node index and
  scatters a 28-byte record (UUID, source rank, target rank, relation id) into
  edge-UUID range partitions. Exact, non-null Parquet row-group bounds feed a
  histogram over the stated UUID span; otherwise boundaries come from a sample
  of up to 64 evenly spread tasks. These are initial estimates. The scatter
  also observes each partition’s actual UUID bounds. An oversized partition
  streams once into radix children at the first byte where its observed bounds
  differ, skipping any shared prefix. Oversized children repeat that step;
  leaves appear in UUID order and each fits its worker’s reservation. Equal
  bounds on an oversized range prove a duplicate identity. The source is never
  reread for refinement, and a chain has at most sixteen radix steps.
  Consecutive small child ranges coalesce through one streaming output, so
  bookkeeping follows the number of bounded partitions rather than the radix
  fanout. Already-fitting initial ranges keep their original scratch files.
- Pass 3 builds the partitions concurrently (#1938): partitions are claimed in
  order and admitted by a memory gate from their workspace reservations, so as
  many run at once as the derived worker count and the budget allow. Sorting a partition
  ranks its edges (the first `edge_id` is the number of earlier edges plus
  one). It checks identities, writes its canonical edge files, and scatters
  its adjacency entries once into node-range partitions bounded by exact node degrees. A node larger than a
  partition spans consecutive partitions split by its increasing edge occurrence ordinal, so a hub
  cannot force all of its adjacency into one resident partition.
  Canonical edge files cover fixed windows of `edge_id`s that can straddle two
  partitions; the rows after a partition's last whole window carry to the next,
  one partition at a time.
- The adjacency pass sorts each node-range partition in order and feeds the
  union into one canonical shard carry. Covering relation groups encode from
  that same carry, one encoder at a time. Other relation entries append to
  ordered CRC-protected scratch spools through one capped block buffer. After
  the union finishes, one relation spool at a time reuses the same carry and
  encoder. The published greedy shard cuts are unchanged; unfinished shards
  no longer retain edge-bearing memory for every relation simultaneously.
- Scratch has no fsync and no SHA-256. Every block carries a CRC32C that the
  reader checks. The base scatter writes and reads each record once. Adaptive
  edge refinement adds one write/read of the affected records per radix level.
  Each usable non-covering relation adds one sequential write/read of its CSR
  entries (at most another 32 bytes per edge across both directions, plus block
  headers). Every successful written block is consumed once; the report names
  refinement and spool bytes separately. Scratch is deleted on completion,
  on error, and when a session is opened for recovery, and a rerun starts from
  the sources.
- Partition count and the partitions in flight come from the budget. A memory
  gate grants reservations in partition order, so the bytes in flight never
  exceed the gate and a waiting partition is not starved. The fixed footprint
  reserves 192 MiB for runtime/allocator overhead, 256 MiB for one bounded
  canonical CSR carry and Arrow IPC encoder, and a reusable minimum 64 MiB
  decoding/scatter/sort working set. The remaining budget expands that working
  set; the planner does not invent headroom after exhausting the budget.
  The partitions in flight are also the threads that run every scratch pass.
  A property-bearing build charges an additional 128 MiB per worker after the
  first, based on measured allocator/runtime growth. The remaining working set
  assigns three eighths to the shared property-retention pool and three eighths
  to decode. The planner selects the largest worker count, up to available
  lanes, for which each worker can still hold an 8 MiB property run (#1938).
  Before #1938, property-bearing input ran on one worker.
  Relation metadata and published artifact inventories remain proportional to
  the number of output groups and files; edge-bearing CSR workspace is fixed.

- Node and edge counts are limited to 2^32 - 2 by the dense ids. A larger input
  is refused with a resource-limit error.

## Bounded property scratch

Property-bearing kinds on the scratch route keep no decoded source batches.
Every admitted batch, including a bare schema in a property-bearing kind, enters
an exact-schema group identified by the existing normalized schema digest.
Sorted Arrow IPC runs preserve full UUID order, field order, field metadata,
values and nulls. An edge's scratch rows leave out its endpoints, which the
edge records already carry (#1938). Physical transport frames have a small
target size, with one admitted wide row allowed its own frame. Scratch frames
have length bounds and CRC32C, without hashing or fsync.

Each worker retains the batches of its current task, per schema group, until
a run's worth of bytes is held, then sorts them once and writes one run. The
retained bytes of all workers draw on one gate sized from the budget, so
concurrent intake cannot exceed it. Reduction continues until both the run
count is within the derived fan-in and the complete selected frame set fits one
strict merge reservation. This can require reducing a group below nominal
fan-in when wide frames make its whole-job reservation too large. Each level
merges only the smallest admitted runs needed to satisfy those limits. The
runs that remain merge into identity-range segments, one task per range; the
segments in range order are the sorted group. Input bytes are written once as
a run and once as a final segment, plus any reduction rewrites required by
fan-in or the shared byte budget. (#1920's two-way tree rewrote every row once
per level: 20.4 GB of property scratch for the 1.19 GB SNB BI SF1 input, #1938.)
Run size, fan-in and frame size are derived from the budget and the
concurrency, and the receipt reports them with retained and merge-reservation
peaks.

Catalog observation streams groups in digest order and rows in UUID order,
using the same per-row interning operations as the resident route. A group
whose schema has no property columns keeps no rows: it writes no overlay, and
the catalog needs only each owner's first appearance in identity order and its
row count, which `intern_*_observed_at` records exactly as that many single
observations would (#1938). Overlay
encoding preserves the existing logical `max_batch_rows` windows. A disposable
window spool records payload while a compact owner/active-field inventory finds
all non-null fields for each owner across that whole window. A second scan
projects into owner/route spools. Those spools stream in owner/route order through
the shared 4 MiB greedy fragment splitter and existing Parquet encoder. Physical
frame boundaries therefore cannot affect published cuts or ordinals. Selected
pieces are copied using Arrow take before being retained; slices never serve as
memory-accounting boundaries. A binary accumulator limits retained batch headers
and concatenation copies while assembling one canonical fragment.

The property workspace includes admitted canonical Arrow buffers, two decoded merge frames,
IPC payloads, selection/concatenation transients and one canonical fragment and
encoder. It reuses the CSR workspace between stages, rather than reserving both
at once. Transport admission is based on actual retained Arrow array memory, including
nested children and dictionary buffers, rather than compressed source bytes or
logical fragment charge. A budget below the fixed workspace is refused before
decoding. Property scratch reads and writes are reported separately; catalog,
window and projected-row scans all count. Cancellation and recovery discard this
transport using the same restart policy as edge and CSR scratch.

Registered-source decoding precedes this transport. Parquet dictionary/page
expansion and the normalizer's row maps need their own bounded physical batching
and admission (#1918, implemented by #1956); normalized-row transport alone does
not bound every source decoder. Available IPC footer/body expansion and schema
metadata reservations are checked before creating eager source readers. Property
traffic and fixed reservations remain distinct from measured process RSS.

**Alternatives.** Reusing the staged range partitioner would retain partition
writers, SHA receipts and fsyncs and would inherit its sorted-chunk and skew
constraints. Re-reading registered sources for each window would amplify input
I/O with graph size. Arrow row conversion is not an exact transport: hidden
children of null lists or temporal structs can affect the existing fragment
charge. IPC preserves those children. This is an internal reversible storage
choice; no public API or published format changes.

## Restart instead of resume (amends ADR 0038 property 1)

ADR 0038 property 1 said a resumed run produces the same graph as an
uninterrupted one. For an initial build the builder stages nothing, so there is
nothing to resume. A crash, cancellation or error discards the build's scratch,
and the next `validate` reruns from the registered sources. Property 1 becomes:
*a rerun after a crash produces the same graph as an uninterrupted run.* The
rerun reuses nothing from the interrupted attempt except encoded objects that
the checkpoint already pins. Properties 2 and 3 are unchanged, and publication
atomicity and the preservation of the prior `CURRENT` are untouched. A session
whose earlier binary began staging, or whose project already has a generation,
keeps the staged path and its resume semantics.

## Consequences

**Enables.** Complete ingest scales with the number of cores instead of with the
serial shaping spine. The CPU the staged path spends on routing, sorting and
spill file lifecycle is removed from initial builds.

**Costs.**
- Memory: every task decodes straight into its slice of the final columns, so
  the resident columns are the 28 bytes per edge the ranked graph needs (UUID,
  two endpoint ranks, relation id), and only one CSR direction's 8-byte entries
  are resident at a time. Measured peak RSS fits `671 MB + 24.2 B/edge + 72.8
  B/node` for property-free input (Graph500 S18-S24 and two S22 node sets with
  fewer edges; worst measured/fitted ratio 1.14): S22 peaks at 2.3 GiB and S24
  at 7.8 GiB. The planner uses `768 MiB + 26 B/edge + 76 B/node` plus a 25%
  margin, so S22 plans for 3.6 GB, S24 for 11.3 GB, S25 for 21.6 GB and S26 for
  42.3 GB. The resident route retains a property-bearing kind's decoded batches and two
  copies of them: six times their uncompressed footer bytes, measured at 5.5.
  The scratch route replaces those retained payloads with bounded property runs. A source
  whose UUIDs arrive unsorted also needs an order array and one gathered
  column at a time (about 20 B/edge more) while it sorts.
- The session checkpoint records an empty shape for a builder session. The
  inventory's `shape_*` digests therefore differ from those of a staged
  session; they are session authority, not published bytes.
- Published artifacts are byte-identical on every route (resident, scratch and
  node-table scratch) for the same input and session clock, with one exception:
  `ordinal-v4-receipt.json` carries a random rebuild nonce (named by ADR 0038).

### Chunk-API initial builds (#1901)

The chunk API promises that an accepted chunk survives a crash and resumes
(`accepted_chunks` is "durably accepted", `resume_graph_construction` reopens,
an exact replay by chunk id is idempotent, and the crash matrix kills the
append at every boundary). The builder keeps that promise by spooling, not by
staging:

- On an empty project the facade's `begin_graph_construction` asks for the
  spool; the first `append` records the route in the checkpoint. Each accepted
  chunk is one Arrow IPC file: written to a temporary name, synced, renamed to
  its sequence name, and the directory synced. Its footer carries the chunk id,
  kind, sequence, row count and digests, so the file is its own receipt: no
  receipt journal, chunk key or checkpoint is rewritten per chunk. Opening the
  session scans the spool and rebuilds the accepted chunks from those footers;
  a temporary file was never acknowledged and is removed.
- Every chunk-time refusal (identifier, schema, window, ordering, in-chunk
  duplicate, conflicting replay) fires at the same `append` call, with the same
  message, as on the staged append path. Refusals that need global knowledge
  fire at seal.
- At seal the spooled chunks are the builder's sources: row counts come from
  the receipts, and passes 1 and 2 decode the files in place and in parallel.
  They were validated and admitted when accepted, so the builder does not repeat
  it (a decoded copy can report more bytes than the batch that was admitted).
  Validation is not authentication, so every decode is authenticated first: the
  file's footer descriptor must equal the accepted chunk's, and the decoded
  batch's row count, schema digest and logical digest (identities, labels or
  endpoints and routes, and every property value) must equal those
  acknowledged at acceptance. A file that changed after acceptance, including
  one of the same size that is still valid Arrow IPC, fails the build with
  `spooled chunk differs from its acknowledged digest`, in memory or on
  scratch.
- The chunk-API build takes the same route as a registered-source build: the
  plan is built from the receipts and the memory budget (`BulkBuildPlan::route`),
  so an over-budget estimate runs the scratch passes of #1912, #1920 and #1929
  over the spool and never stages or refuses: node tables that exceed the
  budget go through bounded scratch too. The seal route (`bulk`) is recorded
  in the checkpoint before any build work, which closes the session to further
  chunks, and is read back on every retry. Whether the attempt runs in memory
  or on scratch is decided again from the live budget (a budget below the
  minimum scratch workspace refuses the attempt before decoding, as for a
  registered source). The storage-level staged `seal` refuses a spooled
  session.
- A crash during the build leaves the spool intact; the rerun is identical.
  The spool is deleted once the build's inventory is pinned.
- Import sessions open their construction through an import-only opener, not
  the public staged entry point: an initial import runs the bulk builder over
  its registered sources and never spools or stages, and an append import
  stages.

**Does not change.** Intake refusals, the publication protocol, the format of
any published artifact, and appends.

---
title: "ADR 0038: Determinism belongs at the publication boundary"
adr: "0038"
status: "Accepted"
date: "2026-09-17"
superseded_by: null
revisit_when: "A concurrency defect reaches published bytes without being caught by the equivalence check, or intermediates need byte stability"
---

# ADR 0038: Determinism belongs at the publication boundary

**Build target:** v0.6.0 and later

**Related:** [ADR 0013](0013-storage-threat-model.md) (storage threat model);
[ADR 0058](0058-initial-builds-run-on-a-bulk-builder.md) (amends property 1 for initial builds);
issues #1416 (a wall clock is written into the runtime catalog), #1387 (ingest
throughput), #1429 and #1448 (construction concurrency attempts), #1456
(reuse Arrow/DataFusion where determinism and durability allow)

## Amendment: initial builds restart instead of resuming (ADR 0058, #1883)

Property 1 below holds for the staged path, which appends keep. An initial
build, from an import session or the chunk API, builds its generation with the
bulk builder, which stages nothing and so has nothing to resume (the chunk API
spools its accepted chunks, which do resume; the build from them restarts). For it, property 1 reads: *a rerun
after a crash, cancellation or error produces the same graph as an
uninterrupted run.* The interrupted attempt's scratch is discarded, and the
rerun starts from the registered sources. Properties 2 and 3, publication
atomicity and the preservation of the prior `CURRENT` are unchanged. See
[ADR 0058](0058-initial-builds-run-on-a-bulk-builder.md).

## Implementation update: v0.7.0 changes published bytes across versions (#2042, #2358)

Byte stability is a property *within* one GraphForge version. It is not a
promise across versions. v0.7.0 moves the engine to stock DataFusion 56 and
Arrow/Parquet 60.2, and Arrow 60 writes different Parquet shard and IPC bytes
than the historical v0.6.x Arrow 58.4 did for identical logical input. Every
published artifact written through Arrow changes: topology and CSR shards,
property fragments, portable bundles and the Hub fixture's source tree and package.

**No compatibility (maintainer decision, 2026-11-25).** v0.7.0 does not reopen
v0.6.x projects, and v0.6.x readers do not open v0.7.0 projects. There are no
shims, dual-format readers or migration paths; data from v0.6.x is re-imported
through the current construction or import surface. This applies the pre-v1
rule in [project format compatibility](../book/architecture/project-format-compatibility.md).
Content digests still name the bytes they claim to name, so a v0.6.x artifact
and its v0.7.0 counterpart carry different digests; nothing treats them as the
same object.

The three properties above are unchanged within v0.7.0. Two runs of v0.7.0 on
identical logical input publish identical bytes. The construction determinism
suite (`construction_determinism_tests.rs`), the bulk-builder kill-and-rerun
acceptance tests and the Hub fixture generator check this. The generator
rebuilds its source twice and compares every byte. The checked-in Hub fixture
and the corpora derived from it were regenerated from the v0.7.0 writer. Their
old digests were the v0.6.x writer's output, not a contract, so no test or
corpus keeps them.

## Implementation update: deterministic bulk catalog observations (#1416)

Bulk input carries no observation time. Newly shaped catalogs use the greatest
parent-catalog `last_seen` (all entry kinds), or epoch zero for an empty parent.
This is a deterministic placeholder, not import wall time. Existing `first_seen`
and unobserved history remain intact. The checkpoint/manifest session clock and
its recovery refusal remain unchanged. Cross-process tests compare all shaped
payload digests without pinning the clock, and mutation proves the recovery
binding is still required. Encoded topology timestamps remain session metadata;
this update does not broaden the published-byte boundary below. See
[resumable import](../book/architecture/resumable-import.md) for the exact policy.

The context below records the defect as it stood when this ADR was accepted.

## Implementation update: the published UUID order fact (#1388)

The ordinal-v4 manifest gains one optional field,
`uuid_order_matches_ordinals`, inside the SHA-256-authenticated manifest. It
records whether UUIDs ascend strictly across every ordinal, tombstoned or not,
so the ordered fast path decides from the record (O(ranges)) instead of
reading every ordinal block on its first query. This changes published bytes, made under this ADR's
rule: the value is a deterministic function of the logical data, computed by the
publisher from the records it streamed, never assumed.

**Compatibility is one-directional.** A reader of this release opens every
manifest an earlier release wrote. The reverse does not hold: the manifest type
rejects unknown fields (`deny_unknown_fields`) and `format_version` is not
bumped (it stays 6), so a release before this one refuses a manifest that
carries the field, and downgrade is unsupported while the project formats are
pre-v1. A manifest that omits the field is byte-identical to before, so only
projects this release has published or mutated are affected.

- Absent means unknown (every manifest published before this field). Readers
  then prove the fact by reading the ordinals, so existing projects open and
  answer unchanged; a mutation commit then publishes what that proof derived. Omitting it is always safe; a writer that cannot derive it
  must omit it, and an unknown parent stays unknown.
- Fresh construction and rebuild set it from the streamed ordinals. A mutation
  commit combines the parent's recorded fact, the parent's last UUID read from
  its authenticated final range, and the delta's first UUID and order: an
  inversion on either side is permanent, a boundary inversion breaks it, and
  compaction re-packs the same sequence and keeps it. A construction delta
  merged onto a parent keeps a known inversion and otherwise omits it.
- A lie cannot be proven away without the scan it exists to avoid, so it is
  contained: a reader that relies on a recorded `true` refuses any block it
  reads whose UUIDs do not ascend, refuses adjacent held blocks that meet out of
  order, and checks once per handle that every range ends below where the next
  begins (two blocks per range, O(ranges), never per node). Complete admission,
  which every writer runs before building on the artifacts, refuses a recorded
  fact that disagrees with the ordinals. A lie confined to the interior of
  blocks a query never reads is caught by the next writer, not by the query.

## Context

The construction path's determinism contract was written as: *within a fixed set
of recorded session parameters, identical logical input produces byte-identical
shaped and encoded artifacts, across separate sessions and separate project
directories, at every recorded partition count, and across an
interrupted-and-resumed run.*

Two things are wrong with that as a contract.

**We do not meet it.** #1416 records that shaped outputs are not byte-reproducible
across sessions on `main`, because `ConstructionShape::runtime_catalog_now_micros`
is `SystemTime::now()` at session open and is written into
`shaped-runtime-catalog.parquet`. The determinism suite passes by *pinning the
session clock*. Byte-identity across sessions is a test fixture working around a
defect, not a property the system holds.

**It is stronger than anything depends on.** Byte-identity of every *intermediate*
at every partition count is a cheap total check, which is why it was written. But
shaped intermediates are transient: `recover_shape_intent`
(`graph_construction/recovery.rs`) unlinks every `part-`, `staged-` and `shaped-`
name on an incomplete run. Nothing outside the construction session ever observes
them.

The cost of the overreach is concrete. Every attempt to parallelise construction
(#1429, #1448) has been constrained by the need to reproduce a byte stream under
an arbitrary schedule, and the evidence architecture that supports it — running
peaks over a global install-minus-unlink total, an ordered transition log — is
schedule-dependent by construction.

## Decision

**Determinism is asserted at the publication boundary, not on intermediates.**

Three properties must hold, and they are what the contract now says:

1. **A resumed run produces the same graph as an uninterrupted one.** Crash
   recovery correctness.
2. **The same logical input produces the same query answers.** The product
   guarantee.
3. **A content-addressed digest names the bytes it claims to name.** The CAS
   invariant, unchanged, and still SHA-256 wherever a digest is an identity.

Consequently:

- **Published artifacts** — topology, identities, the membership index — remain
  canonically ordered and byte-stable. `load_partition` already sorts by whole
  record before concatenation, so the canonical order exists; this ADR moves
  where the contract is drawn, not how the bytes are produced.
- **Shaped intermediates** may differ by execution schedule. Spill insertion
  order, partition completion order and worker count are scheduling decisions
  and are not recorded format parameters.
- **Recorded format parameters stay recorded.** Partition count and the UUID
  splitters are durable; worker count and execution partitioning are not. These
  are three distinct numbers and must not be conflated.

## The check that replaces byte-equality

Dropping intermediate digest comparison without replacing it would remove the
only total check on concurrency. **It is replaced, not dropped.**

Semantic equivalence at the publication boundary: identical node and edge sets,
identical adjacency, and identical answers for the ladder's recorded queries —
compared across forced worker counts, across recorded partition counts, and
across an interrupted-and-resumed run.

This is more expensive than a digest diff and checks the property rather than a
proxy for it. That trade is deliberate, and it follows three changes landed the
same day that made the same move: a growth assertion replaced by a conservation
law (`read_bytes == 2 * write_bytes + route_table_bytes`), a partition-balance
row-count proxy replaced by distinct keys per partition, and an observed call
floor re-derived from the contributors that remain.

**Assert the property, not the observation.**

## Consequences

**Enables.** Partition-local and family-local execution may reorder freely. The
evidence architecture can be split into performance accounting (order-free, and
a candidate for an execution framework's own metrics) and durability accounting
(small, and redefinable order-independently: a peak over a partitioned total, a
transition log keyed by artifact rather than ordered by time). Both are
prerequisites for #1456.

**Costs.** The determinism suite gets slower and more complex. A concurrency
defect that does not reach published bytes is no longer caught by a digest diff
and must be caught by the equivalence check or not at all. The suite must
therefore exercise forced worker counts explicitly rather than relying on
incidental scheduling.

**Does not change.** Authentication, receipts, recovery, fail-closed
publication, unsupported-format refusal, and collision resistance where a digest
names a content-addressed object. #1416 remains a defect worth fixing on its own
terms: a wall clock in a durable artifact is wrong regardless of where the
determinism contract is drawn.

**Superseded expectation.** Any test, comment or brief asserting that specific
shaped-artifact digests are fixed values is obsolete. The former digest table in the header of `construction_determinism_tests.rs`
recorded a measurement on `13632d4b`, before the external merge tree was removed.
It was removed when #1416 established the new cross-process property. No test
asserted those historical values, and none should.

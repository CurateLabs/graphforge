//! Demand accounting and the final fixed-hop physical-plan rewrite (#1269).
//!
//! DataFusion correctly keeps a hard fetch above selective filters, but its
//! round-robin exchanges may eagerly buffer one full child batch per target
//! partition. This module supplies a soft batch goal and query cancellation to
//! the fixed-hop operators below that semantic boundary. Unknown and blocking
//! operators are deliberately opaque: demand never crosses them.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock, Mutex};
use std::task::{Context, Poll};

use arrow::datatypes::SchemaRef;
use datafusion::common::config::ConfigOptions;
use datafusion::common::{DataFusionError, JoinSide, JoinType, Result};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties, RecordBatchStream, SendableRecordBatchStream,
};
use futures::Stream;
use futures::task::AtomicWaker;

use crate::{ExpandExec, OptionalMatchExec, UnwindExec, VarLenExpandExec};

/// Per-hop deterministic work counters.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HopSnapshot {
    /// Upstream batches pulled by this hop.
    pub input_batches: u64,
    /// Upstream rows pulled by this hop.
    pub input_rows: u64,
    /// Adjacency candidates selected before record materialization.
    pub candidates_generated: u64,
    /// Destination adjacency rows probed by an ordered shortcut, including empty rows.
    pub adjacency_rows_examined: u64,
    /// Rows emitted by the hop.
    pub rows_emitted: u64,
    /// Edge filtered reads scheduled.
    pub edge_reads_started: u64,
    /// Edge filtered reads completed.
    pub edge_reads_completed: u64,
    /// Edge filtered reads that failed after scheduling.
    pub edge_reads_failed: u64,
    /// Edge rows returned by filtered reads.
    pub edge_rows_returned: u64,
    /// Edge rows scanned by Parquet predicates.
    pub edge_rows_scanned: u64,
    /// Edge reads that used the full-read fallback.
    pub edge_full_reads: u64,
    /// Edge reads that used exact dense row selection.
    pub edge_dense_row_selection_reads: u64,
    /// Edge reads that used conservative row-group pruning.
    pub edge_row_group_predicate_reads: u64,
    /// Edge row groups considered by storage pruning.
    pub edge_row_groups_considered: u64,
    /// Edge row groups retained for decoding.
    pub edge_row_groups_selected: u64,
    /// Edge-id pages considered by exact dense selection.
    pub edge_pages_considered: u64,
    /// Edge-id pages containing selected rows.
    pub edge_pages_selected: u64,
    /// Rows held by those edge-id pages: what the decoder decompressed.
    pub edge_page_rows_selected: u64,
    /// Exact edge row ordinals selected before membership validation.
    pub edge_exact_rows_selected: u64,
    /// Edge dense selections rejected by output validation.
    pub edge_validation_fallbacks: u64,
    /// Node filtered reads scheduled.
    pub node_reads_started: u64,
    /// Node filtered reads completed.
    pub node_reads_completed: u64,
    /// Node filtered reads that failed after scheduling.
    pub node_reads_failed: u64,
    /// Node rows returned by filtered reads.
    pub node_rows_returned: u64,
    /// Destination rows answered from the per-ordinal label index, which reads
    /// no node file and so is absent from `node_rows_returned`.
    pub node_label_index_rows: u64,
    /// Node rows scanned by Parquet predicates.
    pub node_rows_scanned: u64,
    /// Node reads that used the full-read fallback.
    pub node_full_reads: u64,
    /// Node reads that used exact dense row selection.
    pub node_dense_row_selection_reads: u64,
    /// Node reads that used conservative row-group pruning.
    pub node_row_group_predicate_reads: u64,
    /// Node row groups considered and selected by storage pruning.
    pub node_row_groups_considered: u64,
    /// Node row groups retained for decoding.
    pub node_row_groups_selected: u64,
    /// Node-id pages considered by exact dense selection.
    pub node_pages_considered: u64,
    /// Node-id pages containing selected rows.
    pub node_pages_selected: u64,
    /// Rows held by those node-id pages: what the decoder decompressed.
    pub node_page_rows_selected: u64,
    /// Exact node row ordinals selected before membership validation.
    pub node_exact_rows_selected: u64,
    /// Dense selection attempts rejected by metadata validation.
    pub node_metadata_fallbacks: u64,
    /// Dense selection attempts rejected by output validation.
    pub node_validation_fallbacks: u64,
    /// Read attempts rejected after terminal cancellation.
    pub reads_after_cancel: u64,
    /// Chunks served without edge or destination-node Parquet hydration.
    pub projected_chunks: u64,
    /// Candidate rows served by the destination-identity projection.
    pub projected_rows: u64,
    /// Required physical output columns at this hop.
    pub projected_columns: u64,
    /// Edge topology/property columns physically demanded by this hop.
    pub edge_projected_columns: u64,
    /// Destination-node columns physically demanded by this hop.
    pub node_projected_columns: u64,
    /// V4 ordinal ranges selected across bounded lookup batches.
    pub identity_ranges_selected: u64,
    /// Coalesced V4 ordinal/tombstone reads.
    pub identity_read_calls: u64,
    /// V4 ordinal/tombstone bytes read.
    pub identity_bytes_read: u64,
    /// Largest charged V4 request/cache/transient buffer.
    pub identity_peak_buffer_bytes: u64,
    /// Forbidden per-record seek count (must remain zero).
    pub identity_per_record_seeks: u64,
    /// Generation-authentication checks charged once per execution session.
    pub identity_revalidation_calls: u64,
    /// Artifact payload bytes read by session pinning.
    pub identity_revalidation_bytes: u64,
}

/// Rows observed at one selective physical filter.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FilterSnapshot {
    /// Stable top-down ordinal within the bounded pipeline.
    pub ordinal: usize,
    /// Whether this is the relationship-uniqueness filter.
    pub relationship_uniqueness: bool,
    /// Rows entering the filter.
    pub input_rows: u64,
    /// Rows surviving the filter.
    pub output_rows: u64,
}

/// Aggregate-only evidence from one fetch-aware physical sort.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SortSnapshot {
    /// Stable pre-order ordinal in the executed physical plan.
    pub ordinal: usize,
    /// Physical TopK bound. `None` denotes an unbounded full sort.
    pub fetch: Option<usize>,
    /// Rows observed by the physical sort's baseline metric. DataFusion
    /// charges a batch before its fetch wrapper slices the terminal batch, so
    /// this may exceed `fetch` by at most one configured execution batch.
    pub output_rows: u64,
    /// Spill operations performed by the sort.
    pub spill_count: u64,
    /// Rows written to spill files.
    pub spilled_rows: u64,
    /// Bytes written to spill files.
    pub spilled_bytes: u64,
    /// Memory still reserved by the sort after its stream was released.
    pub retained_bytes: u64,
}

/// Observational process-RSS samples while one physical operator stream lived.
/// These are diagnostics, not allocator ownership claims.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OperatorRssSnapshot {
    /// Stable physical-plan traversal ordinal among instrumented operators.
    pub ordinal: usize,
    /// Sanitized physical operator class.
    pub operator: &'static str,
    /// Process RSS immediately before the operator stream was created.
    pub before_bytes: u64,
    /// Highest process RSS sampled while the operator stream was polled.
    pub peak_bytes: u64,
    /// Process RSS when the operator stream was released.
    pub after_bytes: u64,
}

/// Statistics and completed work for one executed hash join. Memory is the
/// operator's logical allocation counter, not process RSS or a hard bound.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct JoinSnapshot {
    /// Physical tree encounter order; repeated occurrences are not additive.
    pub ordinal: usize,
    /// Build/probe row estimates with Exact/Inexact/Absent precision preserved.
    pub input_row_statistics: Vec<String>,
    /// Actual rows consumed by the hash build.
    pub build_input_rows: u64,
    /// DataFusion input_rows: probe batches plus final build-side output indices
    /// for join kinds that emit unmatched build rows.
    pub input_rows: u64,
    /// DataFusion build_mem_used, including its build batches and hash table.
    pub build_memory_bytes: u64,
}

/// Build-side and spill work for one executed nested-loop join. A join whose
/// build side outgrows the query pool spills it and re-reads the probe side
/// once per build chunk; these counters are what that fallback wrote.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NestedLoopJoinSnapshot {
    /// Physical tree encounter order among nested-loop joins.
    pub ordinal: usize,
    /// Rows the build side buffered in memory before any spill.
    pub build_input_rows: u64,
    /// Spill files the join wrote: the build side plus each probe partition.
    pub spill_count: u64,
    /// Rows written to those spill files.
    pub spilled_rows: u64,
    /// Bytes written to those spill files.
    pub spilled_bytes: u64,
}

/// Completed property-overlay work for one physical tree occurrence.
/// Counters are logical work/admission observations, not process RSS or
/// filesystem allocation; repeated shared-plan occurrences are not additive.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PropertyOverlaySnapshot {
    /// Physical tree encounter order among property overlays.
    pub ordinal: usize,
    /// Logical bytes written by the overlay spool and merge.
    pub spill_bytes: u64,
    /// Bytes authenticated by completed property reads.
    pub authentication_bytes: u64,
    /// Physical fragment rows validated by completed reads.
    pub physical_rows: u64,
    /// Maximum logical decoder admission estimate, not process/native RSS.
    pub decoder_peak_bytes: u64,
}

/// Aggregate-only diagnostic snapshot for the most recently reset capture.
#[doc(hidden)]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DemandSnapshot {
    /// Per-hop counters keyed by the edge variable id.
    pub hops: BTreeMap<u32, HopSnapshot>,
    /// Selective filter counters.
    pub filters: BTreeMap<usize, FilterSnapshot>,
    /// Fetch-aware sort work collected from the executed ordinary plan.
    pub sorts: Vec<SortSnapshot>,
    /// Executed hash-join estimates and aggregate work.
    pub joins: Vec<JoinSnapshot>,
    /// Executed nested-loop joins and what their memory-limited fallback spilled.
    pub nested_loop_joins: Vec<NestedLoopJoinSnapshot>,
    /// Completed native property-overlay counters.
    pub property_overlays: Vec<PropertyOverlaySnapshot>,
    /// Per-operator observational RSS lifetimes.
    pub operator_rss: Vec<OperatorRssSnapshot>,
    /// Number of query cancellation signals.
    pub cancellations: u64,
    /// Maximum simultaneous filtered-read calls.
    pub max_in_flight_reads: u64,
    /// Query-owned path hydration work, using physical operator metric names.
    pub hydration: BTreeMap<String, u64>,
    /// Statement-wide owner-resolution and replacement-key work. Decoder peaks
    /// and identity counts are logical accounting, not process-memory bounds.
    pub property_writes: BTreeMap<String, u64>,
    /// Adjacency index rebuild attempts because the index was missing or stale,
    /// including attempts that fail after starting rebuild work. A published
    /// generation ships a current index, so this is zero there; a nonzero count
    /// is an O(E) rebuild inside the query that
    /// would otherwise go unreported (#1388). Rebuilds are never a response to
    /// corruption, which the query refuses instead.
    pub adjacency_rebuilds: u64,
    /// Query memory-pool reservation before physical execution.
    pub memory_reserved_before: u64,
    /// Query memory-pool reservation after every operator stream was dropped.
    pub memory_reserved_after: u64,
    /// Arrow bytes retained by the returned result batches.
    pub returned_batch_bytes: u64,
    /// DataFusion batch-row budget configured for the executed session.
    pub execution_batch_rows: u64,
}

/// Mirrored for lock-free plan stamping / optimizer probes. Authoritative
/// enable+epoch+snapshot transitions happen under [`CAPTURE`].
static CAPTURE_ENABLED: AtomicBool = AtomicBool::new(false);
static CAPTURE_EPOCH: AtomicU64 = AtomicU64::new(1);
static CAPTURE_GUARD: Mutex<()> = Mutex::new(());

thread_local! {
    /// Capture session epoch bound to this thread (and inherited across
    /// `GraphForge::block_on` worker threads). Concurrent tests that `execute`
    /// while another capture is active keep `0` and must not stamp/instrument
    /// into the live process-global session.
    static BOUND_CAPTURE_SESSION: Cell<u64> = const { Cell::new(0) };
}

struct CaptureState {
    enabled: bool,
    epoch: u64,
    snapshot: DemandSnapshot,
}

static CAPTURE: LazyLock<Mutex<CaptureState>> = LazyLock::new(|| {
    Mutex::new(CaptureState {
        enabled: false,
        epoch: 1,
        snapshot: DemandSnapshot::default(),
    })
});

#[cfg(test)]
static CAPTURE_TEST_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

struct CaptureDisable;

impl Drop for CaptureDisable {
    fn drop(&mut self) {
        disable();
    }
}

/// Epoch bound to the current thread's capture scope, if any.
#[must_use]
#[doc(hidden)]
pub fn bound_capture_session() -> u64 {
    BOUND_CAPTURE_SESSION.get()
}

/// Inherit a capture session onto the current thread (for `block_on` workers).
#[doc(hidden)]
pub fn set_bound_capture_session(epoch: u64) {
    BOUND_CAPTURE_SESSION.set(epoch);
}

/// Bind a plan's capture only for one synchronous request on its worker.
pub(crate) fn with_capture_session<T>(epoch: u64, request: impl FnOnce() -> T) -> T {
    struct RestoreBinding(u64);
    impl Drop for RestoreBinding {
        fn drop(&mut self) {
            BOUND_CAPTURE_SESSION.set(self.0);
        }
    }

    let _restore = RestoreBinding(BOUND_CAPTURE_SESSION.replace(epoch));
    request()
}

/// Epoch to stamp on physical plans for the active capture bound to this thread.
pub(crate) fn stamp_capture_epoch() -> Option<u64> {
    let bound = BOUND_CAPTURE_SESSION.get();
    (bound != 0 && capture_enabled() && capture_epoch() == bound).then_some(bound)
}

fn may_instrument_demand() -> bool {
    stamp_capture_epoch().is_some()
}

/// Run one ordinary operation with exclusive aggregate diagnostic capture.
///
/// Capture is process-global because physical execution may cross worker
/// threads. Serializing the complete operation prevents concurrent tests or
/// certification phases from mixing counters while leaving execution itself
/// unchanged.
///
/// Physical plans stamp [`capture_epoch`] at optimize/construction time.
/// Deferred partition `execute` or stream drops after a later [`reset`] must
/// not mutate the next session: record paths ignore mismatched epochs so
/// one-hop expand evidence cannot leak into a following optimized two-hop
/// snapshot (an observed CI failure mode).
///
/// Epoch checks and snapshot mutations share one mutex so a deferred worker
/// that observed the prior session cannot win a TOCTOU race against `reset`
/// and append expand counters into the next capture (high-thread CI failure).
#[doc(hidden)]
pub fn capture<T>(operation: impl FnOnce() -> T) -> (T, DemandSnapshot) {
    let _exclusive = CAPTURE_GUARD
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    reset();
    let disable_on_exit = CaptureDisable;
    // `reset` binds this thread to the live epoch (inherited across block_on
    // workers). Concurrent unbound executes stamp epoch 0 and cannot record.
    // Property-overlay work counters belong to the requested diagnostics;
    // keep their storage collector alive across physical-plan construction.
    let _storage_capture = (!graphforge_storage::lifecycle_io::is_active())
        .then(graphforge_storage::lifecycle_io::CaptureScope::install);
    let result = operation();
    // Snapshot while this session is still the active epoch, then retire it so
    // any still-alive operator streams cannot append to the next capture.
    let captured = snapshot();
    drop(disable_on_exit);
    retire_epoch();
    (result, captured)
}

/// Reset and enable fixed-hop demand capture.
///
/// Binds the new session to the calling thread so `demand::reset()` /
/// `execute` / `disable` callers (and `explain` under an active reset) stamp
/// the live epoch. Concurrent threads stay unbound and must not adopt it.
#[doc(hidden)]
pub fn reset() {
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.epoch = state.epoch.saturating_add(1).max(1);
    state.snapshot = DemandSnapshot::default();
    state.enabled = true;
    CAPTURE_EPOCH.store(state.epoch, Ordering::SeqCst);
    CAPTURE_ENABLED.store(true, Ordering::SeqCst);
    BOUND_CAPTURE_SESSION.set(state.epoch);
}

/// Disable demand capture without discarding the last snapshot.
#[doc(hidden)]
pub fn disable() {
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.enabled = false;
    CAPTURE_ENABLED.store(false, Ordering::SeqCst);
    // Drop the calling thread's binding when it still points at this session so
    // a later unbound execute cannot stamp a retired epoch after re-enable races.
    if BOUND_CAPTURE_SESSION.get() == state.epoch {
        BOUND_CAPTURE_SESSION.set(0);
    }
}

fn retire_epoch() {
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    state.epoch = state.epoch.saturating_add(1).max(1);
    CAPTURE_EPOCH.store(state.epoch, Ordering::SeqCst);
}

/// Copy the current fixed-hop demand counters.
#[must_use]
#[doc(hidden)]
pub fn snapshot() -> DemandSnapshot {
    CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .snapshot
        .clone()
}

pub(crate) fn capture_enabled() -> bool {
    CAPTURE_ENABLED.load(Ordering::Relaxed)
}

/// Epoch of the active capture session. Physical streams must stamp this when
/// created and pass it to record helpers so deferred work cannot pollute a
/// newer session.
pub(crate) fn capture_epoch() -> u64 {
    CAPTURE_EPOCH.load(Ordering::Acquire)
}

fn session_active_locked(state: &CaptureState, epoch: u64) -> bool {
    state.enabled && state.epoch == epoch
}

pub(crate) fn session_active_for(epoch: u64) -> bool {
    let state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    session_active_locked(&state, epoch)
}

/// Preserve physical-plan and memory evidence after execution, including when
/// collection failed. This runs on the ordinary execution path; capture merely
/// decides whether the aggregate counters are retained for a caller/test.
pub(crate) fn record_plan_completion(
    plan: &Arc<dyn ExecutionPlan>,
    memory_reserved_before: usize,
    memory_reserved_after: usize,
    returned_batch_bytes: usize,
    execution_batch_rows: usize,
) {
    fn metric(metrics: &datafusion::physical_plan::metrics::MetricsSet, name: &str) -> u64 {
        metrics
            .sum_by_name(name)
            .map_or(0, |value| value.as_usize() as u64)
    }

    fn visit(
        plan: &Arc<dyn ExecutionPlan>,
        sorts: &mut Vec<SortSnapshot>,
        joins: &mut Vec<JoinSnapshot>,
        property_overlays: &mut Vec<PropertyOverlaySnapshot>,
    ) {
        if plan.downcast_ref::<SortExec>().is_some() {
            let metrics = plan.metrics().unwrap_or_default();
            sorts.push(SortSnapshot {
                ordinal: sorts.len(),
                fetch: plan.fetch(),
                output_rows: metrics.output_rows().map_or(0, |value| value as u64),
                spill_count: metrics.spill_count().map_or(0, |value| value as u64),
                spilled_rows: metrics.spilled_rows().map_or(0, |value| value as u64),
                spilled_bytes: metrics.spilled_bytes().map_or(0, |value| value as u64),
                retained_bytes: metric(&metrics, "mem_used"),
            });
        }
        if plan
            .downcast_ref::<datafusion::physical_plan::joins::HashJoinExec>()
            .is_some()
        {
            let metrics = plan.metrics().unwrap_or_default();
            joins.push(JoinSnapshot {
                ordinal: joins.len(),
                input_row_statistics: plan
                    .children()
                    .iter()
                    .map(|child| {
                        match StatisticsContext::new().compute_arc(child, &StatisticsArgs::new()) {
                            Ok(stats) => format!("{:?}", stats.num_rows),
                            Err(_) => "unavailable: statistics error".into(),
                        }
                    })
                    .collect(),
                build_input_rows: metric(&metrics, "build_input_rows"),
                input_rows: metric(&metrics, "input_rows"),
                build_memory_bytes: metric(&metrics, "build_mem_used"),
            });
        }
        if plan.name() == "PropertyOverlayExec" {
            let metrics = plan.metrics().unwrap_or_default();
            property_overlays.push(PropertyOverlaySnapshot {
                ordinal: property_overlays.len(),
                spill_bytes: metric(&metrics, "property_spill_bytes"),
                authentication_bytes: metric(&metrics, "property_authentication_bytes"),
                physical_rows: metric(&metrics, "property_physical_rows"),
                decoder_peak_bytes: metric(&metrics, "property_decoder_peak_bytes"),
            });
        }
        for child in plan.children() {
            visit(child, sorts, joins, property_overlays);
        }
    }

    if !capture_enabled() {
        return;
    }

    // Only the capturing thread may write completion evidence into the live
    // snapshot; concurrent executes must not overwrite sorts/memory counters.
    if !may_instrument_demand() {
        return;
    }

    let mut sorts = Vec::new();
    let mut joins = Vec::new();
    let mut property_overlays = Vec::new();
    visit(plan, &mut sorts, &mut joins, &mut property_overlays);
    let nested_loop_joins = nested_loop_join_snapshots(plan);
    let completion_rss = current_rss_bytes();
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !state.enabled || state.epoch != BOUND_CAPTURE_SESSION.get() {
        return;
    }
    // The physical plan can retain an RSS-probe stream after collection has
    // completed. Treat this ordinary collect-completion boundary as the
    // authoritative release observation for wrappers that have not dropped.
    for operator in &mut state.snapshot.operator_rss {
        if operator.after_bytes == 0 {
            operator.after_bytes = completion_rss;
            operator.peak_bytes = operator.peak_bytes.max(completion_rss);
        }
    }
    let mut hydration = BTreeMap::new();
    hydration_metrics(plan, &mut hydration);
    state.snapshot.hydration = hydration;
    state.snapshot.sorts = sorts;
    state.snapshot.joins = joins;
    state.snapshot.nested_loop_joins = nested_loop_joins;
    state.snapshot.property_overlays = property_overlays;
    state.snapshot.memory_reserved_before = memory_reserved_before as u64;
    state.snapshot.memory_reserved_after = memory_reserved_after as u64;
    state.snapshot.returned_batch_bytes = returned_batch_bytes as u64;
    state.snapshot.execution_batch_rows = execution_batch_rows as u64;
}

/// The nested-loop joins of an executed plan, in pre-order, with what each
/// spilled.
fn nested_loop_join_snapshots(plan: &Arc<dyn ExecutionPlan>) -> Vec<NestedLoopJoinSnapshot> {
    fn visit(plan: &Arc<dyn ExecutionPlan>, joins: &mut Vec<NestedLoopJoinSnapshot>) {
        if plan.downcast_ref::<NestedLoopJoinExec>().is_some() {
            let metrics = plan.metrics().unwrap_or_default();
            let count = |value: Option<usize>| value.map_or(0, |value| value as u64);
            joins.push(NestedLoopJoinSnapshot {
                ordinal: joins.len(),
                build_input_rows: count(
                    metrics
                        .sum_by_name("build_input_rows")
                        .map(|value| value.as_usize()),
                ),
                spill_count: count(metrics.spill_count()),
                spilled_rows: count(metrics.spilled_rows()),
                spilled_bytes: count(metrics.spilled_bytes()),
            });
        }
        for child in plan.children() {
            visit(child, joins);
        }
    }

    let mut joins = Vec::new();
    visit(plan, &mut joins);
    joins
}

/// Record one adjacency rebuild in the calling thread's bound capture.
/// Unbound peers and work retained from an older capture own no work here.
pub(crate) fn record_adjacency_rebuild() {
    let epoch = bound_capture_session();
    if epoch == 0 || !capture_enabled() {
        return;
    }
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if session_active_locked(&state, epoch) {
        state.snapshot.adjacency_rebuilds += 1;
    }
}

pub(crate) fn record_property_write_work(sums: &[(&str, u64)], peaks: &[(&str, u64)]) {
    let epoch = bound_capture_session();
    if epoch == 0 || !capture_enabled() {
        return;
    }
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !session_active_locked(&state, epoch) {
        return;
    }
    let work = &mut state.snapshot.property_writes;
    for (name, value) in sums {
        *work.entry((*name).to_owned()).or_default() += value;
    }
    for (name, value) in peaks {
        let current = work.entry((*name).to_owned()).or_default();
        *current = (*current).max(*value);
    }
}

fn with_hop(epoch: u64, edge_var: u32, update: impl FnOnce(&mut HopSnapshot)) {
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !session_active_locked(&state, epoch) {
        return;
    }
    update(state.snapshot.hops.entry(edge_var).or_default());
}

pub(crate) fn record_input(epoch: u64, edge_var: u32, rows: usize) {
    with_hop(epoch, edge_var, |hop| {
        hop.input_batches += 1;
        hop.input_rows += rows as u64;
    });
}

pub(crate) fn record_adjacency_row(epoch: u64, edge_var: u32) {
    with_hop(epoch, edge_var, |hop| {
        hop.adjacency_rows_examined += 1;
    });
}

pub(crate) fn record_candidates(epoch: u64, edge_var: u32, rows: usize) {
    with_hop(epoch, edge_var, |hop| {
        hop.candidates_generated += rows as u64;
    });
}

pub(crate) fn record_identity_projection(
    epoch: u64,
    edge_var: u32,
    rows: usize,
    projected_columns: usize,
    metrics: &graphforge_storage::V4OrdinalLookupMetrics,
) {
    with_hop(epoch, edge_var, |hop| {
        hop.projected_chunks = hop.projected_chunks.saturating_add(1);
        hop.projected_rows = hop.projected_rows.saturating_add(rows as u64);
        hop.projected_columns = hop
            .projected_columns
            .max(projected_columns.try_into().unwrap_or(u64::MAX));
        add_identity_lookup(hop, metrics);
    });
}

/// Attribute one ordinal identity lookup to a hop that answered its destination
/// from the identity authority but still ran the general edge path, so the
/// hop's projected-chunk counters stay with `record_materialization_projection`.
pub(crate) fn record_identity_lookup(
    epoch: u64,
    edge_var: u32,
    metrics: &graphforge_storage::V4OrdinalLookupMetrics,
) {
    with_hop(epoch, edge_var, |hop| add_identity_lookup(hop, metrics));
}

/// Attribute destination rows answered from the label index to a hop.
pub(crate) fn record_label_index_rows(epoch: u64, edge_var: u32, rows: usize) {
    with_hop(epoch, edge_var, |hop| {
        hop.node_label_index_rows = hop
            .node_label_index_rows
            .saturating_add(rows.try_into().unwrap_or(u64::MAX));
    });
}

fn add_identity_lookup(
    hop: &mut HopSnapshot,
    metrics: &graphforge_storage::V4OrdinalLookupMetrics,
) {
    hop.identity_ranges_selected = hop
        .identity_ranges_selected
        .saturating_add(metrics.ranges_selected);
    hop.identity_read_calls = hop
        .identity_read_calls
        .saturating_add(metrics.sequential_read_calls);
    hop.identity_bytes_read = hop.identity_bytes_read.saturating_add(metrics.bytes_read);
    hop.identity_peak_buffer_bytes = hop
        .identity_peak_buffer_bytes
        .max(metrics.peak_buffer_bytes);
    hop.identity_per_record_seeks = hop
        .identity_per_record_seeks
        .saturating_add(metrics.per_record_seeks);
    hop.identity_revalidation_calls = hop
        .identity_revalidation_calls
        .saturating_add(metrics.revalidation_calls);
    hop.identity_revalidation_bytes = hop
        .identity_revalidation_bytes
        .saturating_add(metrics.revalidation_bytes);
}

pub(crate) fn record_materialization_projection(
    epoch: u64,
    edge_var: u32,
    edge_columns: usize,
    node_columns: usize,
) {
    with_hop(epoch, edge_var, |hop| {
        hop.edge_projected_columns = hop
            .edge_projected_columns
            .max(edge_columns.try_into().unwrap_or(u64::MAX));
        hop.node_projected_columns = hop
            .node_projected_columns
            .max(node_columns.try_into().unwrap_or(u64::MAX));
    });
}

pub(crate) fn record_emitted(epoch: u64, edge_var: u32, rows: usize) {
    with_hop(epoch, edge_var, |hop| hop.rows_emitted += rows as u64);
}

fn record_filter(epoch: u64, ordinal: usize, uniqueness: bool, input: bool, rows: usize) {
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !session_active_locked(&state, epoch) {
        return;
    }
    let filter = state
        .snapshot
        .filters
        .entry(ordinal)
        .or_insert(FilterSnapshot {
            ordinal,
            relationship_uniqueness: uniqueness,
            ..FilterSnapshot::default()
        });
    if input {
        filter.input_rows += rows as u64;
    } else {
        filter.output_rows += rows as u64;
    }
}

/// Shared state attached to every fixed hop in one bounded physical plan.
pub(crate) struct QueryDemand {
    cancelled: AtomicBool,
    in_flight_reads: AtomicUsize,
    max_in_flight_reads: AtomicUsize,
    produced_rows: AtomicUsize,
    quiescent_waker: AtomicWaker,
    capture_epoch: u64,
}

impl QueryDemand {
    fn new() -> Self {
        Self {
            cancelled: AtomicBool::new(false),
            in_flight_reads: AtomicUsize::new(0),
            max_in_flight_reads: AtomicUsize::new(0),
            produced_rows: AtomicUsize::new(0),
            quiescent_waker: AtomicWaker::new(),
            // Prefer the thread-bound session. Unbound concurrent executes (or
            // explain without reset) stamp 0 so record paths no-op against a
            // live process-global capture they did not start.
            capture_epoch: stamp_capture_epoch().unwrap_or(0),
        }
    }

    pub(crate) fn capture_epoch(&self) -> u64 {
        self.capture_epoch
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::AcqRel) {
            let mut state = CAPTURE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if session_active_locked(&state, self.capture_epoch) {
                state.snapshot.cancellations += 1;
            }
        }
    }

    fn observe_output(&self, rows: usize, cancel_after: usize) -> bool {
        let before = self.produced_rows.fetch_add(rows, Ordering::AcqRel);
        before.saturating_add(rows) >= cancel_after
    }

    pub(crate) fn begin_read(self: &Arc<Self>, edge_var: u32) -> Option<ReadPermit> {
        if self.is_cancelled() {
            with_hop(self.capture_epoch, edge_var, |hop| {
                hop.reads_after_cancel += 1;
            });
            return None;
        }
        let current = self.in_flight_reads.fetch_add(1, Ordering::AcqRel) + 1;
        self.max_in_flight_reads
            .fetch_max(current, Ordering::AcqRel);
        {
            let mut state = CAPTURE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if session_active_locked(&state, self.capture_epoch) {
                state.snapshot.max_in_flight_reads =
                    state.snapshot.max_in_flight_reads.max(current as u64);
            }
        }
        if self.is_cancelled() {
            self.finish_read();
            with_hop(self.capture_epoch, edge_var, |hop| {
                hop.reads_after_cancel += 1;
            });
            return None;
        }
        Some(ReadPermit {
            demand: Arc::clone(self),
        })
    }

    fn finish_read(&self) {
        if self.in_flight_reads.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.quiescent_waker.wake();
        }
    }

    fn poll_quiescent(&self, cx: &Context<'_>) -> Poll<()> {
        if self.in_flight_reads.load(Ordering::Acquire) == 0 {
            return Poll::Ready(());
        }
        self.quiescent_waker.register(cx.waker());
        if self.in_flight_reads.load(Ordering::Acquire) == 0 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

pub(crate) struct ReadPermit {
    demand: Arc<QueryDemand>,
}

impl Drop for ReadPermit {
    fn drop(&mut self) {
        self.demand.finish_read();
    }
}

/// Attributes storage observer events to one fixed-hop edge binding.
pub(crate) struct HopReadObserver {
    edge_var: u32,
    capture_epoch: u64,
}

impl HopReadObserver {
    #[cfg(test)]
    pub(crate) fn new(edge_var: u32) -> Self {
        Self::with_epoch(edge_var, capture_epoch())
    }

    pub(crate) fn with_epoch(edge_var: u32, capture_epoch: u64) -> Self {
        Self {
            edge_var,
            capture_epoch,
        }
    }
}

impl graphforge_storage::io_stats::FilteredReadObserver for HopReadObserver {
    fn read_started(&self, table: graphforge_storage::io_stats::FilteredReadTable) {
        with_hop(self.capture_epoch, self.edge_var, |hop| match table {
            graphforge_storage::io_stats::FilteredReadTable::Edge => hop.edge_reads_started += 1,
            graphforge_storage::io_stats::FilteredReadTable::Node => hop.node_reads_started += 1,
        });
    }

    fn rows_scanned(&self, table: graphforge_storage::io_stats::FilteredReadTable, rows: u64) {
        with_hop(self.capture_epoch, self.edge_var, |hop| match table {
            graphforge_storage::io_stats::FilteredReadTable::Edge => hop.edge_rows_scanned += rows,
            graphforge_storage::io_stats::FilteredReadTable::Node => hop.node_rows_scanned += rows,
        });
    }

    fn read_completed(
        &self,
        table: graphforge_storage::io_stats::FilteredReadTable,
        rows: u64,
        full: bool,
    ) {
        with_hop(self.capture_epoch, self.edge_var, |hop| match table {
            graphforge_storage::io_stats::FilteredReadTable::Edge => {
                hop.edge_reads_completed += 1;
                hop.edge_rows_returned += rows;
                hop.edge_full_reads += u64::from(full);
            }
            graphforge_storage::io_stats::FilteredReadTable::Node => {
                hop.node_reads_completed += 1;
                hop.node_rows_returned += rows;
                hop.node_full_reads += u64::from(full);
            }
        });
    }

    fn read_failed(&self, table: graphforge_storage::io_stats::FilteredReadTable) {
        with_hop(self.capture_epoch, self.edge_var, |hop| match table {
            graphforge_storage::io_stats::FilteredReadTable::Edge => hop.edge_reads_failed += 1,
            graphforge_storage::io_stats::FilteredReadTable::Node => hop.node_reads_failed += 1,
        });
    }

    fn pruning(
        &self,
        table: graphforge_storage::io_stats::FilteredReadTable,
        pruning: graphforge_storage::io_stats::FilteredReadPruning,
    ) {
        if table == graphforge_storage::io_stats::FilteredReadTable::Edge {
            with_hop(self.capture_epoch, self.edge_var, |hop| {
                match pruning.strategy {
                    graphforge_storage::io_stats::FilteredReadStrategy::DenseRowSelection => {
                        hop.edge_dense_row_selection_reads += 1;
                    }
                    graphforge_storage::io_stats::FilteredReadStrategy::RowGroupPredicate => {
                        hop.edge_row_group_predicate_reads += 1;
                    }
                    graphforge_storage::io_stats::FilteredReadStrategy::FullFallback => {}
                }
                hop.edge_row_groups_considered += pruning.row_groups_considered;
                hop.edge_row_groups_selected += pruning.row_groups_selected;
                hop.edge_pages_considered += pruning.pages_considered;
                hop.edge_pages_selected += pruning.pages_selected;
                hop.edge_page_rows_selected += pruning.page_rows_selected;
                hop.edge_exact_rows_selected += pruning.exact_rows_selected;
                hop.edge_validation_fallbacks += pruning.validation_fallbacks;
            });
            return;
        }
        with_hop(self.capture_epoch, self.edge_var, |hop| {
            match pruning.strategy {
                graphforge_storage::io_stats::FilteredReadStrategy::DenseRowSelection => {
                    hop.node_dense_row_selection_reads += 1;
                }
                graphforge_storage::io_stats::FilteredReadStrategy::RowGroupPredicate => {
                    hop.node_row_group_predicate_reads += 1;
                }
                graphforge_storage::io_stats::FilteredReadStrategy::FullFallback => {}
            }
            hop.node_row_groups_considered += pruning.row_groups_considered;
            hop.node_row_groups_selected += pruning.row_groups_selected;
            hop.node_pages_considered += pruning.pages_considered;
            hop.node_pages_selected += pruning.pages_selected;
            hop.node_page_rows_selected += pruning.page_rows_selected;
            hop.node_exact_rows_selected += pruning.exact_rows_selected;
            hop.node_metadata_fallbacks += pruning.metadata_fallbacks;
            hop.node_validation_fallbacks += pruning.validation_fallbacks;
        });
    }
}

/// Final physical optimizer rule for bounded fixed-hop pipelines. The fast
/// operators are chosen by the lowerer (ADR 0050), not by this rule.
#[derive(Debug, Default)]
pub(crate) struct FixedHopDemandRule;

#[derive(Clone, Copy)]
struct TerminalDemand {
    batch_goal: usize,
    cancel_after: usize,
}

impl PhysicalOptimizerRule for FixedHopDemandRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = if contains_materializable_expand(&plan) {
            let required = (0..plan.schema().fields().len()).collect::<BTreeSet<_>>();
            rewrite_materialization(plan, &required)?
        } else {
            plan
        };
        let Some(terminal) = find_terminal_demand(&plan) else {
            // RSS probes are diagnostics only; skip when this thread is not the
            // capturing session so concurrent executes cannot append operator_rss.
            if may_instrument_demand() {
                let mut rss_ordinal = 0;
                return instrument_operator_rss(plan, &mut rss_ordinal);
            }
            return Ok(plan);
        };
        if !contains_demand_expand(&plan) {
            if may_instrument_demand() {
                let mut rss_ordinal = 0;
                return instrument_operator_rss(plan, &mut rss_ordinal);
            }
            return Ok(plan);
        }
        // Soft demand_batch goals are behavioral (not diagnostics): always wrap
        // terminal fixed-hop limits. QueryDemand / RSS stamp epoch 0 when this
        // thread is unbound so concurrent executes cannot pollute a live capture.
        let demand = Arc::new(QueryDemand::new());
        if terminal.cancel_after == 0 {
            demand.cancel();
        }
        let mut filter_ordinal = 0;
        let initial_batch_goal = terminal
            .batch_goal
            .min(usize::from(config.execution.batch_size));
        let rewritten = rewrite_bounded(
            plan,
            initial_batch_goal,
            Arc::clone(&demand),
            &mut filter_ordinal,
        )?;
        let guarded: Arc<dyn ExecutionPlan> = Arc::new(DemandGuardExec::new(
            rewritten,
            demand,
            terminal.cancel_after,
        ));
        if may_instrument_demand() {
            let mut rss_ordinal = 0;
            instrument_operator_rss(guarded, &mut rss_ordinal)
        } else {
            Ok(guarded)
        }
    }

    fn name(&self) -> &str {
        "fixed_hop_demand"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn instrument_operator_rss(
    plan: Arc<dyn ExecutionPlan>,
    ordinal: &mut usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan.children();
    let rewritten = children
        .into_iter()
        .map(|child| instrument_operator_rss(Arc::clone(child), ordinal))
        .collect::<Result<Vec<_>>>()?;
    let rebuilt = if rewritten.is_empty() {
        plan
    } else {
        plan.replace_children(
            rewritten,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?
    };
    let operator = if rebuilt.downcast_ref::<ExpandExec>().is_some() {
        Some("expand")
    } else if rebuilt
        .downcast_ref::<crate::edge_count::EdgeCountExec>()
        .is_some()
    {
        Some("edge_count")
    } else if rebuilt
        .downcast_ref::<crate::ordered_one_hop::OrderedOneHopExec>()
        .is_some()
    {
        Some("ordered_one_hop")
    } else if rebuilt
        .downcast_ref::<crate::ordered_two_hop::OrderedTwoHopPathCountExec>()
        .is_some()
    {
        Some("ordered_two_hop")
    } else if rebuilt.downcast_ref::<SortExec>().is_some() {
        Some("sort")
    } else {
        None
    };
    let Some(operator) = operator else {
        return Ok(rebuilt);
    };
    let current = *ordinal;
    *ordinal += 1;
    Ok(Arc::new(RssProbeExec::new(rebuilt, current, operator)))
}

struct RssProbeExec {
    input: Arc<dyn ExecutionPlan>,
    ordinal: usize,
    operator: &'static str,
    /// Epoch of the capture session that instrumented this plan node.
    /// Stamped at optimize time so deferred partition `execute` cannot adopt a
    /// later session's epoch.
    capture_epoch: u64,
    props: Arc<PlanProperties>,
}

impl RssProbeExec {
    fn new(input: Arc<dyn ExecutionPlan>, ordinal: usize, operator: &'static str) -> Self {
        Self {
            props: Arc::clone(input.properties()),
            input,
            ordinal,
            operator,
            capture_epoch: stamp_capture_epoch().unwrap_or(0),
        }
    }

    fn with_input(
        &self,
        input: Arc<dyn ExecutionPlan>,
        ordinal: usize,
        operator: &'static str,
    ) -> Self {
        Self {
            props: Arc::clone(input.properties()),
            input,
            ordinal,
            operator,
            capture_epoch: self.capture_epoch,
        }
    }
}

impl fmt::Debug for RssProbeExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OperatorRssProbeExec")
            .field("ordinal", &self.ordinal)
            .field("operator", &self.operator)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for RssProbeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "OperatorRssProbeExec: ordinal={}, operator={}",
            self.ordinal, self.operator
        )
    }
}

impl ExecutionPlan for RssProbeExec {
    fn name(&self) -> &str {
        "OperatorRssProbeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children
            .pop()
            .ok_or_else(|| DataFusionError::Internal("RSS probe needs one child".into()))?;
        Ok(Arc::new(self.with_input(
            input,
            self.ordinal,
            self.operator,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let epoch = self.capture_epoch;
        let before = current_rss_bytes();
        let stream = self.input.execute(partition, context)?;
        {
            let mut state = CAPTURE
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if session_active_locked(&state, epoch) {
                if let Some(operator) = state
                    .snapshot
                    .operator_rss
                    .iter_mut()
                    .find(|operator| operator.ordinal == self.ordinal)
                {
                    operator.before_bytes = match (operator.before_bytes, before) {
                        (0, value) | (value, 0) => value,
                        (left, right) => left.min(right),
                    };
                    operator.peak_bytes = operator.peak_bytes.max(before);
                } else {
                    state.snapshot.operator_rss.push(OperatorRssSnapshot {
                        ordinal: self.ordinal,
                        operator: self.operator,
                        before_bytes: before,
                        peak_bytes: before,
                        after_bytes: 0,
                    });
                }
            }
        }
        record_operator_rss(epoch, self.ordinal, false);
        Ok(Box::pin(RssProbeStream {
            schema: stream.schema(),
            inner: stream,
            ordinal: self.ordinal,
            capture_epoch: epoch,
        }))
    }
}

struct RssProbeStream {
    schema: SchemaRef,
    inner: SendableRecordBatchStream,
    ordinal: usize,
    capture_epoch: u64,
}

impl Stream for RssProbeStream {
    type Item = Result<arrow::array::RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let result = Pin::new(&mut self.inner).poll_next(cx);
        record_operator_rss(self.capture_epoch, self.ordinal, false);
        result
    }
}

impl Drop for RssProbeStream {
    fn drop(&mut self) {
        record_operator_rss(self.capture_epoch, self.ordinal, true);
    }
}

impl RecordBatchStream for RssProbeStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

fn record_operator_rss(epoch: u64, ordinal: usize, released: bool) {
    let rss = current_rss_bytes();
    let mut state = CAPTURE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if !session_active_locked(&state, epoch) {
        return;
    }
    if let Some(operator) = state
        .snapshot
        .operator_rss
        .iter_mut()
        .find(|operator| operator.ordinal == ordinal)
    {
        operator.peak_bytes = operator.peak_bytes.max(rss);
        if released {
            operator.after_bytes = rss;
        }
    }
}

#[cfg(target_os = "linux")]
fn current_rss_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status.lines().find_map(|line| {
                line.strip_prefix("VmRSS:")
                    .and_then(|value| value.trim().trim_end_matches(" kB").trim().parse().ok())
                    .map(|kb: u64| kb.saturating_mul(1024))
            })
        })
        .unwrap_or(0)
}

#[cfg(not(target_os = "linux"))]
const fn current_rss_bytes() -> u64 {
    0
}

fn collect_expr_columns(expr: &Arc<dyn PhysicalExpr>, required: &mut BTreeSet<usize>) {
    required.extend(
        collect_columns(expr)
            .into_iter()
            .map(|column| column.index()),
    );
}

/// Narrow a variable-length expansion to the columns that are read.
///
/// The traversal reads the seed column and the bound destination, and carries
/// every other input column into each emitted path for the parent. So the input
/// is asked for the seed, the bound destination and the columns the parent
/// demands; a nullable input column nobody reads is not copied per path. The
/// trailing edge list is optional too, and it is the one column that reads the
/// edge file.
fn rewrite_var_len_materialization(
    plan: &Arc<dyn ExecutionPlan>,
    var_len: &VarLenExpandExec,
    required: &BTreeSet<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let child_required = var_len.input_demand(required);
    let child = rewrite_materialization(Arc::clone(plan.children()[0]), &child_required)?;
    let rebuilt = Arc::clone(plan).replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    let var_len = rebuilt.downcast_ref::<VarLenExpandExec>().ok_or_else(|| {
        DataFusionError::Internal("VarLenExpandExec rewrite changed physical type".into())
    })?;
    Ok(var_len.with_required_output(required))
}

/// The input rows are copied once per element, so the columns nobody reads are
/// the cost. The list column stays demanded: the explode needs it even when the
/// parent does not.
fn rewrite_unwind_materialization(
    plan: &Arc<dyn ExecutionPlan>,
    unwind: &UnwindExec,
    required: &BTreeSet<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let child_required = unwind.input_demand(required)?;
    let child = rewrite_materialization(Arc::clone(plan.children()[0]), &child_required)?;
    let rebuilt = Arc::clone(plan).replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )?;
    let unwind = rebuilt.downcast_ref::<UnwindExec>().ok_or_else(|| {
        DataFusionError::Internal("UnwindExec rewrite changed physical type".into())
    })?;
    Ok(unwind.with_required_output(required.clone()))
}

/// A global aggregate reads the columns its expressions, orderings and filters
/// name; a grouped one keeps every input column.
fn rewrite_aggregate_materialization(
    plan: &Arc<dyn ExecutionPlan>,
    aggregate: &AggregateExec,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut child_required = BTreeSet::new();
    if aggregate.group_expr().is_empty()
        && matches!(
            aggregate.mode(),
            datafusion::physical_plan::aggregates::AggregateMode::Single
                | datafusion::physical_plan::aggregates::AggregateMode::SinglePartitioned
                | datafusion::physical_plan::aggregates::AggregateMode::Partial
        )
    {
        for aggr in aggregate.aggr_expr() {
            for expr in aggr.expressions() {
                collect_expr_columns(&expr, &mut child_required);
            }
            for order in aggr.order_bys() {
                collect_expr_columns(&order.expr, &mut child_required);
            }
        }
        for filter in aggregate.filter_expr().iter().flatten() {
            collect_expr_columns(filter, &mut child_required);
        }
    } else {
        child_required = (0..aggregate.input().schema().fields().len()).collect();
    }
    let child = rewrite_materialization(Arc::clone(aggregate.input()), &child_required)?;
    Arc::clone(plan).replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// Propagate exact physical output demand through operators whose column
/// dependency is explicit. Unknown and multi-input operators are conservative
/// barriers and require every child column.
fn rewrite_materialization(
    plan: Arc<dyn ExecutionPlan>,
    required: &BTreeSet<usize>,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let mut child_required = BTreeSet::new();
        for &output in required {
            if let Some(expr) = projection.expr().get(output) {
                collect_expr_columns(&expr.expr, &mut child_required);
            }
        }
        let child = rewrite_materialization(Arc::clone(projection.input()), &child_required)?;
        return plan.replace_children(
            vec![child],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        );
    }

    if let Some(unwind) = plan.downcast_ref::<UnwindExec>() {
        return rewrite_unwind_materialization(&plan, unwind, required);
    }

    let mut child_required = required.clone();
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        // A FilterExec may carry DataFusion's own output projection. Its
        // output ordinals are not input ordinals: map terminal demand through
        // that projection before adding predicate dependencies. Treating the
        // ordinals as identical silently selected an earlier same-named field
        // in multi-hop plans (for example `a.node_uuid` instead of
        // `c.node_uuid`) and allowed the demanded destination identity to be
        // replaced with an unused placeholder.
        if let Some(projection) = filter.projection() {
            child_required = required
                .iter()
                .filter_map(|output| projection.get(*output).copied())
                .collect();
        }
        collect_expr_columns(filter.predicate(), &mut child_required);
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        for expr in sort.expr() {
            collect_expr_columns(&expr.expr, &mut child_required);
        }
    }

    if let Some(expand) = plan.downcast_ref::<ExpandExec>() {
        let mut input_required = required
            .iter()
            .copied()
            .filter(|index| *index < expand.input_width)
            .collect::<BTreeSet<_>>();
        input_required.insert(expand.src_col_idx);
        input_required.extend(expand.bound_dst_col_idx);
        let child = rewrite_materialization(Arc::clone(&expand.input), &input_required)?;
        let rebuilt = plan.replace_children(
            vec![child],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        let expand = rebuilt.downcast_ref::<ExpandExec>().ok_or_else(|| {
            DataFusionError::Internal("ExpandExec rewrite changed physical type".into())
        })?;
        let mask = (0..expand.schema().fields().len())
            .map(|index| required.contains(&index))
            .collect();
        return Ok(expand.with_required_output(mask));
    }

    if let Some(var_len) = plan.downcast_ref::<VarLenExpandExec>() {
        return rewrite_var_len_materialization(&plan, var_len, required);
    }

    if let Some(aggregate) = plan.downcast_ref::<AggregateExec>() {
        return rewrite_aggregate_materialization(&plan, aggregate);
    }

    if let Some(rewritten) = rewrite_join_materialization(&plan, required)? {
        return Ok(rewritten);
    }

    let children = plan.children();
    if children.len() != 1 {
        let rewritten = children
            .into_iter()
            .map(|child| {
                let all = (0..child.schema().fields().len()).collect::<BTreeSet<_>>();
                rewrite_materialization(Arc::clone(child), &all)
            })
            .collect::<Result<Vec<_>>>()?;
        return if rewritten.is_empty() {
            Ok(plan)
        } else {
            plan.replace_children(
                rewritten,
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
        };
    }
    let child = children[0];
    let next = if materialization_transparent(plan.as_ref()) {
        child_required
    } else {
        (0..child.schema().fields().len()).collect()
    };
    let child = rewrite_materialization(Arc::clone(child), &next)?;
    plan.replace_children(
        vec![child],
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// Demand through a correlated sub-plan and the seed leaf that feeds it.
///
/// A correlated `OPTIONAL MATCH` seeds its sub-plan with its own outer rows, and
/// an anchored expansion seeds its expansion with its input rows; either
/// sub-plan reads only some of their columns. The seed leaf records what the
/// sub-plan above it asks for; the join rewrites the sub-plan first to learn
/// which columns that is, then asks its outer input for them on top of its own
/// demand. Without this an anchored expansion was a barrier, and every hop in
/// it materialised every column, decoding whole destination node records for
/// a label test. Returns `None` when `plan` is none of these.
fn rewrite_correlated_materialization(
    plan: &Arc<dyn ExecutionPlan>,
    required: &BTreeSet<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    use crate::CorrelatedSeedExec;
    use crate::row_exec::correlated_seed_demand;

    if let Some(seed) = plan.downcast_ref::<CorrelatedSeedExec>() {
        return Ok(Some(Arc::new(seed.with_demand(required.clone()))));
    }
    let (seed, (mut left_required, right_required)) =
        if let Some(optional) = plan.downcast_ref::<OptionalMatchExec>() {
            let Some(seed) = optional.correlated_seed_id() else {
                return Ok(None);
            };
            (seed, optional.input_demand(required))
        } else if let Some(anchored) = plan.downcast_ref::<crate::AnchoredExpansionExec>() {
            // An anchored expansion is seeded with its input rows the same way.
            (anchored.seed(), anchored.input_demand(required))
        } else {
            return Ok(None);
        };
    let children = plan.children();
    let right = rewrite_materialization(Arc::clone(children[1]), &right_required)?;
    left_required.extend(correlated_seed_demand(&right, seed));
    let left = rewrite_materialization(Arc::clone(children[0]), &left_required)?;
    Arc::clone(plan)
        .replace_children(
            vec![left, right],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .map(Some)
}

/// Split demand across the two inputs of an `OPTIONAL MATCH` or a hash join
/// whose output is its left columns followed by its right columns.
///
/// `OptionalMatchExec` and the inner-style `HashJoinExec` read only the key,
/// filter and demanded output columns of each input, so a one-hop expansion
/// below them keeps its precise mask instead of reading the edge file for a
/// barrier. Any other join type (semi, anti, mark) keeps the barrier. Returns
/// `None` when `plan` is not one of the two.
fn rewrite_join_materialization(
    plan: &Arc<dyn ExecutionPlan>,
    required: &BTreeSet<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(rewritten) = rewrite_correlated_materialization(plan, required)? {
        return Ok(Some(rewritten));
    }
    let (left_required, right_required) =
        if let Some(optional) = plan.downcast_ref::<OptionalMatchExec>() {
            optional.input_demand(required)
        } else if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
            match hash_join_input_demand(join, required) {
                Some(demand) => demand,
                None => return Ok(None),
            }
        } else {
            return Ok(None);
        };
    let children = plan.children();
    let left = rewrite_materialization(Arc::clone(children[0]), &left_required)?;
    let right = rewrite_materialization(Arc::clone(children[1]), &right_required)?;
    Arc::clone(plan)
        .replace_children(
            vec![left, right],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
        .map(Some)
}

/// The columns a hash join reads from its left and right inputs to produce
/// `required` output columns, or `None` for a join type whose output is not
/// left columns followed by right columns.
fn hash_join_input_demand(
    join: &HashJoinExec,
    required: &BTreeSet<usize>,
) -> Option<(BTreeSet<usize>, BTreeSet<usize>)> {
    if !matches!(
        join.join_type(),
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
    ) {
        return None;
    }
    let left_width = join.left().schema().fields().len();
    // The output may be a projection of the join schema (left ++ right).
    let joined = match &join.projection {
        Some(projection) => required
            .iter()
            .filter_map(|output| projection.get(*output).copied())
            .collect(),
        None => required.clone(),
    };
    let mut left = BTreeSet::new();
    let mut right = BTreeSet::new();
    for index in joined {
        match index.checked_sub(left_width) {
            Some(right_index) => right.insert(right_index),
            None => left.insert(index),
        };
    }
    for (left_key, right_key) in join.on() {
        collect_expr_columns(left_key, &mut left);
        collect_expr_columns(right_key, &mut right);
    }
    for column in join
        .filter()
        .map_or(&[][..], |filter| filter.column_indices())
    {
        match column.side {
            JoinSide::Left => left.insert(column.index),
            JoinSide::Right => right.insert(column.index),
            JoinSide::None => return None,
        };
    }
    Some((left, right))
}

fn materialization_transparent(plan: &dyn ExecutionPlan) -> bool {
    plan.downcast_ref::<FilterExec>().is_some()
        || plan.downcast_ref::<SortExec>().is_some()
        || plan.downcast_ref::<GlobalLimitExec>().is_some()
        || plan.downcast_ref::<LocalLimitExec>().is_some()
        || plan.downcast_ref::<CoalescePartitionsExec>().is_some()
        || plan.downcast_ref::<RepartitionExec>().is_some()
        // DataFusion wraps a leaf such as a correlated seed in it; it passes
        // batches through unchanged.
        || plan
            .downcast_ref::<datafusion::physical_plan::coop::CooperativeExec>()
            .is_some()
}

fn find_terminal_demand(plan: &Arc<dyn ExecutionPlan>) -> Option<TerminalDemand> {
    if let Some(limit) = plan.downcast_ref::<GlobalLimitExec>() {
        let fetch = limit.fetch()?;
        return Some(TerminalDemand {
            batch_goal: limit.skip().saturating_add(fetch),
            cancel_after: fetch,
        });
    }
    if is_fetch_transparent(plan.as_ref())
        && let Some(fetch) = plan.fetch()
    {
        return Some(TerminalDemand {
            batch_goal: fetch,
            cancel_after: fetch,
        });
    }
    if is_fetch_transparent(plan.as_ref()) {
        let children = plan.children();
        if children.len() == 1 {
            return find_terminal_demand(children[0]);
        }
    }
    None
}

fn is_fetch_transparent(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<GlobalLimitExec>()
        || plan.is::<LocalLimitExec>()
        || plan.is::<CoalescePartitionsExec>()
        || plan.is::<FilterExec>()
        || plan.is::<ProjectionExec>()
        || plan.is::<RepartitionExec>()
        || plan.is::<ExpandExec>()
        || plan.is::<crate::fast_path::FastPathFallbackExec>()
}

/// Whether a fixed hop is reachable without crossing a semantic boundary.
/// This is intentionally stricter than a whole-tree search: an exchange above
/// a sort/join/aggregate must not be treated as part of the bounded pipeline.
fn contains_demand_expand(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if plan.is::<ExpandExec>() {
        return true;
    }
    is_fetch_transparent(plan.as_ref()) && plan.children().into_iter().any(contains_demand_expand)
}

/// Whether the plan contains a fixed hop whose physical columns can be
/// narrowed. Materialization demand is independent of bounded-fetch demand:
/// it may safely cross an order-preserving sort even though cancellation must
/// stop at that blocking boundary.
fn contains_materializable_expand(plan: &Arc<dyn ExecutionPlan>) -> bool {
    plan.is::<ExpandExec>()
        || plan.is::<VarLenExpandExec>()
        || plan.is::<UnwindExec>()
        || plan
            .children()
            .into_iter()
            .any(contains_materializable_expand)
}

fn rewrite_bounded(
    plan: Arc<dyn ExecutionPlan>,
    batch_goal: usize,
    demand: Arc<QueryDemand>,
    filter_ordinal: &mut usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>()
        && !repartition.preserve_order()
        && matches!(repartition.partitioning(), Partitioning::RoundRobinBatch(_))
        && contains_demand_expand(repartition.input())
    {
        return rewrite_bounded(
            Arc::clone(repartition.input()),
            batch_goal,
            demand,
            filter_ordinal,
        );
    }

    if !is_fetch_transparent(plan.as_ref()) {
        return Ok(plan); // fail closed at blockers and unknown nodes
    }

    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let ordinal = *filter_ordinal;
        *filter_ordinal += 1;
        let uniqueness = filter
            .predicate()
            .downcast_ref::<ScalarFunctionExpr>()
            .is_some_and(|function| function.name() == "cypher_relationship_disjoint");
        let child = rewrite_bounded(
            Arc::clone(filter.input()),
            batch_goal,
            Arc::clone(&demand),
            filter_ordinal,
        )?;
        let child = if capture_enabled() {
            Arc::new(ProbeExec::new(child, ordinal, uniqueness, true)) as _
        } else {
            child
        };
        let rebuilt = Arc::clone(&plan).replace_children(
            vec![child],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
        return if capture_enabled() {
            Ok(Arc::new(ProbeExec::new(
                rebuilt, ordinal, uniqueness, false,
            )))
        } else {
            Ok(rebuilt)
        };
    }

    let children = plan.children();
    let mut rewritten_children = Vec::with_capacity(children.len());
    for child in children {
        rewritten_children.push(rewrite_bounded(
            Arc::clone(child),
            batch_goal,
            Arc::clone(&demand),
            filter_ordinal,
        )?);
    }
    let rebuilt = if rewritten_children.is_empty() {
        plan
    } else {
        plan.replace_children(
            rewritten_children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?
    };
    if let Some(expand) = rebuilt.downcast_ref::<ExpandExec>() {
        // A demanded hop is one pull stream: the demand, the soft batch goal
        // and the cancellation point are counted across every row it emits, and
        // an unordered limit takes whichever rows arrive first. An expansion
        // over several input partitions would pull them concurrently, so the
        // bounded plan reads its input through one stream instead.
        let rebuilt = if expand.input.output_partitioning().partition_count() > 1 {
            let single: Arc<dyn ExecutionPlan> =
                Arc::new(CoalescePartitionsExec::new(Arc::clone(&expand.input)));
            Arc::clone(&rebuilt).replace_children(
                vec![single],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?
        } else {
            rebuilt
        };
        let expand = rebuilt.downcast_ref::<ExpandExec>().ok_or_else(|| {
            DataFusionError::Internal("ExpandExec rewrite changed physical type".into())
        })?;
        return Ok(expand.with_demand(batch_goal, demand));
    }
    Ok(rebuilt)
}

struct ProbeExec {
    input: Arc<dyn ExecutionPlan>,
    ordinal: usize,
    uniqueness: bool,
    input_side: bool,
    capture_epoch: u64,
    props: Arc<PlanProperties>,
}

impl ProbeExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        ordinal: usize,
        uniqueness: bool,
        input_side: bool,
    ) -> Self {
        let props = Arc::clone(input.properties());
        Self {
            capture_epoch: stamp_capture_epoch().unwrap_or(0),
            input,
            ordinal,
            uniqueness,
            input_side,
            props,
        }
    }
}

impl fmt::Debug for ProbeExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DemandProbeExec")
            .field("ordinal", &self.ordinal)
            .field("input_side", &self.input_side)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ProbeExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "DemandProbeExec: filter={}, side={}",
            self.ordinal,
            if self.input_side { "input" } else { "output" }
        )
    }
}

impl ExecutionPlan for ProbeExec {
    fn name(&self) -> &str {
        "DemandProbeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children
            .pop()
            .ok_or_else(|| DataFusionError::Internal("DemandProbeExec needs one child".into()))?;
        let props = Arc::clone(input.properties());
        Ok(Arc::new(Self {
            input,
            ordinal: self.ordinal,
            uniqueness: self.uniqueness,
            input_side: self.input_side,
            capture_epoch: self.capture_epoch,
            props,
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self.input.execute(partition, context)?;
        Ok(Box::pin(ProbeStream {
            schema: stream.schema(),
            inner: stream,
            ordinal: self.ordinal,
            uniqueness: self.uniqueness,
            input_side: self.input_side,
            capture_epoch: self.capture_epoch,
        }))
    }
}

struct ProbeStream {
    schema: SchemaRef,
    inner: SendableRecordBatchStream,
    ordinal: usize,
    uniqueness: bool,
    input_side: bool,
    capture_epoch: u64,
}

impl Stream for ProbeStream {
    type Item = Result<arrow::array::RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                record_filter(
                    self.capture_epoch,
                    self.ordinal,
                    self.uniqueness,
                    self.input_side,
                    batch.num_rows(),
                );
                Poll::Ready(Some(Ok(batch)))
            }
            other => other,
        }
    }
}

impl RecordBatchStream for ProbeStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

struct DemandGuardExec {
    input: Arc<dyn ExecutionPlan>,
    demand: Arc<QueryDemand>,
    cancel_after: usize,
    props: Arc<PlanProperties>,
}

impl DemandGuardExec {
    fn new(input: Arc<dyn ExecutionPlan>, demand: Arc<QueryDemand>, cancel_after: usize) -> Self {
        let props = Arc::clone(input.properties());
        Self {
            input,
            demand,
            cancel_after,
            props,
        }
    }
}

impl fmt::Debug for DemandGuardExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DemandGuardExec")
            .field("cancel_after", &self.cancel_after)
            .finish_non_exhaustive()
    }
}

impl DisplayAs for DemandGuardExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "DemandGuardExec: cancel_after={}", self.cancel_after)
    }
}

impl ExecutionPlan for DemandGuardExec {
    fn name(&self) -> &str {
        "DemandGuardExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &std::sync::Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let input = children
            .pop()
            .ok_or_else(|| DataFusionError::Internal("DemandGuardExec needs one child".into()))?;
        Ok(Arc::new(Self::new(
            input,
            Arc::clone(&self.demand),
            self.cancel_after,
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if self.cancel_after == 0 {
            return Ok(Box::pin(
                datafusion::physical_plan::stream::EmptyRecordBatchStream::new(self.schema()),
            ));
        }
        let stream = self.input.execute(partition, context)?;
        Ok(Box::pin(DemandGuardStream {
            schema: stream.schema(),
            inner: Some(stream),
            demand: Arc::clone(&self.demand),
            cancel_after: self.cancel_after,
            finishing: false,
        }))
    }
}

struct DemandGuardStream {
    schema: SchemaRef,
    inner: Option<SendableRecordBatchStream>,
    demand: Arc<QueryDemand>,
    cancel_after: usize,
    finishing: bool,
}

impl Stream for DemandGuardStream {
    type Item = Result<arrow::array::RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finishing {
            return self.demand.poll_quiescent(cx).map(|()| None);
        }
        let Some(inner) = self.inner.as_mut() else {
            return Poll::Ready(None);
        };
        match Pin::new(inner).poll_next(cx) {
            Poll::Ready(Some(Ok(batch))) => {
                if self
                    .demand
                    .observe_output(batch.num_rows(), self.cancel_after)
                {
                    self.demand.cancel();
                    self.inner.take();
                    self.finishing = true;
                }
                Poll::Ready(Some(Ok(batch)))
            }
            Poll::Ready(Some(Err(error))) => {
                self.demand.cancel();
                self.inner.take();
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => {
                self.demand.cancel();
                self.inner.take();
                self.finishing = true;
                self.demand.poll_quiescent(cx).map(|()| None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for DemandGuardStream {
    fn drop(&mut self) {
        self.demand.cancel();
        self.inner.take();
    }
}

impl RecordBatchStream for DemandGuardStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

fn hydration_metrics(plan: &Arc<dyn ExecutionPlan>, result: &mut BTreeMap<String, u64>) {
    if plan
        .downcast_ref::<crate::path_hydration::HydrationExec>()
        .is_some()
        && let Some(metrics) = plan.metrics()
    {
        for metric in metrics.iter() {
            let value = metric.value();
            *result.entry(value.name().to_owned()).or_default() += value.as_usize() as u64;
        }
    }
    for child in plan.children() {
        hydration_metrics(child, result);
    }
}

pub(crate) fn record_edge_owner_work(
    work: &graphforge_storage::EdgeOwnerProbeWork,
    target_count: usize,
) {
    record_property_write_work(
        &[
            ("owner_batches", 1),
            ("owner_targets", target_count as u64),
            ("owner_candidate_routes", work.candidate_routes as u64),
            ("owner_target_memberships", work.target_memberships as u64),
            ("owner_physical_bytes", work.physical_bytes),
            ("owner_authentication_bytes", work.authentication_bytes),
            ("owner_snapshot_bytes", work.authenticated_snapshot_bytes),
            ("owner_rows", work.physical_rows),
            ("owner_fragments", work.fragments_considered),
            ("owner_row_groups", work.row_groups_considered),
        ],
        &[
            ("owner_target_peak", target_count as u64),
            ("owner_decoder_peak_bytes", work.decoder_peak_bytes),
            (
                "owner_snapshot_peak_bytes",
                work.authenticated_snapshot_peak_bytes,
            ),
        ],
    );
}

pub(crate) fn record_replacement_key_work(
    work: &graphforge_storage::PropertyOverlayMetrics,
    target_count: usize,
) {
    record_property_write_work(
        &[
            ("replacement_batches", 1),
            ("replacement_targets", target_count as u64),
            ("replacement_physical_bytes", work.physical_bytes),
            (
                "replacement_authentication_bytes",
                work.authentication_bytes,
            ),
            (
                "replacement_snapshot_bytes",
                work.authenticated_snapshot_bytes,
            ),
            ("replacement_rows", work.physical_rows),
            ("replacement_fragments", work.fragments_considered),
        ],
        &[
            ("replacement_target_peak", target_count as u64),
            ("replacement_decoder_peak_bytes", work.decoder_peak_bytes),
            (
                "replacement_snapshot_peak_bytes",
                work.authenticated_snapshot_peak_bytes,
            ),
        ],
    );
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::task::Context;

    use arrow::datatypes::Schema;
    use datafusion::physical_optimizer::PhysicalOptimizerRule;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::limit::GlobalLimitExec;
    use datafusion::physical_plan::stream::EmptyRecordBatchStream;

    use super::*;

    #[test]
    fn correlated_optional_match_demands_the_outer_columns_its_sub_plan_reads() {
        use arrow::datatypes::{DataType, Field};
        use datafusion::common::DFSchema;
        use datafusion::logical_expr::LogicalPlanBuilder;
        use datafusion::logical_expr::logical_plan::LogicalTableSource;
        use datafusion::physical_expr::expressions::Column;
        use graphforge_plan::{CorrelatedSeedNode, OptionalMatchNode};

        use crate::row_exec::{CorrelatedSeedExec, OptionalMatchExec};

        let outer_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt64, false),
            Field::new("b", DataType::UInt64, false),
            Field::new("c", DataType::UInt64, false),
        ]));
        let inner_schema = Arc::new(Schema::new(vec![
            Field::new("a", DataType::UInt64, false),
            Field::new("x", DataType::UInt64, false),
        ]));
        let scan = |name: &str, schema: &Arc<Schema>| {
            let source = Arc::new(LogicalTableSource::new(Arc::clone(schema)));
            Arc::new(
                LogicalPlanBuilder::scan(name, source, None)
                    .unwrap()
                    .build()
                    .unwrap(),
            )
        };
        let seed_node = |schema: &Arc<Schema>| {
            CorrelatedSeedNode::new(Arc::new(
                DFSchema::try_from_qualified_schema("var_0", schema).unwrap(),
            ))
        };
        let seed = seed_node(&outer_schema);
        // The outer rows join the sub-plan's column 0 on column 0 and the output
        // appends the sub-plan's column 1: output columns are a, b, c, x.
        let node = OptionalMatchNode::new(
            scan("var_0", &outer_schema),
            scan("var_1", &inner_schema),
            vec![(0, 0)],
            vec![1],
        )
        .with_correlated_seed(seed.id());

        // The sub-plan reads outer columns `a` and `c` through its seed leaf.
        let seed_leaf: Arc<dyn ExecutionPlan> = Arc::new(CorrelatedSeedExec::new(&seed));
        let inner: Arc<dyn ExecutionPlan> = Arc::new(
            ProjectionExec::try_new(
                vec![
                    (
                        Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                        "a".to_owned(),
                    ),
                    (Arc::new(Column::new("c", 2)), "x".to_owned()),
                ],
                seed_leaf,
            )
            .unwrap(),
        );
        // A stand-in outer leaf of another seed records what it is asked for.
        let outer: Arc<dyn ExecutionPlan> =
            Arc::new(CorrelatedSeedExec::new(&seed_node(&outer_schema)));
        let optional: Arc<dyn ExecutionPlan> =
            Arc::new(OptionalMatchExec::new(&node, outer, inner));

        let demanded = |required: &[usize]| {
            let required = required.iter().copied().collect::<BTreeSet<_>>();
            let rewritten = rewrite_materialization(Arc::clone(&optional), &required).unwrap();
            let children = rewritten.children();
            let leaf_demand = |plan: &Arc<dyn ExecutionPlan>| {
                let mut pending = vec![Arc::clone(plan)];
                while let Some(plan) = pending.pop() {
                    if let Some(leaf) = plan.downcast_ref::<CorrelatedSeedExec>() {
                        return leaf.demanded_columns().into_iter().collect::<Vec<_>>();
                    }
                    pending.extend(plan.children().into_iter().cloned());
                }
                panic!("no seed leaf");
            };
            (leaf_demand(children[0]), leaf_demand(children[1]))
        };

        // Output `x` needs the key and what the sub-plan reads: `a` and `c`,
        // never the unread `b`, from both the outer input and the seed.
        assert_eq!(demanded(&[3]), (vec![0, 2], vec![0, 2]));
        // The outer's own output columns widen only the outer input.
        assert_eq!(demanded(&[1, 3]), (vec![0, 1, 2], vec![0, 2]));
    }

    #[test]
    fn capture_accounts_for_every_hop_filter_and_storage_outcome() {
        use graphforge_storage::io_stats::{
            FilteredReadObserver, FilteredReadPruning, FilteredReadStrategy, FilteredReadTable,
        };

        // Process-global capture must not interleave with other capture users.
        let _guard = CAPTURE_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        reset();
        let epoch = capture_epoch();
        record_input(epoch, 12, 3);
        record_candidates(epoch, 12, 7);
        record_emitted(epoch, 12, 2);
        record_filter(epoch, 4, true, true, 7);
        record_filter(epoch, 4, true, false, 2);

        let observer = HopReadObserver::new(12);
        for table in [FilteredReadTable::Edge, FilteredReadTable::Node] {
            observer.read_started(table);
            observer.rows_scanned(table, 11);
            observer.read_completed(table, 5, true);
            observer.read_failed(table);
        }
        for strategy in [
            FilteredReadStrategy::DenseRowSelection,
            FilteredReadStrategy::RowGroupPredicate,
            FilteredReadStrategy::FullFallback,
        ] {
            observer.pruning(
                FilteredReadTable::Node,
                FilteredReadPruning {
                    strategy,
                    row_groups_considered: 9,
                    row_groups_selected: 4,
                    pages_considered: 8,
                    pages_selected: 3,
                    page_rows_selected: 6_144,
                    exact_rows_selected: 2,
                    metadata_fallbacks: 1,
                    validation_fallbacks: 1,
                },
            );
        }
        observer.pruning(
            FilteredReadTable::Edge,
            FilteredReadPruning {
                strategy: FilteredReadStrategy::DenseRowSelection,
                row_groups_considered: 99,
                row_groups_selected: 99,
                pages_considered: 99,
                pages_selected: 99,
                page_rows_selected: 99,
                exact_rows_selected: 99,
                metadata_fallbacks: 99,
                validation_fallbacks: 99,
            },
        );

        let captured = snapshot();
        let hop = &captured.hops[&12];
        assert_eq!((hop.input_batches, hop.input_rows), (1, 3));
        assert_eq!((hop.candidates_generated, hop.rows_emitted), (7, 2));
        assert_eq!(
            (
                hop.edge_reads_started,
                hop.edge_reads_completed,
                hop.edge_reads_failed
            ),
            (1, 1, 1)
        );
        assert_eq!(
            (
                hop.node_reads_started,
                hop.node_reads_completed,
                hop.node_reads_failed
            ),
            (1, 1, 1)
        );
        assert_eq!(
            (
                hop.edge_rows_scanned,
                hop.edge_rows_returned,
                hop.edge_full_reads
            ),
            (11, 5, 1)
        );
        assert_eq!(
            (
                hop.node_rows_scanned,
                hop.node_rows_returned,
                hop.node_full_reads
            ),
            (11, 5, 1)
        );
        assert_eq!(
            (
                hop.node_dense_row_selection_reads,
                hop.node_row_group_predicate_reads
            ),
            (1, 1)
        );
        assert_eq!(
            (hop.node_row_groups_considered, hop.node_row_groups_selected),
            (27, 12)
        );
        assert_eq!(
            (hop.node_pages_considered, hop.node_pages_selected),
            (24, 9)
        );
        assert_eq!(hop.node_page_rows_selected, 3 * 6_144);
        assert_eq!(
            (
                hop.node_exact_rows_selected,
                hop.node_metadata_fallbacks,
                hop.node_validation_fallbacks
            ),
            (6, 3, 3)
        );
        assert_eq!(
            (
                captured.filters[&4].input_rows,
                captured.filters[&4].output_rows
            ),
            (7, 2)
        );

        disable();
        record_input(epoch, 12, 100);
        assert_eq!(snapshot(), captured);
    }

    #[test]
    fn stale_capture_epoch_cannot_pollute_next_session() {
        let _guard = CAPTURE_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let mut stale_epoch = 0_u64;
        let ((), first) = capture(|| {
            stale_epoch = capture_epoch();
            record_input(stale_epoch, 1, 1024);
            record_candidates(stale_epoch, 1, 4310);
            record_emitted(stale_epoch, 1, 4300);
        });
        assert_eq!(first.hops[&1].rows_emitted, 4300);

        let ((), second) = capture(|| {
            let epoch = capture_epoch();
            assert_ne!(epoch, stale_epoch);
            record_identity_projection(
                epoch,
                1,
                100,
                1,
                &graphforge_storage::V4OrdinalLookupMetrics::default(),
            );
            record_emitted(epoch, 1, 1000);
            // Simulate a deferred one-hop expand drop from the prior session.
            record_input(stale_epoch, 1, 1024);
            record_candidates(stale_epoch, 1, 4310);
            record_emitted(stale_epoch, 1, 4300);
            record_operator_rss(stale_epoch, 0, true);
        });

        let hop = &second.hops[&1];
        assert_eq!(hop.rows_emitted, 1000);
        assert_eq!(hop.input_rows, 0);
        assert_eq!(hop.candidates_generated, 0);
        assert_eq!(hop.projected_rows, 100);
        assert!(second.operator_rss.is_empty());
    }

    #[test]
    fn plan_stamped_epoch_ignores_later_global_epoch() {
        let _guard = CAPTURE_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let mut plan_epoch = 0_u64;
        let ((), _first) = capture(|| {
            plan_epoch = capture_epoch();
            // Simulate FixedHopDemandRule / ExpandExec construction under this session.
            record_input(plan_epoch, 1, 10);
        });

        let ((), second) = capture(|| {
            let live = capture_epoch();
            assert_ne!(live, plan_epoch);
            record_emitted(live, 1, 1000);
            // Deferred partition execute from the prior plan still carries plan_epoch.
            record_input(plan_epoch, 1, 1024);
            record_candidates(plan_epoch, 1, 4310);
            record_emitted(plan_epoch, 1, 4300);
            record_operator_rss(plan_epoch, 0, false);
            record_operator_rss(plan_epoch, 0, true);
        });

        let hop = &second.hops[&1];
        assert_eq!(hop.rows_emitted, 1000);
        assert_eq!(hop.input_rows, 0);
        assert_eq!(hop.candidates_generated, 0);
        assert!(second.operator_rss.is_empty());
    }

    #[test]
    fn deferred_record_cannot_win_reset_toctou() {
        use std::sync::Barrier;
        use std::thread;

        let _guard = CAPTURE_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        let mut stale_epoch = 0_u64;
        let ((), _first) = capture(|| {
            stale_epoch = capture_epoch();
            record_input(stale_epoch, 1, 1024);
            record_candidates(stale_epoch, 1, 4310);
            record_emitted(stale_epoch, 1, 4300);
        });

        // Hold CAPTURE so a deferred writer can pass an out-of-lock epoch check
        // against the retired session, then observe reset under the same lock.
        let barrier = Arc::new(Barrier::new(2));
        let stale = stale_epoch;
        let writer_barrier = Arc::clone(&barrier);
        let writer = thread::spawn(move || {
            // Wait until the main thread is inside the next capture session.
            writer_barrier.wait();
            record_input(stale, 1, 1024);
            record_candidates(stale, 1, 4310);
            record_emitted(stale, 1, 4300);
            record_operator_rss(stale, 0, true);
        });

        let ((), second) = capture(|| {
            let live = capture_epoch();
            assert_ne!(live, stale_epoch);
            record_emitted(live, 1, 1000);
            barrier.wait();
            // Give the deferred writer a chance to race against this session.
            thread::yield_now();
            thread::sleep(std::time::Duration::from_millis(10));
        });
        writer.join().expect("deferred writer");

        let hop = &second.hops[&1];
        assert_eq!(hop.rows_emitted, 1000);
        assert_eq!(hop.input_rows, 0);
        assert_eq!(hop.candidates_generated, 0);
        assert!(second.operator_rss.is_empty());
    }

    #[test]
    fn adjacency_rebuilds_belong_only_to_the_bound_capture() {
        let _guard = CAPTURE_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (stale, _) = capture(bound_capture_session);
        let ((), captured) = capture(|| {
            let active = bound_capture_session();
            record_adjacency_rebuild();
            // A deferred older plan must not borrow the current poller's epoch.
            with_capture_session(stale, record_adjacency_rebuild);
            with_capture_session(0, record_adjacency_rebuild);
            assert_eq!(bound_capture_session(), active);
            std::thread::spawn(move || {
                record_adjacency_rebuild();
                BOUND_CAPTURE_SESSION.set(stale);
                record_adjacency_rebuild();
                // A query-owned worker carries the plan's epoch explicitly.
                with_capture_session(active, record_adjacency_rebuild);
                assert_eq!(bound_capture_session(), stale);
            })
            .join()
            .expect("peer rebuilds");
        });
        assert_eq!(captured.adjacency_rebuilds, 2);
    }

    #[test]
    fn stamp_capture_epoch_requires_bound_session() {
        let _guard = CAPTURE_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        disable();
        assert!(stamp_capture_epoch().is_none());
        let ((), _captured) = capture(|| {
            assert_eq!(stamp_capture_epoch(), Some(capture_epoch()));
            // Unbound peer thread must not stamp the live session.
            let live = capture_epoch();
            let peer = std::thread::spawn(move || {
                assert!(stamp_capture_epoch().is_none());
                assert_ne!(bound_capture_session(), live);
                assert_eq!(stamp_capture_epoch().unwrap_or(0), 0);
            });
            peer.join().expect("peer");
        });
        assert!(stamp_capture_epoch().is_none());
    }

    #[test]
    fn reset_binds_calling_thread_like_capture() {
        let _guard = CAPTURE_TEST_LOCK
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        disable();
        BOUND_CAPTURE_SESSION.set(0);
        reset();
        let epoch = capture_epoch();
        assert_eq!(bound_capture_session(), epoch);
        assert_eq!(stamp_capture_epoch(), Some(epoch));
        // Legacy reset/execute/disable path must record into this session.
        record_emitted(epoch, 1, 42);
        assert_eq!(snapshot().hops[&1].rows_emitted, 42);
        disable();
        assert_eq!(bound_capture_session(), 0);
        assert!(stamp_capture_epoch().is_none());
    }

    #[test]
    fn quiescence_tracks_live_permits_and_output_thresholds() {
        let demand = Arc::new(QueryDemand::new());
        assert!(!demand.observe_output(2, 3));
        assert!(demand.observe_output(1, 3));

        let permit = demand.begin_read(1).unwrap();
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        assert!(matches!(demand.poll_quiescent(&mut cx), Poll::Pending));
        drop(permit);
        assert!(matches!(demand.poll_quiescent(&mut cx), Poll::Ready(())));
    }

    #[test]
    fn read_permit_double_check_rejects_post_cancellation_work() {
        let demand = Arc::new(QueryDemand::new());
        let permit = demand.begin_read(7).expect("first read is permitted");
        assert_eq!(demand.in_flight_reads.load(Ordering::Acquire), 1);
        assert_eq!(demand.max_in_flight_reads.load(Ordering::Acquire), 1);
        drop(permit);
        assert_eq!(demand.in_flight_reads.load(Ordering::Acquire), 0);
        demand.cancel();
        assert!(demand.is_cancelled());
        assert!(demand.begin_read(7).is_none());
    }

    #[test]
    fn dropping_terminal_stream_cancels_chain() {
        let demand = Arc::new(QueryDemand::new());
        let schema = Arc::new(Schema::empty());
        let stream = DemandGuardStream {
            schema: Arc::clone(&schema),
            inner: Some(Box::pin(EmptyRecordBatchStream::new(schema))),
            demand: Arc::clone(&demand),
            cancel_after: 10,
            finishing: false,
        };
        drop(stream);
        assert!(demand.is_cancelled());
    }

    #[test]
    fn limited_non_traversal_plan_is_not_wrapped() {
        let schema = Arc::new(Schema::empty());
        let empty: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let plan: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(empty, 0, Some(10)));
        let optimized = FixedHopDemandRule
            .optimize(Arc::clone(&plan), &ConfigOptions::new())
            .unwrap();
        assert!(Arc::ptr_eq(&plan, &optimized));
    }

    #[tokio::test]
    async fn demand_wrappers_replace_children_and_enforce_zero_demand() {
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;

        let schema = Arc::new(Schema::empty());
        let child: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let replacement: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));

        let probe = Arc::new(ProbeExec::new(Arc::clone(&child), 4, true, false));
        let probe_error = Arc::clone(&probe)
            .replace_children(
                vec![],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect_err("probe requires one child");
        assert!(matches!(
            probe_error,
            DataFusionError::Internal(message) if message == "DemandProbeExec needs one child"
        ));
        let replaced_probe = probe
            .replace_children(
                vec![Arc::clone(&replacement)],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect("replace probe child");
        assert!(Arc::ptr_eq(replaced_probe.children()[0], &replacement));

        let demand = Arc::new(QueryDemand::new());
        let guard = Arc::new(DemandGuardExec::new(
            Arc::clone(&child),
            Arc::clone(&demand),
            0,
        ));
        let guard_error = Arc::clone(&guard)
            .replace_children(
                vec![],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect_err("guard requires one child");
        assert!(matches!(
            guard_error,
            DataFusionError::Internal(message) if message == "DemandGuardExec needs one child"
        ));
        let replaced_guard = guard
            .replace_children(
                vec![replacement],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )
            .expect("replace guard child");
        assert_eq!(replaced_guard.name(), "DemandGuardExec");

        let context = SessionContext::new();
        let batches = collect(replaced_guard, context.task_ctx())
            .await
            .expect("zero-demand guard returns an empty stream");
        assert!(batches.is_empty());
        assert!(
            !demand.is_cancelled(),
            "zero demand does not start the child"
        );
    }

    #[tokio::test]
    async fn exhausted_child_cancels_demand_and_finishes_quiescently() {
        use datafusion::physical_plan::collect;
        use datafusion::prelude::SessionContext;

        let schema = Arc::new(Schema::empty());
        let child: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(schema));
        let demand = Arc::new(QueryDemand::new());
        let guard: Arc<dyn ExecutionPlan> =
            Arc::new(DemandGuardExec::new(child, Arc::clone(&demand), 10));
        let batches = collect(guard, SessionContext::new().task_ctx())
            .await
            .expect("empty child finishes normally");
        assert!(batches.is_empty());
        assert!(demand.is_cancelled());
        assert_eq!(demand.in_flight_reads.load(Ordering::Acquire), 0);
    }

    #[tokio::test]
    async fn demand_wrappers_expose_diagnostics_and_cancel_on_child_error() {
        use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
        use futures::StreamExt;

        let schema = Arc::new(Schema::empty());
        let child: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(Arc::clone(&schema)));
        let probe: Arc<dyn ExecutionPlan> =
            Arc::new(ProbeExec::new(Arc::clone(&child), 3, true, true));
        assert_eq!(probe.name(), "DemandProbeExec");
        assert!(probe.is::<ProbeExec>());
        assert!(format!("{probe:?}").contains("ordinal: 3"));
        assert!(
            format!(
                "{}",
                datafusion::physical_plan::displayable(probe.as_ref()).one_line()
            )
            .contains("side=input")
        );
        assert_eq!(probe.children().len(), 1);
        assert_eq!(probe.schema(), schema);

        let demand = Arc::new(QueryDemand::new());
        let guard: Arc<dyn ExecutionPlan> =
            Arc::new(DemandGuardExec::new(child, Arc::clone(&demand), 2));
        assert!(guard.is::<DemandGuardExec>());
        assert!(format!("{guard:?}").contains("cancel_after: 2"));
        assert!(
            format!(
                "{}",
                datafusion::physical_plan::displayable(guard.as_ref()).one_line()
            )
            .contains("cancel_after=2")
        );

        let error = DataFusionError::Execution("sentinel child failure".into());
        let inner = RecordBatchStreamAdapter::new(
            Arc::clone(&schema),
            futures::stream::iter(vec![Err(error)]),
        );
        let mut stream = DemandGuardStream {
            schema: Arc::clone(&schema),
            inner: Some(Box::pin(inner)),
            demand: Arc::clone(&demand),
            cancel_after: 2,
            finishing: false,
        };
        let error = stream.next().await.unwrap().unwrap_err();
        assert!(error.to_string().contains("sentinel child failure"));
        assert!(demand.is_cancelled());
        assert!(stream.inner.is_none());
        assert_eq!(stream.schema(), schema);
    }
}

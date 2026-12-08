//! Size the sorted runs of a spilling `ORDER BY` (#1591).
//!
//! DataFusion's external sort reserves twice each buffered input batch, then,
//! when the pool is full, sorts every buffered batch and merges them into one
//! spill run. The merge holds one output-sized chunk of every buffered batch
//! plus that chunk's row-format sort keys. When the input batches are exactly
//! the output batch size, each buffered batch *is* one chunk, so the merge must
//! hold all of the buffered data at once plus its row encoding. For two
//! `FixedSizeBinary(16)` keys that is 74 bytes a row against the 64 reserved,
//! and the merge exhausts a pool the sorter has already filled. The 10 MiB
//! `sort_spill_reservation_bytes` headroom covers the excess only while the pool
//! is below about 70 MiB, which is why small budgets never failed.
//!
//! Coalescing the sort's input into runs several chunks long makes each run's
//! reservation cover its merge chunk and row keys, whatever the pool size or
//! partition count. It changes batch boundaries only: rows, their order within
//! a partition, and partitioning are preserved, and sort results are identical.
//!
//! The input batches the runs are cut from are charged to the pool while they
//! are held, each buffer once for all partitions of the operator. Input batches
//! can share their buffers: the partitions of an exchange, or the rows of an
//! expansion that repeat one list value, can all reference a single large
//! child allocation. Charging every batch its full
//! [`RecordBatch::get_array_memory_size`] counted that allocation once per
//! partition holding a batch of it: eight partitions each holding a batch whose
//! 300 MB list child they all share charged 2.4 GB to a 2 GB pool, which
//! refused the input before the sorts above could spill, although the process
//! held about 1 GB.

use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Context, Poll};

use arrow::array::{Array, AsArray, make_array};
use arrow::compute::concat_batches;
use arrow::datatypes::DataType;
use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::utils::memory::RecordBatchMemoryTracker;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, RecordBatchStream,
    SendableRecordBatchStream,
};
use futures::{Stream, StreamExt};

/// Smallest run target. Below this a run is not reliably larger than one
/// merge chunk plus its row keys for the default 8192-row batch.
const MIN_RUN_BYTES: usize = 1024 * 1024;
/// Largest run target. Bounds the concatenation copy and keeps any one
/// variable-width column far below Arrow's 2 GiB `i32` offset limit.
const MAX_RUN_BYTES: usize = 64 * 1024 * 1024;
/// Fraction of each partition's pool share one run may occupy. The sorter
/// reserves twice a run, so it still buffers several runs before spilling.
const RUNS_PER_PARTITION_SHARE: usize = 16;

/// Run target for a query memory budget shared by `target_partitions` sorts.
#[must_use]
pub(crate) fn sort_run_bytes(memory_budget: usize, target_partitions: usize) -> usize {
    (memory_budget / RUNS_PER_PARTITION_SHARE.saturating_mul(target_partitions.max(1)))
        .clamp(MIN_RUN_BYTES, MAX_RUN_BYTES)
}

/// Physical rule placing a [`SortRunCoalesceExec`] under every full sort.
///
/// Top-k sorts (`fetch` set) keep a bounded heap, never spill, and are left
/// alone, as are the ordered fast paths that replace them.
#[derive(Debug)]
pub(crate) struct SortRunCoalesceRule {
    run_bytes: usize,
}

impl SortRunCoalesceRule {
    pub(crate) fn new(run_bytes: usize) -> Self {
        Self { run_bytes }
    }
}

impl PhysicalOptimizerRule for SortRunCoalesceRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(sort) = node.downcast_ref::<SortExec>() else {
                return Ok(Transformed::no(node));
            };
            let input = Arc::clone(sort.input());
            if sort.fetch().is_some() || input.downcast_ref::<SortRunCoalesceExec>().is_some() {
                return Ok(Transformed::no(node));
            }
            let coalesced: Arc<dyn ExecutionPlan> =
                Arc::new(SortRunCoalesceExec::new(input, self.run_bytes));
            Ok(Transformed::yes(node.replace_children(
                vec![coalesced],
                ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
            )?))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "graphforge_sort_run_coalesce"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Concatenates consecutive input batches of one partition into runs of about
/// `run_bytes`, holding the buffered bytes in the query memory pool.
#[derive(Debug)]
pub(crate) struct SortRunCoalesceExec {
    input: Arc<dyn ExecutionPlan>,
    run_bytes: usize,
    force_sort: bool,
    props: Arc<PlanProperties>,
    /// The input held by the partitions of the current execution.
    retained: Mutex<Weak<RetainedInput>>,
}

/// The input batches every partition of one execution holds, charged to the
/// pool once per buffer however many held batches share it.
#[derive(Debug)]
struct RetainedInput {
    pool: Arc<dyn MemoryPool>,
    /// Charges a buffer when the first held batch references it and releases
    /// it when the last one is released; the reservation holds that total.
    state: Mutex<(RecordBatchMemoryTracker, MemoryReservation)>,
}

impl RetainedInput {
    fn new(pool: &Arc<dyn MemoryPool>) -> Self {
        Self {
            pool: Arc::clone(pool),
            state: Mutex::new((
                RecordBatchMemoryTracker::new(),
                MemoryConsumer::new("SortRunCoalesceInput").register(pool),
            )),
        }
    }

    /// Charge the buffers of `batch` that no held batch already references.
    fn retain(&self, batch: &RecordBatch) -> Result<()> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (tracker, reservation) = &mut *state;
        let added = tracker.count_batch_with_array_overhead(batch);
        reservation.try_grow(added).inspect_err(|_| {
            tracker.uncount_batch_with_array_overhead(batch);
        })
    }

    /// Release the buffers of a retained `batch` that no other held batch
    /// references. Call it before the batch is dropped or handed on.
    fn release(&self, batch: &RecordBatch) {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let (tracker, reservation) = &mut *state;
        reservation.shrink(tracker.uncount_batch_with_array_overhead(batch));
    }
}

impl SortRunCoalesceExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>, run_bytes: usize) -> Self {
        Self::with_force_sort(input, run_bytes, false)
    }

    /// Hide input ordering when the following sort must drain its input before
    /// yielding. SortExec otherwise bypasses materialization at execution time.
    pub(crate) fn with_force_sort(
        input: Arc<dyn ExecutionPlan>,
        run_bytes: usize,
        force_sort: bool,
    ) -> Self {
        let props = if force_sort {
            // Constants and equivalence proofs can also satisfy an ordering.
            // Publish no ordering proof when runtime materialization is required.
            let equivalence = datafusion::physical_expr::EquivalenceProperties::new(input.schema());
            Arc::new(
                input
                    .properties()
                    .as_ref()
                    .clone()
                    .with_eq_properties(equivalence),
            )
        } else {
            Arc::clone(input.properties())
        };
        Self {
            input,
            run_bytes,
            force_sort,
            props,
            retained: Mutex::new(Weak::new()),
        }
    }

    /// The input charge shared by the partitions executing against `pool`.
    fn retained_input(&self, pool: &Arc<dyn MemoryPool>) -> Arc<RetainedInput> {
        let mut retained = self.retained.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(current) = retained.upgrade()
            && Arc::ptr_eq(&current.pool, pool)
        {
            return current;
        }
        let current = Arc::new(RetainedInput::new(pool));
        *retained = Arc::downgrade(&current);
        current
    }
}

impl DisplayAs for SortRunCoalesceExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "SortRunCoalesceExec: run_bytes={}", self.run_bytes)
    }
}

impl ExecutionPlan for SortRunCoalesceExec {
    fn name(&self) -> &str {
        "SortRunCoalesceExec"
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

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match (children.pop(), children.is_empty()) {
            (Some(input), true) => Ok(Arc::new(Self::with_force_sort(
                input,
                self.run_bytes,
                self.force_sort,
            ))),
            _ => Err(DataFusionError::Internal(
                "SortRunCoalesceExec requires exactly one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let reservation = MemoryConsumer::new(format!("SortRunCoalesce[{partition}]"))
            .register(context.memory_pool());
        Ok(Box::pin(SortRunCoalesceStream {
            retained: self.retained_input(context.memory_pool()),
            schema: self.input.schema(),
            input: Some(input),
            run_bytes: self.run_bytes,
            buffered: Vec::new(),
            buffered_bytes: 0,
            buffered_rows: 0,
            batch_size: context.session_config().batch_size(),
            pending: None,
            reservation,
        }))
    }
}

struct SortRunCoalesceStream {
    /// Charges the input batches this stream holds in `buffered` and `pending`.
    retained: Arc<RetainedInput>,
    schema: SchemaRef,
    input: Option<SendableRecordBatchStream>,
    run_bytes: usize,
    buffered: Vec<RecordBatch>,
    /// Sum of the buffered batches' [`RecordBatch::get_array_memory_size`]:
    /// sizes the run and bounds its concatenation copy.
    buffered_bytes: usize,
    buffered_rows: usize,
    /// Rows in one merge chunk: the session's output batch size.
    batch_size: usize,
    // Slices share the source allocation. Keep and charge that allocation until
    // the last compact window has been emitted; never give those slices to a sort.
    pending: Option<(RecordBatch, usize)>,
    /// Charges the copies this stream makes until it hands them on.
    reservation: MemoryReservation,
}

impl SortRunCoalesceStream {
    /// Drop every held input batch, releasing its charge first.
    fn release_input(&mut self) {
        if let Some((source, _)) = self.pending.take() {
            self.retained.release(&source);
        }
        for batch in self.buffered.drain(..) {
            self.retained.release(&batch);
        }
        self.buffered_bytes = 0;
        self.buffered_rows = 0;
    }

    fn fail(&mut self, error: DataFusionError) -> Poll<Option<Result<RecordBatch>>> {
        self.input = None;
        self.release_input();
        self.reservation.free();
        Poll::Ready(Some(Err(error)))
    }

    /// Whether the buffered run is closed before a batch of `size` bytes
    /// joins it, because the batch would carry the run past its target.
    ///
    /// The sort reserves twice every run it is handed, so a run that
    /// overshoots its target by nearly a whole input batch (input batches just
    /// below the target made runs of nearly twice it) takes nearly twice the
    /// pool share [`sort_run_bytes`] sized it for. A run is closed early only
    /// once it is already a run worth sorting: at least half its target, and
    /// longer than one merge chunk (`batch_size` rows), so that its
    /// reservation still covers the chunk the merge holds and its row keys.
    fn closes_run_before(&self, size: usize) -> bool {
        !self.buffered.is_empty()
            && self.buffered_rows > self.batch_size
            && self.buffered_bytes >= self.run_bytes / 2
            && self.buffered_bytes.saturating_add(size) > self.run_bytes
    }

    fn flush(&mut self) -> Result<RecordBatch> {
        let copied = if self.buffered.len() > 1 {
            // The source batches coexist with their concatenation. Admit the
            // extra copy before allocating it, including allocation rounding.
            let copied = self
                .buffered_bytes
                .saturating_add(self.schema.fields().len() * 512);
            self.reservation.try_grow(copied)?;
            copied
        } else {
            0
        };
        let run = match self.buffered.len() {
            // Handed on whole: the sort charges it from here.
            1 => Ok(self.buffered[0].clone()),
            _ => concat_batches(&self.schema, &self.buffered)
                .map_err(|error| DataFusionError::ArrowError(Box::new(error), None)),
        };
        for batch in self.buffered.drain(..) {
            self.retained.release(&batch);
        }
        self.reservation.shrink(copied);
        self.buffered_bytes = 0;
        self.buffered_rows = 0;
        run
    }

    fn compact_window(&mut self) -> Result<RecordBatch> {
        let (source, offset) = self.pending.as_ref().expect("pending source");
        let remaining = source.num_rows() - offset;
        // The copy allowance covers buffer rounding and array metadata. A
        // single wide row is indivisible and is admitted against the pool.
        let low = compact_window_rows(remaining, self.run_bytes, |rows| {
            compact_charge(&source.slice(*offset, rows))
        });
        let window = source.slice(*offset, low);
        let admitted = compact_charge(&window);
        self.reservation.try_grow(admitted)?;
        // Arrow concatenation with one batch returns a sharing slice. The empty
        // second batch forces an actual copy with only the selected values.
        let empty = RecordBatch::new_empty(Arc::clone(&self.schema));
        let copied = concat_batches(&self.schema, [&window, &empty])
            .map_err(|error| DataFusionError::ArrowError(Box::new(error), None))?;
        let columns = copied
            .columns()
            .iter()
            .map(|array| compact_views(array.to_data()).map(make_array))
            .collect::<Result<Vec<_>>>()?;
        let compact = RecordBatch::try_new(Arc::clone(&self.schema), columns)?;
        drop(copied);
        drop(window);
        let actual = compact.get_array_memory_size();
        if actual > admitted {
            self.reservation.try_grow(actual - admitted)?;
        } else {
            self.reservation.shrink(admitted - actual);
        }
        if low == remaining {
            let (source, _) = self.pending.take().expect("pending source");
            self.retained.release(&source);
        } else {
            self.pending.as_mut().expect("pending source").1 += low;
        }
        // Ownership transfers to the downstream sorter, which reserves this run.
        self.reservation.shrink(actual);
        Ok(compact)
    }
}

fn compact_window_rows(
    remaining: usize,
    run_bytes: usize,
    mut charge: impl FnMut(usize) -> usize,
) -> usize {
    let mut low = 1;
    let mut high = 1;
    // View sizing walks every selected value. Grow a local bound so sizing a
    // small run never starts by scanning half of the entire remaining batch.
    while high < remaining && charge(high) <= run_bytes {
        low = high;
        high = high.saturating_mul(2).min(remaining);
    }
    while low < high {
        let middle = low + (high - low).div_ceil(2);
        if charge(middle) <= run_bytes {
            low = middle;
        } else {
            high = middle - 1;
        }
    }
    low
}

/// Bound the existing two-input concat plus nested view GC, while the entire
/// source remains independently admitted. Overflow cannot establish a bound,
/// so request the maximum charge and let the pool refuse before copying.
fn compact_charge(batch: &RecordBatch) -> usize {
    batch
        .columns()
        .iter()
        .try_fold(0usize, |bytes, array| {
            bytes.checked_add(compact_array_charge(&array.to_data(), false)?)
        })
        // Concat and GC outputs coexist. Retain the existing double-copy
        // allowance, now with rounding and metadata at every recursive node.
        .and_then(|bytes| bytes.checked_mul(2))
        .unwrap_or(usize::MAX)
}

fn compact_allocation(bytes: usize) -> Option<usize> {
    bytes.checked_add(63).map(|bytes| bytes / 64 * 64)
}

fn compact_offset_span(data: &arrow::array::ArrayData) -> Option<(usize, usize)> {
    if data.is_empty() {
        return Some((0, 0));
    }
    let last = data.offset().checked_add(data.len())?;
    let (first, last) = match data.data_type() {
        DataType::Utf8 | DataType::Binary | DataType::List(_) => {
            let offsets = data.buffers()[0].typed_data::<i32>();
            (i64::from(offsets[data.offset()]), i64::from(offsets[last]))
        }
        _ => {
            let offsets = data.buffers()[0].typed_data::<i64>();
            (offsets[data.offset()], offsets[last])
        }
    };
    let first = usize::try_from(first).ok()?;
    let last = usize::try_from(last).ok()?;
    Some((first, last.checked_sub(first)?))
}

// View concat carries backing handles; GC copies every raw referenced span.
fn compact_view_charge(data: &arrow::array::ArrayData) -> Option<usize> {
    let rows = data.len();
    let views = data.buffers()[0].typed_data::<u128>();
    let mut payload = 0usize;
    let mut blocks = 0usize;
    for view in &views[data.offset()..data.offset().checked_add(rows)?] {
        let length = usize::try_from(arrow::array::ByteView::from(*view).length).ok()?;
        // GC visits raw views, including payload on logically NULL rows.
        if length > 12 {
            // Rounding each span also bounds GC splitting its payload
            // across multiple separately allocated blocks.
            payload = payload.checked_add(compact_allocation(length)?)?;
            blocks = blocks.checked_add(1)?;
        }
    }
    let mut bytes = compact_allocation(rows.checked_mul(16)?)?;
    bytes = bytes.checked_add(compact_allocation(payload)?)?;
    // append_array carries ALL backing handles, even unused ones. Bound
    // Vec growth/conversion and GC's handles/groups (at most one per raw
    // noninline view). Payload backings already belong to source admission.
    let handles = data.buffers().len().checked_sub(1)?.max(4);
    bytes = bytes.checked_add(compact_allocation(
        handles
            .checked_add(blocks)?
            .checked_mul(4 * size_of::<arrow_buffer::Buffer>())?,
    )?)?;
    Some(bytes)
}

// The second concat input is an empty dictionary. Pinned Arrow merges flat
// primitive/byte dictionaries when the value count reaches the output length
// or overflows the key type. Final copied values do not cover its workspace.
fn compact_dictionary_charge(data: &arrow::array::ArrayData, keys: &DataType) -> Option<usize> {
    match keys {
        DataType::Int8 => compact_dictionary_workspace::<i8>(data),
        DataType::Int16 => compact_dictionary_workspace::<i16>(data),
        DataType::Int32 => compact_dictionary_workspace::<i32>(data),
        DataType::Int64 => compact_dictionary_workspace::<i64>(data),
        DataType::UInt8 => compact_dictionary_workspace::<u8>(data),
        DataType::UInt16 => compact_dictionary_workspace::<u16>(data),
        DataType::UInt32 => compact_dictionary_workspace::<u32>(data),
        DataType::UInt64 => compact_dictionary_workspace::<u64>(data),
        _ => None,
    }
}

fn compact_dictionary_workspace<K: TryFrom<usize>>(
    data: &arrow::array::ArrayData,
) -> Option<usize> {
    let values = &data.child_data()[0];
    if !(values.data_type().is_primitive()
        || matches!(
            values.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
        ))
        || (values.len() < data.len() && K::try_from(values.len()).is_ok())
    {
        return Some(0);
    }
    // Every nonnull key can reference at most one dictionary slot. Duplicate
    // values do not reduce the masked Vec or initial interner/indices capacity.
    let referenced = data.len().checked_sub(data.null_count())?.min(values.len());
    // Interner::new allocates the power of two strictly greater than N+128.
    let buckets = referenced.checked_add(129)?.checked_next_power_of_two()?;
    let allocations = [
        values.len().checked_add(7)? / 8, // compute_values_mask
        referenced.checked_mul(size_of::<(usize, Option<&[u8]>)>())?,
        buckets.checked_mul(size_of::<Option<(Option<&[u8]>, K)>>())?,
        referenced.checked_mul(size_of::<(usize, usize)>())?, // interleave indices
        values.len().checked_mul(size_of::<K>())?,            // full key mapping
        // Two-input dictionary/value references and nested Vec descriptors.
        2 * size_of::<&arrow::array::ArrayData>(),
        2 * size_of::<Arc<dyn Array>>(),
        2 * size_of::<Vec<(usize, Option<&[u8]>)>>(),
        2 * size_of::<Vec<K>>(),
    ];
    // Mask construction and dictionary merging have different peaks. Summing
    // their allocations is conservative across both and the value interleave.
    allocations
        .into_iter()
        .try_fold(0usize, |bytes, allocation| {
            bytes.checked_add(compact_allocation(allocation)?)
        })
}

fn compact_array_charge(data: &arrow::array::ArrayData, retained: bool) -> Option<usize> {
    let rows = data.len();
    // Apply the existing metadata allowance recursively, including empty
    // children. Each buffer/bitmap allocation is rounded separately to 64 bytes.
    let mut validity = rows.checked_add(7)? / 8;
    if retained && let Some(nulls) = data.nulls() {
        validity = validity.max(nulls.buffer().capacity());
    }
    let mut bytes = 512usize.checked_add(compact_allocation(validity)?)?;
    let mut children_retained = retained;
    if let DataType::Dictionary(keys, _) = data.data_type() {
        bytes = bytes.checked_add(compact_dictionary_charge(data, keys)?)?;
    }
    if matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView) {
        return bytes.checked_add(compact_view_charge(data)?);
    }
    if !retained && let Some(width) = data.data_type().primitive_width() {
        return bytes.checked_add(compact_allocation(rows.checked_mul(width)?)?);
    }
    match data.data_type() {
        DataType::Utf8
        | DataType::LargeUtf8
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::List(_)
        | DataType::LargeList(_)
            if !retained =>
        {
            let (first, length) = compact_offset_span(data)?;
            let width = if matches!(
                data.data_type(),
                DataType::LargeUtf8 | DataType::LargeBinary | DataType::LargeList(_)
            ) {
                8
            } else {
                4
            };
            bytes = bytes.checked_add(compact_allocation(
                rows.checked_add(1)?.checked_mul(width)?,
            )?)?;
            if matches!(data.data_type(), DataType::List(_) | DataType::LargeList(_)) {
                // concat_lists slices [first,last], including populated spans
                // beneath NULL lists. Struct's ArrayData already has sliced
                // fields; do not suppress children beneath NULL Struct rows.
                return bytes.checked_add(compact_array_charge(
                    &data.child_data()[0].slice(first, length),
                    false,
                )?);
            }
            return bytes.checked_add(compact_allocation(length)?);
        }
        DataType::FixedSizeList(_, width) if !retained => {
            let width = usize::try_from(*width).ok()?;
            return bytes.checked_add(compact_array_charge(
                &data.child_data()[0]
                    .slice(data.offset().checked_mul(width)?, rows.checked_mul(width)?),
                false,
            )?);
        }
        DataType::Dictionary(keys, _) if !retained => {
            bytes = bytes.checked_add(compact_allocation(
                rows.checked_mul(keys.primitive_width()?)?,
            )?)?;
            children_retained = true;
        }
        DataType::ListView(_) | DataType::LargeListView(_) if !retained => {
            let width = if matches!(data.data_type(), DataType::LargeListView(_)) {
                8
            } else {
                4
            };
            bytes =
                bytes.checked_add(compact_allocation(rows.checked_mul(width)?)?.checked_mul(2)?)?;
            children_retained = true;
        }
        DataType::Map(_, _) if !retained => {
            bytes = bytes.checked_add(compact_allocation(rows.checked_add(1)?.checked_mul(4)?)?)?;
            children_retained = true;
        }
        DataType::Union(_, mode) if !retained => {
            bytes = bytes.checked_add(compact_allocation(rows)?)?;
            if mode == &arrow::datatypes::UnionMode::Dense {
                bytes = bytes.checked_add(compact_allocation(rows.checked_mul(4)?)?)?;
            }
            children_retained = true;
        }
        DataType::Struct(_) | DataType::Null if !retained => {}
        DataType::Boolean if !retained => {
            bytes = bytes.checked_add(compact_allocation(rows.checked_add(7)? / 8)?)?;
        }
        DataType::FixedSizeBinary(width) if !retained => {
            bytes = bytes.checked_add(compact_allocation(
                rows.checked_mul(usize::try_from(*width).ok()?)?,
            )?)?;
        }
        _ => {
            // Dictionary concat can process the whole dictionary; ListView
            // concat copies its entire values(), unlike ordinary List. Keep
            // their full retained-child bound, also for the other concat paths.
            for buffer in data.buffers() {
                bytes = bytes.checked_add(compact_allocation(buffer.capacity())?)?;
            }
            children_retained = true;
        }
    }
    for child in data.child_data() {
        bytes = bytes.checked_add(compact_array_charge(child, children_retained)?)?;
    }
    Some(bytes)
}

// Byte-view concatenation shares its backing buffers. Collect only the views
// this window references, including when they are nested inside another array.
fn compact_views(data: arrow::array::ArrayData) -> Result<arrow::array::ArrayData> {
    match data.data_type() {
        DataType::Utf8View => Ok(make_array(data).as_string_view().gc().to_data()),
        DataType::BinaryView => Ok(make_array(data).as_binary_view().gc().to_data()),
        _ if data.child_data().is_empty() => Ok(data),
        _ => {
            let children = data
                .child_data()
                .iter()
                .cloned()
                .map(compact_views)
                .collect::<Result<Vec<_>>>()?;
            Ok(data.into_builder().child_data(children).build()?)
        }
    }
}

impl Stream for SortRunCoalesceStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            if self.pending.is_some() {
                return match self.compact_window() {
                    Ok(run) => Poll::Ready(Some(Ok(run))),
                    Err(error) => self.fail(error),
                };
            }
            let Some(input) = self.input.as_mut() else {
                return Poll::Ready(None);
            };
            match input.poll_next_unpin(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Some(Err(error))) => return self.fail(error),
                Poll::Ready(Some(Ok(batch))) => {
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let size = batch.get_array_memory_size();
                    if let Err(error) = self.retained.retain(&batch) {
                        return self.fail(error);
                    }
                    if size > self.run_bytes && batch.num_rows() > 1 {
                        self.pending = Some((batch, 0));
                        if !self.buffered.is_empty() {
                            return match self.flush() {
                                Ok(run) => Poll::Ready(Some(Ok(run))),
                                Err(error) => self.fail(error),
                            };
                        }
                        continue;
                    }
                    if self.closes_run_before(size) {
                        // The run is long enough; adding this batch would
                        // carry it past its target, and the sort reserves
                        // twice whatever run it is handed.
                        let run = self.flush();
                        self.buffered_bytes = size;
                        self.buffered_rows = batch.num_rows();
                        self.buffered.push(batch);
                        return match run {
                            Ok(run) => Poll::Ready(Some(Ok(run))),
                            Err(error) => self.fail(error),
                        };
                    }
                    self.buffered_bytes += size;
                    self.buffered_rows += batch.num_rows();
                    self.buffered.push(batch);
                    if self.buffered_bytes >= self.run_bytes {
                        return match self.flush() {
                            Ok(run) => Poll::Ready(Some(Ok(run))),
                            Err(error) => self.fail(error),
                        };
                    }
                }
                Poll::Ready(None) => {
                    self.input = None;
                    return if self.buffered.is_empty() {
                        Poll::Ready(None)
                    } else {
                        match self.flush() {
                            Ok(run) => Poll::Ready(Some(Ok(run))),
                            Err(error) => self.fail(error),
                        }
                    };
                }
            }
        }
    }
}

impl Drop for SortRunCoalesceStream {
    fn drop(&mut self) {
        self.release_input();
    }
}

impl RecordBatchStream for SortRunCoalesceStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

#[cfg(test)]
mod tests;

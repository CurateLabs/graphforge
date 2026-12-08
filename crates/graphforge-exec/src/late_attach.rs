//! Late attachment of a wide column that one filter reads (#2388).
//!
//! A variable-length expansion repeats its source row in every path it emits.
//! When that row carries a wide nested value, such as a list collected per
//! group, every path holds its own copy of it: `take` cannot share one child
//! range across list rows. The stock operators between the expansion and the
//! value's reader then buffer the copies by row count, not by bytes, and they
//! do so outside the memory pool. A 170 KB list repeated on 27 K paths came to
//! 5.6 GB, and sorts, exchanges and joins above it held several times that.
//!
//! When the only reader of such a column is one [`FilterExec`] whose own
//! projection drops the column, nothing above that filter can observe the
//! value. Every operator between the expansion and the filter must pass the
//! column through by position without reading it. In that case
//! [`LateAttachRule`] changes how the column travels:
//!
//! - the expansion keeps each input batch's column in a [`WideValueStore`] that
//!   is charged to the query pool, and emits a `UInt64` reference (batch, row)
//!   in its place;
//! - the operators in between carry only the 8-byte references;
//! - a [`LateAttachExec`] directly below the filter resolves the references
//!   back to the values, in batches of at most [`ATTACH_BATCH_BYTES`]. The
//!   filter evaluates its predicate on them and then projects the column away.
//!
//! The rows, their values and their order are unchanged, and so is every
//! schema above the filter. If any condition fails, the plan keeps the full
//! copy: for example, when the column is read again by `ORDER BY`, `DISTINCT`,
//! an aggregate key, `RETURN` or a later clause, or when it passes through an
//! operator this module cannot see through.

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, UInt64Array, new_null_array};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef, UInt64Type};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::utils::memory::RecordBatchMemoryTracker;
use datafusion::common::{DataFusionError, JoinSide, JoinType, Result};
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::physical_expr::utils::collect_columns;
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::utils::{JoinFilter, JoinOnRef};
use datafusion::physical_plan::joins::{HashJoinExec, SortMergeJoinExec};
use datafusion::physical_plan::limit::{GlobalLimitExec, LocalLimitExec};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties,
    Partitioning, PlanProperties, RecordBatchStream, ReplaceChildrenOptions,
    SendableRecordBatchStream,
};
use futures::{Stream, StreamExt};
use graphforge_core::GfError;

use crate::VarLenExpandExec;
use crate::sort_runs::SortRunCoalesceExec;

/// Upper bound on the resolved values in one batch a [`LateAttachExec`]
/// emits. The filter above evaluates and drops them before it buffers any
/// output, so this bounds the bytes the attached column occupies at once.
pub(crate) const ATTACH_BATCH_BYTES: usize = 8 << 20;

/// Pool consumer that holds the input columns an expansion emits as references.
const STORE_CONSUMER: &str = "LateAttach retained values";
/// Pool consumer that holds the values one attached batch resolved.
const ATTACH_CONSUMER: &str = "LateAttach resolved values";

/// The reference to row `row` of retained batch `batch`.
fn encode_reference(batch: u32, row: u32) -> u64 {
    (u64::from(batch) << 32) | u64::from(row)
}

/// The (batch, row) a reference names. A half that does not fit `usize`
/// names no retained value, which the lookup then reports.
fn decode_reference(reference: u64) -> (usize, usize) {
    let half = |value: u64| usize::try_from(value).unwrap_or(usize::MAX);
    (half(reference >> 32), half(reference & u64::from(u32::MAX)))
}

/// The input columns an expansion emitted as references, shared with the
/// [`LateAttachExec`] that resolves them.
///
/// Each retained column is charged to the query pool once per buffer, however
/// many emitted batches reference it. The columns are held until the plan is
/// dropped: after the references leave the expansion, rows can be reordered,
/// filtered or duplicated, so no earlier point is known at which a column can
/// no longer be referenced.
#[derive(Debug, Default)]
pub(crate) struct WideValueStore {
    state: Mutex<StoreState>,
}

#[derive(Debug, Default)]
struct StoreState {
    columns: Vec<RetainedColumn>,
    /// Retained column by the address of its array, so the batches an
    /// expansion emits from one input batch share one entry.
    by_address: HashMap<usize, u32>,
    tracker: RecordBatchMemoryTracker,
    charge: Option<(Arc<dyn MemoryPool>, MemoryReservation)>,
}

#[derive(Debug)]
struct RetainedColumn {
    values: ArrayRef,
    /// The bytes each row's value occupies once copied, which sizes the
    /// attached batches and their charge before they are built.
    row_bytes: Vec<usize>,
}

impl WideValueStore {
    /// Retain `values`, one input batch's column, and return the batch number
    /// its references carry. The column is charged to `pool`; a refusal is
    /// returned as the pool's resource error.
    pub(crate) fn retain(&self, values: &ArrayRef, pool: &Arc<dyn MemoryPool>) -> Result<u32> {
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        let address = Arc::as_ptr(values).cast::<()>().addr();
        if let Some(batch) = state.by_address.get(&address) {
            return Ok(*batch);
        }
        // A new pool is a new execution of the plan; the previous execution's
        // references cannot reach this one.
        if !state
            .charge
            .as_ref()
            .is_some_and(|(charged, _)| Arc::ptr_eq(charged, pool))
        {
            *state = StoreState {
                charge: Some((
                    Arc::clone(pool),
                    MemoryConsumer::new(STORE_CONSUMER).register(pool),
                )),
                ..StoreState::default()
            };
        }
        let batch = u32::try_from(state.columns.len()).map_err(|_| {
            DataFusionError::Internal("LateAttach retained more than u32::MAX batches".into())
        })?;
        let row_bytes: Vec<usize> = (0..values.len())
            .map(|row| value_bytes(values.as_ref(), row, 1))
            .collect();
        let StoreState {
            tracker, charge, ..
        } = &mut *state;
        let added = tracker.count_array(values.as_ref());
        let sizes = row_bytes.capacity() * std::mem::size_of::<usize>();
        if let Some((_, reservation)) = charge.as_mut() {
            reservation.try_grow(added + sizes).inspect_err(|_| {
                tracker.uncount_array(values.as_ref());
            })?;
        }
        state.columns.push(RetainedColumn {
            values: Arc::clone(values),
            row_bytes,
        });
        state.by_address.insert(address, batch);
        Ok(batch)
    }

    /// The references to rows `rows` of the retained batch `batch`.
    pub(crate) fn references(batch: u32, rows: &[u32]) -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|row| encode_reference(batch, *row)),
        ))
    }

    /// The bytes each referenced value occupies once copied, 0 for a null
    /// reference.
    fn row_bytes(&self, references: &UInt64Array) -> Result<Vec<usize>> {
        let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        references
            .iter()
            .map(|reference| {
                reference.map_or(Ok(0), |reference| {
                    let (batch, row) = decode_reference(reference);
                    state
                        .columns
                        .get(batch)
                        .and_then(|column| column.row_bytes.get(row).copied())
                        .ok_or_else(|| unknown_reference(reference))
                })
            })
            .collect()
    }

    /// The values `references` point at, as one array of `data_type`. A null
    /// reference (a row an outer join padded) resolves to a null value. The
    /// lock is held only to look the retained columns up, not while copying.
    fn resolve(&self, references: &UInt64Array, data_type: &DataType) -> Result<ArrayRef> {
        let mut sources: Vec<ArrayRef> = Vec::new();
        let mut source_of: HashMap<usize, usize> = HashMap::new();
        let mut indices = Vec::with_capacity(references.len());
        {
            let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            for reference in references {
                let Some(reference) = reference else {
                    indices.push(None);
                    continue;
                };
                let (batch, row) = decode_reference(reference);
                let column = state
                    .columns
                    .get(batch)
                    .filter(|column| row < column.values.len())
                    .ok_or_else(|| unknown_reference(reference))?;
                let source = *source_of.entry(batch).or_insert_with(|| {
                    sources.push(Arc::clone(&column.values));
                    sources.len() - 1
                });
                indices.push(Some((source, row)));
            }
        }
        // The null a padded row resolves to has the retained values' own type.
        let null_type = sources
            .first()
            .map_or_else(|| data_type.clone(), |source| source.data_type().clone());
        let null = new_null_array(&null_type, 1);
        let null_source = sources.len();
        let mut arrays: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
        arrays.push(null.as_ref());
        let indices: Vec<(usize, usize)> = indices
            .into_iter()
            .map(|index| index.unwrap_or((null_source, 0)))
            .collect();
        Ok(arrow::compute::interleave(&arrays, &indices)?)
    }
}

fn unknown_reference(reference: u64) -> DataFusionError {
    DataFusionError::Internal(format!(
        "LateAttach reference {reference:#x} names no retained value"
    ))
}

/// The bytes rows `start..start + len` of `array` occupy once copied into a
/// compact array: offsets, validity and the values they reach, following list
/// offsets into the child so that one large list is not averaged with its
/// neighbours.
fn value_bytes(array: &dyn Array, start: usize, len: usize) -> usize {
    let validity = if array.null_count() > 0 {
        len.div_ceil(8)
    } else {
        0
    };
    let nested = match array.data_type() {
        DataType::List(_) => {
            let list = array.as_list::<i32>();
            let offsets = list.value_offsets();
            let (begin, end) = (
                offsets[start].unsigned_abs(),
                offsets[start + len].unsigned_abs(),
            );
            4 * (len + 1)
                + value_bytes(
                    list.values().as_ref(),
                    begin as usize,
                    (end - begin) as usize,
                )
        }
        DataType::LargeList(_) => {
            let list = array.as_list::<i64>();
            let offsets = list.value_offsets();
            let begin = usize::try_from(offsets[start]).unwrap_or(0);
            let end = usize::try_from(offsets[start + len]).unwrap_or(begin);
            8 * (len + 1) + value_bytes(list.values().as_ref(), begin, end - begin)
        }
        DataType::Map(_, _) => {
            let map = array.as_map();
            let offsets = map.value_offsets();
            let (begin, end) = (
                offsets[start].unsigned_abs(),
                offsets[start + len].unsigned_abs(),
            );
            4 * (len + 1) + value_bytes(map.entries(), begin as usize, (end - begin) as usize)
        }
        DataType::FixedSizeList(_, width) => {
            let list = array.as_fixed_size_list();
            let width = width.unsigned_abs() as usize;
            value_bytes(
                list.values().as_ref(),
                list.value_offset_at(start),
                len * width,
            )
        }
        DataType::Struct(_) => array
            .as_struct()
            .columns()
            .iter()
            .map(|column| value_bytes(column.as_ref(), start, len))
            .sum(),
        DataType::Utf8 => {
            let offsets = array.as_string::<i32>().value_offsets();
            4 * (len + 1) + (offsets[start + len] - offsets[start]).unsigned_abs() as usize
        }
        DataType::Binary => {
            let offsets = array.as_binary::<i32>().value_offsets();
            4 * (len + 1) + (offsets[start + len] - offsets[start]).unsigned_abs() as usize
        }
        data_type => match data_type.primitive_width() {
            Some(width) => width * len,
            None => array
                .slice(start, len)
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| array.get_array_memory_size()),
        },
    };
    validity + nested
}

/// What an expansion needs to emit one input column as references.
#[derive(Debug, Clone)]
pub(crate) struct ReferenceSink {
    pub(crate) column: usize,
    pub(crate) store: Arc<WideValueStore>,
    pub(crate) pool: Arc<dyn MemoryPool>,
}

impl ReferenceSink {
    /// The sink for one execution of an expansion that emits `reference`'s
    /// column into its store, charging the column to `context`'s pool.
    pub(crate) fn bind(
        reference: Option<&(usize, Arc<WideValueStore>)>,
        context: &TaskContext,
    ) -> Option<Self> {
        reference.map(|(column, store)| Self {
            column: *column,
            store: Arc::clone(store),
            pool: Arc::clone(context.memory_pool()),
        })
    }

    /// The references that stand in for `values` at the input rows `rows`.
    pub(crate) fn emit(&self, values: &ArrayRef, rows: &[u32]) -> Result<ArrayRef, GfError> {
        let batch = self
            .store
            .retain(values, &self.pool)
            .map_err(GfError::from_execution_error)?;
        Ok(WideValueStore::references(batch, rows))
    }
}

/// The field that carries references to the values of `field`.
pub(crate) fn reference_field(field: &Field) -> Field {
    Field::new(field.name(), DataType::UInt64, true)
}

/// Whether a column of this type is worth carrying by reference: a nested
/// value whose per-row copy can be arbitrarily wide.
fn is_wide(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Map(_, _)
            | DataType::Struct(_)
    )
}

// ---------------------------------------------------------------------------
// LateAttachExec
// ---------------------------------------------------------------------------

/// Resolves the references in column `column` back to the values they stand
/// for, in batches of at most [`ATTACH_BATCH_BYTES`] of resolved values.
/// Rows, their order and partitioning are unchanged.
#[derive(Debug)]
pub(crate) struct LateAttachExec {
    input: Arc<dyn ExecutionPlan>,
    column: usize,
    field: FieldRef,
    store: Arc<WideValueStore>,
    schema: SchemaRef,
    props: Arc<PlanProperties>,
}

impl LateAttachExec {
    fn try_new(
        input: Arc<dyn ExecutionPlan>,
        column: usize,
        field: FieldRef,
        store: Arc<WideValueStore>,
    ) -> Result<Self> {
        let input_schema = input.schema();
        if input_schema.fields().get(column).map(|f| f.data_type()) != Some(&DataType::UInt64) {
            return Err(DataFusionError::Internal(format!(
                "LateAttachExec column {column} does not carry references"
            )));
        }
        let mut fields = input_schema.fields().to_vec();
        fields[column] = Arc::clone(&field);
        let schema = Arc::new(Schema::new_with_metadata(
            fields,
            input_schema.metadata().clone(),
        ));
        let mut equivalence = EquivalenceProperties::new(Arc::clone(&schema));
        if let Some(ordering) = input.output_ordering() {
            equivalence.add_ordering(ordering.iter().cloned());
        }
        // Hash keys never read the attached column (see `detach`), so the
        // input's partitioning holds for the attached rows.
        let props = Arc::new(PlanProperties::new(
            equivalence,
            input.output_partitioning().clone(),
            input.pipeline_behavior(),
            input.boundedness(),
        ));
        Ok(Self {
            input,
            column,
            field,
            store,
            schema,
            props,
        })
    }
}

impl DisplayAs for LateAttachExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "LateAttachExec: column={}, batch_bytes={ATTACH_BATCH_BYTES}",
            self.column
        )
    }
}

impl ExecutionPlan for LateAttachExec {
    fn name(&self) -> &str {
        "LateAttachExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.props
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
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
            (Some(input), true) => Ok(Arc::new(Self::try_new(
                input,
                self.column,
                Arc::clone(&self.field),
                Arc::clone(&self.store),
            )?)),
            _ => Err(DataFusionError::Internal(
                "LateAttachExec requires exactly one child".into(),
            )),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, Arc::clone(&context))?;
        let reservation = MemoryConsumer::new(format!("{ATTACH_CONSUMER}[{partition}]"))
            .register(context.memory_pool());
        Ok(Box::pin(LateAttachStream {
            input,
            column: self.column,
            data_type: self.field.data_type().clone(),
            store: Arc::clone(&self.store),
            schema: Arc::clone(&self.schema),
            pending: None,
            reservation,
        }))
    }
}

struct LateAttachStream {
    input: SendableRecordBatchStream,
    column: usize,
    data_type: DataType,
    store: Arc<WideValueStore>,
    schema: SchemaRef,
    /// The input batch being attached, its estimated bytes per row, and the
    /// first row not yet emitted.
    pending: Option<(RecordBatch, Vec<usize>, usize)>,
    /// Charges the values of the last emitted batch until the next poll.
    reservation: MemoryReservation,
}

impl LateAttachStream {
    /// Resolve the next rows of the pending batch whose values fit
    /// [`ATTACH_BATCH_BYTES`] (always at least one row).
    fn attach_next(&mut self) -> Result<RecordBatch> {
        let Some((batch, row_bytes, offset)) = self.pending.as_mut() else {
            return Err(DataFusionError::Internal(
                "LateAttachExec has no pending batch".into(),
            ));
        };
        let start = *offset;
        let mut end = start;
        let mut bytes = 0_usize;
        while end < row_bytes.len()
            && (end == start || bytes + row_bytes[end] <= ATTACH_BATCH_BYTES)
        {
            bytes += row_bytes[end];
            end += 1;
        }
        let rows = batch.slice(start, end - start);
        let finished = end == batch.num_rows();
        *offset = end;
        if finished {
            self.pending = None;
        }
        // Charge the copy before it is made, then settle on what it holds.
        self.reservation.try_grow(bytes)?;
        let references = rows.column(self.column).as_primitive::<UInt64Type>();
        let values = self.store.resolve(references, &self.data_type)?;
        self.reservation
            .try_resize(values.get_array_memory_size())?;
        let mut columns = rows.columns().to_vec();
        columns[self.column] = values;
        Ok(RecordBatch::try_new(Arc::clone(&self.schema), columns)?)
    }
}

impl Stream for LateAttachStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // The previous batch has been handed on and consumed by the filter.
        self.reservation.free();
        loop {
            if self.pending.is_some() {
                return Poll::Ready(Some(self.attach_next()));
            }
            match futures::ready!(self.input.poll_next_unpin(cx)) {
                Some(Ok(batch)) if batch.num_rows() == 0 => {}
                Some(Ok(batch)) => {
                    let references = batch.column(self.column).as_primitive::<UInt64Type>();
                    let row_bytes = match self.store.row_bytes(references) {
                        Ok(row_bytes) => row_bytes,
                        Err(error) => return Poll::Ready(Some(Err(error))),
                    };
                    self.pending = Some((batch, row_bytes, 0));
                }
                other => return Poll::Ready(other),
            }
        }
    }
}

impl RecordBatchStream for LateAttachStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }
}

// ---------------------------------------------------------------------------
// LateAttachRule
// ---------------------------------------------------------------------------

/// Physical rule that carries a wide column by reference from a
/// variable-length expansion to the one filter that reads it (see the module
/// documentation). It runs last, once every operator between the two is final.
#[derive(Debug, Default)]
pub(crate) struct LateAttachRule;

impl PhysicalOptimizerRule for LateAttachRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(filter) = node.downcast_ref::<FilterExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match attach_below(&node, filter)? {
                Some(rewritten) => Transformed::yes(rewritten),
                None => Transformed::no(node),
            })
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &'static str {
        "graphforge_late_attach"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// The wide input columns `filter` reads in its predicate and drops in its
/// projection, so nothing above the filter can read them.
fn consumed_columns(filter: &FilterExec) -> Vec<usize> {
    let Some(projection) = filter.projection() else {
        return Vec::new();
    };
    let schema = filter.input().schema();
    let mut columns: Vec<usize> = collect_columns(filter.predicate())
        .into_iter()
        .map(|column| column.index())
        .filter(|index| !projection.contains(index))
        .filter(|index| {
            schema
                .fields()
                .get(*index)
                .is_some_and(|field| is_wide(field.data_type()))
        })
        .collect();
    columns.sort_unstable();
    columns.dedup();
    columns
}

/// Rebuild `filter` with each column it consumes attached directly below it,
/// or `None` when no consumed column can travel by reference.
fn attach_below(
    node: &Arc<dyn ExecutionPlan>,
    filter: &FilterExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let mut input = Arc::clone(filter.input());
    let mut changed = false;
    for column in consumed_columns(filter) {
        let field = Arc::clone(&input.schema().fields()[column]);
        let store = Arc::new(WideValueStore::default());
        let Some(detached) = detach(&input, column, &store)? else {
            continue;
        };
        input = Arc::new(LateAttachExec::try_new(detached, column, field, store)?);
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    // Replacing only the input keeps every other setting of the filter: its
    // projection, batch size, fetch and selectivity.
    replace_child(node, 0, input).map(Some)
}

/// Whether `expr` reads input column `column`.
fn reads(expr: &Arc<dyn PhysicalExpr>, column: usize) -> bool {
    collect_columns(expr)
        .iter()
        .any(|read| read.index() == column)
}

fn replace_child(
    plan: &Arc<dyn ExecutionPlan>,
    index: usize,
    child: Arc<dyn ExecutionPlan>,
) -> Result<Arc<dyn ExecutionPlan>> {
    let mut children: Vec<_> = plan.children().into_iter().cloned().collect();
    children[index] = child;
    Arc::clone(plan).replace_children(
        children,
        ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
    )
}

/// `plan` rebuilt so its output column `column` carries references into
/// `store` instead of the values, or `None` unless every operator down to a
/// variable-length expansion provably passes that column through without
/// reading it and the expansion copies it from its input.
fn detach(
    plan: &Arc<dyn ExecutionPlan>,
    column: usize,
    store: &Arc<WideValueStore>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if let Some(var_len) = plan.downcast_ref::<VarLenExpandExec>() {
        return Ok(var_len.with_input_reference(column, store));
    }
    if let Some(projection) = plan.downcast_ref::<ProjectionExec>() {
        let Some(source) = projection
            .expr()
            .get(column)
            .and_then(|expr| expr.expr.downcast_ref::<Column>())
            .map(Column::index)
        else {
            return Ok(None);
        };
        // The source column must reach this projection's output only here.
        let read_elsewhere = projection
            .expr()
            .iter()
            .enumerate()
            .any(|(index, expr)| index != column && reads(&expr.expr, source));
        if read_elsewhere {
            return Ok(None);
        }
        // A projection keeps the output schema it was built with when only its
        // input is replaced, so build it again to type the column as references.
        return match detach(projection.input(), source, store)? {
            Some(child) => Ok(Some(Arc::new(ProjectionExec::try_new(
                projection.expr().to_vec(),
                child,
            )?))),
            None => Ok(None),
        };
    }
    if let Some(source) = single_input_source(plan, column) {
        return match detach(plan.children()[0], source, store)? {
            Some(child) => replace_child(plan, 0, child).map(Some),
            None => Ok(None),
        };
    }
    if let Some(join) = plan.downcast_ref::<SortMergeJoinExec>() {
        return detach_join(
            plan,
            &JoinShape {
                join_type: join.join_type(),
                on: join.on(),
                filter: join.filter().as_ref(),
                projection: join.projection.as_deref(),
            },
            column,
            store,
        );
    }
    if let Some(join) = plan.downcast_ref::<HashJoinExec>() {
        return detach_join(
            plan,
            &JoinShape {
                join_type: *join.join_type(),
                on: join.on(),
                filter: join.filter(),
                projection: join.projection.as_deref(),
            },
            column,
            store,
        );
    }
    Ok(None)
}

/// The input column that output column `column` of a single-input operator
/// passes through unread, or `None` when the operator reads it, drops it, or
/// is not one this module can see through.
fn single_input_source(plan: &Arc<dyn ExecutionPlan>, column: usize) -> Option<usize> {
    let unread = |read: bool| (!read).then_some(column);
    if let Some(filter) = plan.downcast_ref::<FilterExec>() {
        let source = match filter.projection() {
            Some(projection) => *projection.get(column)?,
            None => column,
        };
        return (!reads(filter.predicate(), source)).then_some(source);
    }
    if let Some(sort) = plan.downcast_ref::<SortExec>() {
        return unread(sort.expr().iter().any(|order| reads(&order.expr, column)));
    }
    if let Some(merge) = plan.downcast_ref::<SortPreservingMergeExec>() {
        return unread(merge.expr().iter().any(|order| reads(&order.expr, column)));
    }
    if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
        return match repartition.partitioning() {
            Partitioning::Hash(keys, _) => unread(keys.iter().any(|key| reads(key, column))),
            Partitioning::RoundRobinBatch(_) => Some(column),
            _ => None,
        };
    }
    if let Some(attach) = plan.downcast_ref::<LateAttachExec>() {
        return unread(attach.column == column);
    }
    if let Some(key) = graphforge_storage::build_key_tap_column(plan.as_ref()) {
        return unread(key == column);
    }
    (plan.is::<CoalescePartitionsExec>()
        || plan.is::<SortRunCoalesceExec>()
        || plan.is::<GlobalLimitExec>()
        || plan.is::<LocalLimitExec>())
    .then_some(column)
}

struct JoinShape<'a> {
    join_type: JoinType,
    on: JoinOnRef<'a>,
    filter: Option<&'a JoinFilter>,
    projection: Option<&'a [usize]>,
}

/// A join whose output is its left columns followed by its right columns
/// passes the column through from one side when neither its keys nor its
/// filter read it. Rows the join pads for an outer side carry a null
/// reference, which resolves to the null value the copy would have held.
fn detach_join(
    plan: &Arc<dyn ExecutionPlan>,
    join: &JoinShape<'_>,
    column: usize,
    store: &Arc<WideValueStore>,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    if !matches!(
        join.join_type,
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full
    ) {
        return Ok(None);
    }
    let joined = match join.projection {
        Some(projection) => match projection.get(column) {
            Some(joined) => *joined,
            None => return Ok(None),
        },
        None => column,
    };
    let left_width = plan.children()[0].schema().fields().len();
    let (side, side_index, child_column) = match joined.checked_sub(left_width) {
        Some(right) => (JoinSide::Right, 1, right),
        None => (JoinSide::Left, 0, joined),
    };
    let key_reads = join.on.iter().any(|(left, right)| match side {
        JoinSide::Left => reads(left, child_column),
        _ => reads(right, child_column),
    });
    let filter_reads = join.filter.is_some_and(|filter| {
        filter
            .column_indices()
            .iter()
            .any(|index| index.side == side && index.index == child_column)
    });
    if key_reads || filter_reads {
        return Ok(None);
    }
    match detach(plan.children()[side_index], child_column, store)? {
        Some(child) => replace_child(plan, side_index, child).map(Some),
        None => Ok(None),
    }
}

#[cfg(test)]
mod tests;

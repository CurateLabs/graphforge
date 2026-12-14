//! Which input columns a variable-length expansion copies into its emitted rows.
//!
//! Every emitted path repeats its source row, so a wide input column nobody
//! reads would be copied once per path (#1984). A column outside the mask is
//! emitted as nulls instead.

use super::ExpandConfig;
use super::VarLenExpandExec;
use super::partitioned_properties;
use crate::late_attach::{ReferenceSink, WideValueStore, reference_field};
use arrow::array::ArrayRef;
use arrow::array::RecordBatch;
use arrow::array::UInt32Array;
use arrow::array::new_null_array;
use arrow::array::{
    FixedSizeBinaryArray, ListBuilder, StringArray, TimestampMicrosecondArray, UInt32Builder,
    UInt64Array,
};
use arrow::datatypes::{DataType, Field, SchemaRef, TimeUnit};
use graphforge_core::GfError;
use std::collections::BTreeSet;
use std::sync::Arc;

/// The input column holding the node id of `alias`, a destination the input
/// already binds, so the expansion compares each neighbour with it.
pub(super) fn bound_destination_column(
    input: &datafusion::logical_expr::LogicalPlan,
    alias: Option<&String>,
) -> Option<usize> {
    input.schema().index_of_column_by_name(
        Some(&datafusion::common::TableReference::bare(alias?.as_str())),
        "node_id",
    )
}

/// The neighbours that can close one input row.
#[derive(Clone, Copy)]
pub(super) enum Destination {
    /// The expansion binds no destination.
    Any,
    /// Only the node the row already binds.
    Node(u64),
}

impl Destination {
    pub(super) fn admits(self, neighbor: u64) -> bool {
        match self {
            Self::Any => true,
            Self::Node(node) => node == neighbor,
        }
    }
}

/// The neighbours that can close `row`, or `None` when the row's bound
/// destination is null, so none can.
pub(super) fn required_destination(
    input: &RecordBatch,
    column: Option<usize>,
    row: usize,
) -> Result<Option<Destination>, GfError> {
    use crate::ValueAt;
    Ok(match column {
        None => Some(Destination::Any),
        Some(index) => crate::u64_column(input, index)?
            .value_at(row)
            .map(Destination::Node),
    })
}

/// The copy mask for an expansion that emits `schema` with `input_width` input
/// columns in front, when only the `required` output columns are read. `None`
/// means every input column is copied.
///
/// A non-nullable column is always copied: a null array cannot stand in for it.
pub(super) fn copy_mask(
    schema: &SchemaRef,
    input_width: usize,
    required: &BTreeSet<usize>,
) -> Option<Arc<[bool]>> {
    let mask: Vec<bool> = (0..input_width)
        .map(|index| required.contains(&index) || !schema.field(index).is_nullable())
        .collect();
    mask.iter().any(|copied| !copied).then(|| Arc::from(mask))
}

impl VarLenExpandExec {
    /// The same expansion emitting input column `column` as references into
    /// `store` (see [`crate::late_attach`]), or `None` when it cannot: the
    /// column is the traversal's seed or bound destination, is not copied into
    /// the emitted rows, or another column already travels by reference.
    pub(crate) fn with_input_reference(
        &self,
        column: usize,
        store: &Arc<WideValueStore>,
    ) -> Option<Arc<dyn datafusion::physical_plan::ExecutionPlan>> {
        let input_width = self.input.schema().fields().len();
        let copied = self
            .copy_input
            .as_ref()
            .is_none_or(|copied| copied.get(column) == Some(&true));
        if self.input_reference.is_some()
            || column >= input_width
            || column == self.src_col_idx
            || self.bound_dst_col_idx == Some(column)
            || !copied
        {
            return None;
        }
        let mut fields = self.schema.fields().to_vec();
        fields[column] = Arc::new(reference_field(&fields[column]));
        let schema = Arc::new(arrow::datatypes::Schema::new_with_metadata(
            fields,
            self.schema.metadata().clone(),
        ));
        let props = partitioned_properties(&schema, &self.input);
        Some(Arc::new(Self {
            input: Arc::clone(&self.input),
            rel_type_name: self.rel_type_name.clone(),
            direction: self.direction,
            min_hops: self.min_hops,
            max_hops: self.max_hops,
            dir: self.dir.clone(),
            mode: self.mode,
            src_col_idx: self.src_col_idx,
            bound_dst_col_idx: self.bound_dst_col_idx,
            reverse_edge_list: self.reverse_edge_list,
            expansion: self.expansion,
            edge_var: self.edge_var,
            edge_list_demanded: self.edge_list_demanded,
            copy_input: self.copy_input.clone(),
            input_reference: Some((column, Arc::clone(store))),
            schema,
            props,
            provider: Arc::clone(&self.provider),
            capture_epoch: self.capture_epoch,
            edge_filter: self.edge_filter.clone(),
            metrics: self.metrics.clone(),
        }))
    }
}

/// Append the input columns of the rows `src_take` selects, one value per
/// emitted row. A column the mask skips is appended as nulls instead of being
/// copied once per path, and the column that travels by reference is appended
/// as references to the input rows (see [`crate::late_attach`]).
pub(super) fn push_input_columns(
    cfg: &ExpandConfig,
    input: &RecordBatch,
    src_take: &UInt32Array,
    columns: &mut Vec<ArrayRef>,
) -> Result<(), GfError> {
    for (index, column) in input.columns().iter().enumerate() {
        if let Some(sink) = cfg
            .input_reference
            .as_ref()
            .filter(|sink| sink.column == index)
        {
            columns.push(sink.emit(column, src_take.values())?);
            continue;
        }
        let skipped = cfg
            .copy_input
            .as_ref()
            .is_some_and(|copied| copied.get(index) == Some(&false));
        columns.push(if skipped {
            new_null_array(cfg.out_schema.field(index).data_type(), src_take.len())
        } else {
            arrow::compute::take(column, src_take, None)
                .map_err(|error| GfError::Execution(error.to_string()))?
        });
    }
    Ok(())
}

/// Build a schema-valid value column for an output that is provably unused by
/// every operator above this Expand. Nullable fields use Arrow nulls; required
/// physical fields receive inert values so the unchanged logical schema stays
/// valid without forcing their backing Parquet columns to be read.
pub(super) fn unused_expand_column(field: &Field, rows: usize) -> Result<ArrayRef, GfError> {
    if field.is_nullable() {
        return Ok(new_null_array(field.data_type(), rows));
    }
    let column: ArrayRef = match field.data_type() {
        DataType::FixedSizeBinary(width) => Arc::new(
            FixedSizeBinaryArray::try_from_iter(
                (0..rows).map(|_| vec![0_u8; usize::try_from(*width).unwrap_or(0)]),
            )
            .map_err(GfError::from_execution_error)?,
        ),
        DataType::UInt64 => Arc::new(UInt64Array::from(vec![0_u64; rows])),
        DataType::UInt32 => Arc::new(UInt32Array::from(vec![0_u32; rows])),
        DataType::Utf8 => Arc::new(StringArray::from(vec![""; rows])),
        DataType::Timestamp(TimeUnit::Microsecond, timezone) => {
            let values = TimestampMicrosecondArray::from(vec![0_i64; rows]);
            Arc::new(if let Some(timezone) = timezone {
                values.with_timezone(Arc::clone(timezone))
            } else {
                values
            })
        }
        DataType::List(item) if item.data_type() == &DataType::UInt32 => {
            let mut builder = ListBuilder::new(UInt32Builder::new()).with_field(Arc::clone(item));
            for _ in 0..rows {
                builder.append(true);
            }
            Arc::new(builder.finish())
        }
        data_type => {
            return Err(GfError::Execution(format!(
                "Expand cannot synthesize unused non-nullable output '{}' with type {data_type}",
                field.name()
            )));
        }
    };
    Ok(column)
}

/// Rows of an output batch that copies one row of `input` per emitted row. Every
/// emitted row copies one input row, so the rows per batch follow the input's
/// average row width. Width is the bytes the rows occupy, not the capacity of the
/// buffers they were sliced from: one row cut from an 8,192-row scan batch
/// reports the whole batch's buffers and would cap every output batch at a
/// handful of rows.
///
/// A column carried by reference costs one `u64` per row, not its values.
pub(super) fn output_batch_rows(
    input: &RecordBatch,
    input_reference: Option<&ReferenceSink>,
) -> usize {
    let input_slice_bytes = input
        .columns()
        .iter()
        .enumerate()
        .map(|(index, column)| {
            if input_reference.is_some_and(|sink| sink.column == index) {
                return input.num_rows() * std::mem::size_of::<u64>();
            }
            column
                .to_data()
                .get_slice_memory_size()
                .unwrap_or_else(|_| column.get_array_memory_size())
        })
        .sum::<usize>();
    let row_bytes = input_slice_bytes
        .checked_div(input.num_rows())
        .unwrap_or(0)
        .max(1);
    (super::EXPAND_BATCH_INPUT_BYTES / row_bytes).clamp(1, super::EXPAND_BATCH_MAX_ROWS)
}

/// Charge the input batch the traversal holds while it expands its seeds, and
/// return the batch it holds with the bytes charged for it.
///
/// A batch whose rows use at least half of the buffers it references is held
/// as it came and charged at those buffers. A sparser one is a slice of a larger
/// batch its producer still owns and charges: DataFusion 56's hash aggregate
/// emits its whole output as `batch_size` slices of one batch, so a 1,024-row
/// slice of the distinct seeds of 65,536 nodes references all 7.9 MiB of them
/// (#2392). Charging those buffers again for every slice counted the
/// producer's memory twice. Such a batch is copied into buffers of its own
/// length instead and the source handle dropped, so the traversal holds only
/// the copy: the copy's pinned take envelope is charged before it is
/// allocated, then the charge is set to the copy's size. The single hop
/// compacts its held input the same way (#2353).
pub(super) fn admit_input(
    reservation: &mut crate::chunked_reservation::ChunkedReservation,
    input: RecordBatch,
) -> Result<(RecordBatch, usize), GfError> {
    let referenced = input.get_array_memory_size();
    let used = input.columns().iter().try_fold(0usize, |bytes, column| {
        column
            .to_data()
            .get_slice_memory_size()
            .map(|column| bytes.saturating_add(column))
            .map_err(|error| GfError::Execution(error.to_string()))
    })?;
    if input.num_rows() == 0 || used.saturating_mul(2) >= referenced {
        super::grow_reservation(reservation, referenced)?;
        return Ok((input, referenced));
    }
    let rows = u32::try_from(input.num_rows())
        .map_err(|_| GfError::Execution("VarLenExpand input batch exceeds u32 rows".into()))?;
    let indices = UInt32Array::from_iter_values(0..rows);
    let envelope = input.columns().iter().try_fold(
        arrow::array::Array::get_array_memory_size(&indices),
        |bytes, column| {
            crate::row_exec::hop_take_bytes(column.as_ref(), &indices)
                .map(|column| bytes.saturating_add(column))
                .map_err(GfError::from_execution_error)
        },
    )?;
    super::grow_reservation(reservation, envelope)?;
    let compact = arrow::compute::take_record_batch(&input, &indices).map_err(|error| {
        reservation.shrink(envelope);
        GfError::Execution(error.to_string())
    })?;
    drop(indices);
    drop(input);
    let held = compact.get_array_memory_size();
    if held <= envelope {
        reservation.shrink(envelope - held);
    } else {
        reservation.shrink(envelope);
        return Err(GfError::Execution(format!(
            "VarLenExpand input copy of {held} bytes exceeded its admitted {envelope}"
        )));
    }
    Ok((compact, held))
}

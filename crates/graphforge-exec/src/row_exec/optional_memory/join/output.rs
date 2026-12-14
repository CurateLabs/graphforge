//! Checked take windows retain their source authority through the last poll.
use arrow::array::{Array, ArrayRef, RecordBatch, UInt32Array, new_empty_array, new_null_array};
use arrow::datatypes::SchemaRef;
use datafusion::common::{DataFusionError, Result};

use super::super::super::OptionalConfig;
use super::super::{Budget, Inner, add, arrays, locate, mul, refused};

#[derive(Debug)]
pub(in crate::row_exec) struct Output {
    outer: RecordBatch,
    /// Every kept inner column as its collected arrays, one per inner batch,
    /// then a one-row null array that unmatched outer rows select.
    inner: Vec<Option<Vec<ArrayRef>>>,
    /// The first row of every inner batch, then the total row count.
    starts: Vec<usize>,
    keep: Vec<usize>,
    schema: SchemaRef,
    outer_take: UInt32Array,
    inner_take: UInt32Array,
    offset: usize,
    empty_emitted: bool,
}

impl Output {
    pub(super) fn new(
        cfg: &OptionalConfig,
        outer: RecordBatch,
        inner: Inner,
        outer_take: UInt32Array,
        inner_take: UInt32Array,
        budget: &Budget,
    ) -> Result<Self> {
        let Inner {
            batches,
            starts,
            borrowed,
        } = inner;
        let columns = cfg.inner_schema.fields().len();
        for &column in &cfg.inner_keep_idx {
            if column >= columns {
                return Err(DataFusionError::Execution(format!(
                    "OptionalMatch inner_keep_idx {column} out of range ({columns} inner columns)"
                )));
            }
        }
        let sources = add(batches.len(), 1)?;
        // Moved input handles, the per-column source vectors and cloned keep
        // indexes coexist with the original batch metadata. No uncharged queue
        // of complete output arrays exists.
        budget.admit(add(
            mul(columns, 128 + std::mem::size_of::<Option<Vec<ArrayRef>>>())?,
            mul(
                cfg.inner_keep_idx.len(),
                add(
                    std::mem::size_of::<usize>(),
                    mul(sources, std::mem::size_of::<ArrayRef>())?,
                )?,
            )?,
        )?)?;
        let mut inner: Vec<Option<Vec<ArrayRef>>> = (0..columns)
            .map(|index| {
                cfg.inner_keep_idx
                    .contains(&index)
                    .then(|| Vec::with_capacity(sources))
            })
            .collect();
        for (position, batch) in batches.into_iter().enumerate() {
            for (index, source) in batch.into_parts().1.into_iter().enumerate() {
                if let Some(kept) = &mut inner[index] {
                    kept.push(source);
                    continue;
                }
                // Only the first (authority) batch may alias retained outer
                // arrays; their charge belongs to the outer owner.
                let shared = if position == 0 {
                    borrowed.get(index).copied().unwrap_or(0)
                } else {
                    0
                };
                let bytes = source
                    .get_array_memory_size()
                    .checked_sub(shared)
                    .ok_or_else(|| refused("output borrowed accounting underflow"))?;
                drop(source);
                budget.release(bytes);
            }
        }
        for (index, kept) in inner.iter_mut().enumerate() {
            let Some(kept) = kept else { continue };
            let data_type = kept.first().map_or_else(
                || cfg.inner_schema.field(index).data_type().clone(),
                |array| array.data_type().clone(),
            );
            let empty = new_empty_array(&data_type);
            let envelope = arrays::take(empty.as_ref(), 1)?;
            budget.admit(envelope)?;
            let nulls = new_null_array(&data_type, 1);
            let actual = nulls.get_array_memory_size();
            if actual > envelope {
                return Err(refused("null inner row exceeded its admitted envelope"));
            }
            budget.release(envelope - actual);
            kept.push(nulls);
        }
        // Selected aliases need no further per-column release: Output retains
        // the original outer and its complete charge through its own drop.
        // The surrounding stream drops Output before its shared Budget.
        let ledger_bytes = mul(borrowed.capacity(), std::mem::size_of::<usize>())?;
        drop(borrowed);
        budget.release(ledger_bytes);
        Ok(Self {
            outer,
            inner,
            starts,
            keep: cfg.inner_keep_idx.clone(),
            schema: cfg.out_schema.clone(),
            outer_take,
            inner_take,
            offset: 0,
            empty_emitted: false,
        })
    }

    pub(in crate::row_exec) fn next(
        &mut self,
        budget: &Budget,
        rows: usize,
    ) -> Result<Option<RecordBatch>> {
        if self.offset == self.outer_take.len() && (self.offset != 0 || self.empty_emitted) {
            return Ok(None);
        }
        let rows = rows.max(1).min(self.outer_take.len() - self.offset);
        let outer = self.outer_take.slice(self.offset, rows);
        let inner = self.inner_take.slice(self.offset, rows);
        let metadata = add(
            std::mem::size_of::<RecordBatch>(),
            mul(self.schema.fields().len(), 128)?,
        )?;
        budget
            .admit(metadata)
            .map_err(|error| error.context("OptionalMatch output"))?;
        let mut columns = Vec::with_capacity(self.schema.fields().len());
        for source in self.outer.columns() {
            columns.push(column(source, &outer, budget)?);
        }
        if !self.keep.is_empty() {
            // One (batch, row) pair per window row; a missing match selects
            // the null row after the last inner batch.
            let null_row = (self.starts.len() - 1, 0);
            let pair_bytes = mul(rows, std::mem::size_of::<(usize, usize)>())?;
            budget
                .admit(pair_bytes)
                .map_err(|error| error.context("OptionalMatch output"))?;
            let pairs: Vec<_> = inner
                .iter()
                .map(|row| row.map_or(null_row, |row| locate(&self.starts, row as usize)))
                .collect();
            for &index in &self.keep {
                columns.push(interleaved(
                    self.inner[index].as_ref().expect("selected inner column"),
                    &pairs,
                    budget,
                )?);
            }
            drop(pairs);
            budget.release(pair_bytes);
        }
        let result = RecordBatch::try_new_with_options(
            self.schema.clone(),
            columns,
            &arrow::array::RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;
        // Each column retained its actual charge after its kernel. This exact
        // batch charge is released only at the consumer's next poll or drop;
        // source arrays and complete take-index capacities stay charged too.
        self.offset = add(self.offset, rows)?;
        self.empty_emitted = true;
        Ok(Some(result))
    }
}

fn column(source: &ArrayRef, indices: &UInt32Array, budget: &Budget) -> Result<ArrayRef> {
    let envelope = arrays::selected(source.as_ref(), indices)?;
    budget
        .admit(envelope)
        .map_err(|error| error.context("OptionalMatch output"))?;
    let result = arrow::compute::take(source.as_ref(), indices, None)?;
    let actual = result.get_array_memory_size();
    if actual > envelope {
        return Err(refused("take exceeded its admitted envelope"));
    }
    budget.release(envelope - actual);
    Ok(result)
}

/// Gather one window from the collected arrays without concatenating them.
fn interleaved(
    sources: &[ArrayRef],
    pairs: &[(usize, usize)],
    budget: &Budget,
) -> Result<ArrayRef> {
    let first = sources
        .first()
        .ok_or_else(|| refused("interleave requires a source"))?;
    let handles = arrays::interleave_handles(first.data_type(), sources.len())?;
    budget
        .admit(handles)
        .map_err(|error| error.context("OptionalMatch output"))?;
    let refs: Vec<&dyn Array> = sources.iter().map(AsRef::as_ref).collect();
    let envelope = arrays::interleave(&refs, pairs)?;
    budget
        .admit(envelope)
        .map_err(|error| error.context("OptionalMatch output"))?;
    let result = arrow::compute::interleave(&refs, pairs)?;
    let actual = result.get_array_memory_size();
    if actual > envelope {
        return Err(refused("interleave exceeded its admitted envelope"));
    }
    drop(refs);
    budget.release(add(handles, envelope - actual)?);
    Ok(result)
}

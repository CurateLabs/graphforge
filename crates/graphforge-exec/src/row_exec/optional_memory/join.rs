//! The existing materialized left join, with one admitted ownership envelope.
use std::collections::hash_map::RandomState;

pub(super) mod index;
mod output;
use index::Index;

use arrow::array::{Array, FixedSizeBinaryArray, UInt32Array, UInt64Array};
use datafusion::common::{DataFusionError, Result};

use super::super::{OptionalConfig, OptionalJoinKey};
use super::{Budget, Collected, Inner, add, refused};
use arrow::array::RecordBatch;

fn key(
    batch: &RecordBatch,
    columns: &[usize],
    row: usize,
    null_safe: bool,
) -> Result<Option<Vec<OptionalJoinKey>>> {
    // Result/Option's collecting iterator has no exact lower size hint and
    // would grow a one-column key to Vec's minimum capacity. Request the
    // admitted exact key width instead, including temporary insertion/probes.
    let mut values = Vec::with_capacity(columns.len());
    for &index in columns {
        let column = batch.column(index);
        let value = if null_safe {
            OptionalJoinKey::Value(datafusion::scalar::ScalarValue::try_from_array(
                column, row,
            )?)
        } else if column.is_null(row)
            || matches!(column.data_type(), arrow::datatypes::DataType::Null)
        {
            return Ok(None);
        } else if let Some(values) = column.as_any().downcast_ref::<UInt64Array>() {
            OptionalJoinKey::U64(values.value(row))
        } else if let Some(values) = column.as_any().downcast_ref::<FixedSizeBinaryArray>() {
            OptionalJoinKey::Uuid(values.value(row).try_into().map_err(|_| {
                DataFusionError::Execution(format!(
                    "optional join key at index {index} is not a 16-byte UUID"
                ))
            })?)
        } else {
            return Err(DataFusionError::Execution(format!(
                "optional join key at index {index} has unsupported type {:?}",
                column.data_type()
            )));
        };
        values.push(value);
    }
    Ok(Some(values))
}

/// Rows whose join keys an [`Index`] stores and compares by ordinal.
pub(super) trait Keys: Copy {
    /// The number of key columns.
    fn width(self) -> usize;
    fn len(self) -> usize;
    fn key(self, row: usize, null_safe: bool) -> Result<Option<Vec<OptionalJoinKey>>>;
}

/// A compact inner row may name its original key in the retained outer batch.
#[derive(Clone, Copy)]
pub(super) struct KeySource<'a> {
    pub(super) batch: &'a RecordBatch,
    pub(super) columns: &'a [usize],
    pub(super) mapped: Option<&'a [Option<u32>]>,
}
impl KeySource<'_> {
    pub(super) fn len(self) -> usize {
        self.mapped.map_or(self.batch.num_rows(), <[_]>::len)
    }
    pub(super) fn key(self, row: usize, null_safe: bool) -> Result<Option<Vec<OptionalJoinKey>>> {
        let row = match self.mapped {
            Some(rows) => match rows[row] {
                Some(row) => row as usize,
                None => return Ok(None),
            },
            None => row,
        };
        key(self.batch, self.columns, row, null_safe)
    }
}
impl Keys for KeySource<'_> {
    fn width(self) -> usize {
        self.columns.len()
    }
    fn len(self) -> usize {
        KeySource::len(self)
    }
    fn key(self, row: usize, null_safe: bool) -> Result<Option<Vec<OptionalJoinKey>>> {
        KeySource::key(self, row, null_safe)
    }
}

/// Inner keys read in place from the collected batches.
#[derive(Clone, Copy)]
struct InnerKeys<'a> {
    inner: &'a Inner,
    columns: &'a [usize],
}
impl Keys for InnerKeys<'_> {
    fn width(self) -> usize {
        self.columns.len()
    }
    fn len(self) -> usize {
        self.inner.rows()
    }
    fn key(self, row: usize, null_safe: bool) -> Result<Option<Vec<OptionalJoinKey>>> {
        let (batch, row) = self.inner.locate(row);
        key(&self.inner.batches[batch], self.columns, row, null_safe)
    }
}

/// The inner side's keys: mapped to retained outer rows, or the inner batches.
#[derive(Clone, Copy)]
enum InnerSource<'a> {
    Mapped(KeySource<'a>),
    Batches(InnerKeys<'a>),
}
impl Keys for InnerSource<'_> {
    fn width(self) -> usize {
        match self {
            Self::Mapped(source) => source.width(),
            Self::Batches(source) => source.width(),
        }
    }
    fn len(self) -> usize {
        match self {
            Self::Mapped(source) => source.len(),
            Self::Batches(source) => source.len(),
        }
    }
    fn key(self, row: usize, null_safe: bool) -> Result<Option<Vec<OptionalJoinKey>>> {
        match self {
            Self::Mapped(source) => source.key(row, null_safe),
            Self::Batches(source) => source.key(row, null_safe),
        }
    }
}

fn row_index(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| refused("row index exceeds u32"))
}

pub(in crate::row_exec) fn join(
    cfg: &OptionalConfig,
    outer: Collected,
    mut inner: Collected,
    budget: &Budget,
) -> Result<output::Output> {
    inner.validate_outer(&outer)?;
    let outer = budget.concat(outer, &cfg.outer_schema)?;
    let mapped = inner.mapped.take();
    let payload = inner.payload.take();
    // The collected batches are read in place. Concatenating them would hold
    // a second copy of the inner side beside the first (#2425).
    let inner = budget.retain(inner, &cfg.inner_schema, &outer)?;
    for rows in [outer.num_rows(), inner.rows()] {
        row_index(rows.saturating_sub(1))?;
    }
    // Retain the source authority while digest buckets refer to inner rows.
    // Only two temporary canonical keys coexist; collisions use exact equality.
    let index_bytes = if mapped.is_some() {
        budget.mapped_index(&outer, &cfg.join_keys)?
    } else {
        budget.index(&inner.batches, &outer, &cfg.join_keys, cfg.null_safe_keys)?
    };
    let outer_keys: Vec<_> = cfg.join_keys.iter().map(|&(outer, _)| outer).collect();
    let inner_keys: Vec<_> = cfg.join_keys.iter().map(|&(_, inner)| inner).collect();
    let outer_source = KeySource {
        batch: &outer,
        columns: &outer_keys,
        mapped: None,
    };
    let inner_source = match mapped.as_deref() {
        Some(rows) => InnerSource::Mapped(KeySource {
            batch: &outer,
            columns: &outer_keys,
            mapped: Some(rows),
        }),
        None => InnerSource::Batches(InnerKeys {
            inner: &inner,
            columns: &inner_keys,
        }),
    };
    let index = Index::build(inner_source, cfg.null_safe_keys, budget, RandomState::new())?;
    let mut rows = 0;
    for row in 0..outer.num_rows() {
        let count = if cfg.join_keys.is_empty() {
            inner.rows()
        } else {
            let mut count = 0;
            index.visit(outer_source, row, inner_source, cfg.null_safe_keys, |_| {
                count = add(count, 1)?;
                Ok(())
            })?;
            count
        };
        rows = add(rows, count.max(1))?;
    }
    // Count first, without materializing a match list. Both take vectors and
    // nullable Arrow conversion coexist with the complete index and inputs.
    budget.indexes(rows)?;
    let mut outer_take = Vec::with_capacity(rows);
    let mut inner_take = Vec::with_capacity(rows);
    for row in 0..outer.num_rows() {
        let before = outer_take.len();
        if cfg.join_keys.is_empty() {
            for inner_row in 0..inner.rows() {
                outer_take.push(row_index(row)?);
                inner_take.push(Some(row_index(inner_row)?));
            }
        } else {
            index.visit(
                outer_source,
                row,
                inner_source,
                cfg.null_safe_keys,
                |inner_row| {
                    outer_take.push(row_index(row)?);
                    inner_take.push(Some(match &payload {
                        Some(rows) => rows[inner_row],
                        None => row_index(inner_row)?,
                    }));
                    Ok(())
                },
            )?;
        }
        if before == outer_take.len() {
            outer_take.push(row_index(row)?);
            inner_take.push(None);
        }
    }
    index.release(budget);
    drop(outer_keys);
    drop(inner_keys);
    budget.release(index_bytes);
    if let Some(mapped) = mapped {
        let bytes = super::mul(mapped.capacity(), std::mem::size_of::<Option<u32>>())?;
        drop(mapped);
        budget.release(bytes);
    }
    if let Some(payload) = payload {
        let bytes = super::mul(payload.capacity(), std::mem::size_of::<u32>())?;
        drop(payload);
        budget.release(bytes);
    }
    let outer_take = UInt32Array::from(outer_take);
    let inner_take = UInt32Array::from(inner_take);
    output::Output::new(cfg, outer, inner, outer_take, inner_take, budget)
}

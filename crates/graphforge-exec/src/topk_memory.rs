//! A sort keeps its fetch as a `TopK` only while that `TopK` is estimated to
//! fit the query memory pool; a deeper fetch becomes a full sort, which can
//! spill, under a limit (#2396).
//!
//! DataFusion executes every `SortExec` with a fetch over an input not
//! already in its order as a `TopK`. A `TopK` holds its `fetch` rows in memory
//! and cannot spill, so `ORDER BY … SKIP k LIMIT n`, planned as
//! `GlobalLimitExec(skip=k) → SortExec: TopK(fetch=k+n)`, is a full sort that
//! cannot spill once `k` is deep: it fails with `Resources exhausted ... TopK`
//! in a pool where the same `ORDER BY` without the page completes by spilling.
//!
//! A full sort under a limit of the same fetch returns the same rows: the sort
//! emits its input in order and the limit keeps the first `fetch` rows of each
//! partition (among rows whose sort keys tie, neither plan promises an order).
//! It sorts every row where a `TopK` keeps only `fetch`, so it is chosen only
//! when the `TopK` is not estimated to fit.
//!
//! What a `TopK` of `fetch` rows retains is estimated from the sort's input
//! schema, as [`crate::join_memory`] estimates a hash join's build side: each
//! fixed-width value at its width and each other value at
//! [`crate::join_memory::value_width`]'s allowance. Per fetched row it holds
//! [`STORE_ROWS_PER_FETCH_ROW`] input rows (its record batch store grows to
//! twice the retained rows before DataFusion compacts it, and compacting copies
//! them while the old store is held), one row-encoded sort key and one heap
//! entry. The `TopK` is kept when that estimate, over every partition that runs
//! one, is at most `1 / TOPK_POOL_SHARE_DENOMINATOR` of the pool: the rest
//! serves the operators below it, which run while it fills. A first page of a
//! few rows therefore stays a `TopK` in any practical pool, and a page tens of
//! thousands of rows deep in a pool of a few MiB does not. Values much wider
//! than the allowance can still outgrow a `TopK` the estimate admits; the
//! estimate, like the join guard's, decides the plan and is not a bound.
//!
//! The rule runs before DataFusion's post-optimization `FilterPushdown`, which
//! pushes a `TopK`'s dynamic filter into the scans below it: a sort that is no
//! longer a `TopK` publishes no such filter, so no scan carries one that
//! nothing updates.

use std::sync::Arc;

use arrow::datatypes::SchemaRef;
use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties};

/// A `TopK` may be estimated at most `1 / TOPK_POOL_SHARE_DENOMINATOR` of the
/// pool before its sort runs as a full sort that can spill. The same share
/// bounds a hash join's build side (`join_memory`).
const TOPK_POOL_SHARE_DENOMINATOR: usize = 2;
/// Rows of input a `TopK`'s record batch store holds per row it retains: the
/// store may grow to twice the retained rows before DataFusion compacts it
/// (`STORE_COMPACTION_RATIO`), and compacting copies the retained rows into a
/// new batch while the old store is still held.
const STORE_ROWS_PER_FETCH_ROW: usize = 3;
/// Bytes of one heap entry besides its encoded key: the key's `Vec<u8>`
/// header, the batch id and the row index.
const HEAP_ENTRY_BYTES: usize = 40;

/// Plans a sort whose `TopK` cannot be estimated to fit the pool as a full
/// sort under a limit of the same fetch.
#[derive(Debug)]
pub(crate) struct TopKMemoryRule {
    memory_budget_bytes: usize,
}

impl TopKMemoryRule {
    pub(crate) fn new(memory_budget_bytes: usize) -> Self {
        Self {
            memory_budget_bytes,
        }
    }

    fn topk_limit(&self) -> usize {
        self.memory_budget_bytes / TOPK_POOL_SHARE_DENOMINATOR
    }

    /// Whether `sort`, which has a fetch, would run as a `TopK` estimated to
    /// outgrow its share of the pool.
    fn outgrows_pool(&self, sort: &SortExec, fetch: usize) -> Result<bool> {
        let input = sort.input();
        if input
            .equivalence_properties()
            .ordering_satisfy(sort.expr().clone())?
        {
            // Already ordered: DataFusion streams the first `fetch` rows.
            return Ok(false);
        }
        let schema = input.schema();
        let topks = if sort.preserve_partitioning() {
            input.output_partitioning().partition_count().max(1)
        } else {
            1
        };
        let row_bytes = topk_row_bytes(sort, &schema)?;
        let estimate = row_bytes.saturating_mul(fetch).saturating_mul(topks);
        Ok(estimate > self.topk_limit())
    }
}

/// Bytes a `TopK` over `schema` is estimated to retain per fetched row.
fn topk_row_bytes(sort: &SortExec, schema: &SchemaRef) -> Result<usize> {
    let mut key_bytes = 0_usize;
    for order in sort.expr() {
        let data_type = order.expr.data_type(schema)?;
        // The row format adds a null/sentinel byte to every key column.
        key_bytes = key_bytes
            .saturating_add(1)
            .saturating_add(crate::join_memory::value_width(&data_type));
    }
    Ok(crate::join_memory::row_width(schema)
        .saturating_mul(STORE_ROWS_PER_FETCH_ROW)
        .saturating_add(key_bytes)
        .saturating_add(HEAP_ENTRY_BYTES))
}

impl PhysicalOptimizerRule for TopKMemoryRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        plan.transform_up(|node| {
            let Some(sort) = node.downcast_ref::<SortExec>() else {
                return Ok(Transformed::no(node));
            };
            let Some(fetch) = sort.fetch() else {
                return Ok(Transformed::no(node));
            };
            if !self.outgrows_pool(sort, fetch)? {
                return Ok(Transformed::no(node));
            }
            // A sort without a fetch is DataFusion's external sort, which
            // spills; the limit keeps the first `fetch` rows of each
            // partition, as the `TopK` did.
            let full: Arc<dyn ExecutionPlan> = Arc::new(sort.with_fetch(None));
            Ok(Transformed::yes(
                Arc::new(LocalLimitExec::new(full, fetch)) as Arc<dyn ExecutionPlan>
            ))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &str {
        "graphforge_topk_memory"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests;

//! Projection pruning for the nodes that join a sub-plan back to the rows it
//! was seeded with: [`OptionalMatchNode`](crate::OptionalMatchNode) and
//! [`AnchoredExpansionNode`](crate::AnchoredExpansionNode).
//!
//! Both output their first input whole, followed by the sub-plan columns they
//! keep. Without pruning DataFusion keeps every column of the sub-plan, so each
//! edge and node it matches carries all of its topology and property columns
//! through every expansion, property join and sort inside it, although the
//! parent typically reads a node identity or two. The first input stays
//! whole: the sub-plan's seed has its schema.

use datafusion::common::{DataFusionError, Result as DfResult};
use datafusion::logical_expr::LogicalPlan;

/// Join keys as `(first input column, sub-plan column)` pairs, and the kept
/// sub-plan columns.
type ResolvedColumns = (Vec<(usize, usize)>, Vec<usize>);

/// The columns each input must produce for `output_columns`: every column of
/// the first input, and of the sub-plan only its join keys and the kept columns
/// the parent reads.
pub(crate) fn necessary_columns(
    first_width: usize,
    join_keys: &[(usize, usize)],
    keep_idx: &[usize],
    output_columns: &[usize],
) -> Vec<Vec<usize>> {
    let mut sub_plan: Vec<usize> = join_keys
        .iter()
        .map(|&(_, key)| key)
        .chain(
            output_columns
                .iter()
                .filter_map(|index| index.checked_sub(first_width))
                .filter_map(|kept| keep_idx.get(kept).copied()),
        )
        .collect();
    sub_plan.sort_unstable();
    sub_plan.dedup();
    vec![(0..first_width).collect(), sub_plan]
}

/// The join keys and kept sub-plan columns re-resolved by qualified name
/// against inputs that pruning may have narrowed. A kept column the narrowed
/// sub-plan no longer produces is one no parent reads, and leaves the output;
/// a missing join key is an error.
pub(crate) fn resolve_after_pruning(
    old: [&LogicalPlan; 2],
    new: [&LogicalPlan; 2],
    join_keys: &[(usize, usize)],
    keep_idx: &[usize],
    node: &str,
) -> DfResult<ResolvedColumns> {
    let resolve = |side: usize, index: usize| -> Option<usize> {
        if old[side].schema() == new[side].schema() {
            return Some(index);
        }
        let (qualifier, field) = old[side].schema().qualified_field(index);
        new[side]
            .schema()
            .index_of_column_by_name(qualifier, field.name())
    };
    let keys = join_keys
        .iter()
        .map(|&(first, sub_plan)| Some((resolve(0, first)?, resolve(1, sub_plan)?)))
        .collect::<Option<Vec<_>>>()
        .ok_or_else(|| {
            DataFusionError::Internal(format!("{node} inputs no longer produce a join key"))
        })?;
    let kept = keep_idx
        .iter()
        .filter_map(|&index| resolve(1, index))
        .collect();
    Ok((keys, kept))
}

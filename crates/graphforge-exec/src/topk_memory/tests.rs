//! Which sorts with a fetch [`TopKMemoryRule`] keeps as a `TopK`, decided by
//! the estimate alone over inputs that execute nothing.

use super::*;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::physical_expr::expressions::col;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::empty::EmptyExec;

const MIB: usize = 1024 * 1024;
/// Half of it bounds a `TopK`: 8 MiB.
const BUDGET: usize = 16 * MIB;
/// A row of [`schema`] retained by a `TopK` ordered by `g`: three copies of
/// `8 + 64 + 8` input bytes, a nine-byte key and a 40-byte heap entry.
const ROW_BYTES: usize = 3 * 80 + 9 + 40;
/// The largest fetch whose `TopK` fits half of [`BUDGET`].
const LARGEST_FITTING_FETCH: usize = BUDGET / 2 / ROW_BYTES;

/// The shape of a grouped page: a key, a string and a count.
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("m", DataType::Utf8, true),
        Field::new("c", DataType::Int64, false),
    ]))
}

/// A sort by `g` over `partitions` unordered partitions, keeping them apart
/// when `preserve_partitioning`, with `fetch`.
fn sort(partitions: usize, preserve_partitioning: bool, fetch: usize) -> Arc<dyn ExecutionPlan> {
    let schema = schema();
    let input = Arc::new(EmptyExec::new(Arc::clone(&schema)).with_partitions(partitions));
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(
        col("g", &schema).unwrap(),
    )])
    .unwrap();
    Arc::new(
        SortExec::new(ordering, input)
            .with_preserve_partitioning(preserve_partitioning)
            .with_fetch(Some(fetch)),
    )
}

fn optimized(plan: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    TopKMemoryRule::new(BUDGET)
        .optimize(plan, &ConfigOptions::default())
        .unwrap()
}

/// The sort's fetch when `plan` is still a `TopK`, `None` otherwise.
fn topk_fetch(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    plan.downcast_ref::<SortExec>()?.fetch()
}

/// Checks that `plan` is a limit of `fetch` over a full sort that publishes no
/// `TopK` filter.
fn assert_full_sort_under_limit(plan: &Arc<dyn ExecutionPlan>, fetch: usize) {
    let limit = plan
        .downcast_ref::<LocalLimitExec>()
        .unwrap_or_else(|| panic!("a limit over a full sort: {plan:?}"));
    assert_eq!(limit.fetch(), fetch);
    let sort = limit
        .input()
        .downcast_ref::<SortExec>()
        .expect("the limit is over the sort");
    assert_eq!(sort.fetch(), None, "the sort is a full sort, which spills");
    assert!(
        sort.dynamic_expressions_produced().is_empty(),
        "a full sort has no TopK filter"
    );
    assert_eq!(plan.schema(), schema());
}

#[test]
fn a_shallow_fetch_stays_a_topk() {
    for fetch in [10, 1_010, LARGEST_FITTING_FETCH] {
        let plan = optimized(sort(1, false, fetch));
        assert_eq!(topk_fetch(&plan), Some(fetch), "{plan:?}");
    }
}

#[test]
fn a_fetch_whose_topk_outgrows_the_pool_becomes_a_full_sort_under_a_limit() {
    for fetch in [LARGEST_FITTING_FETCH + 1, 199_804] {
        assert_full_sort_under_limit(&optimized(sort(1, false, fetch)), fetch);
    }
}

#[test]
fn every_partition_that_runs_a_topk_counts_against_the_pool() {
    let fetch = LARGEST_FITTING_FETCH / 2;
    // One `TopK` over the merged partitions fits.
    assert_eq!(topk_fetch(&optimized(sort(4, false, fetch))), Some(fetch));
    // Four of them, one a partition, do not.
    let plan = optimized(sort(4, true, fetch));
    assert_full_sort_under_limit(&plan, fetch);
    assert_eq!(plan.output_partitioning().partition_count(), 4);
}

#[test]
fn a_sort_its_input_already_satisfies_keeps_its_fetch() {
    let schema = schema();
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(
        col("g", &schema).unwrap(),
    )])
    .unwrap();
    // The inner full sort orders its input, so the outer sort only streams
    // the first `fetch` rows of it and holds none.
    let inner = Arc::new(SortExec::new(
        ordering.clone(),
        Arc::new(EmptyExec::new(Arc::clone(&schema))),
    ));
    let plan: Arc<dyn ExecutionPlan> =
        Arc::new(SortExec::new(ordering, inner).with_fetch(Some(199_804)));
    assert_eq!(topk_fetch(&optimized(plan)), Some(199_804));
}

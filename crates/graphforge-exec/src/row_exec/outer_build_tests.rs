//! OPTIONAL MATCH releases its outer side's join builds before the inner side
//! runs (#2414).

use super::outer_build::ReleasableBuildExec;
use super::*;
use arrow::array::{StringArray, UInt64Array};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::NullEquality;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool, TrackConsumersPool};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::logical_plan::LogicalTableSource;
use datafusion::logical_expr::{JoinType, LogicalPlanBuilder};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, PartitionMode,
};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_datasource::memory::MemorySourceConfig;
use futures::StreamExt;
use std::num::NonZeroUsize;

const BUILD_ROWS: u64 = 4096;

type TrackedPool = TrackConsumersPool<GreedyMemoryPool>;

/// The pool consumers holding memory when a [`PoolProbeExec`] was first polled.
type Observed = Arc<Mutex<Option<Vec<String>>>>;

/// A leaf whose stream records, at its first poll, the pool consumers holding
/// memory, and then yields its rows or fails.
#[derive(Debug)]
struct PoolProbeExec {
    input: Arc<dyn ExecutionPlan>,
    pool: Arc<TrackedPool>,
    observed: Observed,
    fail: bool,
}

impl PoolProbeExec {
    fn over(batch: RecordBatch, pool: &Arc<TrackedPool>, fail: bool) -> (Arc<Self>, Observed) {
        let schema = batch.schema();
        let observed = Observed::default();
        let probe = Arc::new(Self {
            input: MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap(),
            pool: Arc::clone(pool),
            observed: Arc::clone(&observed),
            fail,
        });
        (probe, observed)
    }
}

impl DisplayAs for PoolProbeExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PoolProbeExec")
    }
}

impl ExecutionPlan for PoolProbeExec {
    fn name(&self) -> &str {
        "PoolProbeExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        assert!(children.is_empty());
        Ok(self)
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let input = self.input.execute(partition, context)?;
        let pool = Arc::clone(&self.pool);
        let observed = Arc::clone(&self.observed);
        let fail = self.fail;
        let stream = futures::stream::once(async move {
            let holding = pool
                .metrics()
                .into_iter()
                .filter(|consumer| consumer.reserved > 0)
                .map(|consumer| consumer.name)
                .collect();
            *observed.lock().unwrap() = Some(holding);
            if fail {
                Err(DataFusionError::Execution("probe failed".into()))
            } else {
                Ok(input)
            }
        })
        .map(|input| match input {
            Ok(input) => input.boxed(),
            Err(error) => futures::stream::once(async move { Err(error) }).boxed(),
        })
        .flatten();
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

fn context() -> (SessionContext, Arc<TrackedPool>) {
    let pool = Arc::new(TrackConsumersPool::new(
        GreedyMemoryPool::new(64 * 1024 * 1024),
        NonZeroUsize::new(8).unwrap(),
    ));
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(shared)
        .build_arc()
        .unwrap();
    (
        SessionContext::new_with_config_rt(SessionConfig::new().with_batch_size(1024), runtime),
        pool,
    )
}

fn u64_batch(names: [&str; 2], keys: impl Fn(u64) -> u64, rows: u64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new(names[0], DataType::UInt64, false),
        Field::new(names[1], DataType::UInt64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from_iter_values((0..rows).map(&keys))),
            Arc::new(UInt64Array::from_iter_values(0..rows)),
        ],
    )
    .unwrap()
}

/// The build side: `key` and a 64-byte payload per row.
fn build_side() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::UInt64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(UInt64Array::from_iter_values(0..BUILD_ROWS)),
            Arc::new(StringArray::from_iter_values(
                (0..BUILD_ROWS).map(|row| format!("{row:064}")),
            )),
        ],
    )
    .unwrap();
    MemorySourceConfig::try_new_exec(&[vec![batch]], schema, None).unwrap()
}

/// `build ⋈ probe` on `key = probe_key`, projected to `(key, payload, tag)`.
fn hash_join(probe: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        HashJoinExec::try_new(
            build_side(),
            probe,
            vec![(
                Arc::new(Column::new("key", 0)) as _,
                Arc::new(Column::new("probe_key", 0)) as _,
            )],
            None,
            &JoinType::Inner,
            Some(vec![0, 1, 3]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    )
}

/// `build × probe`: `(key, payload, probe_key, tag)`.
fn cross_join(probe: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(CrossJoinExec::new(build_side(), probe))
}

/// `build × probe` as a nested-loop join without a filter.
fn nested_loop_join(probe: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    Arc::new(
        NestedLoopJoinExec::try_new(build_side(), probe, None, &JoinType::Inner, None).unwrap(),
    )
}

/// OPTIONAL MATCH over `outer`, keyed on its first column, appending the
/// inner `value` column.
fn optional(
    outer: Arc<dyn ExecutionPlan>,
    inner: Arc<dyn ExecutionPlan>,
) -> Arc<OptionalMatchExec> {
    let logical = |name, schema| {
        Arc::new(
            LogicalPlanBuilder::scan(name, Arc::new(LogicalTableSource::new(schema)), None)
                .unwrap()
                .build()
                .unwrap(),
        )
    };
    let node = OptionalMatchNode::new(
        logical("outer", outer.schema()),
        logical("inner", inner.schema()),
        vec![(0, 0)],
        vec![1],
    );
    Arc::new(OptionalMatchExec::new(&node, outer, inner))
}

/// The join of the outer side as the executed node shows it.
fn displayed_build(optional: &OptionalMatchExec) -> &ReleasableBuildExec {
    let mut pending = vec![optional.children()[0]];
    while let Some(plan) = pending.pop() {
        if let Some(build) = (plan.as_ref() as &dyn std::any::Any).downcast_ref() {
            return build;
        }
        pending.extend(plan.children());
    }
    panic!("the executed outer side has no releasable join");
}

fn holds(observed: &Observed, consumer: &str) -> bool {
    observed
        .lock()
        .unwrap()
        .as_ref()
        .expect("the probe was polled")
        .iter()
        .any(|name| name.starts_with(consumer))
}

#[tokio::test]
async fn optional_outer_join_builds_are_released_before_the_inner_side_runs() {
    type Join = fn(Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan>;
    type Is = fn(&dyn ExecutionPlan) -> bool;
    // (join, its type, its build consumer, probe rows, outer rows, outer rows
    // matching an inner row). Probe keys are 0, 4, 8, …, so all of them meet a
    // build key; inner keys are 0, 8, 16, … below 4,096, so half of those do.
    let cases: [(Join, Is, &str, u64, usize, usize); 3] = [
        (
            hash_join,
            |plan| plan.is::<HashJoinExec>(),
            "HashJoinInput",
            1024,
            1024,
            512,
        ),
        (
            cross_join,
            |plan| plan.is::<CrossJoinExec>(),
            "CrossJoinExec",
            4,
            4 * 4096,
            4 * 512,
        ),
        (
            nested_loop_join,
            |plan| plan.is::<NestedLoopJoinExec>(),
            "NestedLoopJoinLoad",
            4,
            4 * 4096,
            4 * 512,
        ),
    ];
    for (join, is_join, consumer, probe_rows, outer_rows, matched) in cases {
        let (ctx, pool) = context();
        let (outer_probe, outer_seen) = PoolProbeExec::over(
            u64_batch(["probe_key", "tag"], |row| row * 4, probe_rows),
            &pool,
            false,
        );
        let (inner, inner_seen) = PoolProbeExec::over(
            u64_batch(["key", "value"], |row| row * 8, 512),
            &pool,
            false,
        );
        let optional = optional(join(outer_probe), inner);
        let plan: Arc<dyn ExecutionPlan> = optional.clone();

        let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
        let rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let values: usize = batches
            .iter()
            .map(|batch| {
                let value = batch.column(batch.num_columns() - 1);
                value.len() - value.null_count()
            })
            .sum();

        // The build was charged while the outer side ran, and released before
        // the inner side started.
        assert!(holds(&outer_seen, consumer), "{consumer}: {outer_seen:?}");
        assert!(!holds(&inner_seen, consumer), "{consumer}: {inner_seen:?}");
        assert!(holds(&inner_seen, "OptionalMatch"), "{inner_seen:?}");
        assert_eq!(rows, outer_rows, "{consumer}");
        assert_eq!(values, matched, "{consumer}");

        // The executed join shows as the planned join, with the rows it emitted.
        let build = displayed_build(&optional);
        assert!(!build.holds_build());
        let join = optional.children()[0];
        assert!(is_join(join.as_ref()), "{consumer}: {}", join.name());
        let output_rows = join.metrics().and_then(|metrics| metrics.output_rows());
        assert_eq!(output_rows, Some(outer_rows), "{consumer}");
        drop(batches);
        assert_eq!(pool.reserved(), 0, "{consumer}");
    }
}

#[tokio::test]
async fn optional_outer_join_build_is_released_when_the_outer_side_fails() {
    let (ctx, pool) = context();
    let (probe, seen) = PoolProbeExec::over(
        u64_batch(["probe_key", "tag"], |row| row * 4, 1024),
        &pool,
        true,
    );
    let (inner, inner_seen) =
        PoolProbeExec::over(u64_batch(["key", "value"], |row| row, 4), &pool, false);
    let optional = optional(hash_join(probe), inner);
    let plan: Arc<dyn ExecutionPlan> = optional.clone();

    let error = collect(plan, ctx.task_ctx()).await.unwrap_err();
    assert!(error.to_string().contains("probe failed"), "{error}");
    assert!(holds(&seen, "HashJoinInput"), "{seen:?}");
    assert!(
        inner_seen.lock().unwrap().is_none(),
        "the inner side never ran"
    );
    // The executed plan stays reachable for display, without its build.
    assert_eq!(pool.reserved(), 0);
    assert!(!displayed_build(&optional).holds_build());
}

#[tokio::test]
async fn optional_outer_without_a_buffering_join_runs_as_planned() {
    let (ctx, pool) = context();
    let (outer, _) = PoolProbeExec::over(u64_batch(["key", "tag"], |row| row, 8), &pool, false);
    let (inner, _) = PoolProbeExec::over(u64_batch(["key", "value"], |row| row, 4), &pool, false);
    let optional = optional(Arc::clone(&outer) as _, inner);
    let plan: Arc<dyn ExecutionPlan> = optional.clone();

    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 8);
    // The planned outer input ran itself: no copy was made.
    let shown: &Arc<dyn ExecutionPlan> = optional.children()[0];
    assert!(Arc::ptr_eq(shown, &(outer as Arc<dyn ExecutionPlan>)));
}

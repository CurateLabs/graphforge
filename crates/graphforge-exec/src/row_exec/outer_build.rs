//! The build sides of OPTIONAL MATCH's outer input, released once that input is
//! drained (#2414).
//!
//! [`OptionalMatchExec`](super::OptionalMatchExec) collects its outer input
//! completely before the inner side runs. A DataFusion join that buffers its
//! build side keeps that buffer, and the reservation charged for it, on the
//! plan node rather than on its stream: `HashJoinExec` in `CollectLeft` mode and
//! `CrossJoinExec` hold it in `left_fut`, and `NestedLoopJoinExec` in
//! `build_side_data`. Dropping the outer stream therefore released nothing, and
//! the build side stayed charged to the pool for the whole inner execution,
//! after nothing could probe it.
//!
//! [`detach_outer_builds`] gives each execution its own copy of every such join
//! (the join's `reset_state`, which starts a fresh build) inside a
//! [`ReleasableBuildExec`]. Once the outer side is drained, the
//! [`BuildRelease`] guard drops those copies and the build sides with them. It
//! does the same when the execution fails or is cancelled.
//!
//! Only the joins themselves are copied. Their inputs are the planned
//! operators, so the UUID nominations and dynamic filters a join's probe side
//! was wired with still apply: the hash join's copy shares the planned dynamic
//! filter, and the build-side nomination tap is not copied at all. The
//! operators above a join are rebuilt around the wrapper with
//! `replace_children`, which keeps such wiring, and the rebuilt tree is the one
//! `EXPLAIN ANALYZE` displays, so the metrics shown are the executed ones. The
//! wrapper keeps the join copy's metrics after releasing it, and prints and
//! downcasts as the planned join.

use std::any::Any;
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError};

use datafusion::common::DataFusionError;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::DynamicFilterPhysicalExpr;
use datafusion::physical_plan::execution_plan::replace_children_if_necessary;
use datafusion::physical_plan::joins::{CrossJoinExec, HashJoinExec, NestedLoopJoinExec};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::statistics::{ChildStats, StatisticsArgs};
use datafusion::physical_plan::{
    ChildrenPropertiesMode, DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties,
    ReplaceChildrenOptions, SendableRecordBatchStream, Statistics,
};

use super::OptionalMatchExec;

/// A join of OPTIONAL MATCH's outer input whose buffered build side is
/// released once that input has been drained.
pub(crate) struct ReleasableBuildExec {
    /// The planned join. It is never executed, so it holds no build side; it
    /// is what this node prints as and downcasts to.
    planned: Arc<dyn ExecutionPlan>,
    state: Mutex<BuildState>,
}

enum BuildState {
    /// The join copy this execution runs; it owns the build side.
    Running(Arc<dyn ExecutionPlan>),
    /// The copy was dropped; its metrics remain for display.
    Released(Option<MetricsSet>),
}

impl ReleasableBuildExec {
    fn new(planned: Arc<dyn ExecutionPlan>) -> Result<Self, DataFusionError> {
        let running = Arc::clone(&planned).reset_state()?;
        Ok(Self {
            planned,
            state: Mutex::new(BuildState::Running(running)),
        })
    }

    fn state(&self) -> std::sync::MutexGuard<'_, BuildState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Drop the executed join copy, and with it the build side it buffered and
    /// that buffer's reservation, keeping the copy's metrics.
    ///
    /// A hash join can publish its build-side hash table in the dynamic filter
    /// it shares with its probe side. The probe side has finished, so the
    /// filter is reset too: otherwise it would keep the table alive after its
    /// reservation was released.
    fn release(&self) {
        let running = {
            let mut state = self.state();
            let BuildState::Running(running) = &*state else {
                return;
            };
            let metrics = running.metrics();
            std::mem::replace(&mut *state, BuildState::Released(metrics))
        };
        let BuildState::Running(running) = running else {
            return;
        };
        // The copy, and the build side it holds, drops outside the lock.
        let produced = running.dynamic_expressions_produced();
        drop(running);
        for expression in produced {
            if let Some(filter) = expression.downcast_ref::<DynamicFilterPhysicalExpr>() {
                filter.reset();
            }
        }
    }

    /// Whether the executed join copy, and its build side, are still held.
    #[cfg(test)]
    pub(crate) fn holds_build(&self) -> bool {
        matches!(*self.state(), BuildState::Running(_))
    }
}

/// Whether `plan` buffers its build side on the plan node, so that dropping
/// its output stream does not release it.
fn buffers_build_on_node(plan: &dyn ExecutionPlan) -> bool {
    plan.is::<HashJoinExec>() || plan.is::<CrossJoinExec>() || plan.is::<NestedLoopJoinExec>()
}

/// `plan` itself when it is a [`ReleasableBuildExec`]. Downcasting through
/// [`ExecutionPlan::downcast_ref`] would follow the delegate to the join.
fn as_releasable(plan: &dyn ExecutionPlan) -> Option<&ReleasableBuildExec> {
    (plan as &dyn Any).downcast_ref::<ReleasableBuildExec>()
}

/// Releases the build sides of one execution of an outer input, at the latest
/// when the execution is dropped (on error, cancellation or panic).
pub(super) struct BuildRelease(Vec<Arc<ReleasableBuildExec>>);

impl BuildRelease {
    /// Release every build side now: the outer input has been drained.
    pub(super) fn release(&self) {
        for build in &self.0 {
            build.release();
        }
    }
}

impl Drop for BuildRelease {
    fn drop(&mut self) {
        self.release();
    }
}

/// The outer input one execution runs, and the guard that releases its joins'
/// build sides.
pub(super) struct DetachedOuter {
    pub(super) plan: Arc<dyn ExecutionPlan>,
    pub(super) release: BuildRelease,
}

/// The copy of `outer` one execution of an [`OptionalMatchExec`] runs, in which
/// every join that buffers its build side on the plan node is a
/// [`ReleasableBuildExec`], and the guard that releases those build sides.
///
/// A nested [`OptionalMatchExec`] is left as it is: it releases the build sides
/// of its own outer input when it runs. Returns `None` when `outer` holds no
/// such join, so the planned input runs unchanged.
pub(super) fn detach_outer_builds(
    outer: &Arc<dyn ExecutionPlan>,
) -> Result<Option<DetachedOuter>, DataFusionError> {
    let mut builds = Vec::new();
    let plan = detach(outer, &mut builds)?;
    Ok((!builds.is_empty()).then(|| DetachedOuter {
        plan,
        release: BuildRelease(builds),
    }))
}

fn detach(
    plan: &Arc<dyn ExecutionPlan>,
    builds: &mut Vec<Arc<ReleasableBuildExec>>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    if plan.is::<OptionalMatchExec>() {
        return Ok(Arc::clone(plan));
    }
    // A node an earlier execution displayed is detached again from its plan.
    let plan = match as_releasable(plan.as_ref()) {
        Some(released) => &released.planned,
        None => plan,
    };
    let mut detached = Vec::new();
    for child in plan.children() {
        detached.push(detach(child, builds)?);
    }
    let plan = replace_children_if_necessary(Arc::clone(plan), detached)?;
    if !buffers_build_on_node(plan.as_ref()) {
        return Ok(plan);
    }
    let build = Arc::new(ReleasableBuildExec::new(plan)?);
    builds.push(Arc::clone(&build));
    Ok(build)
}

impl fmt::Debug for ReleasableBuildExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReleasableBuildExec")
            .field("planned", &self.planned.name())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for ReleasableBuildExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.planned.fmt_as(t, f)
    }
}

impl ExecutionPlan for ReleasableBuildExec {
    fn name(&self) -> &str {
        self.planned.name()
    }

    fn downcast_delegate(&self) -> Option<&dyn ExecutionPlan> {
        Some(self.planned.as_ref())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.planned.properties()
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion, DataFusionError>,
    ) -> Result<TreeNodeRecursion, DataFusionError> {
        self.planned.apply_expressions(f)
    }

    /// The join copy runs over the planned join's inputs.
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        self.planned.children()
    }

    /// A rewritten node is the planned join, which builds afresh when run.
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        Arc::clone(&self.planned).replace_children(children, options)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        Arc::clone(&self.planned).reset_state()
    }

    fn dynamic_expressions_produced(&self) -> Vec<Arc<dyn PhysicalExpr>> {
        self.planned.dynamic_expressions_produced()
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        self.planned.child_stats_requests(partition)
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>, DataFusionError> {
        self.planned.statistics_from_inputs(input_stats, args)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        match &*self.state() {
            BuildState::Running(running) => running.metrics(),
            BuildState::Released(metrics) => metrics.clone(),
        }
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream, DataFusionError> {
        let running = match &*self.state() {
            BuildState::Running(running) => Arc::clone(running),
            BuildState::Released(_) => {
                return Err(DataFusionError::Internal(format!(
                    "{} ran after OPTIONAL MATCH released its build side",
                    self.planned.name()
                )));
            }
        };
        running.execute(partition, context)
    }
}

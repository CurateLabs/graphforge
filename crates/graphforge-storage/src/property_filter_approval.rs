//! Final-plan authority for exact property-scan UUID nominations.

mod equality_anchor;
mod exchanges;
mod left_enrichment;

use std::sync::Arc;

use datafusion::common::JoinType;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::error::DataFusionError;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::equivalence::AcrossPartitions;
use datafusion::physical_expr::expressions::{Column, DynamicFilterPhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::joins::PartitionMode;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};

use crate::property_join_nomination::{
    NominationLimits, UuidBuildKeyNomination, UuidBuildKeyTapExec,
};
use crate::property_scan::PropertyOverlayExec;

/// A frontier naming more than `1 / NOMINATION_ROUTE_DIVISOR` of its route's
/// rows is not nominated: past about half the route, one sequential scan
/// reads less than the point reads the nominated set would drive, so the
/// nomination abandons itself and the scan runs unpruned.
const NOMINATION_ROUTE_DIVISOR: usize = 2;

/// A nomination for `scan` that abandons once the preserved frontier names
/// more than half of the route's planned rows, or its key set would outgrow
/// an eighth of the query pool. Abandoning only stops the pruning; the scan
/// then reads the route as the un-nominated join would.
fn route_nomination(scan: &PropertyOverlayExec) -> Arc<UuidBuildKeyNomination> {
    UuidBuildKeyNomination::with_limits(NominationLimits {
        max_ids: scan
            .planned_rows()
            .map(|rows| rows / NOMINATION_ROUTE_DIVISOR),
    })
}

/// Approves only finite UUID keys collected from a surviving join's build side.
///
/// Dynamic-filter expressions can also be emitted by operators whose scan must
/// run before the expression completes. This final rule binds an approved
/// property scan to the matching live hash join and taps that join's already
/// required build input. The join predicate remains authoritative.
#[derive(Debug, Default)]
pub struct PropertyFilterApprovalRule;

impl PropertyFilterApprovalRule {
    /// Whether `join` is a LEFT enrichment of a property scan that the approval
    /// rules prune to the keys its preserved side produces.
    ///
    /// The check is made before the final plan exists, so it names the join's
    /// shape and leaves the final plan's exchanges and partition counts to the
    /// rules themselves: a LEFT join on one UUID key whose probe side is a
    /// property scan, directly or behind its hash exchange, that a nomination may
    /// prune by that key. [`PropertyFilterApprovalRule`] prunes a scan that
    /// projects property payload; [`SelectedEndpointPropertyFilterApprovalRule`]
    /// also prunes a key-only scan when `selected_endpoint` proves the preserved
    /// side's key column is an expansion endpoint, as it does for that rule. A
    /// hash join this holds for reads only its preserved side's keys from the
    /// scan; planning it any other way forgoes the pruning.
    #[must_use]
    pub fn prunes_probe_scan_to_build_keys(
        join: &HashJoinExec,
        selected_endpoint: impl Fn(&dyn ExecutionPlan, usize) -> bool,
    ) -> bool {
        if *join.join_type() != JoinType::Left || join.on().len() != 1 {
            return false;
        }
        let probe = join.right().as_ref();
        let scan = probe.downcast_ref::<PropertyOverlayExec>().or_else(|| {
            probe
                .downcast_ref::<RepartitionExec>()?
                .input()
                .downcast_ref::<PropertyOverlayExec>()
        });
        let Some(scan) = scan else {
            return false;
        };
        let (build, probe_key) = &join.on()[0];
        let (Some(build), Some(probe_key)) = (
            build.downcast_ref::<Column>(),
            probe_key.downcast_ref::<Column>(),
        ) else {
            return false;
        };
        let uuid_keys = join
            .left()
            .schema()
            .fields()
            .get(build.index())
            .is_some_and(|field| {
                field.data_type() == &arrow::datatypes::DataType::FixedSizeBinary(16)
            });
        if !uuid_keys {
            return false;
        }
        scan.nomination_uuid_column() == Some(probe_key.index())
            || (scan.fresh_selected_endpoint_uuid_column() == Some(probe_key.index())
                && selected_endpoint(join.left().as_ref(), build.index()))
    }
}

/// Opt-in authority for a selected expansion endpoint whose UUID is hidden by
/// a join projection. The callback is supplied by the execution crate, which
/// owns the expansion node and can prove the exact output-column lineage.
type SelectedEndpointPredicate = dyn Fn(&dyn ExecutionPlan, usize) -> bool + Send + Sync;

/// Optimizer rule that nominates only a proven selected expansion endpoint.
#[derive(Clone)]
pub struct SelectedEndpointPropertyFilterApprovalRule {
    selected_endpoint: Arc<SelectedEndpointPredicate>,
}

/// Check whether a physical node is the strict INNER UUID equality join used
/// to choose an expansion seed.
pub fn is_filtered_uuid_seed(plan: &dyn ExecutionPlan, source_node_id_index: usize) -> bool {
    equality_anchor::is_filtered_uuid_seed(plan, source_node_id_index)
}

#[cfg(test)]
pub(super) fn is_filtered_seed_uuid_key(plan: &dyn ExecutionPlan, uuid_index: usize) -> bool {
    equality_anchor::filtered_seed_uuid_key(plan, uuid_index)
}

impl std::fmt::Debug for SelectedEndpointPropertyFilterApprovalRule {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SelectedEndpointPropertyFilterApprovalRule")
            .finish()
    }
}

impl SelectedEndpointPropertyFilterApprovalRule {
    /// Create a selected-endpoint rule with exec-owned column-lineage proof.
    #[must_use]
    pub fn new(
        selected_endpoint: impl Fn(&dyn ExecutionPlan, usize) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self {
            selected_endpoint: Arc::new(selected_endpoint),
        }
    }
}

impl PhysicalOptimizerRule for SelectedEndpointPropertyFilterApprovalRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if *join.join_type() == JoinType::Right
                && *join.partition_mode() == PartitionMode::CollectLeft
            {
                let Some((_, frontier_key)) = join.on().first() else {
                    return Ok(Transformed::no(node));
                };
                let Some(frontier_key) = frontier_key.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(node));
                };
                let selected =
                    (self.selected_endpoint)(join.right().as_ref(), frontier_key.index());
                if !selected {
                    return Ok(Transformed::no(node));
                }
                let Some(rebuilt) = nominate_collect_left_right_selected(join)? else {
                    return Ok(Transformed::no(node));
                };
                return Ok(Transformed::yes(rebuilt));
            }
            if *join.join_type() != JoinType::Left || join.on().len() != 1 {
                return Ok(Transformed::no(node));
            }
            let Some((left_key, _)) = join.on().first() else {
                return Ok(Transformed::no(node));
            };
            let Some(left_key) = left_key.downcast_ref::<Column>() else {
                return Ok(Transformed::no(node));
            };
            let selected = (self.selected_endpoint)(join.left().as_ref(), left_key.index());
            if !selected {
                return Ok(Transformed::no(node));
            }
            let rebuilt = match *join.partition_mode() {
                PartitionMode::Partitioned => left_enrichment::nominate_partitioned_left_selected(
                    join,
                    Some(left_key.index()),
                )?,
                PartitionMode::CollectLeft => {
                    nominate_existing_collect_left_selected(join, Some(left_key.index()))?
                }
                PartitionMode::Auto => None,
            };
            let Some(rebuilt) = rebuilt else {
                return Ok(Transformed::no(node));
            };
            Ok(Transformed::yes(rebuilt))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &'static str {
        "graphforge_selected_endpoint_property_filter_approval"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// Builds a strict property-equality scan once for an anchored INNER join.
///
/// A partitioned INNER join whose probe side is a strict property-equality
/// scan, hashed on its UUID key, is rebuilt with that scan as its single
/// collected build side: the anchor reads the scan once instead of once per
/// hash partition, and the original output distribution is restored above the
/// join. The rewrite swaps the join's inputs, so it must run before
/// DataFusion's `FilterPushdown::new_post_optimization()`: a hash join that
/// already produces a dynamic filter for its probe side cannot have its inputs
/// swapped, and that post-optimization pass then builds the rebuilt join's own
/// dynamic filter over its new probe side. It must also run after
/// `EnsureRequirements` and `ProjectionPushdown`, which give the join the
/// partitioning and embedded projection the rewrite preserves.
#[derive(Debug, Default)]
pub struct PropertyEqualityBuildRule;

impl PhysicalOptimizerRule for PropertyEqualityBuildRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            Ok(match equality_anchor::shared_equality_build(join)? {
                Some(rebuilt) => Transformed::yes(rebuilt),
                None => Transformed::no(node),
            })
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &'static str {
        "graphforge_property_equality_build"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

impl PhysicalOptimizerRule for PropertyFilterApprovalRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
        plan.transform_up(|node| {
            let Some(join) = node.downcast_ref::<HashJoinExec>() else {
                return Ok(Transformed::no(node));
            };
            if *join.join_type() == JoinType::Right {
                let Some(rebuilt) = nominate_collect_left_right(join)? else {
                    return Ok(Transformed::no(node));
                };
                return Ok(Transformed::yes(rebuilt));
            }
            if *join.join_type() == JoinType::Left {
                if let Some(rebuilt) = left_enrichment::nominate_partitioned_left(join)? {
                    return Ok(Transformed::yes(rebuilt));
                }
                let Some(rebuilt) = nominate_existing_collect_left(join)? else {
                    return Ok(Transformed::no(node));
                };
                return Ok(Transformed::yes(rebuilt));
            }
            if !matches!(*join.join_type(), JoinType::Inner | JoinType::RightSemi)
                || !matches!(
                    *join.partition_mode(),
                    PartitionMode::Partitioned | PartitionMode::CollectLeft
                )
                || join.left().boundedness().is_unbounded()
                || join.right().boundedness().is_unbounded()
                || join.left().downcast_ref::<UuidBuildKeyTapExec>().is_some()
            {
                return Ok(Transformed::no(node));
            }

            let Some((expression_id, original_probe_key)) = produced_uuid_filter(join) else {
                return Ok(Transformed::no(node));
            };

            let candidate =
                find_matching_candidate(join.right(), expression_id, original_probe_key)?;
            let Some(candidate) = candidate else {
                return Ok(Transformed::no(node));
            };
            let Some((build_column, probe_expression)) =
                join.on().iter().find_map(|(build, probe)| {
                    probe
                        .dyn_eq(candidate.original_probe_key.as_ref())
                        .then_some((build, probe))
                })
            else {
                return Ok(Transformed::no(node));
            };
            let Some(build_column) = build_column.downcast_ref::<Column>() else {
                return Ok(Transformed::no(node));
            };
            let Some(probe_column) = probe_expression.downcast_ref::<Column>() else {
                return Ok(Transformed::no(node));
            };

            let build_schema = join.left().schema();
            let probe_schema = join.right().schema();
            let Some(build_field) = build_schema.fields().get(build_column.index()) else {
                return Ok(Transformed::no(node));
            };
            let Some(probe_field) = probe_schema.fields().get(probe_column.index()) else {
                return Ok(Transformed::no(node));
            };
            if build_field.data_type() != &arrow::datatypes::DataType::FixedSizeBinary(16)
                || probe_field.data_type() != &arrow::datatypes::DataType::FixedSizeBinary(16)
                || probe_field.name() != probe_column.name()
            {
                return Ok(Transformed::no(node));
            }

            let nomination = UuidBuildKeyNomination::new();
            let replacement_right =
                attach_nomination(Arc::clone(join.right()), expression_id, &nomination)?;
            let coalesced_left: Arc<dyn ExecutionPlan> =
                Arc::new(CoalescePartitionsExec::new(Arc::clone(join.left())));
            let tapped_left: Arc<dyn ExecutionPlan> = Arc::new(UuidBuildKeyTapExec::new(
                coalesced_left,
                build_column.index(),
                nomination,
            ));
            let rebuilt = join
                .builder()
                .with_new_children(vec![tapped_left, replacement_right])?
                .with_partition_mode(PartitionMode::CollectLeft)
                .recompute_properties()
                .build_exec()?;
            Ok(Transformed::yes(rebuilt))
        })
        .map(|transformed| transformed.data)
    }

    fn name(&self) -> &'static str {
        "graphforge_property_filter_approval"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

/// A projected-away hash key is valid distribution metadata but cannot be
/// evaluated by a repartition inserted after a join rewrite.
fn has_unknown_hash_key(partitioning: &Partitioning, plan: &dyn ExecutionPlan) -> bool {
    let Partitioning::Hash(keys, _) = partitioning else {
        return false;
    };
    keys.iter().any(|key| {
        matches!(
            key.data_type(plan.schema().as_ref()),
            Ok(arrow::datatypes::DataType::Null) | Err(_)
        )
    })
}

/// Reorient the exact physical shape used for a partitioned destination
/// enrichment: a direct property scan is the build side of CollectLeft RIGHT,
/// and the preserved frontier produces the parent's RoundRobin partitions.
///
/// The swapped join is rebuilt as a hash-partitioned LEFT join, not a
/// CollectLeft one, so the frontier is never concatenated into one Arrow batch
/// (a CollectLeft build overflows 32-bit offsets on wide frontier rows). The
/// frontier is tapped on its key column as it streams, then hashed into the
/// parent's partition count; the scan is hashed the same way, and waits for the
/// completed tap before it reads only the frontier's keys. The partitioned
/// join emits a small final batch per hash partition, so a single-output
/// exchange merges them back to full batches before the parent's exchange fans
/// them out; a parent that works per input batch (a write probes its targets
/// once per batch) keeps seeing the batches the CollectLeft join gave it. A
/// single-partition parent keeps the CollectLeft join as DataFusion planned it.
fn nominate_collect_left_right(
    join: &HashJoinExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    nominate_collect_left_right_inner(join, false)
}

fn nominate_collect_left_right_selected(
    join: &HashJoinExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    nominate_collect_left_right_inner(join, true)
}

fn nominate_collect_left_right_inner(
    join: &HashJoinExec,
    selected_endpoint: bool,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    if !collect_left_right_is_eligible(join) {
        return Ok(None);
    }

    let join_plan: &dyn ExecutionPlan = join;
    let output_partitioning = join_plan.output_partitioning().clone();
    let Partitioning::RoundRobinBatch(partitions) = output_partitioning else {
        return Ok(None);
    };
    if partitions < 2 {
        return Ok(None);
    }
    let Some(scan) = scan_through_merge(join.left()) else {
        return Ok(None);
    };
    let uuid_index = if selected_endpoint {
        scan.fresh_selected_endpoint_uuid_column()
    } else {
        scan.nomination_uuid_column()
    };
    let Some(uuid_index) = uuid_index else {
        return Ok(None);
    };
    let scan_schema = scan.schema();
    let Some(uuid_field) = scan_schema.fields().get(uuid_index) else {
        return Ok(None);
    };

    let frontier_column = join.on().iter().find_map(|(scan_key, frontier_key)| {
        let scan_key = scan_key.downcast_ref::<Column>()?;
        if scan_key.index() != uuid_index
            || scan_key.name() != uuid_field.name()
            || scan_key.data_type(join.left().schema().as_ref()).ok()
                != Some(arrow::datatypes::DataType::FixedSizeBinary(16))
        {
            return None;
        }
        let frontier_key = frontier_key.downcast_ref::<Column>()?;
        (frontier_key.data_type(join.right().schema().as_ref()).ok()
            == Some(arrow::datatypes::DataType::FixedSizeBinary(16)))
        .then_some(frontier_key.index())
    });
    let Some(frontier_column) = frontier_column else {
        return Ok(None);
    };

    // The public swap remaps join keys, JoinFilter, and embedded projection.
    // Only the exact embedded-projection shape is eligible here; rebuilding a
    // wrapper returned for a non-projection join would require broader lineage.
    let swapped = join.swap_inputs(PartitionMode::CollectLeft)?;
    let Some(swapped_join) = swapped.downcast_ref::<HashJoinExec>() else {
        return Ok(None);
    };
    if *swapped_join.join_type() != JoinType::Left
        || *swapped_join.partition_mode() != PartitionMode::CollectLeft
        || swapped_join.schema().as_ref() != join.schema().as_ref()
    {
        return Ok(None);
    }
    let Some(build_column) = swapped_join.on().iter().find_map(|(build, probe)| {
        let build = build.downcast_ref::<Column>()?;
        let probe = probe.downcast_ref::<Column>()?;
        (build.index() == frontier_column
            && build.data_type(swapped_join.left().schema().as_ref()).ok()
                == Some(arrow::datatypes::DataType::FixedSizeBinary(16))
            && probe.index() == uuid_index
            && probe.name() == uuid_field.name()
            && probe.data_type(swapped_join.right().schema().as_ref()).ok()
                == Some(arrow::datatypes::DataType::FixedSizeBinary(16)))
        .then_some(build.index())
    }) else {
        return Ok(None);
    };
    let Some(swapped_scan) = scan_through_merge(swapped_join.right()) else {
        return Ok(None);
    };

    let rewritten =
        rebuild_swapped_as_partitioned(swapped_join, swapped_scan, build_column, partitions)?;
    if rewritten.schema().as_ref() != join.schema().as_ref() {
        return Ok(None);
    }
    // The partitioned join emits one small final batch per hash partition. The
    // CollectLeft join it replaces emitted full batches from a single stream,
    // and a parent that works per input batch (a write probes its targets once
    // per batch) must keep seeing those. A single-output exchange coalesces the
    // partitions' batches up to the batch size before the parent's exchange
    // fans them out again.
    let merged: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        rewritten,
        Partitioning::RoundRobinBatch(1),
    )?);
    let restored: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        merged,
        Partitioning::RoundRobinBatch(partitions),
    )?);
    Ok(Some(restored))
}

/// Rebuild the swapped CollectLeft LEFT join as a hash-partitioned one: the
/// frontier (its build side) is coalesced, tapped on `build_column` for the
/// nomination, and hashed into `partitions`; the scan is nominated and hashed
/// the same way.
fn rebuild_swapped_as_partitioned(
    swapped_join: &HashJoinExec,
    swapped_scan: &PropertyOverlayExec,
    build_column: usize,
    partitions: usize,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    let nomination = route_nomination(swapped_scan);
    let coalesced_frontier: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(Arc::clone(swapped_join.left())));
    let tapped_frontier: Arc<dyn ExecutionPlan> = Arc::new(UuidBuildKeyTapExec::new(
        coalesced_frontier,
        build_column,
        Arc::clone(&nomination),
    ));
    let (build_keys, probe_keys): (Vec<_>, Vec<_>) = swapped_join
        .on()
        .iter()
        .map(|(build, probe)| (Arc::clone(build), Arc::clone(probe)))
        .unzip();
    let build: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        tapped_frontier,
        Partitioning::Hash(build_keys, partitions),
    )?);
    let nominated_scan: Arc<dyn ExecutionPlan> =
        Arc::new(swapped_scan.with_uuid_nomination(nomination));
    let probe: Arc<dyn ExecutionPlan> = Arc::new(RepartitionExec::try_new(
        nominated_scan,
        Partitioning::Hash(probe_keys, partitions),
    )?);
    swapped_join
        .builder()
        .with_partition_mode(PartitionMode::Partitioned)
        .with_new_children(vec![build, probe])?
        .reset_state()
        .recompute_properties()
        .build_exec()
}

/// The property scan a CollectLeft build side reads, whether directly or
/// through the merge DataFusion adds above a scan that exposes several
/// partitions.
///
/// A CollectLeft join needs its build side in one partition, so a scan that
/// splits its route into UUID ranges reaches the join behind a
/// `CoalescePartitionsExec`. The merge only interleaves the partitions'
/// batches; it cannot change which rows the scan produces, so the scan beneath
/// it is the build side exactly as a single-partition scan is. A merge that
/// holds back rows (a fetch) is not recognised.
fn scan_through_merge(plan: &Arc<dyn ExecutionPlan>) -> Option<&PropertyOverlayExec> {
    if let Some(scan) = plan.downcast_ref::<PropertyOverlayExec>() {
        return Some(scan);
    }
    let merge = plan.downcast_ref::<CoalescePartitionsExec>()?;
    if merge.fetch().is_some() {
        return None;
    }
    let scan = merge.input().downcast_ref::<PropertyOverlayExec>()?;
    (merge.schema().as_ref() == scan.schema().as_ref()).then_some(scan)
}

fn collect_left_right_is_eligible(join: &HashJoinExec) -> bool {
    let join_plan: &dyn ExecutionPlan = join;
    *join.partition_mode() == PartitionMode::CollectLeft
        && join.contains_projection()
        && join.fetch().is_none()
        && join_plan.output_ordering().is_none()
        && !join.left().boundedness().is_unbounded()
        && !join.right().boundedness().is_unbounded()
        && !join_plan
            .equivalence_properties()
            .constants()
            .iter()
            .any(|constant| constant.across_partitions == AcrossPartitions::Heterogeneous)
        && matches!(join_plan.output_partitioning(), Partitioning::RoundRobinBatch(partitions) if *partitions > 0)
}

struct MatchingCandidate {
    original_probe_key: Arc<dyn PhysicalExpr>,
}

/// The single-key dynamic filter `join` produces, as its identity and its
/// original probe key. A producer's filter is never remapped: its children are
/// the probe-side join keys it was built over.
fn produced_uuid_filter(join: &HashJoinExec) -> Option<(u64, Arc<dyn PhysicalExpr>)> {
    let produced = ExecutionPlan::dynamic_expressions_produced(join);
    let [filter] = produced.as_slice() else {
        return None;
    };
    let dynamic = filter.downcast_ref::<DynamicFilterPhysicalExpr>()?;
    let expression_id = dynamic.expression_id()?;
    let children = dynamic.children();
    let [original] = children.as_slice() else {
        return None;
    };
    join.on()
        .iter()
        .any(|(_, probe)| probe.dyn_eq(original.as_ref()))
        .then(|| (expression_id, Arc::clone(original)))
}

fn find_matching_candidate(
    right: &Arc<dyn ExecutionPlan>,
    expression_id: u64,
    original_probe_key: Arc<dyn PhysicalExpr>,
) -> Result<Option<MatchingCandidate>, DataFusionError> {
    let mut matched = false;
    right.apply(|node| {
        if let Some(scan) = node.downcast_ref::<PropertyOverlayExec>()
            && scan
                .uuid_filter_candidates()
                .iter()
                .any(|candidate| candidate.expression_id == expression_id)
        {
            matched = true;
            return Ok(datafusion::common::tree_node::TreeNodeRecursion::Stop);
        }
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    })?;
    Ok(matched.then_some(MatchingCandidate { original_probe_key }))
}

/// An existing single-partition LEFT enrichment join can safely nominate
/// direct property reads from its build UUIDs without changing join semantics
/// or output properties. Keep the association on this exact direct scan edge.
fn nominate_existing_collect_left(
    join: &HashJoinExec,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    nominate_existing_collect_left_inner(join, None)
}

fn nominate_existing_collect_left_selected(
    join: &HashJoinExec,
    selected_key: Option<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    nominate_existing_collect_left_inner(join, selected_key)
}

fn nominate_existing_collect_left_inner(
    join: &HashJoinExec,
    selected_key: Option<usize>,
) -> Result<Option<Arc<dyn ExecutionPlan>>, DataFusionError> {
    if *join.partition_mode() != PartitionMode::CollectLeft
        || join.left().output_partitioning().partition_count() != 1
        || join.left().boundedness().is_unbounded()
        || join.right().boundedness().is_unbounded()
        || join.left().downcast_ref::<UuidBuildKeyTapExec>().is_some()
    {
        return Ok(None);
    }
    let Some((scan, exchanged)) = collect_left_probe_scan(join.right()) else {
        return Ok(None);
    };
    let uuid_index = if selected_key.is_some() {
        scan.fresh_selected_endpoint_uuid_column()
    } else {
        scan.nomination_uuid_column()
    };
    let Some(uuid_index) = uuid_index else {
        return Ok(None);
    };
    let scan_schema = scan.schema();
    let Some(uuid_field) = scan_schema.fields().get(uuid_index) else {
        return Ok(None);
    };

    let matching_build_column = join.on().iter().find_map(|(build, probe)| {
        let probe = probe.downcast_ref::<Column>()?;
        if probe.index() != uuid_index
            || probe.name() != uuid_field.name()
            || probe.data_type(join.right().schema().as_ref()).ok()
                != Some(arrow::datatypes::DataType::FixedSizeBinary(16))
        {
            return None;
        }
        let build = build.downcast_ref::<Column>()?;
        (build.data_type(join.left().schema().as_ref()).ok()
            == Some(arrow::datatypes::DataType::FixedSizeBinary(16)))
        .then_some(build.index())
    });
    let Some(build_column) = matching_build_column else {
        return Ok(None);
    };
    if selected_key.is_some_and(|selected| selected != build_column) {
        return Ok(None);
    }

    let nomination = route_nomination(scan);
    let tapped_left: Arc<dyn ExecutionPlan> = Arc::new(UuidBuildKeyTapExec::new(
        Arc::clone(join.left()),
        build_column,
        Arc::clone(&nomination),
    ));
    let nominated_scan: Arc<dyn ExecutionPlan> = Arc::new(scan.with_uuid_nomination(nomination));
    // The exchange keeps its partitioning, so the join's output properties
    // are the ones it had.
    let nominated_right = if exchanged {
        Arc::clone(join.right()).replace_children(
            vec![nominated_scan],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?
    } else {
        nominated_scan
    };
    let rebuilt = join
        .builder()
        .with_new_children(vec![tapped_left, nominated_right])?
        .recompute_properties()
        .build_exec()?;
    Ok(Some(rebuilt))
}

/// The property scan a CollectLeft join probes, and whether a round-robin
/// exchange sits between them.
///
/// A CollectLeft join accepts any distribution of its probe side, so with more
/// than one target partition DataFusion fans the probe scan out over a
/// round-robin exchange that deals batches to the join's partitions. The
/// exchange moves rows between partitions and cannot change which rows the
/// scan produces, so the scan beneath it may be nominated from the build side
/// exactly as a direct scan is. Any other operator between them (a filter, a
/// projection, a hash or order-preserving exchange) is not recognised.
fn collect_left_probe_scan(right: &Arc<dyn ExecutionPlan>) -> Option<(&PropertyOverlayExec, bool)> {
    if let Some(scan) = right.downcast_ref::<PropertyOverlayExec>() {
        return Some((scan, false));
    }
    let exchange = right.downcast_ref::<RepartitionExec>()?;
    if !matches!(exchange.partitioning(), Partitioning::RoundRobinBatch(count) if *count > 0)
        || exchange.preserve_order()
        || !left_enrichment::unordered_bounded(exchange)
    {
        return None;
    }
    let scan = exchange.input().downcast_ref::<PropertyOverlayExec>()?;
    (left_enrichment::unordered_bounded(scan)
        && exchange.schema().as_ref() == scan.schema().as_ref())
    .then_some((scan, true))
}

fn attach_nomination(
    right: Arc<dyn ExecutionPlan>,
    expression_id: u64,
    nomination: &Arc<UuidBuildKeyNomination>,
) -> Result<Arc<dyn ExecutionPlan>, DataFusionError> {
    right
        .transform_up(|node| {
            let Some(scan) = node.downcast_ref::<PropertyOverlayExec>() else {
                return Ok(Transformed::no(node));
            };
            // The identity names one producer, whose single original probe
            // key the caller has already matched against the join.
            let matches = scan
                .uuid_filter_candidates()
                .iter()
                .any(|candidate| candidate.expression_id == expression_id);
            if !matches {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(
                Arc::new(scan.with_uuid_nomination(Arc::clone(nomination)))
                    as Arc<dyn ExecutionPlan>,
            ))
        })
        .map(|transformed| transformed.data)
}

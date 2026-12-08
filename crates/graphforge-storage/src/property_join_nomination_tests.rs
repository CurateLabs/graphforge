use std::sync::Arc;
use std::time::Duration;

use arrow::array::{FixedSizeBinaryBuilder, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::JoinType;
use datafusion::common::NullEquality;
use datafusion::common::config::ConfigOptions;
use datafusion::execution::TaskContext;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::ExecutionPlanProperties;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::joins::PartitionMode;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::test::TestMemoryExec;
use futures::StreamExt;

use crate::property_filter_approval::{PropertyEqualityBuildRule, PropertyFilterApprovalRule};
use crate::property_join_nomination::{
    NominationLimits, UuidBuildKeyNomination, UuidBuildKeyTapExec,
};
use crate::property_overlay::{EqualityValue, PropertyEquality};
use crate::property_scan::{PropertyOverlayExec, PropertyScanOptions};

#[path = "property_partitioned_left_tests.rs"]
mod partitioned_left_tests;

fn input_with_values(values: &[Option<[u8; 16]>]) -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "node_uuid",
        DataType::FixedSizeBinary(16),
        true,
    )]));
    let mut builder = FixedSizeBinaryBuilder::new(16);
    for value in values {
        match value {
            Some(value) => builder.append_value(value).unwrap(),
            None => builder.append_null(),
        }
    }
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(builder.finish())]).unwrap();
    let partitions = if values.is_empty() {
        vec![Vec::new()]
    } else {
        vec![vec![batch]]
    };
    TestMemoryExec::try_new_exec(&partitions, schema, None).unwrap()
}

#[tokio::test]
async fn tap_forwards_batches_and_publishes_deduplicated_non_null_uuid_keys() {
    let first = 9_u128.to_be_bytes();
    let second = 2_u128.to_be_bytes();
    let input = input_with_values(&[Some(first), None, Some(second), Some(first)]);
    let nomination = UuidBuildKeyNomination::new();
    let tap = UuidBuildKeyTapExec::new(input, 0, Arc::clone(&nomination));
    let mut stream = tap.execute(0, Arc::new(TaskContext::default())).unwrap();

    let forwarded = stream.next().await.unwrap().unwrap();
    assert_eq!(forwarded.num_rows(), 4);
    assert!(stream.next().await.is_none());
    let ids = nomination.ids().expect("complete tap publishes keys");
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&first));
    assert!(ids.contains(&second));
}

#[tokio::test]
async fn a_tap_past_its_row_cap_abandons_but_still_forwards_every_row() {
    let first = 9_u128.to_be_bytes();
    let second = 2_u128.to_be_bytes();
    let third = 5_u128.to_be_bytes();
    let input = input_with_values(&[Some(first), Some(second), Some(third), Some(first)]);
    let nomination = UuidBuildKeyNomination::with_limits(NominationLimits { max_ids: Some(2) });
    let tap = UuidBuildKeyTapExec::new(input, 0, Arc::clone(&nomination));
    let mut stream = tap.execute(0, Arc::new(TaskContext::default())).unwrap();

    // The abandoned nomination is a scan decision only: the join's build rows
    // all arrive.
    let forwarded = stream.next().await.unwrap().unwrap();
    assert_eq!(forwarded.num_rows(), 4);
    assert!(stream.next().await.is_none());
    assert!(nomination.is_abandoned());
    assert!(
        nomination.ids().is_none(),
        "an abandoned nomination must not publish a partial key set"
    );
    let (consumer, _receiver) = tokio::sync::mpsc::channel::<()>(1);
    let waited = tokio::time::timeout(Duration::from_secs(1), nomination.wait(&consumer))
        .await
        .expect("an abandoned nomination must wake its waiters");
    assert!(waited.unwrap());
}

#[tokio::test]
async fn tap_drop_wakes_waiters_without_publishing_partial_keys() {
    let first = 9_u128.to_be_bytes();
    let input = input_with_values(&[Some(first)]);
    let nomination = UuidBuildKeyNomination::new();
    let tap = UuidBuildKeyTapExec::new(input, 0, Arc::clone(&nomination));
    let mut stream = tap.execute(0, Arc::new(TaskContext::default())).unwrap();
    assert!(stream.next().await.unwrap().is_ok());
    drop(stream);

    let (consumer, _receiver) = tokio::sync::mpsc::channel::<()>(1);
    let result = tokio::time::timeout(Duration::from_secs(1), nomination.wait(&consumer))
        .await
        .expect("dropping the tap must wake nomination waiters");
    assert!(result.is_err());
    assert!(nomination.ids().is_none());
}

#[tokio::test]
async fn tap_batch_error_wakes_waiters_without_publishing_partial_keys() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "node_uuid",
        DataType::FixedSizeBinary(16),
        true,
    )]));
    let invalid = RecordBatch::try_from_iter(vec![(
        "node_uuid",
        Arc::new(StringArray::from(vec!["not-a-uuid-array"])) as _,
    )])
    .unwrap();
    let input: Arc<dyn ExecutionPlan> =
        TestMemoryExec::try_new_exec(&[vec![invalid]], schema, None).unwrap();
    let nomination = UuidBuildKeyNomination::new();
    let tap = UuidBuildKeyTapExec::new(input, 0, Arc::clone(&nomination));
    let mut stream = tap.execute(0, Arc::new(TaskContext::default())).unwrap();
    assert!(stream.next().await.unwrap().is_err());
    drop(stream);

    let (consumer, _receiver) = tokio::sync::mpsc::channel::<()>(1);
    let result = tokio::time::timeout(Duration::from_secs(1), nomination.wait(&consumer))
        .await
        .expect("tap errors must wake nomination waiters");
    assert!(result.is_err());
    assert!(nomination.ids().is_none());
}

#[tokio::test]
async fn empty_build_publishes_a_complete_empty_uuid_set() {
    let input = input_with_values(&[]);
    let nomination = UuidBuildKeyNomination::new();
    let tap = UuidBuildKeyTapExec::new(input, 0, Arc::clone(&nomination));
    let mut stream = tap.execute(0, Arc::new(TaskContext::default())).unwrap();

    assert!(stream.next().await.is_none());
    assert!(nomination.ids().is_some_and(|ids| ids.is_empty()));
}

#[tokio::test]
async fn closed_scan_consumer_cancels_a_pending_nomination_wait() {
    let nomination = UuidBuildKeyNomination::new();
    let (consumer, receiver) = tokio::sync::mpsc::channel::<()>(1);
    drop(receiver);

    let result = tokio::time::timeout(Duration::from_secs(1), nomination.wait(&consumer))
        .await
        .expect("closed scan consumers must cancel nomination waits")
        .unwrap();
    assert!(!result);
}

fn empty_uuid_build() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "node_uuid",
        DataType::FixedSizeBinary(16),
        false,
    )]));
    TestMemoryExec::try_new_exec(&[Vec::new()], schema, None).unwrap()
}

fn equality_seed_uuid_frontier() -> Arc<dyn ExecutionPlan> {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
    use datafusion::physical_plan::filter::FilterExec;

    let graph_schema = Arc::clone(&crate::TOPOLOGY_NODES_SCHEMA);
    let uuid_index = graph_schema
        .fields()
        .iter()
        .position(|field| field.name() == "node_uuid")
        .unwrap();
    let node_id_index = graph_schema
        .fields()
        .iter()
        .position(|field| field.name() == "node_id")
        .unwrap();
    let graph: Arc<dyn ExecutionPlan> = Arc::new(
        crate::parquet_scan::GraphForgeParquetExec::try_new(
            graph_schema,
            Vec::new(),
            None,
            None,
            1024,
        )
        .unwrap(),
    );
    let equality = PropertyEquality {
        column: "ident".into(),
        value: EqualityValue::Int(7),
    };
    let property: Arc<dyn ExecutionPlan> = Arc::new(property_scan(None, Some(equality)));
    let filter = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("ident", 1)),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int64(Some(7)))),
    ));
    let property = Arc::new(FilterExec::try_new(filter, property).unwrap());
    let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", uuid_index));
    Arc::new(
        HashJoinExec::try_new(
            graph,
            property,
            vec![(key.clone(), Arc::new(Column::new("node_uuid", 0)))],
            None,
            &JoinType::Inner,
            Some(vec![uuid_index, node_id_index]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    )
}

fn property_scan(limit: Option<usize>, equality: Option<PropertyEquality>) -> PropertyOverlayExec {
    let schema = Arc::new(Schema::new(vec![
        Field::new("node_uuid", DataType::FixedSizeBinary(16), false),
        Field::new("ident", DataType::Int64, true),
    ]));
    PropertyOverlayExec::try_new(
        std::path::PathBuf::from("unused"),
        None,
        "Person".into(),
        false,
        schema,
        PropertyScanOptions {
            projection: None,
            limit,
            batch_size: 16,
            footer_statistics: false,
            equality,
            partitions: 1,
        },
    )
    .unwrap()
}

fn join_with_scan(join_type: JoinType, mode: PartitionMode) -> Arc<dyn ExecutionPlan> {
    let left_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let right_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let right: Arc<dyn ExecutionPlan> = Arc::new(property_scan(None, None));
    Arc::new(
        HashJoinExec::try_new(
            equality_seed_uuid_frontier(),
            right,
            vec![(left_key, right_key)],
            None,
            &join_type,
            None,
            mode,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    )
}

fn left_join_with_wrong_uuid_index() -> Arc<dyn ExecutionPlan> {
    let left_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let wrong_probe_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("other_uuid", 1));
    let schema = Arc::new(Schema::new(vec![
        Field::new("node_uuid", DataType::FixedSizeBinary(16), false),
        Field::new("other_uuid", DataType::FixedSizeBinary(16), false),
    ]));
    let right: Arc<dyn ExecutionPlan> = Arc::new(
        PropertyOverlayExec::try_new(
            std::path::PathBuf::from("unused"),
            None,
            "Person".into(),
            false,
            schema,
            PropertyScanOptions {
                projection: None,
                limit: None,
                batch_size: 16,
                footer_statistics: false,
                equality: None,
                partitions: 1,
            },
        )
        .unwrap(),
    );
    Arc::new(
        HashJoinExec::try_new(
            equality_seed_uuid_frontier(),
            right,
            vec![(left_key, wrong_probe_key)],
            None,
            &JoinType::Left,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    )
}

fn right_enrichment_join(
    scan: PropertyOverlayExec,
    partitions: usize,
    fetch: Option<usize>,
) -> Arc<dyn ExecutionPlan> {
    let scan: Arc<dyn ExecutionPlan> = Arc::new(scan);
    let frontier: Arc<dyn ExecutionPlan> = Arc::new(
        RepartitionExec::try_new(
            equality_seed_uuid_frontier(),
            datafusion::physical_expr::Partitioning::RoundRobinBatch(partitions),
        )
        .unwrap(),
    );
    let left_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let right_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let join = HashJoinExec::try_new(
        scan,
        frontier,
        vec![(left_key, right_key)],
        None,
        &JoinType::Right,
        Some(vec![1]),
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )
    .unwrap()
    .builder()
    .with_fetch(fetch)
    .build_exec()
    .unwrap();
    join
}

#[test]
fn direct_collect_left_enrichment_taps_only_eligible_scans() {
    let rule = PropertyFilterApprovalRule;
    let config = ConfigOptions::default();
    let plan = rule
        .optimize(
            join_with_scan(JoinType::Left, PartitionMode::CollectLeft),
            &config,
        )
        .unwrap();
    let join = plan.downcast_ref::<HashJoinExec>().unwrap();
    assert!(join.left().downcast_ref::<UuidBuildKeyTapExec>().is_some());
    assert_eq!(*join.partition_mode(), PartitionMode::CollectLeft);

    for join_type in [JoinType::Full, JoinType::Right, JoinType::RightAnti] {
        let plan = join_with_scan(join_type, PartitionMode::CollectLeft);
        let unchanged = rule.optimize(Arc::clone(&plan), &config).unwrap();
        assert!(unchanged.downcast_ref::<HashJoinExec>().is_some());
        let join = unchanged.downcast_ref::<HashJoinExec>().unwrap();
        assert!(join.left().downcast_ref::<UuidBuildKeyTapExec>().is_none());
    }

    let partitioned_left = rule
        .optimize(
            join_with_scan(JoinType::Left, PartitionMode::Partitioned),
            &config,
        )
        .unwrap();
    let join = partitioned_left.downcast_ref::<HashJoinExec>().unwrap();
    assert!(join.left().downcast_ref::<UuidBuildKeyTapExec>().is_none());

    let wrong_index = rule
        .optimize(left_join_with_wrong_uuid_index(), &config)
        .unwrap();
    let join = wrong_index.downcast_ref::<HashJoinExec>().unwrap();
    assert!(join.left().downcast_ref::<UuidBuildKeyTapExec>().is_none());
}

#[test]
fn partitioned_collect_left_right_enrichment_swaps_and_restores_parent_contract() {
    use datafusion::physical_expr::Partitioning;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;

    let rule = PropertyFilterApprovalRule;
    let config = ConfigOptions::default();
    for partitions in [2, 4] {
        let original = right_enrichment_join(property_scan(None, None), partitions, None);
        let original_join = original.downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*original_join.join_type(), JoinType::Right);
        assert_eq!(*original_join.partition_mode(), PartitionMode::CollectLeft);
        assert!(original_join.contains_projection());
        assert_eq!(
            original.output_partitioning(),
            &Partitioning::RoundRobinBatch(partitions)
        );
        assert!(crate::property_filter_approval::is_filtered_seed_uuid_key(
            original_join.right().as_ref(),
            0,
        ));

        let optimized = rule.optimize(Arc::clone(&original), &config).unwrap();
        let restored = optimized.downcast_ref::<RepartitionExec>().unwrap();
        assert_eq!(
            restored.partitioning(),
            &Partitioning::RoundRobinBatch(partitions)
        );
        assert_eq!(restored.schema().as_ref(), original.schema().as_ref());
        // The partitioned join emits one small final batch per hash partition.
        // A single-output exchange merges them back to full batches before the
        // restored exchange fans them out, so a per-batch parent sees the batch
        // structure the CollectLeft join gave it.
        let merged = restored.input().downcast_ref::<RepartitionExec>().unwrap();
        assert_eq!(merged.partitioning(), &Partitioning::RoundRobinBatch(1));
        assert_eq!(merged.schema().as_ref(), original.schema().as_ref());
        assert!(!merged.preserve_order());
        let join = merged.input().downcast_ref::<HashJoinExec>().unwrap();
        assert_eq!(*join.join_type(), JoinType::Left);
        // The preserved frontier is hash-partitioned, never collected into one
        // build batch: a wide frontier would overflow a single Arrow batch.
        assert_eq!(*join.partition_mode(), PartitionMode::Partitioned);
        assert_eq!(join.schema().as_ref(), original.schema().as_ref());
        assert!(join.contains_projection());

        let build = join.left().downcast_ref::<RepartitionExec>().unwrap();
        assert!(matches!(
            build.partitioning(),
            Partitioning::Hash(keys, count) if keys.len() == 1 && *count == partitions
        ));
        let tap = build.input().downcast_ref::<UuidBuildKeyTapExec>().unwrap();
        let coalesced = tap.children()[0]
            .downcast_ref::<CoalescePartitionsExec>()
            .unwrap();
        assert_eq!(
            coalesced.input().output_partitioning(),
            &Partitioning::RoundRobinBatch(partitions)
        );

        let probe = join.right().downcast_ref::<RepartitionExec>().unwrap();
        assert!(matches!(
            probe.partitioning(),
            Partitioning::Hash(keys, count) if keys.len() == 1 && *count == partitions
        ));
        assert!(
            probe
                .input()
                .downcast_ref::<PropertyOverlayExec>()
                .is_some()
        );
    }
}

#[test]
fn single_partition_right_enrichment_keeps_its_collect_left_join() {
    let rule = PropertyFilterApprovalRule;
    let config = ConfigOptions::default();
    let original = right_enrichment_join(property_scan(None, None), 1, None);
    let unchanged = rule.optimize(Arc::clone(&original), &config).unwrap();
    let join = unchanged.downcast_ref::<HashJoinExec>().unwrap();
    assert_eq!(*join.join_type(), JoinType::Right);
    assert_eq!(*join.partition_mode(), PartitionMode::CollectLeft);
}

#[test]
fn right_enrichment_rejects_fetch_limits_equality_and_missing_projection() {
    let rule = PropertyFilterApprovalRule;
    let config = ConfigOptions::default();
    let limited_join = right_enrichment_join(property_scan(None, None), 2, Some(1));
    let unchanged = rule.optimize(Arc::clone(&limited_join), &config).unwrap();
    assert!(unchanged.downcast_ref::<HashJoinExec>().is_some());

    for scan in [
        property_scan(Some(1), None),
        property_scan(
            None,
            Some(PropertyEquality {
                column: "ident".into(),
                value: EqualityValue::Int(1),
            }),
        ),
    ] {
        let plan = right_enrichment_join(scan, 2, None);
        let unchanged = rule.optimize(Arc::clone(&plan), &config).unwrap();
        assert!(unchanged.downcast_ref::<HashJoinExec>().is_some());
    }

    let scan: Arc<dyn ExecutionPlan> = Arc::new(property_scan(None, None));
    let frontier: Arc<dyn ExecutionPlan> = Arc::new(
        RepartitionExec::try_new(
            empty_uuid_build(),
            datafusion::physical_expr::Partitioning::RoundRobinBatch(2),
        )
        .unwrap(),
    );
    let left_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let right_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let no_projection: Arc<dyn ExecutionPlan> = Arc::new(
        HashJoinExec::try_new(
            scan,
            frontier,
            vec![(left_key, right_key)],
            None,
            &JoinType::Right,
            None,
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );
    let unchanged = rule.optimize(Arc::clone(&no_projection), &config).unwrap();
    assert!(unchanged.downcast_ref::<HashJoinExec>().is_some());
}

#[test]
fn left_enrichment_scan_nominations_exclude_limits_and_property_equalities() {
    assert_eq!(property_scan(None, None).nomination_uuid_column(), Some(0));
    assert_eq!(property_scan(Some(1), None).nomination_uuid_column(), None);
    assert_eq!(
        property_scan(
            None,
            Some(PropertyEquality {
                column: "ident".into(),
                value: EqualityValue::Int(5),
            }),
        )
        .nomination_uuid_column(),
        None
    );
}

fn partitioned_equality_join(
    scan: PropertyOverlayExec,
    preserve_order: bool,
    projection: Option<Vec<usize>>,
) -> Arc<dyn ExecutionPlan> {
    let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let distribution = datafusion::physical_expr::Partitioning::Hash(vec![Arc::clone(&key)], 4);
    let left: Arc<dyn ExecutionPlan> =
        Arc::new(RepartitionExec::try_new(empty_uuid_build(), distribution.clone()).unwrap());
    let scan: Arc<dyn ExecutionPlan> = Arc::new(scan);
    let input = if preserve_order {
        let ordering = datafusion::physical_expr::LexOrdering::new(vec![
            datafusion::physical_expr::PhysicalSortExpr::new(Arc::clone(&key), Default::default()),
        ])
        .unwrap();
        Arc::new(datafusion::physical_plan::sorts::sort::SortExec::new(
            ordering, scan,
        )) as Arc<dyn ExecutionPlan>
    } else {
        scan
    };
    let right = RepartitionExec::try_new(input, distribution).unwrap();
    let right: Arc<dyn ExecutionPlan> = Arc::new(if preserve_order {
        right.with_preserve_order()
    } else {
        right
    });
    Arc::new(
        HashJoinExec::try_new(
            left,
            right,
            vec![(Arc::clone(&key), key)],
            None,
            &JoinType::Inner,
            projection,
            PartitionMode::Partitioned,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    )
}

#[test]
fn a_partitioned_equality_anchor_uses_one_build_and_restores_hash_distribution() {
    use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
    let equality = PropertyEquality {
        column: "ident".into(),
        value: EqualityValue::Int(7),
    };
    let original =
        partitioned_equality_join(property_scan(None, Some(equality)), false, Some(vec![0, 2]));
    let original_distribution = original.output_partitioning().clone();
    let original_schema = original.schema();
    let rewritten = PropertyEqualityBuildRule
        .optimize(original, &ConfigOptions::default())
        .unwrap();
    assert_eq!(rewritten.schema(), original_schema);
    assert_eq!(
        format!("{:?}", rewritten.output_partitioning()),
        format!("{original_distribution:?}")
    );
    let exchange = rewritten
        .downcast_ref::<RepartitionExec>()
        .expect("output hash restored");
    let join = exchange
        .input()
        .downcast_ref::<HashJoinExec>()
        .expect("embedded projection retained");
    assert_eq!(*join.join_type(), JoinType::Inner);
    assert_eq!(*join.partition_mode(), PartitionMode::CollectLeft);
    assert_eq!(join.left().output_partitioning().partition_count(), 1);
    assert!(
        join.left()
            .downcast_ref::<datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec>(
            )
            .is_some()
    );
    check_plan_tree_sanity(&rewritten, &ConfigOptions::default().optimizer)
        .expect("final rewrite meets distribution requirements");
}

#[test]
fn equality_anchor_skips_projection_that_drops_hash_key() {
    let equality = PropertyEquality {
        column: "ident".into(),
        value: EqualityValue::Int(7),
    };
    // Only return the right-side property. The join's UUID output key is
    // projected away, so the distribution becomes an UnKnownColumn.
    let original =
        partitioned_equality_join(property_scan(None, Some(equality)), false, Some(vec![2]));
    let original_keys = match original.output_partitioning() {
        datafusion::physical_expr::Partitioning::Hash(keys, _) => keys,
        partitioning => panic!("expected hash output partitioning, got {partitioning:?}"),
    };
    assert_eq!(
        original_keys[0]
            .data_type(original.schema().as_ref())
            .unwrap(),
        DataType::Null,
        "the dropped UUID key is represented as an unevaluable partitioning key"
    );
    let rewritten = PropertyEqualityBuildRule
        .optimize(Arc::clone(&original), &ConfigOptions::default())
        .unwrap();
    assert!(rewritten.downcast_ref::<HashJoinExec>().is_some());
    assert!(matches!(
        rewritten.output_partitioning(),
        datafusion::physical_expr::Partitioning::Hash(keys, _)
            if keys[0].data_type(rewritten.schema().as_ref()).unwrap() == DataType::Null
    ));
    assert!(rewritten.output_partitioning().partition_count() > 0);
}

#[test]
fn equality_anchor_rejects_limits_order_and_stale_nominations() {
    let equality = || {
        Some(PropertyEquality {
            column: "ident".into(),
            value: EqualityValue::Int(7),
        })
    };
    for (scan, preserve_order) in [
        (property_scan(Some(1), equality()), false),
        (property_scan(None, None), false),
        (property_scan(None, equality()), true),
        (
            property_scan(None, equality()).with_uuid_nomination(UuidBuildKeyNomination::new()),
            false,
        ),
    ] {
        let original = partitioned_equality_join(scan, preserve_order, Some(vec![0, 2]));
        let after = PropertyEqualityBuildRule
            .optimize(original, &ConfigOptions::default())
            .unwrap();
        assert!(after.downcast_ref::<HashJoinExec>().is_some());
    }
}

fn strict_property_filter_pipeline(
    predicate: Arc<dyn PhysicalExpr>,
    round_robin: bool,
) -> Arc<dyn ExecutionPlan> {
    let scan: Arc<dyn ExecutionPlan> = Arc::new(property_scan(
        None,
        Some(PropertyEquality {
            column: "ident".into(),
            value: EqualityValue::Int(7),
        }),
    ));
    let input = if round_robin {
        Arc::new(
            RepartitionExec::try_new(
                scan,
                datafusion::physical_expr::Partitioning::RoundRobinBatch(4),
            )
            .unwrap(),
        ) as Arc<dyn ExecutionPlan>
    } else {
        scan
    };
    Arc::new(datafusion::physical_plan::filter::FilterExec::try_new(predicate, input).unwrap())
}

fn equality_join_with_pipeline(pipeline: Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let original = partitioned_equality_join(property_scan(None, None), false, Some(vec![0, 2]));
    let join = original.downcast_ref::<HashJoinExec>().unwrap();
    let exchange = join.right().downcast_ref::<RepartitionExec>().unwrap();
    let right: Arc<dyn ExecutionPlan> =
        Arc::new(RepartitionExec::try_new(pipeline, exchange.partitioning().clone()).unwrap());
    join.builder()
        .with_new_children(vec![Arc::clone(join.left()), right])
        .unwrap()
        .reset_state()
        .recompute_properties()
        .build_exec()
        .unwrap()
}

#[test]
fn equality_anchor_retains_the_real_filtered_round_robin_build_pipeline() {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};
    use datafusion::physical_optimizer::sanity_checker::check_plan_tree_sanity;
    use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;

    for round_robin in [false, true] {
        for reversed in [false, true] {
            let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ident", 1));
            let literal: Arc<dyn PhysicalExpr> =
                Arc::new(Literal::new(ScalarValue::Int64(Some(7))));
            let (left, right) = if reversed {
                (literal, column)
            } else {
                (column, literal)
            };
            let predicate = Arc::new(BinaryExpr::new(left, Operator::Eq, right));
            let pipeline = strict_property_filter_pipeline(predicate, round_robin);
            let original = equality_join_with_pipeline(Arc::clone(&pipeline));
            let schema = original.schema();
            let distribution = original.output_partitioning().clone();
            let rewritten = PropertyEqualityBuildRule
                .optimize(original, &ConfigOptions::default())
                .unwrap();
            assert_eq!(rewritten.schema(), schema);
            assert_eq!(rewritten.output_partitioning(), &distribution);
            let restored = rewritten.downcast_ref::<RepartitionExec>().unwrap();
            let join = restored.input().downcast_ref::<HashJoinExec>().unwrap();
            assert_eq!(*join.partition_mode(), PartitionMode::CollectLeft);
            let coalesced = join
                .left()
                .downcast_ref::<CoalescePartitionsExec>()
                .unwrap();
            let retained = coalesced
                .input()
                .downcast_ref::<datafusion::physical_plan::filter::FilterExec>()
                .unwrap();
            let prior = pipeline
                .downcast_ref::<datafusion::physical_plan::filter::FilterExec>()
                .unwrap();
            assert!(retained.predicate().dyn_eq(prior.predicate().as_ref()));
            let prior_scan = if round_robin {
                prior
                    .input()
                    .downcast_ref::<RepartitionExec>()
                    .unwrap()
                    .input()
            } else {
                prior.input()
            };
            assert!(Arc::ptr_eq(retained.input(), prior_scan));
            check_plan_tree_sanity(&rewritten, &ConfigOptions::default().optimizer)
                .expect("residual filter and parent distribution remain valid");
        }
    }
}

#[test]
fn equality_anchor_rejects_unmatched_null_and_computed_residual_predicates() {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};

    let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("ident", 1));
    let seven: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int64(Some(7))));
    let eight: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int64(Some(8))));
    let null: Arc<dyn PhysicalExpr> = Arc::new(Literal::new(ScalarValue::Int64(None)));
    let computed: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::clone(&column),
        Operator::Plus,
        Arc::clone(&seven),
    ));
    for (left, right) in [
        (Arc::clone(&column), eight),
        (column, null),
        (computed, seven),
    ] {
        let predicate = Arc::new(BinaryExpr::new(left, Operator::Eq, right));
        let pipeline = strict_property_filter_pipeline(predicate, true);
        let original = equality_join_with_pipeline(pipeline);
        let rewritten = PropertyEqualityBuildRule
            .optimize(Arc::clone(&original), &ConfigOptions::default())
            .unwrap();
        assert!(Arc::ptr_eq(&original, &rewritten));
    }
}

#[test]
fn selected_endpoint_seed_requires_its_uuid_and_node_id_from_the_same_graph_row() {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_expr::expressions::{BinaryExpr, Literal};

    let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("ident", 1)),
        Operator::Eq,
        Arc::new(Literal::new(ScalarValue::Int64(Some(7)))),
    ));
    let property = strict_property_filter_pipeline(predicate, false);
    let graph_schema = Arc::clone(&crate::TOPOLOGY_NODES_SCHEMA);
    let graph_uuid_index = graph_schema
        .fields()
        .iter()
        .position(|field| field.name() == "node_uuid")
        .unwrap();
    let graph_node_id_index = graph_schema
        .fields()
        .iter()
        .position(|field| field.name() == "node_id")
        .unwrap();
    let graph = crate::parquet_scan::GraphForgeParquetExec::try_new(
        graph_schema,
        Vec::new(),
        None,
        None,
        1024,
    )
    .unwrap();
    let graph: Arc<dyn ExecutionPlan> = Arc::new(graph);
    let key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", graph_uuid_index));
    let accepted: Arc<dyn ExecutionPlan> = Arc::new(
        HashJoinExec::try_new(
            graph,
            property,
            vec![(key.clone(), key)],
            None,
            &JoinType::Inner,
            Some(vec![graph_node_id_index]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );
    assert!(crate::is_filtered_uuid_seed(accepted.as_ref(), 0));
    assert!(!crate::property_filter_approval::is_filtered_seed_uuid_key(
        accepted.as_ref(),
        0,
    ));
    assert!(crate::property_filter_approval::is_filtered_seed_uuid_key(
        equality_seed_uuid_frontier().as_ref(),
        0,
    ));

    // An arbitrary in-memory source with the same fields cannot impersonate
    // the row-preserving topology Parquet pipeline.
    let graph_schema = Arc::new(Schema::new(vec![
        Field::new("node_uuid", DataType::FixedSizeBinary(16), false),
        Field::new("node_id", DataType::UInt64, false),
    ]));
    let graph = TestMemoryExec::try_new_exec(&[vec![]], graph_schema, None).unwrap();
    let property = strict_property_filter_pipeline(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("ident", 1)),
            Operator::Eq,
            Arc::new(Literal::new(ScalarValue::Int64(Some(7)))),
        )),
        false,
    );
    let graph_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let property_key: Arc<dyn PhysicalExpr> = Arc::new(Column::new("node_uuid", 0));
    let unrelated: Arc<dyn ExecutionPlan> = Arc::new(
        HashJoinExec::try_new(
            graph,
            property,
            vec![(graph_key, property_key)],
            None,
            &JoinType::Inner,
            Some(vec![1]),
            PartitionMode::CollectLeft,
            NullEquality::NullEqualsNothing,
            false,
        )
        .unwrap(),
    );
    assert!(!crate::is_filtered_uuid_seed(unrelated.as_ref(), 0));
}

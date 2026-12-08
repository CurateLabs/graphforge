//! A traversal from one node whose destination carries a strict property
//! equality plans and answers through the shared equality build (#2385).
//!
//! The destination's `{name: $name}` scan is too large to collect, so it reaches
//! the join above the traversal as the hash-partitioned probe side, and the
//! physical rule that builds that scan once swaps the join's inputs.
//! DataFusion 56 refuses the swap once its post-optimization filter pushdown
//! has given the join a dynamic filter, which failed every such statement at
//! planning with `GF_PLAN` (IC1's opening shape). The rule now runs before that
//! pushdown, so the statement plans the shared build and returns the
//! destinations the traversal reaches at their shortest distance.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, FixedSizeBinaryBuilder, Int64Array, Int64Builder, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use graphforge_api::{
    CONSTRUCTION_EDGE_SCHEMA, CONSTRUCTION_NODE_SCHEMA, ExecutionResourcePolicy, ExplainStage,
    GraphConstructionBudgets, GraphForge, GraphForgeOptions, ResourcePolicyMode,
};
use graphforge_core::uuid::Uuid;
use graphforge_ir::IrLiteral;

const WRITE_WINDOW: usize = 4 * 1024;
/// Property scans estimate rows only, and a filter keeps a fifth of them, so
/// the route needs more than five times DataFusion's 131,072-row collection
/// threshold before neither the traversal nor the destination's equality scan
/// is collected into one build.
const NODES: usize = 700_000;
const NAMES: usize = 97;
const HOPS: usize = 3;
const ANCHOR_NODE: usize = 5;
/// Bytes of text on every node.
const PADDING_BYTES: usize = 16;
const MIB: u64 = 1024 * 1024;

/// IC1's opening shape: a one-node seed, a bounded undirected traversal and a
/// strict property equality on its destination, kept per destination at its
/// shortest distance. The seed is a range, not an `{id: $x}` anchor, so the
/// traversal is estimated from the route's rows and is too large to collect,
/// as IC1's `KNOWS*1..3` frontier is at SF1. Every property of the destination
/// is returned, so its equality filter projects no column away, as in IC1.
const ANCHORED_EQUALITY: &str = "MATCH path = (m:Entity)-[:LINK*1..3]-(f:Entity {name: $name}) \
     WHERE m.id >= $x AND m.id <= $x AND NOT m = f WITH f, min(length(path)) AS distance \
     RETURN f.id AS id, f.name AS name, f.padding AS padding, distance ORDER BY id";

fn scattered(index: usize) -> i64 {
    ((index * 7919 + 13) % NODES) as i64
}

fn name(index: usize) -> String {
    format!("name-{}", index % NAMES)
}

fn padding(index: usize) -> String {
    format!("{index:0>PADDING_BYTES$}")
}

fn node_uuid(index: usize) -> Uuid {
    Uuid::from_u128(0x1000_0000_0000_0000_0000_0000_0000_0000 | (index as u128 + 1))
}

fn edge_uuid(index: usize) -> Uuid {
    Uuid::from_u128(0x2000_0000_0000_0000_0000_0000_0000_0000 | (index as u128 + 1))
}

/// Node `i` links forward to `i + 1` and `i + 2`.
fn neighbours(index: usize) -> [usize; 2] {
    [(index + 1) % NODES, (index + 2) % NODES]
}

fn construct(dir: &Path) {
    let mut fields = CONSTRUCTION_NODE_SCHEMA.fields().to_vec();
    fields.push(Arc::new(Field::new("id", DataType::Int64, true)));
    fields.push(Arc::new(Field::new("name", DataType::Utf8, true)));
    fields.push(Arc::new(Field::new("padding", DataType::Utf8, true)));
    let node_schema = Arc::new(Schema::new(fields));
    let forge = GraphForge::new(Some(dir.to_str().expect("utf-8 path"))).unwrap();
    let mut session = forge
        .begin_graph_construction(GraphConstructionBudgets {
            max_batch_rows: WRITE_WINDOW,
            max_run_records: 4 * WRITE_WINDOW,
            ..GraphConstructionBudgets::default()
        })
        .unwrap();
    for start in (0..NODES).step_by(WRITE_WINDOW) {
        let end = (start + WRITE_WINDOW).min(NODES);
        let mut uuids = FixedSizeBinaryBuilder::with_capacity(end - start, 16);
        let mut ids = Int64Builder::with_capacity(end - start);
        for node in start..end {
            uuids.append_value(node_uuid(node).as_bytes()).unwrap();
            ids.append_value(scattered(node));
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&node_schema),
            vec![
                Arc::new(uuids.finish()) as ArrayRef,
                Arc::new(StringArray::from(vec!["Entity"; end - start])),
                Arc::new(ids.finish()),
                Arc::new(StringArray::from_iter_values((start..end).map(name))),
                Arc::new(StringArray::from_iter_values((start..end).map(padding))),
            ],
        )
        .unwrap();
        session
            .append_nodes(&format!("nodes-{start}"), &batch)
            .unwrap();
    }
    let edges = NODES * 2;
    for start in (0..edges).step_by(WRITE_WINDOW) {
        let end = (start + WRITE_WINDOW).min(edges);
        let rows = end - start;
        let mut ids = FixedSizeBinaryBuilder::with_capacity(rows, 16);
        let mut sources = FixedSizeBinaryBuilder::with_capacity(rows, 16);
        let mut targets = FixedSizeBinaryBuilder::with_capacity(rows, 16);
        for edge in start..end {
            let source = edge / 2;
            let target = neighbours(source)[edge % 2];
            ids.append_value(edge_uuid(edge).as_bytes()).unwrap();
            sources.append_value(node_uuid(source).as_bytes()).unwrap();
            targets.append_value(node_uuid(target).as_bytes()).unwrap();
        }
        let batch = RecordBatch::try_new(
            Arc::clone(&CONSTRUCTION_EDGE_SCHEMA),
            vec![
                Arc::new(ids.finish()) as ArrayRef,
                Arc::new(StringArray::from(vec!["LINK"; rows])),
                Arc::new(sources.finish()),
                Arc::new(targets.finish()),
            ],
        )
        .unwrap();
        session
            .append_edges(&format!("edges-{start}"), &batch)
            .unwrap();
    }
    session.seal_and_publish().unwrap();
}

/// The `(id, padding, distance)` of every node named `wanted` within `HOPS`
/// undirected hops of `start`, other than `start`, at its shortest distance.
fn expected_rows(start: usize, wanted: &str) -> Vec<(i64, String, i64)> {
    let mut distance = BTreeMap::from([(start, 0_i64)]);
    let mut frontier = vec![start];
    for hop in 1..=HOPS {
        let mut next = Vec::new();
        for node in frontier {
            let [forward, further] = neighbours(node);
            for reached in [
                forward,
                further,
                (node + NODES - 1) % NODES,
                (node + NODES - 2) % NODES,
            ] {
                if let std::collections::btree_map::Entry::Vacant(entry) = distance.entry(reached) {
                    entry.insert(hop as i64);
                    next.push(reached);
                }
            }
        }
        frontier = next;
    }
    let mut rows: Vec<_> = distance
        .into_iter()
        .filter(|&(node, _)| node != start && name(node) == wanted)
        .map(|(node, hops)| (scattered(node), padding(node), hops))
        .collect();
    rows.sort();
    rows
}

fn open(project: &Path) -> GraphForge {
    GraphForge::new_with_options(
        Some(project.to_str().expect("utf-8 path")),
        GraphForgeOptions {
            resource: ExecutionResourcePolicy {
                mode: ResourcePolicyMode::Explicit,
                tokio_worker_threads: Some(2),
                target_partitions: Some(4),
                io_concurrency: Some(2),
                compute_threads: Some(1),
                memory_budget_bytes: Some(512 * MIB),
                ..ExecutionResourcePolicy::default()
            },
            ..GraphForgeOptions::default()
        },
    )
    .unwrap()
}

/// Whether the plan holds the shared equality build: a collected INNER hash
/// join whose build side is the `name` equality scan, under the hash exchange
/// that restores the partitioned join's output distribution.
fn has_shared_equality_build(plan: &str) -> bool {
    let lines: Vec<&str> = plan.lines().map(str::trim).collect();
    lines.windows(4).any(|window| {
        window[0].starts_with("RepartitionExec: partitioning=Hash(")
            && window[1].starts_with("HashJoinExec: mode=CollectLeft, join_type=Inner")
            && window[2] == "CoalescePartitionsExec"
            && window[3].starts_with("FilterExec: name@")
    })
}

#[test]
fn an_anchored_traversal_to_a_property_equality_plans_the_shared_build_and_answers() {
    let root = tempfile::tempdir().expect("project directory");
    let project = root.path().join("project");
    construct(&project);
    let forge = open(&project);
    let anchor = scattered(ANCHOR_NODE);
    // Node 7 is one hop and node 104 is out of reach, so one row answers.
    let wanted = name(ANCHOR_NODE + 2);

    let literal = ANCHORED_EQUALITY
        .replace("$x", &anchor.to_string())
        .replace("$name", &format!("'{wanted}'"));
    let plan = forge
        .explain_stage(&literal, ExplainStage::PhysicalPlan)
        .expect("the statement plans without a GF_PLAN refusal");
    assert!(
        has_shared_equality_build(&plan),
        "the destination's equality scan is the join's single build:\n{plan}"
    );

    let parameters = std::collections::HashMap::from([
        ("x".to_owned(), IrLiteral::Int(anchor)),
        ("name".to_owned(), IrLiteral::Str(wanted.clone())),
    ]);
    let result = forge
        .execute_with_params(ANCHORED_EQUALITY, &parameters)
        .expect("the statement executes");
    let mut rows = Vec::new();
    for batch in &result.batches {
        let ids = batch
            .column_by_name("id")
            .expect("id column")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        let paddings = batch
            .column_by_name("padding")
            .expect("padding column")
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("padding is Utf8");
        // `length(path)` is an unsigned hop count; compare it as an integer.
        let distances = arrow::compute::cast(
            batch.column_by_name("distance").expect("distance column"),
            &DataType::Int64,
        )
        .expect("distance is an integer");
        let distances = distances
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("cast to Int64");
        for row in 0..batch.num_rows() {
            rows.push((
                ids.value(row),
                paddings.value(row).to_owned(),
                distances.value(row),
            ));
        }
    }
    let expected = expected_rows(ANCHOR_NODE, &wanted);
    assert_eq!(
        expected.len(),
        1,
        "the fixture reaches one named destination"
    );
    assert_eq!(rows, expected);
}

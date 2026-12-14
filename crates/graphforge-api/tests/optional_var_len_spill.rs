//! OPTIONAL MATCH variable-length expansion under a tight spilling pool (#2392).
//!
//! The expansion's seeds are the distinct outer rows, which DataFusion 56's
//! hash aggregate emits as `batch_size` slices of one batch. Each slice
//! references the buffers of every seed, which the aggregate still charges; the
//! traversal used to charge them again for every slice it held and exhausted
//! a 64 MiB pool. It now holds a copy of each slice charged at its own size.
use arrow::array::{Array, Int64Array};
use graphforge_api::{
    ExecutionResourcePolicy, ExecutionResult, GraphForge, GraphForgeOptions, ResourcePolicyMode,
    SpillPolicy,
};
use tempfile::TempDir;

#[path = "support/bulk_fixture.rs"]
mod bulk_fixture;

const NODES: usize = 65_536;
const FAN_OUT: usize = 2;
const MIB: u64 = 1024 * 1024;
const QUERY: &str = "MATCH (a) OPTIONAL MATCH (a)-[:LINK*1..2]->(b) \
     WITH a.name + '|' + b.name AS x RETURN count(*) AS rows, count(x) AS xs, max(x) AS m";

fn open(project: &TempDir, spill: &TempDir, budget: u64) -> GraphForge {
    GraphForge::new_with_options(
        Some(project.path().to_str().unwrap()),
        GraphForgeOptions {
            resource: ExecutionResourcePolicy {
                mode: ResourcePolicyMode::Explicit,
                tokio_worker_threads: Some(2),
                target_partitions: Some(1),
                io_concurrency: Some(2),
                compute_threads: Some(1),
                batch_size: Some(1024),
                memory_budget_bytes: Some(budget),
                spill: SpillPolicy {
                    enabled: true,
                    directory: Some(spill.path().to_path_buf()),
                    max_bytes: None,
                },
                ..ExecutionResourcePolicy::default()
            },
            ..GraphForgeOptions::default()
        },
    )
    .unwrap()
}

fn summary(result: &ExecutionResult) -> (i64, i64, String) {
    let rows: usize = result.batches.iter().map(|batch| batch.num_rows()).sum();
    assert_eq!(rows, 1, "an aggregate without grouping returns one row");
    let batch = result
        .batches
        .iter()
        .find(|batch| batch.num_rows() == 1)
        .unwrap();
    let count = |name: &str| {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0)
    };
    let max = batch.column_by_name("m").unwrap();
    assert!(!max.is_null(0));
    let max = arrow::util::display::array_value_to_string(max, 0).unwrap();
    (count("rows"), count("xs"), max)
}

/// The answer the fixture defines: node `i` links to `i + 1` and `i + 2`
/// (modulo the node count), so every node starts `2 + 4` paths of one or two
/// hops and every path reaches a named node.
fn expected() -> (i64, i64, String) {
    let paths = NODES * (FAN_OUT + FAN_OUT * FAN_OUT);
    let max = (0..NODES)
        .flat_map(|a| {
            let a_name = bulk_fixture::fixture_node_name(a);
            (1..=2 * FAN_OUT).map(move |offset| {
                format!(
                    "{a_name}|{}",
                    bulk_fixture::fixture_node_name((a + offset) % NODES)
                )
            })
        })
        .max()
        .unwrap();
    let paths = i64::try_from(paths).unwrap();
    (paths, paths, max)
}

#[test]
fn optional_var_len_expansion_completes_in_a_64_mib_spilling_pool() {
    let project = TempDir::new().unwrap();
    bulk_fixture::generate_bulk_graph_with_properties(project.path(), NODES, FAN_OUT, true);
    let expected = expected();

    let roomy_spill = TempDir::new().unwrap();
    let roomy = open(&project, &roomy_spill, 1024 * MIB)
        .execute(QUERY)
        .expect("the query completes under a large pool");
    assert_eq!(summary(&roomy), expected);

    let spill = TempDir::new().unwrap();
    let tight = open(&project, &spill, 64 * MIB)
        .execute(QUERY)
        .expect("the query completes under a 64 MiB pool with spill enabled");
    assert_eq!(summary(&tight), expected);
    assert!(tight.stats.peak_memory_bytes <= 64 * MIB);
}

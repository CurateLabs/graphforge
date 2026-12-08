//! Query spill files are LZ4-frame compressed (#2372), and spilling queries
//! return exactly the answers they return under a pool that never spills.
//!
//! Compression is observed, not read from the configuration: a spilling sort
//! writes fewer bytes to its spill files than the values of the rows it
//! spills, which an uncompressed Arrow IPC file cannot do. Sorts, aggregates
//! and sort-merge joins under a small pool return the answers of a 1 GiB pool,
//! with NULLs among their keys and values, and over empty inputs.
//!
//! Each spilling sort prints its spill metrics; `--no-capture` shows them
//! (the measurement method is in `docs/development/execution-resource-policy.md`).

use arrow::compute::concat_batches;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use graphforge_api::{
    ExecutionResourcePolicy, ExecutionResult, GraphForge, GraphForgeOptions, ResourcePolicyMode,
    SpillPolicy,
};
use graphforge_exec::demand::{self, DemandSnapshot};
use std::sync::Arc;
use tempfile::TempDir;

#[path = "support/bulk_fixture.rs"]
mod bulk_fixture;

const MIB: u64 = 1024 * 1024;
/// A pool no query here comes near, for the reference answer.
const LARGE_POOL: u64 = 1024 * MIB;

/// An instance of `project` (in memory when `None`) over a `budget` pool that
/// spills into `spill`, or never spills when `spill` is `None`.
fn open(project: Option<&TempDir>, spill: Option<&TempDir>, budget: u64) -> GraphForge {
    GraphForge::new_with_options(
        project.map(|dir| dir.path().to_str().unwrap()),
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
                    enabled: spill.is_some(),
                    directory: spill.map(|dir| dir.path().to_path_buf()),
                    max_bytes: None,
                },
                ..ExecutionResourcePolicy::default()
            },
            ..GraphForgeOptions::default()
        },
    )
    .unwrap()
}

/// The result's rows as one batch, without the per-query schema metadata.
fn rows(result: &ExecutionResult) -> RecordBatch {
    let schema = Arc::new(Schema::new(result.schema.fields().clone()));
    let batches = result
        .batches
        .iter()
        .map(|batch| RecordBatch::try_new(Arc::clone(&schema), batch.columns().to_vec()).unwrap())
        .collect::<Vec<_>>();
    concat_batches(&schema, &batches).unwrap()
}

/// Runs `statement` under a `budget` pool that spills and under the large
/// pool, checks both return the same rows and that the spill directory is
/// empty afterwards, and returns the rows and the spilling run's evidence.
fn assert_large_budget_rows(
    project: Option<&TempDir>,
    budget: u64,
    statement: &str,
) -> (RecordBatch, DemandSnapshot) {
    let large_spill = TempDir::new().unwrap();
    let expected = rows(
        &open(project, Some(&large_spill), LARGE_POOL)
            .execute(statement)
            .unwrap(),
    );
    let spill = TempDir::new().unwrap();
    let forge = open(project, Some(&spill), budget);
    let (actual, evidence) = demand::capture(|| forge.execute(statement));
    let actual = rows(&actual.unwrap_or_else(|error| panic!("{statement}: {error}")));
    assert!(
        actual == expected,
        "{statement}: rows differ from the large budget"
    );
    assert_eq!(std::fs::read_dir(spill.path()).unwrap().count(), 0);
    assert_eq!(std::fs::read_dir(large_spill.path()).unwrap().count(), 0);
    (actual, evidence)
}

/// Checks that `statement` outgrows a `budget` pool that may not spill.
fn assert_refused_without_spill(project: Option<&TempDir>, budget: u64, statement: &str) {
    let error = open(project, None, budget)
        .execute(statement)
        .expect_err("the query outgrows its pool, so without spill it is refused");
    assert!(error.to_string().contains("Resources exhausted"), "{error}");
}

/// Prints the spill metrics of every sort in `evidence` that spilled, and
/// returns them.
fn spilling_sorts(evidence: &DemandSnapshot) -> Vec<&demand::SortSnapshot> {
    let spilled = evidence
        .sorts
        .iter()
        .filter(|sort| sort.spill_count > 0)
        .collect::<Vec<_>>();
    for sort in &spilled {
        println!(
            "spilling sort {}: spill_count={} spilled_rows={} spilled_bytes={}",
            sort.ordinal, sort.spill_count, sort.spilled_rows, sort.spilled_bytes
        );
    }
    spilled
}

const SORT_NODES: usize = 65_536;
const SORT_POOL: u64 = 64 * MIB;

/// Every node's `name` sixteen times over, NULL for the names that end in `7`.
/// Each name carries 32 pseudo-random hex digits, so the repetition, not the
/// text, is what compresses.
fn sort_statement() -> String {
    let payload = std::iter::repeat_n("n.name", 16)
        .collect::<Vec<_>>()
        .join(" + ");
    format!(
        "MATCH (n:Entity) WITH n, {payload} AS p \
         RETURN CASE WHEN n.name ENDS WITH '7' THEN null ELSE p END AS payload \
         ORDER BY payload DESC"
    )
}

#[test]
fn a_spilling_sort_writes_compressed_spill_files_and_returns_the_large_budget_rows() {
    let project = TempDir::new().unwrap();
    bulk_fixture::generate_bulk_graph_with_properties(project.path(), SORT_NODES, 0, false);
    let statement = sort_statement();
    assert_refused_without_spill(Some(&project), SORT_POOL, &statement);
    let (sorted, evidence) = assert_large_budget_rows(Some(&project), SORT_POOL, &statement);
    let names = (0..SORT_NODES).map(bulk_fixture::fixture_node_name);
    let nulls = names.clone().filter(|name| name.ends_with('7')).count();
    assert_eq!(sorted.num_rows(), SORT_NODES);
    assert_eq!(sorted.column(0).null_count(), nulls);
    // A spilled row carries its payload (sixteen names) or a NULL; uncompressed
    // Arrow IPC stores at least those bytes.
    let payload_bytes = names
        .filter(|name| !name.ends_with('7'))
        .map(|name| 16 * name.len())
        .sum::<usize>();
    let spilled = spilling_sorts(&evidence);
    assert!(!spilled.is_empty(), "the sort spills: {evidence:#?}");
    for sort in spilled {
        assert!(
            sort.spilled_rows >= u64::try_from(SORT_NODES).unwrap(),
            "{sort:?}"
        );
        assert!(
            4 * sort.spilled_bytes < u64::try_from(payload_bytes).unwrap(),
            "the spill files hold under a quarter of the {payload_bytes} payload bytes they \
             spill: {sort:?}"
        );
    }
}

/// About 200,000 groups `g` of two rows each. Every seventh group's values `s`
/// are all NULL, and the rows whose key is NULL form one group of their own.
const AGGREGATE: &str = "UNWIND range(0, 399) AS a UNWIND range(0, 999) AS b \
     WITH a * 1000 + b AS i \
     WITH CASE WHEN i % 1000 = 999 THEN null ELSE i % 200000 END AS g, \
          CASE WHEN i % 200000 % 7 = 0 THEN null ELSE 'payload-payload-payload-' + toString(i) END AS s \
     RETURN g, max(s) AS m, count(s) AS c ORDER BY g";

#[test]
fn a_spilling_aggregate_returns_the_large_budget_groups() {
    const POOL: u64 = 16 * MIB;
    let refused = open(None, None, POOL)
        .execute(AGGREGATE)
        .expect_err("the aggregate outgrows the pool, so without spill it is refused");
    assert!(
        refused.to_string().contains("aggregate cannot spill"),
        "{refused}"
    );
    let (groups, _) = assert_large_budget_rows(None, POOL, AGGREGATE);
    assert_eq!(groups.column(0).null_count(), 1, "one NULL group");
    assert!(
        groups.column(1).null_count() > 0,
        "groups whose values are all NULL"
    );
}

const JOIN_NODES: usize = 16_384;
const JOIN_POOL: u64 = 32 * MIB;
/// Every node left joined to the variable-length neighbours of its
/// neighbours: the hop publishes no row estimate, so the join is planned as a
/// sort-merge join, whose sorts spill. Nodes that reach none are joined to
/// NULLs.
const JOIN: &str = "MATCH (a) OPTIONAL MATCH (a)-[:LINK*1..2]->(b) \
     WITH a.name + '|' + b.name AS x \
     RETURN count(*) AS rows, count(x) AS xs, max(x) AS m";

#[test]
fn a_spilling_sort_merge_join_returns_the_large_budget_answer() {
    let project = TempDir::new().unwrap();
    bulk_fixture::generate_bulk_graph_with_properties(project.path(), JOIN_NODES, 2, false);
    let forge = open(Some(&project), None, JOIN_POOL);
    let plan = forge
        .explain_stage(JOIN, graphforge_api::ExplainStage::PhysicalPlan)
        .unwrap();
    assert!(plan.contains("SortMergeJoinExec"), "{plan}");
    assert_refused_without_spill(Some(&project), JOIN_POOL, JOIN);
    let (answer, evidence) = assert_large_budget_rows(Some(&project), JOIN_POOL, JOIN);
    assert_eq!(answer.num_rows(), 1);
    assert!(
        !spilling_sorts(&evidence).is_empty(),
        "the join's sorts spill: {evidence:#?}"
    );
}

#[test]
fn queries_over_empty_inputs_under_a_spilling_pool_return_the_large_budget_rows() {
    for statement in [
        "UNWIND [] AS i WITH i, 'payload-' + toString(i) AS s RETURN s, i ORDER BY s DESC, i",
        "UNWIND [] AS i RETURN i % 7 AS g, max(i) AS m, count(i) AS c ORDER BY g",
        "UNWIND [] AS i RETURN max(i) AS m, count(i) AS c",
    ] {
        assert_large_budget_rows(None, 16 * MIB, statement);
    }
    let project = TempDir::new().unwrap();
    bulk_fixture::generate_bulk_graph_with_properties(project.path(), JOIN_NODES, 2, false);
    let (answer, _) = assert_large_budget_rows(
        Some(&project),
        JOIN_POOL,
        "MATCH (a) WHERE a.name = 'no such name' OPTIONAL MATCH (a)-[:LINK*1..2]->(b) \
         WITH a.name + '|' + b.name AS x \
         RETURN count(*) AS rows, count(x) AS xs, max(x) AS m",
    );
    assert_eq!(answer.num_rows(), 1);
}

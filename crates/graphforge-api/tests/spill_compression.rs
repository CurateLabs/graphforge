//! Query spill files are LZ4-frame compressed (#2372), and spilling queries
//! return exactly the answers they return under a pool that never spills.
//!
//! Compression is observed, not read from the configuration: a spilling sort
//! writes fewer bytes to its spill files than the values of the rows it
//! spills, which an uncompressed Arrow IPC file cannot do. Sorts, aggregates
//! and sort-merge joins under a small pool return the answers of a 1 GiB pool,
//! with NULLs among their keys and values, over empty inputs, and page by page
//! with `SKIP` and `LIMIT`, including pages too deep for a `TopK` (#2396).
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
        // A merge pass reads at most two spill files and writes its output back
        // to disk, so a row is spilled again by every intermediate pass it goes
        // through. Each spilled row carries the payload of an average row.
        let spilled_payload_bytes = u128::try_from(payload_bytes).unwrap()
            * u128::from(sort.spilled_rows)
            / u128::try_from(SORT_NODES).unwrap();
        assert!(
            4 * u128::from(sort.spilled_bytes) < spilled_payload_bytes,
            "the spill files hold under a quarter of the {spilled_payload_bytes} payload bytes \
             they spill: {sort:?}"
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

/// The groups of [`AGGREGATE`] in `ORDER BY g` order (NULL last), rendered
/// as `[g, m, c]`, computed from the definition of its rows.
fn expected_groups() -> Vec<[String; 3]> {
    let value = |i: i64| (i % 200_000 % 7 != 0).then(|| format!("payload-payload-payload-{i}"));
    let group = |rows: &mut dyn Iterator<Item = i64>, key: String| {
        let values = rows.filter_map(value).collect::<Vec<_>>();
        let max = values
            .iter()
            .max()
            .cloned()
            .unwrap_or_else(|| "null".to_owned());
        [key, max, values.len().to_string()]
    };
    let mut groups = (0..200_000_i64)
        .filter(|g| g % 1000 != 999)
        .map(|g| group(&mut [g, g + 200_000].into_iter(), g.to_string()))
        .collect::<Vec<_>>();
    groups.push(group(
        &mut (0..400_000_i64).filter(|i| i % 1000 == 999),
        "null".to_owned(),
    ));
    groups
}

/// `batch`'s rows rendered as text, NULL as `null`.
fn rendered(batch: &RecordBatch) -> Vec<[String; 3]> {
    use arrow::array::Array;
    let cell = |column: usize, row: usize| {
        let array = batch.column(column);
        if array.is_null(row) {
            "null".to_owned()
        } else {
            arrow::util::display::array_value_to_string(array, row).unwrap()
        }
    };
    (0..batch.num_rows())
        .map(|row| [cell(0, row), cell(1, row), cell(2, row)])
        .collect()
}

/// The physical plan of `statement` under a `POOL` that spills.
fn physical_plan(statement: &str, pool: u64) -> String {
    let spill = TempDir::new().unwrap();
    open(None, Some(&spill), pool)
        .explain_stage(statement, graphforge_api::ExplainStage::PhysicalPlan)
        .unwrap()
}

/// Pages of [`AGGREGATE`] near its start: each is a `TopK` of `skip + limit`
/// rows over every group the spilling aggregate produced.
#[test]
fn pages_of_a_spilling_aggregate_return_exactly_their_rows() {
    const POOL: u64 = 16 * MIB;
    let groups = expected_groups();
    assert_eq!(groups.len(), 199_801);
    // The first page, a page across groups whose values are all NULL (every
    // seventh), and an empty page.
    for (skip, limit) in [(0, 5), (1_000, 10), (3, 0)] {
        let statement = format!("{AGGREGATE} SKIP {skip} LIMIT {limit}");
        // A page that asks for rows must aggregate every group first, which
        // outgrows the pool without spill. `LIMIT 0` needs no input at all.
        if limit > 0 {
            let refused = open(None, None, POOL)
                .execute(&statement)
                .expect_err("the aggregate under the page outgrows the pool without spill");
            assert!(
                refused.to_string().contains("aggregate cannot spill"),
                "{statement}: {refused}"
            );
            let plan = physical_plan(&statement, POOL);
            assert!(
                plan.contains(&format!("TopK(fetch={})", skip + limit)),
                "{statement}: a shallow page stays a TopK: {plan}"
            );
        }
        let (page, _) = assert_large_budget_rows(None, POOL, &statement);
        assert_eq!(rendered(&page), groups[skip..skip + limit], "{statement}");
    }
}

/// Pages of [`AGGREGATE`] deep enough that a `TopK` of `skip + limit` rows,
/// which cannot spill, outgrows the pool the full sort spills within (#2396):
/// they are sorted by that spilling sort and then paged, up to and past the
/// last group, the NULL one.
#[test]
fn deep_pages_of_a_spilling_aggregate_sort_by_spilling_and_return_exactly_their_rows() {
    const POOL: u64 = 16 * MIB;
    let groups = expected_groups();
    assert_eq!(groups.len(), 199_801);
    // A page before the end, a page that ends with the NULL group and is cut
    // short by the end, and pages past the end.
    for (skip, limit) in [(199_794, 5), (199_796, 10), (199_801, 10), (300_000, 3)] {
        let statement = format!("{AGGREGATE} SKIP {skip} LIMIT {limit}");
        let plan = physical_plan(&statement, POOL);
        assert!(
            !plan.contains("TopK"),
            "{statement}: a deep page is a full sort: {plan}"
        );
        let (page, evidence) = assert_large_budget_rows(None, POOL, &statement);
        let end = (skip + limit).min(groups.len());
        assert_eq!(rendered(&page), groups[skip.min(end)..end], "{statement}");
        assert!(
            !spilling_sorts(&evidence).is_empty(),
            "{statement}: the sort under the page spills: {evidence:#?}"
        );
    }
    assert_eq!(
        groups.last().unwrap()[0],
        "null",
        "the NULL group sorts last"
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

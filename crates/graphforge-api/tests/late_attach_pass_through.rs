//! A wide value that only one filter reads after a variable-length expansion
//! is not copied into every path (#2388).
//!
//! `collect(..)` builds one list, and the expansion then repeats its source row
//! in every path it emits. When the only reader of the list is the `WHERE` of
//! the next clause, the list travels to that filter by reference: the
//! expansion prints `by_reference=`, and a `LateAttachExec` below the filter
//! resolves the references. When anything after the filter reads the list, the
//! plan keeps today's full copy. Both kinds of query must return the rows
//! computed here by hand from the fixture, a ring.

use arrow::array::Array;
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use graphforge_api::{ExecutionResourcePolicy, ExplainStage, GraphForge, GraphForgeOptions};

/// `W` nodes `1..=NODES` with `id`, and one `K` relationship from every node to
/// the next, the last back to the first: `id -> id % NODES + 1`.
const NODES: i64 = 60;
/// The expansion starts from the nodes `1..=SOURCES`.
const SOURCES: i64 = 6;
/// Rows per batch. A small batch makes the fixture span several, so the
/// planner spreads the plan over partitions.
const BATCH_SIZE: usize = 8;
const PARTITIONS: [usize; 2] = [1, 4];

fn forge(target_partitions: usize) -> GraphForge {
    let forge = GraphForge::new_with_options(
        None,
        GraphForgeOptions {
            resource: ExecutionResourcePolicy {
                target_partitions: Some(target_partitions),
                batch_size: Some(BATCH_SIZE),
                ..ExecutionResourcePolicy::default()
            },
            ..GraphForgeOptions::default()
        },
    )
    .expect("in-memory forge");
    forge
        .execute(&format!(
            "UNWIND range(1, {NODES}) AS i CREATE (:W {{id: i}})"
        ))
        .expect("nodes");
    forge
        .execute(&format!(
            "MATCH (a:W), (b:W) WHERE b.id = a.id % {NODES} + 1 CREATE (a)-[:K]->(b)"
        ))
        .expect("relationships");
    forge
}

/// Every cell rendered, one entry per row, columns joined by `,`, sorted.
fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let cells: Vec<String> = (0..batch.num_columns())
                .map(|column| {
                    let array = batch.column(column);
                    if array.is_null(row) {
                        "NULL".to_owned()
                    } else {
                        array_value_to_string(array, row).expect("cell renders")
                    }
                })
                .collect();
            out.push(cells.join(","));
        }
    }
    out.sort();
    out
}

fn plan(forge: &GraphForge, query: &str) -> String {
    forge
        .explain_stage(query, ExplainStage::PhysicalPlan)
        .unwrap_or_else(|e| panic!("{query}: {e:?}"))
}

/// The node reached after `hops` relationships from `id`.
fn walk(id: i64, hops: i64) -> i64 {
    (id - 1 + hops) % NODES + 1
}

/// Every `(source, hops)` of the pattern `*1..3` from the sources.
fn paths() -> impl Iterator<Item = (i64, i64)> {
    (1..=SOURCES).flat_map(|source| (1..=3).map(move |hops| (source, hops)))
}

/// Whether every node of the path from `source` of `hops` relationships is
/// even, which is what the `WHERE` below keeps.
fn all_even(source: i64, hops: i64) -> bool {
    (0..=hops).all(|step| walk(source, step) % 2 == 0)
}

/// The list of every even id, carried from `collect` through the expansion.
const EVEN: &str = "MATCH (e:W) WHERE e.id % 2 = 0 WITH collect(e.id) AS even";

fn expansion(rest: &str) -> String {
    format!(
        "{EVEN} MATCH (s:W) WHERE s.id <= {SOURCES} \
         MATCH p = (s)-[:K*1..3]->(d:W) \
         WITH s, d, even, [n IN nodes(p) | n.id] AS ids {rest}"
    )
}

#[test]
fn a_list_read_only_by_the_next_where_is_attached_there() {
    // Every node of a path must be in `even`; with a ring of consecutive ids
    // that keeps only paths of zero hops, so test the destination alone too.
    let cases = [
        (
            expansion(
                "WITH s, d, ids, even WHERE d.id IN even \
                 RETURN s.id AS s, d.id AS d, size(ids) AS n",
            ),
            paths()
                .filter(|(s, h)| walk(*s, *h) % 2 == 0)
                .map(|(s, h)| format!("{s},{},{}", walk(s, h), h + 1))
                .collect::<Vec<_>>(),
        ),
        (
            expansion(
                "WITH s, d, ids, even \
                 WHERE size([i IN ids WHERE NOT i IN even]) = 0 \
                 RETURN s.id AS s, d.id AS d",
            ),
            paths()
                .filter(|(s, h)| all_even(*s, *h))
                .map(|(s, h)| format!("{s},{}", walk(s, h)))
                .collect(),
        ),
    ];
    for (query, expected) in cases {
        let mut expected = expected;
        expected.sort();
        for partitions in PARTITIONS {
            let forge = forge(partitions);
            assert_eq!(
                rows(&forge.execute(&query).expect(&query).batches),
                expected,
                "{query} at {partitions} partitions"
            );
            let plan = plan(&forge, &query);
            assert!(
                plan.contains("LateAttachExec"),
                "the list is not attached at its filter at {partitions} partitions:\n{plan}"
            );
            assert!(
                plan.lines().any(
                    |line| line.contains("VarLenExpandExec:") && line.contains("by_reference=")
                ),
                "the expansion copies the list into every path at {partitions} partitions:\n{plan}"
            );
        }
    }
}

#[test]
fn a_list_read_after_its_filter_is_copied_into_every_path() {
    // `even` has NODES / 2 elements and survives the filter: `RETURN` reads it,
    // so no operator may drop it after the filter.
    let half = NODES / 2;
    let cases = [
        (
            expansion(
                "WITH s, d, even WHERE d.id IN even RETURN s.id AS s, d.id AS d, size(even) AS n",
            ),
            paths()
                .filter(|(s, h)| walk(*s, *h) % 2 == 0)
                .map(|(s, h)| format!("{s},{},{half}", walk(s, h)))
                .collect::<Vec<_>>(),
        ),
        (
            // Read again by a later clause's projection. (A later `WHERE` on
            // `s` alone would be pushed below the expansion, leaving the first
            // filter the list's last reader.)
            expansion(
                "WITH s, d, even WHERE d.id IN even \
                 WITH s, d, [x IN even WHERE x <= s.id] AS low \
                 RETURN s.id AS s, d.id AS d, size(low) AS n",
            ),
            paths()
                .filter(|(s, h)| walk(*s, *h) % 2 == 0)
                .map(|(s, h)| format!("{s},{},{}", walk(s, h), s / 2))
                .collect(),
        ),
    ];
    for (query, expected) in cases {
        let mut expected = expected;
        expected.sort();
        for partitions in PARTITIONS {
            let forge = forge(partitions);
            assert_eq!(
                rows(&forge.execute(&query).expect(&query).batches),
                expected,
                "{query} at {partitions} partitions"
            );
            let plan = plan(&forge, &query);
            assert!(
                !plan.contains("by_reference="),
                "a list read after its filter travels by reference at {partitions} partitions:\n{plan}"
            );
        }
    }
}

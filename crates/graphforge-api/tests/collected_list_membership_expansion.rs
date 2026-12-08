//! A list collected in an earlier `WITH` and tested with `<node> IN list` on
//! the source of a later expansion (the LDBC SNB BI4 shape:
//! `WITH collect(forum) AS topForums MATCH (topForum)-[:HAS_MEMBER]->(person)
//! WHERE topForum IN topForums WITH DISTINCT topForums, person OPTIONAL MATCH
//! ... <-[:REPLY_OF*0..]- ... WHERE forum IN topForums`).
//!
//! The membership test reads only the expansion's input, so it selects the
//! source rows before the hop, not every traversed membership after it; and
//! every use of the list, through the `WITH DISTINCT` that forwards it, reads
//! only node identity, so each row carries the list's identities rather than
//! whole node values. Without either, the expansion copies a list of whole
//! nodes onto every row of every node of the label and its hop read outgrows a
//! small pool (#2399).

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::{Array, Int64Array};
use graphforge_api::{ExecutionResourcePolicy, ExplainStage, GraphForge, GraphForgeOptions};

const PERSONS: i64 = 60;
const FORUMS: i64 = 2_000;
/// Forums `1..=TOP` are collected.
const TOP: i64 = 100;
const POSTS: i64 = 300;
const COMMENTS: i64 = 600;
const TITLE_BYTES: usize = 1_024;

/// Forum `f` has person `p` as a member when `(p + f) % 6 == 0`. Post `o` sits
/// in forum `o % 150 + 1` and was created by person `o % 60`. Comment `c`
/// replies to post `c` for `c <= 300` and to comment `c - 300` after, and was
/// created by person `7c % 60`. Every forum carries a 1 KiB title, so a whole
/// collected forum is wide while its identity is 16 bytes.
fn graph(budget: u64) -> GraphForge {
    let graph = GraphForge::new_with_options(
        None,
        GraphForgeOptions {
            resource: ExecutionResourcePolicy {
                memory_budget_bytes: Some(budget),
                target_partitions: Some(2),
                ..ExecutionResourcePolicy::default()
            },
            ..GraphForgeOptions::default()
        },
    )
    .expect("in-memory instance");
    let title = "t".repeat(TITLE_BYTES);
    for statement in [
        format!(
            "UNWIND range(0, {}) AS i CREATE (:Person {{id: i}})",
            PERSONS - 1
        ),
        format!("UNWIND range(1, {FORUMS}) AS i CREATE (:Forum {{id: i, title: '{title}'}})"),
        format!("UNWIND range(1, {POSTS}) AS i CREATE (:Post {{id: i}})"),
        format!("UNWIND range(1, {COMMENTS}) AS i CREATE (:Comment {{id: i}})"),
        "MATCH (f:Forum), (p:Person) WHERE (p.id + f.id) % 6 = 0 CREATE (f)-[:HAS_MEMBER]->(p)"
            .to_owned(),
        "MATCH (o:Post), (f:Forum) WHERE o.id % 150 + 1 = f.id CREATE (f)-[:CONTAINER_OF]->(o)"
            .to_owned(),
        "MATCH (o:Post), (p:Person) WHERE o.id % 60 = p.id CREATE (o)-[:HAS_CREATOR]->(p)"
            .to_owned(),
        "MATCH (c:Comment), (p:Person) WHERE c.id * 7 % 60 = p.id CREATE (c)-[:HAS_CREATOR]->(p)"
            .to_owned(),
        format!(
            "MATCH (c:Comment), (o:Post) WHERE c.id <= {POSTS} AND o.id = c.id \
             CREATE (c)-[:REPLY_OF]->(o)"
        ),
        format!(
            "MATCH (c:Comment), (d:Comment) WHERE c.id > {POSTS} AND d.id = c.id - {POSTS} \
             CREATE (c)-[:REPLY_OF]->(d)"
        ),
    ] {
        graph
            .execute(&statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    graph
}

const QUERY: &str = "MATCH (forum:Forum) WHERE forum.id <= 100 \
     WITH collect(forum) AS topForums \
     MATCH (topForum:Forum)-[:HAS_MEMBER]->(person:Person) \
     WHERE topForum IN topForums \
     WITH DISTINCT topForums, person \
     OPTIONAL MATCH (forum:Forum)-[:CONTAINER_OF]->(:Post)<-[:REPLY_OF*0..]-(message)-[:HAS_CREATOR]->(person) \
     WHERE (message:Post OR message:Comment) AND forum IN topForums \
     WITH person, count(DISTINCT message) AS messageCount \
     RETURN person.id AS personId, messageCount \
     ORDER BY messageCount DESC, personId ASC";

/// `personId -> messageCount` from the generator: the members of a collected
/// forum, each with the posts in a collected forum and the comments under them
/// that the person created.
fn expected() -> Vec<(i64, i64)> {
    let forum_of_post = |post: i64| post % 150 + 1;
    let root_post = |comment: i64| (comment - 1) % POSTS + 1;
    let members: BTreeSet<i64> = (0..PERSONS)
        .filter(|person| (1..=TOP).any(|forum| (person + forum) % 6 == 0))
        .collect();
    let mut counts: BTreeMap<i64, i64> = members.iter().map(|&person| (person, 0)).collect();
    for post in (1..=POSTS).filter(|&post| forum_of_post(post) <= TOP) {
        if let Some(count) = counts.get_mut(&(post % 60)) {
            *count += 1;
        }
    }
    for comment in (1..=COMMENTS).filter(|&comment| forum_of_post(root_post(comment)) <= TOP) {
        if let Some(count) = counts.get_mut(&(comment * 7 % 60)) {
            *count += 1;
        }
    }
    let mut rows: Vec<(i64, i64)> = counts.into_iter().collect();
    rows.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
    rows
}

fn rows(graph: &GraphForge) -> Vec<(i64, i64)> {
    let result = graph
        .execute(QUERY)
        .unwrap_or_else(|error| panic!("{QUERY}: {error}"));
    let mut rows = Vec::new();
    for batch in &result.batches {
        let column = |index: usize| {
            batch
                .column(index)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("integer column")
        };
        let (ids, counts) = (column(0), column(1));
        for row in 0..batch.num_rows() {
            assert!(!ids.is_null(row) && !counts.is_null(row));
            rows.push((ids.value(row), counts.value(row)));
        }
    }
    rows
}

/// Every row of every forum carrying the 100 whole collected forums is about
/// 100 KiB, so the unfiltered hop over 2,000 forums would hold hundreds of
/// MiB. Filtered first, over identities, it fits a 32 MiB pool.
#[test]
fn collected_list_membership_selects_expansion_sources_within_a_small_pool() {
    let graph = graph(32 * 1024 * 1024);
    let expected = expected();
    assert_eq!(
        expected.len(),
        60,
        "every person is a member of a top forum"
    );
    assert!(expected.iter().any(|&(_, count)| count > 0));
    assert_eq!(rows(&graph), expected);
}

/// The plan shape the bound rests on: the membership test runs on the
/// expansion's input, and the list holds node identities.
#[test]
fn collected_list_membership_runs_before_the_expansion_over_identities() {
    let graph = graph(256 * 1024 * 1024);
    let plan = graph
        .explain_stage(QUERY, ExplainStage::PhysicalPlan)
        .expect("physical plan");
    let lines: Vec<&str> = plan.lines().collect();
    let hop = lines
        .iter()
        .position(|line| line.contains("ExpandExec: rel=HAS_MEMBER"))
        .unwrap_or_else(|| panic!("no HAS_MEMBER expansion:\n{plan}"));
    let indent = |line: &str| line.len() - line.trim_start().len();
    let below = lines[hop + 1..]
        .iter()
        .take_while(|line| indent(line) > indent(lines[hop]));
    assert!(
        below.clone().any(|line| line.contains("cypher_in(")),
        "the membership test does not run on the expansion's input:\n{plan}"
    );
    assert!(
        plan.contains("cypher_collect(var_") && !plan.contains("cypher_collect(named_struct"),
        "the collected list holds whole nodes:\n{plan}"
    );
}

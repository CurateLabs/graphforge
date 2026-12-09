//! The comma-separated patterns of one MATCH are lowered from the nodes the
//! clause has already bound, so a selective pattern narrows the rows before a
//! wide one expands (#2402, the LDBC SNB BI17 shape).
//!
//! The fixture has a few messages that carry the tag and many that do not.
//! Every assertion compares an operator metric with a count the fixture
//! defines, so the gate counts rows, never time: a plan that expands every
//! person's messages, or every member's messages, before the tag or the reply
//! keeps the few that match fails it.
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use arrow::array::Array;
use arrow::util::display::array_value_to_string;
use tempfile::TempDir;

use graphforge_exec::ExecutionSession;
use graphforge_ir::{Binder, GraphPlan, OntologyMode, RuntimeCatalog};
use graphforge_storage::GraphCatalog;

/// Comments `1..=COMMENTS`; comment `c` replies to post `c % 4 + 1` and was
/// written by person `c % 4 + 1`. Post `p` was written by person `p` and sits
/// in forum 1 (posts 1 and 2) or forum 2 (posts 3 and 4).
const COMMENTS: i64 = 200;
/// The messages that carry tag `x`: post 1 and comments 1, 2 and 3.
const TAGGED_MESSAGES: usize = 4;

fn bind(query: &str, rc: &Arc<Mutex<RuntimeCatalog>>) -> GraphPlan {
    let binder = Binder::new(None, Arc::clone(rc), OntologyMode::Advisory);
    let ast = graphforge_cypher::parse(query).expect("parse");
    binder.bind(&ast).expect("bind")
}

fn session(dir: &Path, rc: &Arc<Mutex<RuntimeCatalog>>) -> ExecutionSession {
    let catalog = GraphCatalog::open(dir, None, &rc.lock().unwrap()).unwrap();
    ExecutionSession::new_with_target(catalog, None, dir.to_path_buf(), OntologyMode::Advisory)
        .unwrap()
}

async fn seed(dir: &Path) -> Arc<Mutex<RuntimeCatalog>> {
    let rc = Arc::new(Mutex::new(RuntimeCatalog::new()));
    let create = bind(
        "CREATE (:Tag {name: 'x'}), (:Tag {name: 'y'}), \
                (:Person {id: 1}), (:Person {id: 2}), (:Person {id: 3}), (:Person {id: 4}), \
                (:Forum {id: 1}), (:Forum {id: 2}), \
                (:Post {id: 1}), (:Post {id: 2}), (:Post {id: 3}), (:Post {id: 4})",
        &rc,
    );
    session(dir, &rc).execute_create(&create).await.unwrap();
    let comments = format!("UNWIND range(1, {COMMENTS}) AS i CREATE (:Comment {{id: i}})");
    for stmt in [
        comments.as_str(),
        "MATCH (p:Post), (a:Person) WHERE a.id = p.id CREATE (p)-[:HAS_CREATOR]->(a)",
        "MATCH (f:Forum), (p:Post) WHERE f.id = (p.id + 1) / 2 CREATE (f)-[:CONTAINER_OF]->(p)",
        "MATCH (c:Comment), (a:Person) WHERE a.id = c.id % 4 + 1 CREATE (c)-[:HAS_CREATOR]->(a)",
        "MATCH (c:Comment), (p:Post) WHERE p.id = c.id % 4 + 1 CREATE (c)-[:REPLY_OF]->(p)",
        "MATCH (f:Forum {id: 1}), (a:Person) CREATE (f)-[:HAS_MEMBER]->(a)",
        "MATCH (t:Tag {name: 'x'}), (p:Post {id: 1}) CREATE (p)-[:HAS_TAG]->(t)",
        "MATCH (t:Tag {name: 'x'}), (c:Comment) WHERE c.id <= 3 CREATE (c)-[:HAS_TAG]->(t)",
        "MATCH (t:Tag {name: 'y'}), (c:Comment) WHERE c.id > 3 CREATE (c)-[:HAS_TAG]->(t)",
    ] {
        let plan = bind(stmt, &rc);
        session(dir, &rc)
            .execute_write_statement(&plan)
            .await
            .unwrap_or_else(|e| panic!("seed {stmt:?}: {e}"));
    }
    rc
}

/// The `name=value` pairs of every operator line that starts with `operator`.
fn operators(text: &str, operator: &str) -> Vec<HashMap<String, String>> {
    text.lines()
        .filter(|line| line.trim_start().starts_with(&format!("{operator}:")))
        .map(|line| {
            let start = line.rfind("metrics=[").expect("operator line has metrics") + 9;
            let inner = line[start..].trim_end().trim_end_matches(']');
            inner
                .split(", ")
                .filter_map(|pair| pair.split_once('='))
                .map(|(name, value)| (name.to_owned(), value.to_owned()))
                .collect()
        })
        .collect()
}

fn count(metrics: &HashMap<String, String>, name: &str) -> usize {
    metrics
        .get(name)
        .unwrap_or_else(|| panic!("no {name} in {metrics:?}"))
        .parse()
        .unwrap_or_else(|_| panic!("{name} is not a count in {metrics:?}"))
}

/// EXPLAIN ANALYZE text and the rendered rows of the same query.
async fn analyze(query: &str) -> (String, Vec<Vec<String>>) {
    let dir = TempDir::new().unwrap();
    let rc = seed(dir.path()).await;
    let plan = bind(query, &rc);
    let text = session(dir.path(), &rc)
        .explain_analyze_with_params(&plan, &HashMap::new())
        .await
        .unwrap();
    let result = session(dir.path(), &rc)
        .execute_plan_with_params(&plan, &HashMap::new())
        .await
        .unwrap();
    let mut rows = Vec::new();
    for batch in &result.batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column.is_null(row) {
                            "null".to_owned()
                        } else {
                            array_value_to_string(column, row).expect("render")
                        }
                    })
                    .collect(),
            );
        }
    }
    (text, rows)
}

fn table(rows: &[&[&str]]) -> Vec<Vec<String>> {
    rows.iter()
        .map(|row| row.iter().map(|cell| (*cell).to_owned()).collect())
        .collect()
}

#[tokio::test]
async fn a_tagged_message_pattern_anchors_the_reply_chain_on_the_tag() {
    // As written, `(person1)<-..-(forum1)` mentions no bound node: it crosses
    // every person with the tag row and walks the reply chain of every
    // message before `(message1)-[:HAS_TAG]->(tag)` keeps the tagged ones.
    let (text, rows) = analyze(
        "MATCH (tag:Tag {name: 'x'}), \
         (person1:Person)<-[:HAS_CREATOR]-(message1)-[:REPLY_OF*0..]->(post1:Post)\
         <-[:CONTAINER_OF]-(forum1:Forum), \
         (message1)-[:HAS_TAG]->(tag) \
         RETURN person1.id AS p, post1.id AS q, forum1.id AS f ORDER BY p, q, f",
    )
    .await;
    // Post 1 (person 1, forum 1); comment 1 -> post 2 (person 2, forum 1);
    // comment 2 -> post 3 (person 3, forum 2); comment 3 -> post 4 (person 4,
    // forum 2).
    assert_eq!(
        rows,
        table(&[
            &["1", "1", "1"],
            &["2", "2", "1"],
            &["3", "3", "2"],
            &["4", "4", "2"]
        ])
    );
    assert!(
        !text.contains("CrossJoinExec"),
        "no pattern crosses a scan with the tag row: {text}"
    );
    let chains = operators(&text, "VarLenExpandExec");
    assert_eq!(chains.len(), 1, "{text}");
    assert_eq!(
        count(&chains[0], "input_rows"),
        TAGGED_MESSAGES,
        "the reply chain walks only the tagged messages: {text}"
    );
}

#[tokio::test]
async fn a_reply_binds_the_message_before_the_membership_path_reaches_it() {
    // Both patterns reach `message`. As written, the membership path expands
    // every message of every member of forum 1 and the reply then keeps one;
    // the reply reaches it in one hop and the membership path closes onto it.
    let (text, rows) = analyze(
        "MATCH (forum:Forum {id: 1}), (comment:Comment {id: 1}) \
         MATCH (forum)-[:HAS_MEMBER]->(member:Person)<-[:HAS_CREATOR]-(message:Post), \
         (comment)-[:REPLY_OF]->(message) \
         RETURN member.id AS a, message.id AS m",
    )
    .await;
    // Comment 1 replies to post 2, which person 2, a member of forum 1, wrote.
    assert_eq!(rows, table(&[&["2", "2"]]));
    let emitted: usize = operators(&text, "ExpandExec")
        .iter()
        .map(|expand| count(expand, "output_rows"))
        .sum();
    // One reply, four memberships and the one closing authorship.
    assert!(
        emitted <= 6,
        "the expansions emit {emitted} rows; the members' {COMMENTS} comments must not \
         be expanded: {text}"
    );
}

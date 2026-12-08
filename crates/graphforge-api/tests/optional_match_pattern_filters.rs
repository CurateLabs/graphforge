//! An OPTIONAL MATCH that closes on a bound tag filters its messages by date
//! before the closing hop, and carries only the columns its parent reads (the
//! LDBC SNB BI16 shape).
//!
//! `OPTIONAL MATCH (person1)-[:KNOWS]-(person2)<-[:HAS_CREATOR]-(message2)-[:HAS_TAG]->(tag)`
//! with `person1` and `tag` bound is planned from `person1` and closed from the
//! tag: every friend's message is checked against the tag's whole message set.
//! On the SF1 graph a friend's messages are millions of rows and a tag has
//! thousands of messages, so the closing hop has to see only the messages of
//! the requested day, and the rows between the hops must not carry every edge
//! and node column of the pattern.
//!
//! The result test compares the rows with rows computed directly from the
//! fixture below, including outer rows that match nothing, messages of another
//! day, tag or label, and a message with no creation date.

use std::collections::{BTreeSet, HashMap};

use arrow::array::Array;
use arrow::util::display::array_value_to_string;
use graphforge_api::{ExplainStage, GraphForge};
use graphforge_ir::IrLiteral;

/// 2012-10-07, as days since the epoch.
const DAY: i64 = 15_620;

/// `(id, label, creator, day of creation, tags)`; a `None` day stores no
/// `creationDate`.
const MESSAGES: [(i64, &str, i64, Option<i64>, &[&str]); 13] = [
    (100, "Post", 1, Some(DAY), &["T"]),
    (101, "Comment", 1, Some(DAY), &["T", "U"]),
    (102, "Post", 5, Some(DAY), &["T"]),
    (103, "Photo", 6, Some(DAY), &["T"]),
    (110, "Post", 2, Some(DAY), &["T"]),
    (111, "Comment", 2, Some(DAY + 1), &["T"]),
    (112, "Post", 3, Some(DAY), &["U"]),
    (113, "Comment", 3, Some(DAY), &["T", "U"]),
    (114, "Post", 4, None, &["T"]),
    (115, "Photo", 4, Some(DAY), &["T"]),
    (116, "Post", 2, Some(DAY), &["T"]),
    (117, "Comment", 7, Some(DAY - 1), &["T"]),
    (118, "Post", 6, Some(DAY), &["U"]),
];

/// Directed `KNOWS` edges; the pattern reads them in either direction.
const KNOWS: [(i64, i64, i64); 5] = [
    (1, 2, 2010),
    (3, 1, 2011),
    (1, 4, 2012),
    (5, 6, 2013),
    (2, 7, 2014),
];

const PERSONS: [i64; 8] = [1, 2, 3, 4, 5, 6, 7, 8];

const QUERY: &str =
    "MATCH (person1:Person)<-[:HAS_CREATOR]-(message1)-[:HAS_TAG]->(tag:Tag {name: $tag})
WHERE (message1:Post OR message1:Comment) AND date(message1.creationDate) = date($day)
OPTIONAL MATCH (person1)-[:KNOWS]-(person2:Person)<-[:HAS_CREATOR]-(message2)-[:HAS_TAG]->(tag)
WHERE (message2:Post OR message2:Comment) AND date(message2.creationDate) = date($day)
RETURN person1.id, message1.id, person2.id, message2.id";

fn graph() -> GraphForge {
    let graph = GraphForge::new(None).expect("in-memory instance");
    let persons: Vec<String> = PERSONS
        .iter()
        .map(|id| format!("(:Person {{id: {id}}})"))
        .collect();
    let mut statements = vec![format!(
        "CREATE {}, (:Tag {{name: 'T'}}), (:Tag {{name: 'U'}})",
        persons.join(", ")
    )];
    for (from, to, since) in KNOWS {
        statements.push(format!(
            "MATCH (a:Person {{id: {from}}}), (b:Person {{id: {to}}}) \
             CREATE (a)-[:KNOWS {{since: {since}}}]->(b)"
        ));
    }
    for (id, label, creator, day, tags) in MESSAGES {
        let created = day.map_or(String::new(), |day| {
            format!(", creationDate: datetime('{}T10:00:00Z')", iso_date(day))
        });
        statements.push(format!(
            "MATCH (p:Person {{id: {creator}}}) \
             CREATE (:{label} {{id: {id}{created}}})-[:HAS_CREATOR]->(p)"
        ));
        for tag in tags {
            statements.push(format!(
                "MATCH (m:{label} {{id: {id}}}), (t:Tag {{name: '{tag}'}}) CREATE (m)-[:HAS_TAG]->(t)"
            ));
        }
    }
    for statement in statements {
        graph
            .execute(&statement)
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    graph
}

/// The ISO date of a fixture day.
fn iso_date(days: i64) -> &'static str {
    match days - DAY {
        -1 => "2012-10-06",
        0 => "2012-10-07",
        1 => "2012-10-08",
        other => panic!("no fixture day {other}"),
    }
}

fn params(tag: &str) -> HashMap<String, IrLiteral> {
    HashMap::from([
        ("tag".to_owned(), IrLiteral::Str(tag.to_owned())),
        (
            "day".to_owned(),
            IrLiteral::ZonedDateTime {
                days: DAY,
                nanos: 0,
                offset: 0,
                zone: None,
            },
        ),
    ])
}

/// The rows the query defines over the fixture, computed without the engine.
fn expected(tag: &str) -> BTreeSet<Vec<String>> {
    let selected = |&(_, label, _, day, tags): &(i64, &str, i64, Option<i64>, &[&str])| {
        matches!(label, "Post" | "Comment") && day == Some(DAY) && tags.contains(&tag)
    };
    let mut rows = BTreeSet::new();
    for message1 in MESSAGES.iter().filter(|message| selected(message)) {
        let person1 = message1.2;
        let mut matched = false;
        for &(from, to, _) in &KNOWS {
            let person2 = match (from == person1, to == person1) {
                (true, _) => to,
                (_, true) => from,
                _ => continue,
            };
            for message2 in MESSAGES
                .iter()
                .filter(|message| message.2 == person2 && selected(message))
            {
                matched = true;
                rows.insert(vec![
                    person1.to_string(),
                    message1.0.to_string(),
                    person2.to_string(),
                    message2.0.to_string(),
                ]);
            }
        }
        if !matched {
            rows.insert(vec![
                person1.to_string(),
                message1.0.to_string(),
                "null".to_owned(),
                "null".to_owned(),
            ]);
        }
    }
    rows
}

fn rows(graph: &GraphForge, tag: &str) -> Vec<Vec<String>> {
    let result = graph
        .execute_with_params(QUERY, &params(tag))
        .unwrap_or_else(|error| panic!("{QUERY}: {error}"));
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
    rows.sort();
    rows
}

#[test]
fn a_dated_optional_match_closing_on_a_bound_tag_returns_the_rows_the_graph_defines() {
    let graph = graph();
    for tag in ["T", "U"] {
        let expected: Vec<Vec<String>> = expected(tag).into_iter().collect();
        assert!(
            expected.iter().any(|row| row[2] == "null"),
            "tag {tag}: the fixture keeps an outer row that matches nothing"
        );
        assert!(
            expected.iter().any(|row| row[2] != "null"),
            "tag {tag}: the fixture keeps an outer row that matches"
        );
        assert_eq!(rows(&graph, tag), expected, "tag {tag}");
    }
}

/// The lines of the subtree that starts at line `start` of an indented plan.
fn subtree(lines: &[&str], start: usize) -> Vec<String> {
    let depth = |line: &str| line.len() - line.trim_start().len();
    let root = depth(lines[start]);
    lines[start + 1..]
        .iter()
        .take_while(|line| depth(line) > root)
        .map(|line| (*line).to_owned())
        .collect()
}

#[test]
fn the_closing_hop_reads_only_the_bound_message_after_the_date_filter_and_the_sub_plan_drops_unread_columns()
 {
    let graph = graph();
    let plan = graph
        .explain_stage(
            &QUERY
                .replace("$tag", "'T'")
                .replace("$day", "datetime('2012-10-07T00:00:00Z')"),
            ExplainStage::PhysicalPlan,
        )
        .expect("physical plan");
    let lines: Vec<&str> = plan.lines().collect();
    // The closing hop reads the tag's messages backwards from the bound tag.
    let closing = lines
        .iter()
        .position(|line| line.contains("ExpandExec: rel=HAS_TAG, dir=<-"))
        .unwrap_or_else(|| panic!("the pattern closes on the bound tag:\n{plan}"));
    // It keeps only the edges that reach the message already bound on the row,
    // instead of every message of the tag.
    assert!(
        lines[closing].contains("bound_destination="),
        "the closing hop is restricted to the bound message:\n{plan}"
    );
    let below = subtree(&lines, closing);
    assert!(
        below.iter().any(|line| line.contains("cypher_date(")),
        "the message date is tested before the closing hop:\n{plan}"
    );
    // Nothing reads the friendship's own property, so no operator of the
    // optional sub-plan, the second input of the optional match, carries it.
    let optional = lines
        .iter()
        .position(|line| line.contains("OptionalMatchExec"))
        .expect("optional match");
    let depth = |line: &str| line.len() - line.trim_start().len();
    let inputs: Vec<usize> = (optional + 1..lines.len())
        .take_while(|&index| depth(lines[index]) > depth(lines[optional]))
        .filter(|&index| depth(lines[index]) == depth(lines[optional + 1]))
        .collect();
    let [_, sub_plan] = inputs.as_slice() else {
        panic!("an optional match has two inputs:\n{plan}");
    };
    let sub_plan_lines: Vec<String> = std::iter::once(lines[*sub_plan].to_owned())
        .chain(subtree(&lines, *sub_plan))
        .collect();
    assert!(
        sub_plan_lines.iter().any(|line| line.contains("rel=KNOWS")),
        "the sub-plan expands the friendship:\n{plan}"
    );
    assert!(
        sub_plan_lines.iter().all(|line| !line.contains("since@")),
        "the optional sub-plan carries an unread edge property:\n{plan}"
    );
}

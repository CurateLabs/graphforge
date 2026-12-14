//! String comparison, ordering, `min`/`max` and equality through the facade.
//!
//! The kernel treats `Utf8`, `LargeUtf8` and `Utf8View` as one string type
//! (#2381). No facade input delivers the latter two today, so these tests pin
//! the exact answers for the `Utf8` strings the facade does produce, in memory
//! and in a reopened durable project, including NULLs: the change must not move
//! any of them.

use std::cmp::Ordering;

use arrow::array::{Array, StringArray};
use arrow::datatypes::DataType;
use arrow::util::display::array_value_to_string;
use graphforge_api::GraphForge;

/// `Item` nodes by key. `None` is a missing `s` property. The strings cover a
/// duplicate, case, the empty string and code points beyond the BMP, where
/// code point order differs from UTF-16 order.
const ITEMS: [(i64, Option<&str>); 9] = [
    (1, Some("a")),
    (2, Some("b")),
    (3, Some("B")),
    (4, Some("")),
    (5, Some("é")),
    (6, Some("\u{ff61}")),
    (7, Some("\u{1f600}")),
    (8, Some("a")),
    (9, None),
];

fn script() -> String {
    let nodes: Vec<String> = ITEMS
        .iter()
        .map(|(k, s)| match s {
            Some(s) => format!("(:Item {{k: {k}, s: '{s}'}})"),
            None => format!("(:Item {{k: {k}}})"),
        })
        .collect();
    format!("CREATE {}", nodes.join(", "))
}

struct Graph {
    name: &'static str,
    graph: GraphForge,
    // Keeps a durable project directory alive for the test's duration.
    _dir: Option<tempfile::TempDir>,
}

fn graphs() -> Vec<Graph> {
    let memory = GraphForge::new(None).expect("in-memory instance");
    memory.execute(&script()).expect("load fixture");

    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("project");
    let path = project.to_str().expect("utf-8 path");
    let forge = GraphForge::new(Some(path)).expect("create project");
    forge.execute(&script()).expect("load fixture");
    drop(forge);
    let durable = GraphForge::new(Some(path)).expect("reopen project");

    vec![
        Graph {
            name: "in-memory",
            graph: memory,
            _dir: None,
        },
        Graph {
            name: "durable",
            graph: durable,
            _dir: Some(dir),
        },
    ]
}

fn rows(graph: &Graph, query: &str) -> Vec<Vec<String>> {
    let result = graph
        .graph
        .execute(query)
        .unwrap_or_else(|error| panic!("{}: {query}: {error}", graph.name));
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
    rows
}

fn render(value: Option<bool>) -> String {
    value.map_or_else(|| "null".to_owned(), |b| b.to_string())
}

/// Cypher's answer for `x <op> y` over two optional strings: code point order,
/// null when either side is null.
fn expected(x: Option<&str>, y: Option<&str>, holds: fn(Ordering) -> bool) -> String {
    render(x.zip(y).map(|(x, y)| holds(x.cmp(y))))
}

#[test]
fn string_operands_reach_comparisons_as_utf8() {
    for graph in graphs() {
        let result = graph
            .graph
            .execute("MATCH (n:Item) RETURN n.s AS s")
            .expect("query");
        for batch in &result.batches {
            assert_eq!(
                batch.column(0).data_type(),
                &DataType::Utf8,
                "{}",
                graph.name
            );
            assert!(batch.column(0).as_any().is::<StringArray>());
        }
    }
}

#[test]
fn string_comparisons_and_equality_give_exact_answers_over_every_pair() {
    let query = "MATCH (a:Item), (b:Item) \
        RETURN a.k, b.k, a.s < b.s, a.s <= b.s, a.s > b.s, a.s >= b.s, a.s = b.s, a.s <> b.s \
        ORDER BY a.k, b.k";
    let mut want = Vec::new();
    for (ak, a) in ITEMS {
        for (bk, b) in ITEMS {
            want.push(vec![
                ak.to_string(),
                bk.to_string(),
                expected(a, b, Ordering::is_lt),
                expected(a, b, Ordering::is_le),
                expected(a, b, Ordering::is_gt),
                expected(a, b, Ordering::is_ge),
                expected(a, b, Ordering::is_eq),
                expected(a, b, Ordering::is_ne),
            ]);
        }
    }
    for graph in graphs() {
        assert_eq!(rows(&graph, query), want, "{}", graph.name);
    }
}

#[test]
fn string_comparisons_against_literals_filter_exactly() {
    let graphs = graphs();
    for (op, holds) in [
        ("<", Ordering::is_lt as fn(Ordering) -> bool),
        ("<=", Ordering::is_le),
        (">", Ordering::is_gt),
        (">=", Ordering::is_ge),
        ("=", Ordering::is_eq),
        ("<>", Ordering::is_ne),
    ] {
        for literal in ["a", "B", "", "\u{ff61}"] {
            let query =
                format!("MATCH (n:Item) WHERE n.s {op} '{literal}' RETURN n.k ORDER BY n.k");
            let want: Vec<Vec<String>> = ITEMS
                .iter()
                .filter(|(_, s)| s.is_some_and(|s| holds(s.cmp(literal))))
                .map(|(k, _)| vec![k.to_string()])
                .collect();
            for graph in &graphs {
                assert_eq!(rows(graph, &query), want, "{}: {query}", graph.name);
            }
        }
    }
}

#[test]
fn order_by_string_sorts_by_code_point_with_nulls_last() {
    let mut ascending: Vec<(i64, Option<&str>)> = ITEMS.to_vec();
    // The engine sorts null last in both directions (`NULL ordering (nulls
    // last)` in docs/reference/implementation-status/clauses.md); ties fall
    // back to the key.
    ascending.sort_by(|(ka, a), (kb, b)| match (a, b) {
        (Some(a), Some(b)) => a.cmp(b).then(ka.cmp(kb)),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => ka.cmp(kb),
    });
    let render_rows = |items: &[(i64, Option<&str>)]| -> Vec<Vec<String>> {
        items
            .iter()
            .map(|(k, s)| vec![k.to_string(), s.unwrap_or("null").to_owned()])
            .collect()
    };
    let mut descending = ascending.clone();
    descending.sort_by(|(ka, a), (kb, b)| match (a, b) {
        (Some(a), Some(b)) => b.cmp(a).then(ka.cmp(kb)),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => ka.cmp(kb),
    });
    for graph in graphs() {
        assert_eq!(
            rows(&graph, "MATCH (n:Item) RETURN n.k, n.s ORDER BY n.s, n.k"),
            render_rows(&ascending),
            "{}",
            graph.name
        );
        assert_eq!(
            rows(
                &graph,
                "MATCH (n:Item) RETURN n.k, n.s ORDER BY n.s DESC, n.k"
            ),
            render_rows(&descending),
            "{}",
            graph.name
        );
    }
}

#[test]
fn string_min_max_and_distinct_give_exact_answers() {
    for graph in graphs() {
        assert_eq!(
            rows(
                &graph,
                "MATCH (n:Item) RETURN min(n.s), max(n.s), count(DISTINCT n.s), count(n.s)"
            ),
            vec![vec![
                String::new(),
                "\u{1f600}".to_owned(),
                "7".to_owned(),
                "8".to_owned()
            ]],
            "{}",
            graph.name
        );
        // Only the missing property: min and max are null.
        assert_eq!(
            rows(
                &graph,
                "MATCH (n:Item) WHERE n.k = 9 RETURN min(n.s), max(n.s)"
            ),
            vec![vec!["null".to_owned(), "null".to_owned()]],
            "{}",
            graph.name
        );
        // Grouping by a string keys equal strings together.
        assert_eq!(
            rows(
                &graph,
                "MATCH (n:Item) WHERE n.s = 'a' OR n.s IS NULL \
                 RETURN n.s, count(*) ORDER BY n.s"
            ),
            vec![
                vec!["a".to_owned(), "2".to_owned()],
                vec!["null".to_owned(), "1".to_owned()]
            ],
            "{}",
            graph.name
        );
    }
}

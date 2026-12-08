//! Cypher order comparisons and `AND`/`OR` become native DataFusion operators
//! only where SQL and Cypher semantics agree, so DataFusion merges redundant
//! ranges and folds contradictions in `WHERE` filters.
//!
//! Plan tests read the physical EXPLAIN of a durable project. Result tests run
//! every query against an in-memory graph, a durable project written with
//! Cypher (where a property may hold different types on different nodes) and a
//! durable project built from typed Arrow columns (where each property route is
//! a typed `PropertyOverlayExec` column), and compare with the rows the fixture
//! defines: native lowering must never change a row, a NULL or an error.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, BooleanArray, FixedSizeBinaryBuilder, Float64Array, Int64Array, StringArray,
};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use arrow::util::display::array_value_to_string;
use graphforge_api::{
    CONSTRUCTION_NODE_SCHEMA, ExplainStage, GraphConstructionBudgets, GraphForge,
};
use graphforge_core::uuid::Uuid;
use graphforge_ir::IrLiteral;

/// One `Item` node. `None` is a missing property.
struct Item {
    k: i64,
    n: Option<i64>,
    s: Option<&'static str>,
    f: Option<f64>,
    b: Option<bool>,
    /// A list property, Cypher text.
    l: Option<&'static str>,
    /// A property holding a different type on different nodes, Cypher text.
    m: Option<&'static str>,
}

const ITEMS: [Item; 6] = [
    Item {
        k: 1,
        n: Some(1),
        s: Some("a"),
        f: Some(1.0),
        b: Some(true),
        l: Some("[1, 2]"),
        m: Some("1"),
    },
    Item {
        k: 2,
        n: Some(2),
        s: Some("b"),
        f: Some(f64::NAN),
        b: Some(false),
        l: Some("[1, 3]"),
        m: Some("'x'"),
    },
    Item {
        k: 3,
        n: Some(3),
        s: Some("B"),
        f: Some(3.5),
        b: Some(true),
        l: Some("[2]"),
        m: Some("3"),
    },
    Item {
        k: 4,
        n: Some(i64::MAX),
        s: Some(""),
        f: None,
        b: None,
        l: None,
        m: None,
    },
    Item {
        k: 5,
        n: Some(i64::MIN),
        s: Some("é"),
        f: Some(2.0),
        b: None,
        l: Some("[1, 2, 0]"),
        m: Some("2.5"),
    },
    Item {
        k: 6,
        n: None,
        s: None,
        f: None,
        b: None,
        l: None,
        m: None,
    },
];

fn cypher_int(value: i64) -> String {
    if value == i64::MIN {
        // The literal 9223372036854775808 does not fit an integer.
        format!("{} - 1", i64::MIN + 1)
    } else {
        value.to_string()
    }
}

fn cypher_float(value: f64) -> String {
    if value.is_nan() {
        "0.0 / 0.0".to_owned()
    } else {
        format!("{value:?}")
    }
}

/// The fixture as one Cypher statement, with or without the list and
/// mixed-type properties.
fn script(with_values: bool) -> String {
    let nodes = ITEMS
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let mut properties = vec![format!("k: {}", item.k)];
            if let Some(n) = item.n {
                properties.push(format!("n: {}", cypher_int(n)));
            }
            if let Some(s) = item.s {
                properties.push(format!("s: '{s}'"));
            }
            if let Some(f) = item.f {
                properties.push(format!("f: {}", cypher_float(f)));
            }
            if let Some(b) = item.b {
                properties.push(format!("b: {b}"));
            }
            if with_values {
                if let Some(l) = item.l {
                    properties.push(format!("l: {l}"));
                }
                if let Some(m) = item.m {
                    properties.push(format!("m: {m}"));
                }
            }
            format!("(i{index}:Item {{{}}})", properties.join(", "))
        })
        .collect::<Vec<_>>();
    format!("CREATE {}", nodes.join(", "))
}

/// A graph under test. Each holds the scalar properties; `values` says whether
/// it also holds the list and mixed-type properties.
struct Graph {
    name: &'static str,
    graph: GraphForge,
    values: bool,
    // Keeps a durable project directory alive for the test's duration.
    _dir: Option<tempfile::TempDir>,
}

fn in_memory() -> Graph {
    let graph = GraphForge::new(None).expect("in-memory instance");
    graph.execute(&script(true)).expect("load fixture");
    Graph {
        name: "in-memory",
        graph,
        values: true,
        _dir: None,
    }
}

/// A durable project written by a Cypher `CREATE`, reopened.
fn durable_cypher() -> Graph {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("project");
    let path = project.to_str().expect("utf-8 path");
    let forge = GraphForge::new(Some(path)).expect("create project");
    forge.execute(&script(true)).expect("load fixture");
    drop(forge);
    Graph {
        name: "durable (Cypher)",
        graph: GraphForge::new(Some(path)).expect("reopen project"),
        values: true,
        _dir: Some(dir),
    }
}

/// A durable project published from typed Arrow columns, reopened.
fn durable_typed() -> Graph {
    let dir = tempfile::tempdir().expect("tempdir");
    let project = dir.path().join("project");
    let path = project.to_str().expect("utf-8 path");
    let forge = GraphForge::new(Some(path)).expect("create project");
    let mut construction = forge
        .begin_graph_construction(GraphConstructionBudgets::default())
        .expect("begin construction");
    let mut fields = CONSTRUCTION_NODE_SCHEMA.fields().to_vec();
    for (name, ty) in [
        ("k", DataType::Int64),
        ("n", DataType::Int64),
        ("s", DataType::Utf8),
        ("f", DataType::Float64),
        ("b", DataType::Boolean),
    ] {
        fields.push(Arc::new(Field::new(name, ty, true)));
    }
    let mut node_ids = FixedSizeBinaryBuilder::new(16);
    for index in 0..ITEMS.len() {
        node_ids
            .append_value(Uuid::from_u128(index as u128 + 1).as_bytes())
            .expect("node uuid");
    }
    let nodes = RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        vec![
            Arc::new(node_ids.finish()) as ArrayRef,
            Arc::new(StringArray::from_iter_values(ITEMS.iter().map(|_| "Item"))),
            Arc::new(Int64Array::from_iter(ITEMS.iter().map(|i| Some(i.k)))),
            Arc::new(Int64Array::from_iter(ITEMS.iter().map(|i| i.n))),
            Arc::new(StringArray::from_iter(ITEMS.iter().map(|i| i.s))),
            Arc::new(Float64Array::from_iter(ITEMS.iter().map(|i| i.f))),
            Arc::new(BooleanArray::from_iter(ITEMS.iter().map(|i| i.b))),
        ],
    )
    .expect("node batch");
    construction.append_nodes("nodes", &nodes).expect("nodes");
    construction.seal_and_publish().expect("publish");
    drop(forge);
    Graph {
        name: "durable (typed)",
        graph: GraphForge::new(Some(path)).expect("reopen project"),
        values: false,
        _dir: Some(dir),
    }
}

fn graphs() -> Vec<Graph> {
    vec![in_memory(), durable_cypher(), durable_typed()]
}

fn try_rows(graph: &GraphForge, query: &str) -> Result<Vec<Vec<String>>, String> {
    let result = graph.execute(query).map_err(|error| error.to_string())?;
    let mut rows = Vec::new();
    for batch in &result.batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| {
                        if column
                            .logical_nulls()
                            .is_some_and(|nulls| nulls.is_null(row))
                        {
                            "null".to_owned()
                        } else {
                            array_value_to_string(column, row).expect("render")
                        }
                    })
                    .collect(),
            );
        }
    }
    Ok(rows)
}

fn physical_plan(graph: &GraphForge, query: &str) -> String {
    graph
        .explain_stage(query, ExplainStage::PhysicalPlan)
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

/// The `k` of every `Item` the predicate keeps, in `k` order.
fn keys_query(predicate: &str) -> String {
    format!("MATCH (i:Item) WHERE {predicate} RETURN i.k AS k ORDER BY k")
}

/// The `k` of every fixture item `keep` holds for, in `k` order.
fn expected_keys(keep: impl Fn(&Item) -> bool) -> Vec<Vec<String>> {
    ITEMS
        .iter()
        .filter(|item| keep(item))
        .map(|item| vec![item.k.to_string()])
        .collect()
}

fn assert_rows(graphs: &[Graph], values: bool, query: &str, expected: &[Vec<String>]) {
    for graph in graphs.iter().filter(|graph| graph.values || !values) {
        let actual = try_rows(&graph.graph, query)
            .unwrap_or_else(|error| panic!("{}: {query}: {error}", graph.name));
        assert_eq!(actual, expected, "{}: {query}", graph.name);
    }
}

/// `predicate` over the scalar properties keeps exactly the items `keep` holds for.
fn assert_keys(graphs: &[Graph], predicate: &str, keep: impl Fn(&Item) -> bool) {
    assert_rows(graphs, false, &keys_query(predicate), &expected_keys(keep));
}

/// `predicate` over the list or mixed-type properties keeps exactly `keys`.
fn assert_value_keys(graphs: &[Graph], predicate: &str, keys: &[i64]) {
    let expected: Vec<Vec<String>> = keys.iter().map(|k| vec![k.to_string()]).collect();
    assert_rows(graphs, true, &keys_query(predicate), &expected);
}

fn filter_lines(plan: &str) -> Vec<&str> {
    plan.lines()
        .filter(|line| line.trim_start().starts_with("FilterExec"))
        .collect()
}

// ---------------------------------------------------------------------------
// Plans
// ---------------------------------------------------------------------------

#[test]
fn redundant_integer_and_string_ranges_merge() {
    let typed = durable_typed();
    for (predicate, merged) in [
        ("i.n > 1 AND i.n > 3", "n > 3"),
        ("i.n >= 1 AND i.n < 10 AND i.n < 5", "n >= 1 AND n < 5"),
        ("i.s > 'a' AND i.s > 'b'", "s > b"),
        ("i.n = 1 OR i.n = 1 OR i.n < 3", "n = 1 OR n < 3"),
    ] {
        let query = keys_query(predicate);
        let plan = physical_plan(&typed.graph, &query);
        assert!(
            !plan.contains("cypher_cmp_pred")
                && !plan.contains("cypher_and")
                && !plan.contains("cypher_or"),
            "{query} lowers natively:\n{plan}"
        );
        assert_eq!(
            property_filters(&plan),
            [merged],
            "{query} merges its ranges:\n{plan}"
        );
    }
}

/// The predicates of the filters over property columns, without column
/// indexes: every filter but the label test and the dynamic join filter.
fn property_filters(plan: &str) -> Vec<String> {
    filter_lines(plan)
        .into_iter()
        .map(|line| {
            let predicate = line.trim_start().trim_start_matches("FilterExec: ");
            let predicate = predicate
                .split_once(", projection=")
                .map_or(predicate, |(predicate, _)| predicate);
            let mut out = String::new();
            let mut chars = predicate.chars().peekable();
            while let Some(c) = chars.next() {
                if c == '@' {
                    while chars.peek().is_some_and(char::is_ascii_digit) {
                        chars.next();
                    }
                } else {
                    out.push(c);
                }
            }
            out
        })
        .filter(|predicate| {
            !predicate.starts_with("array_has(") && !predicate.starts_with("DynamicFilter")
        })
        .collect()
}

#[test]
fn contradictory_ranges_fold_to_an_empty_plan() {
    let typed = durable_typed();
    for predicate in [
        "i.n > 5 AND i.n < 2",
        "i.n = 1 AND i.n > 1",
        "i.s < 'a' AND i.s > 'b'",
        "i.n >= 10 AND (i.n < 3 OR i.n < 7)",
    ] {
        let query = keys_query(predicate);
        let plan = physical_plan(&typed.graph, &query);
        assert!(
            plan.contains("EmptyExec"),
            "{query} folds to an empty plan:\n{plan}"
        );
        assert!(
            filter_lines(&plan).is_empty(),
            "{query} keeps no filter:\n{plan}"
        );
    }
}

#[test]
fn comparisons_without_a_shared_native_order_keep_the_cypher_comparison() {
    let typed = durable_typed();
    for predicate in [
        // Floats: NaN never compares true in Cypher.
        "i.f > 1.0 AND i.f < 1.0",
        "i.f > 1.0 AND i.f > 2.0",
        // Integer against float.
        "i.n > 1.5 AND i.n < 0.5",
        // Integer against string: Cypher answers null.
        "i.n > 'a' AND i.n < 'a'",
        // A null literal has no type.
        "i.n > null AND i.n < 2",
        // Lists order lexicographically.
        "[i.n] > [1] AND [i.n] < [0]",
    ] {
        let query = keys_query(predicate);
        let plan = physical_plan(&typed.graph, &query);
        assert!(
            plan.contains("cypher_cmp_pred"),
            "{query} keeps the Cypher comparison:\n{plan}"
        );
        assert!(
            !plan.contains("EmptyExec"),
            "{query} is not folded:\n{plan}"
        );
    }
    let values = durable_cypher();
    for predicate in ["i.m > 0 AND i.m < 0", "i.l > [1] AND i.l < [1]"] {
        let query = keys_query(predicate);
        let plan = physical_plan(&values.graph, &query);
        assert!(
            plan.contains("cypher_cmp_pred"),
            "{query} keeps the Cypher comparison:\n{plan}"
        );
    }
}

/// A parameter has no static type when the comparison is simplified, so it
/// keeps the Cypher comparison and answers as Cypher for every value type.
#[test]
fn parameters_compare_as_cypher() {
    let graphs = graphs();
    let query = "MATCH (i:Item) WHERE i.n > $low AND i.n < $high RETURN i.k AS k ORDER BY k";
    for (low, high, expected) in [
        (IrLiteral::Int(1), IrLiteral::Int(4), vec!["2", "3"]),
        (IrLiteral::Int(5), IrLiteral::Int(2), vec![]),
        (IrLiteral::Float(0.5), IrLiteral::Float(2.5), vec!["1", "2"]),
        (IrLiteral::Str("a".into()), IrLiteral::Int(4), vec![]),
        (IrLiteral::Null, IrLiteral::Int(4), vec![]),
    ] {
        let params = HashMap::from([("low".to_owned(), low), ("high".to_owned(), high)]);
        let expected: Vec<Vec<String>> = expected.iter().map(|k| vec![(*k).to_owned()]).collect();
        for graph in &graphs {
            let result = graph
                .graph
                .execute_with_params(query, &params)
                .unwrap_or_else(|error| panic!("{}: {params:?}: {error}", graph.name));
            let actual: Vec<Vec<String>> = result
                .batches
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows())
                        .map(|row| vec![array_value_to_string(batch.column(0), row).unwrap()])
                })
                .collect();
            assert_eq!(actual, expected, "{}: {params:?}", graph.name);
        }
    }
}

#[test]
fn a_conjunction_with_a_possibly_failing_operand_keeps_the_cypher_and() {
    let typed = durable_typed();
    // The `OR` keeps the conjunction nested, so it is not a top-level conjunct.
    let query = keys_query("i.k = 0 OR (i.n > 5 AND i.n < 2 AND i.n / i.k > 0)");
    let plan = physical_plan(&typed.graph, &query);
    assert!(
        plan.contains("cypher_and"),
        "arithmetic may fail, so the Cypher AND stays:\n{plan}"
    );
}

/// A row whose arithmetic fails still fails the query: a total, contradictory
/// or always-true sibling must not let a native `AND`/`OR` drop the failing
/// operand. `k = 4` divides by zero.
#[test]
fn a_failing_operand_still_fails_the_query() {
    for predicate in [
        "i.k = 0 OR (i.n > 5 AND i.n < 2 AND i.n / (i.k - 4) > 0)",
        "i.k = 0 OR (i.n > 0 OR i.n / (i.k - 4) > 0)",
    ] {
        for graph in &graphs() {
            let error = match try_rows(&graph.graph, &keys_query(predicate)) {
                Ok(rows) => panic!("{}: {predicate} must fail, got {rows:?}", graph.name),
                Err(error) => error,
            };
            assert!(
                error.contains("Divide by zero"),
                "{}: {predicate}: {error}",
                graph.name
            );
        }
    }
}

// ---------------------------------------------------------------------------
// Answers
// ---------------------------------------------------------------------------

fn n(item: &Item) -> Option<i64> {
    item.n
}

#[test]
fn integer_ranges_answer_exactly() {
    let graphs = graphs();
    assert_keys(&graphs, "i.n > 1 AND i.n > 2", |i| {
        n(i).is_some_and(|n| n > 2)
    });
    assert_keys(&graphs, "i.n >= 1 AND i.n < 10 AND i.n < 3", |i| {
        n(i).is_some_and(|n| (1..3).contains(&n))
    });
    assert_keys(&graphs, "i.n = 1 OR i.n = 1 OR i.n < 3", |i| {
        n(i).is_some_and(|n| n < 3)
    });
    assert_keys(&graphs, "i.n < 10 OR i.n >= 10", |i| n(i).is_some());
    assert_keys(&graphs, "NOT (i.n > 2)", |i| n(i).is_some_and(|n| n <= 2));
}

#[test]
fn integer_boundaries_answer_exactly() {
    let graphs = graphs();
    assert_keys(&graphs, "i.n >= 9223372036854775807", |i| {
        n(i) == Some(i64::MAX)
    });
    assert_keys(&graphs, "i.n > 9223372036854775807", |_| false);
    assert_keys(&graphs, "i.n < -9223372036854775807", |i| {
        n(i) == Some(i64::MIN)
    });
    assert_keys(&graphs, "i.n <= -9223372036854775807 - 1", |i| {
        n(i) == Some(i64::MIN)
    });
    assert_keys(
        &graphs,
        "i.n > -9223372036854775807 - 1 AND i.n < 9223372036854775807",
        |i| n(i).is_some_and(|n| n != i64::MIN && n != i64::MAX),
    );
    assert_keys(
        &graphs,
        "i.n >= -9223372036854775807 - 1 AND i.n <= 9223372036854775807",
        |i| n(i).is_some(),
    );
}

#[test]
fn contradictions_answer_nothing_on_empty_and_non_empty_inputs() {
    let graphs = graphs();
    assert_keys(&graphs, "i.n > 5 AND i.n < 2", |_| false);
    assert_keys(&graphs, "i.n = 1 AND i.n > 1", |_| false);
    assert_keys(&graphs, "i.s < 'a' AND i.s > 'b'", |_| false);
    assert_keys(&graphs, "i.n >= 10 AND (i.n < 3 OR i.n < 7)", |_| false);
    // An empty input: no node carries the label, or no node passes the key.
    let empty = "MATCH (i:Missing) WHERE i.n > 5 AND i.n < 2 RETURN i.k AS k";
    assert_rows(&graphs, false, empty, &[]);
    let count = "MATCH (i:Missing) WHERE i.n > 5 AND i.n < 2 RETURN count(*) AS c";
    assert_rows(&graphs, false, count, &[vec!["0".to_owned()]]);
    assert_keys(&graphs, "i.k > 100 AND i.n > 5 AND i.n < 2", |_| false);
    let count = "MATCH (i:Item) WHERE i.n > 5 AND i.n < 2 RETURN count(*) AS c";
    assert_rows(&graphs, false, count, &[vec!["0".to_owned()]]);
}

#[test]
fn null_operands_and_missing_properties_follow_three_valued_logic() {
    let graphs = graphs();
    // A missing property is null: every comparison with it is null, and a
    // contradiction over it is null, not false.
    assert_keys(&graphs, "(i.n > 5 AND i.n < 2) IS NULL", |i| n(i).is_none());
    assert_keys(&graphs, "NOT (i.n > 5 AND i.n < 2)", |i| n(i).is_some());
    assert_keys(&graphs, "i.n > null", |_| false);
    assert_keys(&graphs, "(i.n > null) IS NULL", |_| true);
    assert_keys(&graphs, "i.b OR i.n > 100", |i| {
        i.b == Some(true) || n(i).is_some_and(|n| n > 100)
    });
    assert_keys(&graphs, "i.b AND i.n > 1", |i| {
        i.b == Some(true) && n(i).is_some_and(|n| n > 1)
    });
    assert_keys(&graphs, "(i.b AND i.n > 1) IS NULL", |i| {
        // null AND false is false; null AND true and null AND null are null.
        let b = i.b;
        let c = n(i).map(|n| n > 1);
        !(b == Some(false) || c == Some(false)) && (b.is_none() || c.is_none())
    });
    let projected = "MATCH (i:Item) RETURN i.k AS k, i.n > 5 AND i.n < 2 AS never, \
                     i.n > 2 OR i.n <= 2 AS always ORDER BY k";
    let expected: Vec<Vec<String>> = ITEMS
        .iter()
        .map(|i| {
            let value = |v: &str| {
                if n(i).is_some() {
                    v.to_owned()
                } else {
                    "null".to_owned()
                }
            };
            vec![i.k.to_string(), value("false"), value("true")]
        })
        .collect();
    assert_rows(&graphs, false, projected, &expected);
}

#[test]
fn booleans_order_false_before_true() {
    let graphs = graphs();
    assert_keys(&graphs, "i.b > false", |i| i.b == Some(true));
    assert_keys(&graphs, "i.b <= false", |i| i.b == Some(false));
    assert_keys(&graphs, "i.b > false AND i.b < true", |_| false);
}

#[test]
fn strings_compare_by_code_point() {
    let graphs = graphs();
    let s = |i: &Item| i.s;
    assert_keys(&graphs, "i.s > 'a' AND i.s < 'c'", |i| {
        s(i).is_some_and(|s| s > "a" && s < "c")
    });
    assert_keys(&graphs, "i.s >= 'B' AND i.s < 'a'", |i| {
        s(i).is_some_and(|s| ("B".."a").contains(&s))
    });
    assert_keys(&graphs, "i.s <= ''", |i| s(i) == Some(""));
    assert_keys(&graphs, "i.s < ''", |_| false);
    assert_keys(&graphs, "i.s > 'z'", |i| s(i) == Some("é"));
}

#[test]
fn cross_type_comparisons_are_null() {
    let graphs = graphs();
    assert_keys(&graphs, "i.n > 'a' OR i.n <= 'a'", |_| false);
    assert_keys(&graphs, "i.s > 1 OR i.s <= 1", |_| false);
    assert_keys(&graphs, "(i.s > 1) IS NULL", |_| true);
    assert_keys(&graphs, "i.b > 0 OR i.b <= 0", |_| false);
    // Integers and floats are both numbers and compare.
    assert_keys(&graphs, "i.n > 1.5 AND i.n < 3.5", |i| {
        n(i).is_some_and(|n| n == 2 || n == 3)
    });
    // A property holding an integer, a string and a float on different nodes.
    assert_value_keys(&graphs, "i.m > 0", &[1, 3, 5]);
    assert_value_keys(&graphs, "i.m < 'z'", &[2]);
    assert_value_keys(&graphs, "i.m > 0 AND i.m < 3", &[1, 5]);
    assert_value_keys(&graphs, "(i.m > 0) IS NULL", &[2, 4, 6]);
}

#[test]
fn floats_and_nan_compare_as_cypher() {
    let graphs = graphs();
    let f = |i: &Item| i.f;
    assert_keys(&graphs, "i.f > 1.0", |i| f(i).is_some_and(|f| f > 1.0));
    assert_keys(&graphs, "i.f > 1.0 AND i.f < 1.0", |_| false);
    assert_keys(&graphs, "i.f > 0.5 AND i.f > 1.5", |i| {
        f(i).is_some_and(|f| f > 1.5)
    });
    // NaN compares false, never null, so its negation is true.
    assert_keys(&graphs, "NOT (i.f < 1.5)", |i| {
        f(i).is_some_and(|f| !(f < 1.5))
    });
    assert_keys(&graphs, "i.f >= i.f", |i| f(i).is_some_and(|f| !f.is_nan()));
    assert_keys(&graphs, "i.f > 1", |i| f(i).is_some_and(|f| f > 1.0));
}

#[test]
fn lists_compare_lexicographically() {
    let graphs = graphs();
    assert_value_keys(&graphs, "i.l > [1, 2]", &[2, 3, 5]);
    assert_value_keys(&graphs, "i.l < [2]", &[1, 2, 5]);
    assert_value_keys(&graphs, "i.l > [1, 2] AND i.l < [2]", &[2, 5]);
    assert_value_keys(&graphs, "i.l >= [1, 2] AND i.l <= [1, 2]", &[1]);
    assert_keys(&graphs, "[i.n] > [1] AND [i.n] < [3]", |i| n(i) == Some(2));
}

#[test]
fn skip_and_limit_apply_after_a_simplified_filter() {
    let graphs = graphs();
    let positive = |i: &&Item| n(i).is_some_and(|n| n > 0);
    for (skip, limit) in [(0, 2), (1, 2), (3, 5), (10, 1)] {
        let query = format!(
            "MATCH (i:Item) WHERE i.n > -10 AND i.n > 0 \
             RETURN i.k AS k ORDER BY k SKIP {skip} LIMIT {limit}"
        );
        let expected: Vec<Vec<String>> = ITEMS
            .iter()
            .filter(positive)
            .skip(skip)
            .take(limit)
            .map(|i| vec![i.k.to_string()])
            .collect();
        assert_rows(&graphs, false, &query, &expected);
    }
    let query = "MATCH (i:Item) WHERE i.n > 5 AND i.n < 2 RETURN i.k AS k SKIP 1 LIMIT 3";
    assert_rows(&graphs, false, query, &[]);
    let query = "MATCH (i:Item) WHERE i.n > 5 AND i.n < 2 RETURN i.k AS k LIMIT 0";
    assert_rows(&graphs, false, query, &[]);
}

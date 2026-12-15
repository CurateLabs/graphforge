//! `ORDER BY` places `null` where openCypher does (#2395): null orders after
//! every other value, so it sorts last ascending and first descending. Each
//! sort path is checked through the facade: a full sort, a top-k under
//! `LIMIT`, `WITH … ORDER BY`, a sort after aggregation, and the
//! `cypher_order_key` path for list, temporal and mixed-type keys, alone and
//! in multi-key sorts that mix directions.

use arrow::array::Array;
use arrow::util::display::array_value_to_string;
use graphforge_api::GraphForge;

/// Every result row, in order, with `null` rendered as the string `null`.
fn rows(gf: &GraphForge, query: &str) -> Vec<Vec<String>> {
    let result = gf
        .execute(query)
        .unwrap_or_else(|error| panic!("{query}: {error}"));
    result
        .batches
        .iter()
        .flat_map(|batch| {
            (0..batch.num_rows()).map(move |row| {
                batch
                    .columns()
                    .iter()
                    .map(|array| {
                        if array.is_null(row) {
                            "null".to_owned()
                        } else {
                            array_value_to_string(array, row).expect("render")
                        }
                    })
                    .collect()
            })
        })
        .collect()
}

fn expect(gf: &GraphForge, query: &str, expected: &[&[&str]]) {
    let expected: Vec<Vec<String>> = expected
        .iter()
        .map(|row| row.iter().map(|value| (*value).to_owned()).collect())
        .collect();
    assert_eq!(rows(gf, query), expected, "{query}");
}

/// Four `:P` nodes; the one with `id: 4` has no `v`.
fn graph() -> GraphForge {
    let gf = GraphForge::new(None).expect("in-memory instance");
    gf.execute("CREATE (:P {id: 1, v: 2}), (:P {id: 2, v: 1}), (:P {id: 3, v: 3}), (:P {id: 4})")
        .expect("create nodes");
    gf
}

#[test]
fn full_sort_places_null_last_ascending_and_first_descending() {
    let gf = graph();
    let order = "MATCH (p:P) RETURN p.v AS v ORDER BY v";
    expect(&gf, order, &[&["1"], &["2"], &["3"], &["null"]]);
    expect(
        &gf,
        "MATCH (p:P) RETURN p.v AS v ORDER BY v ASC",
        &[&["1"], &["2"], &["3"], &["null"]],
    );
    expect(
        &gf,
        "MATCH (p:P) RETURN p.v AS v ORDER BY v DESC",
        &[&["null"], &["3"], &["2"], &["1"]],
    );
    // A key that is not projected sorts before the projection.
    expect(
        &gf,
        "MATCH (p:P) RETURN p.id AS id ORDER BY p.v DESC",
        &[&["4"], &["3"], &["1"], &["2"]],
    );
    expect(
        &gf,
        "MATCH (p:P) RETURN p.id AS id ORDER BY p.v",
        &[&["2"], &["1"], &["3"], &["4"]],
    );
}

#[test]
fn top_k_under_limit_keeps_null_where_the_full_sort_puts_it() {
    let gf = graph();
    expect(
        &gf,
        "MATCH (p:P) RETURN p.v AS v ORDER BY v DESC LIMIT 2",
        &[&["null"], &["3"]],
    );
    expect(
        &gf,
        "MATCH (p:P) RETURN p.v AS v ORDER BY v LIMIT 2",
        &[&["1"], &["2"]],
    );
    expect(
        &gf,
        "MATCH (p:P) RETURN p.v AS v ORDER BY v DESC SKIP 1 LIMIT 2",
        &[&["3"], &["2"]],
    );
    expect(
        &gf,
        "MATCH (p:P) RETURN p.v AS v ORDER BY v SKIP 2 LIMIT 2",
        &[&["3"], &["null"]],
    );
}

#[test]
fn with_order_by_places_null_first_descending() {
    let gf = graph();
    expect(
        &gf,
        "MATCH (p:P) WITH p.v AS v ORDER BY v DESC LIMIT 2 RETURN v",
        &[&["null"], &["3"]],
    );
    expect(
        &gf,
        "MATCH (p:P) WITH p.v AS v ORDER BY v LIMIT 3 RETURN v ORDER BY v DESC",
        &[&["3"], &["2"], &["1"]],
    );
    // collect keeps the order its input was sorted in.
    expect(
        &gf,
        "MATCH (p:P) WITH p ORDER BY p.v DESC RETURN collect(p.id) AS ids",
        &[&["[4, 3, 1, 2]"]],
    );
    expect(
        &gf,
        "MATCH (p:P) WITH p ORDER BY p.v RETURN collect(p.id) AS ids",
        &[&["[2, 1, 3, 4]"]],
    );
}

#[test]
fn sort_after_aggregation_places_null_groups_and_values_first_descending() {
    let gf = GraphForge::new(None).expect("in-memory instance");
    expect(
        &gf,
        "UNWIND [1, 2, null, 3, null, 2] AS x RETURN x AS g, count(*) AS c ORDER BY g DESC",
        &[&["null", "2"], &["3", "1"], &["2", "2"], &["1", "1"]],
    );
    expect(
        &gf,
        "UNWIND [1, 2, null, 3, null, 2] AS x RETURN x AS g, count(*) AS c ORDER BY g",
        &[&["1", "1"], &["2", "2"], &["3", "1"], &["null", "2"]],
    );
    // The sort key is an aggregate whose value is null for one group.
    expect(
        &gf,
        "UNWIND [[1, 5], [1, 7], [2, null], [3, 6]] AS r \
         RETURN r[0] AS g, max(r[1]) AS m ORDER BY m DESC LIMIT 2",
        &[&["2", "null"], &["1", "7"]],
    );
    expect(
        &gf,
        "UNWIND [[1, 5], [1, 7], [2, null], [3, 6]] AS r \
         RETURN r[0] AS g, max(r[1]) AS m ORDER BY m",
        &[&["3", "6"], &["1", "7"], &["2", "null"]],
    );
}

/// The query from #2395: the null group of 400 000 rows heads a descending
/// sort under `LIMIT`.
#[test]
fn reported_grouped_descending_top_k_returns_the_null_group_first() {
    let gf = GraphForge::new(None).expect("in-memory instance");
    expect(
        &gf,
        "UNWIND range(0, 399) AS a UNWIND range(0, 999) AS b \
         WITH a * 1000 + b AS i \
         WITH CASE WHEN i % 1000 = 999 THEN null ELSE i % 200000 END AS g \
         RETURN g, count(*) AS c ORDER BY g DESC SKIP 0 LIMIT 3",
        &[&["null", "400"], &["199998", "2"], &["199997", "2"]],
    );
}

#[test]
fn list_keys_place_null_last_ascending_and_first_descending() {
    let gf = GraphForge::new(None).expect("in-memory instance");
    expect(
        &gf,
        "UNWIND [[1, 2], null, [0], [1]] AS x RETURN x ORDER BY x DESC",
        &[&["null"], &["[1, 2]"], &["[1]"], &["[0]"]],
    );
    expect(
        &gf,
        "UNWIND [[1, 2], null, [0], [1]] AS x RETURN x ORDER BY x",
        &[&["[0]"], &["[1]"], &["[1, 2]"], &["null"]],
    );
    expect(
        &gf,
        "UNWIND [[1, 2], null, [0], [1]] AS x RETURN x ORDER BY x DESC LIMIT 2",
        &[&["null"], &["[1, 2]"]],
    );
}

#[test]
fn temporal_keys_place_null_last_ascending_and_first_descending() {
    let gf = GraphForge::new(None).expect("in-memory instance");
    let times = "UNWIND [time('10:00+01:00'), null, time('09:00+01:00')] AS t";
    expect(
        &gf,
        &format!("{times} RETURN toString(t) AS s ORDER BY t DESC"),
        &[&["null"], &["10:00+01:00"], &["09:00+01:00"]],
    );
    let zoned = "UNWIND [datetime('2024-01-02T00:00Z'), null, datetime('2024-01-01T00:00Z')] AS d";
    expect(
        &gf,
        &format!("{zoned} RETURN toString(d) AS s ORDER BY d DESC"),
        &[&["null"], &["2024-01-02T00:00Z"], &["2024-01-01T00:00Z"]],
    );
    expect(
        &gf,
        &format!("{zoned} RETURN toString(d) AS s ORDER BY d"),
        &[&["2024-01-01T00:00Z"], &["2024-01-02T00:00Z"], &["null"]],
    );
}

#[test]
fn mixed_type_keys_place_null_last_ascending_and_first_descending() {
    let gf = GraphForge::new(None).expect("in-memory instance");
    // openCypher's ascending order across types: string < boolean < number < null.
    expect(
        &gf,
        "UNWIND [1, 'a', null, true] AS x RETURN toString(x) AS s ORDER BY x",
        &[&["a"], &["true"], &["1"], &["null"]],
    );
    expect(
        &gf,
        "UNWIND [1, 'a', null, true] AS x RETURN toString(x) AS s ORDER BY x DESC",
        &[&["null"], &["1"], &["true"], &["a"]],
    );
}

#[test]
fn multi_key_sorts_mixing_directions_order_null_per_key() {
    let gf = GraphForge::new(None).expect("in-memory instance");
    let rows = "UNWIND [[1, null], [1, 2], [null, 1], [2, 1], [null, null]] AS r \
                RETURN r[0] AS a, r[1] AS b";
    expect(
        &gf,
        &format!("{rows} ORDER BY a ASC, b DESC"),
        &[
            &["1", "null"],
            &["1", "2"],
            &["2", "1"],
            &["null", "null"],
            &["null", "1"],
        ],
    );
    expect(
        &gf,
        &format!("{rows} ORDER BY a DESC, b ASC"),
        &[
            &["null", "1"],
            &["null", "null"],
            &["2", "1"],
            &["1", "2"],
            &["1", "null"],
        ],
    );
    expect(
        &gf,
        &format!("{rows} ORDER BY a DESC, b DESC LIMIT 3"),
        &[&["null", "null"], &["null", "1"], &["2", "1"]],
    );
}

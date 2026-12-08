//! A theta join whose build side outgrows the query pool spills under that
//! pool instead of exhausting it (#2374).
//!
//! GraphForge plans a comparison between two independently matched variables
//! as DataFusion's `NestedLoopJoinExec`. Its build (left) side is buffered by
//! the `NestedLoopJoinLoad` consumer, which the query pool gives no floor.
//! When that side does not fit, DataFusion 56 spills it and probes it a chunk
//! at a time, re-reading the probe side from its own spill for every chunk.
//! That fallback needs temp files, which GraphForge supplies only when spill is
//! enabled; with spill disabled the same query must refuse with a resource
//! error. Every query, including one a `LIMIT` ends while the join's
//! partitions still hold spill files, returns only after its spill files are
//! deleted.
//!
//! The build side is wide (a padded string per person) and the probe side is
//! narrow, so the build side passes the smallest allowed pool while the join
//! still compares only a few hundred thousand pairs.

use std::collections::BTreeSet;

use arrow::array::{Array, Int64Array, LargeStringArray, StringArray, StringViewArray};
use arrow::datatypes::DataType;
use graphforge_api::{
    ExecutionResourcePolicy, ExecutionResult, ExplainStage, GfError, GraphForge, GraphForgeOptions,
    ResourcePolicyMode, SpillPolicy,
};
use graphforge_exec::demand;
use tempfile::TempDir;

const MIB: u64 = 1024 * 1024;
/// The smallest query pool a policy accepts.
const TIGHT_POOL: u64 = 16 * MIB;
const LARGE_POOL: u64 = 512 * MIB;
/// Persons with ids `0..PERSONS`; their padded payloads total about 24 MiB,
/// half again the tight pool.
const PERSONS: i64 = 6_000;
/// Companies with ids `1..=COMPANIES`; company `c` matches persons `0..c`.
const COMPANIES: i64 = 40;
/// Nodes of each label without an `id`, whose comparisons are NULL.
const WITHOUT_ID: usize = 3;
const PAD_BYTES: usize = 4096;

type Row = (i64, i64, String);

fn pad() -> String {
    "x".repeat(PAD_BYTES)
}

fn payload(id: i64) -> String {
    format!("{id}{}", pad())
}

/// The theta join, with `person_filter` restricting the build side and
/// `company_filter` the probe side, and `tail` appended after `RETURN`.
fn theta_join(person_filter: &str, company_filter: &str, tail: &str) -> String {
    let pad = pad();
    format!(
        "MATCH (p:Person) {person_filter} \
         WITH p.id AS pid, toString(p.id) + '{pad}' AS payload \
         MATCH (c:Company) WHERE pid < c.id {company_filter} \
         RETURN pid, c.id AS cid, payload {tail}"
    )
}

fn join() -> String {
    theta_join("", "", "")
}

/// Every pair the join must return, computed without GraphForge.
fn expected() -> Vec<Row> {
    let mut rows: Vec<Row> = (1..=COMPANIES)
        .flat_map(|company| (0..company).map(move |person| (person, company, payload(person))))
        .collect();
    rows.sort();
    rows
}

fn create_project() -> TempDir {
    let project = TempDir::new().unwrap();
    let forge = GraphForge::new(project.path().to_str()).unwrap();
    forge
        .execute(&format!(
            "UNWIND range(0, {}) AS i CREATE (:Person {{id: i}})",
            PERSONS - 1
        ))
        .unwrap();
    forge
        .execute(&format!(
            "UNWIND range(1, {COMPANIES}) AS i CREATE (:Company {{id: i}})"
        ))
        .unwrap();
    forge
        .execute(&format!(
            "UNWIND range(1, {WITHOUT_ID}) AS i CREATE (:Person {{name: 'none'}}), (:Company {{name: 'none'}})"
        ))
        .unwrap();
    drop(forge);
    project
}

/// `project` under a `budget` byte query pool, spilling into `spill` when given
/// and never spilling otherwise.
fn open(project: &TempDir, spill: Option<&TempDir>, budget: u64) -> GraphForge {
    GraphForge::new_with_options(
        Some(project.path().to_str().unwrap()),
        GraphForgeOptions {
            resource: ExecutionResourcePolicy {
                mode: ResourcePolicyMode::Explicit,
                tokio_worker_threads: Some(2),
                target_partitions: Some(2),
                io_concurrency: Some(2),
                compute_threads: Some(2),
                batch_size: Some(256),
                memory_budget_bytes: Some(budget),
                spill: match spill {
                    Some(spill) => SpillPolicy {
                        enabled: true,
                        directory: Some(spill.path().to_path_buf()),
                        max_bytes: Some(1024 * MIB),
                    },
                    None => SpillPolicy {
                        enabled: false,
                        directory: None,
                        max_bytes: None,
                    },
                },
                ..ExecutionResourcePolicy::default()
            },
            ..GraphForgeOptions::default()
        },
    )
    .unwrap()
}

fn integers(column: &dyn Array) -> Vec<i64> {
    let values = column
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap_or_else(|| panic!("expected Int64, got {:?}", column.data_type()));
    assert_eq!(
        values.null_count(),
        0,
        "NULL comparison operands must not match"
    );
    values.values().to_vec()
}

fn strings(column: &dyn Array) -> Vec<String> {
    let collect = |values: &mut dyn Iterator<Item = Option<&str>>| {
        values
            .map(|value| value.expect("matched payloads are not NULL").to_owned())
            .collect()
    };
    match column.data_type() {
        DataType::Utf8 => collect(
            &mut column
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter(),
        ),
        DataType::Utf8View => collect(
            &mut column
                .as_any()
                .downcast_ref::<StringViewArray>()
                .unwrap()
                .iter(),
        ),
        DataType::LargeUtf8 => collect(
            &mut column
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .unwrap()
                .iter(),
        ),
        data_type => panic!("expected Arrow text, got {data_type:?}"),
    }
}

/// The rows of `result`, in the order returned.
fn rows(result: &ExecutionResult) -> Vec<Row> {
    let names: Vec<_> = result
        .schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(names, ["pid", "cid", "payload"]);
    result
        .batches
        .iter()
        .flat_map(|batch| {
            let persons = integers(batch.column(0));
            let companies = integers(batch.column(1));
            let payloads = strings(batch.column(2));
            persons
                .into_iter()
                .zip(companies)
                .zip(payloads)
                .map(|((person, company), payload)| (person, company, payload))
                .collect::<Vec<_>>()
        })
        .collect()
}

fn sorted(mut rows: Vec<Row>) -> Vec<Row> {
    rows.sort();
    rows
}

fn assert_plans_nested_loop_join(forge: &GraphForge, statement: &str) {
    let plan = forge
        .explain_stage(statement, ExplainStage::PhysicalPlan)
        .unwrap();
    assert!(plan.contains("NestedLoopJoinExec"), "{plan}");
}

fn spill_files(spill: &TempDir) -> usize {
    std::fs::read_dir(spill.path()).unwrap().count()
}

/// The rows `statement` returns, once its result is released and its spill
/// files with it.
fn run(forge: &GraphForge, spill: &TempDir, statement: &str) -> Vec<Row> {
    let rows = rows(&forge.execute(statement).unwrap());
    assert_eq!(
        spill_files(spill),
        0,
        "spill files remain after {statement}"
    );
    rows
}

#[test]
fn a_theta_join_larger_than_the_pool_spills_and_returns_the_large_pool_answer() {
    let project = create_project();
    let statement = join();
    let expected = expected();

    let roomy_spill = TempDir::new().unwrap();
    let roomy_forge = open(&project, Some(&roomy_spill), LARGE_POOL);
    assert_plans_nested_loop_join(&roomy_forge, &statement);
    let (roomy, roomy_evidence) = demand::capture(|| roomy_forge.execute(&statement));
    let roomy = sorted(rows(&roomy.unwrap()));
    assert_eq!(roomy, expected);
    assert!(
        roomy_evidence
            .nested_loop_joins
            .iter()
            .all(|join| join.spill_count == 0),
        "a large pool holds the build side: {roomy_evidence:#?}"
    );

    let spill = TempDir::new().unwrap();
    let forge = open(&project, Some(&spill), TIGHT_POOL);
    assert_plans_nested_loop_join(&forge, &statement);
    let (tight, evidence) = demand::capture(|| forge.execute(&statement));
    let tight = tight.expect("a nested-loop join that spills completes under its pool");
    assert!(
        tight.stats.peak_memory_bytes <= TIGHT_POOL,
        "peak {} bytes exceeds the {TIGHT_POOL} byte pool",
        tight.stats.peak_memory_bytes
    );
    assert_eq!(sorted(rows(&tight)), roomy);
    let [join] = evidence.nested_loop_joins.as_slice() else {
        panic!("expected one nested-loop join: {evidence:#?}");
    };
    assert!(
        join.spill_count > 0 && join.spilled_rows > 0 && join.spilled_bytes > 0,
        "the build side must spill: {evidence:#?}"
    );
    assert!(
        join.spilled_rows >= PERSONS as u64,
        "every build row reaches the spill file: {evidence:#?}"
    );
    drop(tight);
    assert_eq!(spill_files(&spill), 0, "the join leaves no spill files");
    assert_eq!(spill_files(&roomy_spill), 0);
}

#[test]
fn a_theta_join_larger_than_the_pool_refuses_with_a_resource_error_without_spill() {
    let project = create_project();
    let forge = open(&project, None, TIGHT_POOL);
    let statement = join();
    assert_plans_nested_loop_join(&forge, &statement);
    let error = forge
        .execute(&statement)
        .expect_err("without spill the build side cannot fit the pool");
    let GfError::Execution(message) = &error else {
        panic!("expected an execution resource error, got {error:?}");
    };
    // Which consumer the pool refuses first (the join's build side or an
    // exchange feeding it) depends on scheduling; either is the typed refusal.
    assert!(message.contains("Resources exhausted"), "{message}");
    // The refusal leaves the project usable and its pool released.
    let count = forge
        .execute("MATCH (c:Company) RETURN count(c) AS companies")
        .unwrap();
    assert_eq!(
        integers(count.batches[0].column(0)),
        [COMPANIES + WITHOUT_ID as i64]
    );
}

#[test]
fn a_spilling_theta_join_excludes_nulls_handles_empty_sides_and_pages_exactly() {
    let project = create_project();
    let spill = TempDir::new().unwrap();
    let forge = open(&project, Some(&spill), TIGHT_POOL);
    let expected = expected();

    // NULL operands: the persons and companies without an `id` exist and are
    // on each side of the join, yet no row carries them.
    let nulls = forge
        .execute(
            "MATCH (p:Person) WHERE p.id IS NULL WITH count(p) AS persons \
             MATCH (c:Company) WHERE c.id IS NULL RETURN persons, count(c) AS companies",
        )
        .unwrap();
    assert_eq!(integers(nulls.batches[0].column(0)), [WITHOUT_ID as i64]);
    assert_eq!(integers(nulls.batches[0].column(1)), [WITHOUT_ID as i64]);
    let all = sorted(run(&forge, &spill, &join()));
    assert_eq!(all, expected, "NULL comparison operands are excluded");

    // An empty probe side, then an empty build side.
    for statement in [
        theta_join("", &format!("AND c.id > {}", PERSONS + COMPANIES), ""),
        theta_join(&format!("WHERE p.id > {}", PERSONS + COMPANIES), "", ""),
    ] {
        assert_plans_nested_loop_join(&forge, &statement);
        assert_eq!(run(&forge, &spill, &statement), [], "{statement}");
    }

    // SKIP and LIMIT over the ordered join return exactly that slice.
    let page = theta_join("", "", "ORDER BY cid, pid SKIP 100 LIMIT 50");
    assert_plans_nested_loop_join(&forge, &page);
    let mut ordered = expected.clone();
    ordered.sort_by_key(|(person, company, _)| (*company, *person));
    assert_eq!(run(&forge, &spill, &page), ordered[100..150]);

    // LIMIT without an order returns that many distinct rows of the answer.
    let limited = theta_join("", "", "LIMIT 25");
    assert_plans_nested_loop_join(&forge, &limited);
    // The limit ends the query while partitions of the join still hold their
    // spill files; the query returns only once those files are deleted.
    let limited = run(&forge, &spill, &limited);
    assert_eq!(limited.len(), 25);
    let answer: BTreeSet<_> = expected.into_iter().collect();
    let distinct: BTreeSet<_> = limited.into_iter().collect();
    assert_eq!(distinct.len(), 25);
    assert!(distinct.is_subset(&answer));
}

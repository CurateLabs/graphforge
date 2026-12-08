//! Repeated executions in one session do not carry the memory they freed into
//! the next execution (#2389).
//!
//! glibc keeps memory freed into its per-thread arenas resident, so a process
//! that runs one query after another on a multi-threaded runtime holds, after
//! each, what that query freed on every thread, and adds to it with the next
//! query (other threads, other sizes, other offsets): on the SNB BI SF1
//! `BI16b` bindings the resident set between executions grew from 1.5 GiB to
//! 3.5 GiB over eight executions while the live heap stayed at 160 MiB. A heavy
//! operation therefore returns the heap's free pages to the operating system
//! when it ends (`graphforge_api`'s `heap_release`).
//!
//! The query is a grouped `count(DISTINCT ...)` over an unwound range, hash
//! repartitioned over two partitions (a policy every host admits), its size varied by execution as a
//! variant's bindings vary: each execution allocates and frees hundreds of
//! MiB of group and distinct-value tables on several runtime threads, so in
//! several arenas.
//!
//! The executions run in a child process (this test binary re-executed on the
//! one `child` test), so nothing the parent allocated is measured. After each
//! execution returns, the child reads its anonymous resident set, then asks the
//! allocator itself to return every free page it can (`malloc_trim`), and reads
//! it again. The difference is the free memory the execution left resident:
//! without the release it is tens of MiB per execution and the resident set
//! between executions grows with every execution; with it there is nothing left
//! to return.

#![cfg(all(target_os = "linux", target_env = "gnu"))]
#![allow(unsafe_code)]

use std::collections::HashMap;
use std::process::Command;

use arrow::array::Int64Array;
use graphforge_api::{
    ExecutionResourcePolicy, GraphForge, GraphForgeOptions, IrLiteral, ResourcePolicyMode,
};

const CHILD_ENV: &str = "GF_REPEATED_QUERY_CHILD";
const EXECUTIONS: i64 = 6;
/// Rows of the first execution; each later one unwinds [`ROWS_STEP`] more.
const ROWS: i64 = 2_000_000;
const ROWS_STEP: i64 = 300_000;
/// About four rows per group: many small distinct-value tables per partition.
const ROWS_PER_GROUP: i64 = 4;
const QUERY: &str = "UNWIND range(1, $rows) AS x \
     WITH x % $groups AS k, count(DISTINCT x) AS c \
     RETURN sum(c) AS n";
/// Free memory an execution may leave resident: pages the allocator can return
/// only once tasks the runtime drops after the call has returned free them.
/// Without the release, the first execution leaves 5 to 20 MiB here and each
/// later one 50 to 100 MiB.
const LEFT_RESIDENT_SLACK_BYTES: u64 = 16 * 1024 * 1024;

unsafe extern "C" {
    fn malloc_trim(pad: usize) -> std::ffi::c_int;
}

fn anonymous_resident_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/status")
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("RssAnon:"))
        .and_then(|rest| rest.split_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())
        .expect("RssAnon in /proc/self/status")
        * 1024
}

fn distinct_count(forge: &GraphForge, rows: i64) -> i64 {
    let params = HashMap::from([
        ("rows".to_owned(), IrLiteral::Int(rows)),
        ("groups".to_owned(), IrLiteral::Int(rows / ROWS_PER_GROUP)),
    ]);
    let result = forge.execute_with_params(QUERY, &params).unwrap();
    let values: Vec<i64> = result
        .batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("sum is Int64")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values.len(), 1, "{values:?}");
    values[0]
}

/// The child: run the query [`EXECUTIONS`] times and print one `RSS {json}`
/// line with, per execution, the anonymous resident set when the call returned
/// and after the allocator returned what it could. It does nothing outside a
/// child process.
#[test]
fn child() {
    if std::env::var_os(CHILD_ENV).is_none() {
        return;
    }
    let forge = GraphForge::new_with_options(
        None,
        GraphForgeOptions {
            resource: ExecutionResourcePolicy {
                mode: ResourcePolicyMode::Explicit,
                tokio_worker_threads: Some(2),
                target_partitions: Some(2),
                io_concurrency: Some(2),
                compute_threads: Some(2),
                memory_budget_bytes: Some(1024 * 1024 * 1024),
                ..ExecutionResourcePolicy::default()
            },
            ..GraphForgeOptions::default()
        },
    )
    .unwrap();
    let mut executions = Vec::new();
    for execution in 0..EXECUTIONS {
        let rows = ROWS + execution * ROWS_STEP;
        assert_eq!(distinct_count(&forge, rows), rows);
        let returned = anonymous_resident_bytes();
        // SAFETY: `malloc_trim` takes no pointer and has no precondition.
        unsafe {
            malloc_trim(0);
        }
        executions.push(serde_json::json!({
            "returned_bytes": returned,
            "trimmed_bytes": anonymous_resident_bytes(),
        }));
    }
    println!("RSS {}", serde_json::Value::Array(executions));
}

#[test]
fn repeated_executions_leave_no_freed_memory_resident() {
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, "1")
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "child failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let line = stdout
        .lines()
        .find_map(|line| line.split_once("RSS ").map(|(_, json)| json))
        .unwrap_or_else(|| panic!("child printed no RSS line:\n{stdout}"));
    let executions: Vec<serde_json::Value> = serde_json::from_str(line).unwrap();
    assert_eq!(executions.len(), usize::try_from(EXECUTIONS).unwrap());
    for (index, execution) in executions.iter().enumerate() {
        let returned = execution["returned_bytes"].as_u64().unwrap();
        let trimmed = execution["trimmed_bytes"].as_u64().unwrap();
        assert!(
            returned.saturating_sub(trimmed) <= LEFT_RESIDENT_SLACK_BYTES,
            "execution {index} left {} MiB of freed memory resident \
             ({} MiB when it returned, {} MiB once the allocator returned its free pages): {line}",
            returned.saturating_sub(trimmed) >> 20,
            returned >> 20,
            trimmed >> 20,
        );
    }
}

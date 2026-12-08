//! The final merge of one partition of a spilled sort leaves the session's
//! query pool to the rest of the query (#2394).
//!
//! A sort partition that spilled many runs merges them in passes. With
//! DataFusion's unbounded merge fan-in, a pass seats spill files, two read
//! buffers of the largest batch each, until the pool refuses one, so the first
//! partition to open its final pass takes all but the readers' floor of the
//! pool and keeps it until its output is read. A consumer that cannot spill,
//! such as a property scan, is then refused its batch, and the next partition
//! of the sort is left only that floor to merge in.
//!
//! Here partition 0 opens its final pass and keeps its first output batch, a
//! consumer that cannot spill then asks for a quarter of the pool, and only
//! then does partition 1 sort and merge its input.

use super::*;
use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::memory_pool::MemoryConsumer;
use datafusion::physical_expr::expressions::col;
use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr};
use datafusion::physical_plan::sorts::sort::SortExec;
use futures::StreamExt;
use graphforge_ir::RuntimeCatalog;
use std::path::PathBuf;
use tempfile::TempDir;

const MIB: usize = 1024 * 1024;
/// The session's query memory budget.
const POOL_BYTES: usize = 32 * MIB;
const PARTITIONS: usize = 2;
/// Rows per partition, in batches of [`BATCH_ROWS`]: about 45 MiB, many runs
/// of a sort that may buffer a quarter of the pool.
const ROWS: usize = 10_240;
const BATCH_ROWS: usize = 256;
/// Payload bytes per row, for batches of about 1.1 MiB. A pass then reserves
/// about 4.4 MiB for each spill file it reads.
const PAYLOAD_BYTES: usize = 4_400;
/// What the consumer that cannot spill asks for once partition 0 has opened
/// its final pass.
const SCAN_BYTES: usize = POOL_BYTES / 4;

fn session(spill: &TempDir) -> (ExecutionSession, TempDir) {
    let dir = TempDir::new().unwrap();
    let catalog = GraphCatalog::open(dir.path(), None, &RuntimeCatalog::new()).unwrap();
    let resources = SessionResourceConfig {
        target_partitions: PARTITIONS,
        batch_size: BATCH_ROWS,
        memory_budget_bytes: POOL_BYTES as u64,
        spill_enabled: true,
        spill_directory: Some(spill.path().to_path_buf()),
        ..SessionResourceConfig::default()
    };
    let session = ExecutionSession::build(
        catalog,
        None,
        PathBuf::new(),
        OntologyMode::Exploratory,
        None,
        OrdinalIdentityConfig::default(),
        &resources,
    )
    .unwrap();
    (session, dir)
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]))
}

/// The input of one partition: keys in a scrambled order, each row carrying a
/// payload that spells its key.
fn partition_input(partition: usize) -> Vec<RecordBatch> {
    let rows = ROWS as i64;
    (0..ROWS / BATCH_ROWS)
        .map(|batch| {
            let keys = (0..BATCH_ROWS)
                .map(|row| {
                    let ordinal = (batch * BATCH_ROWS + row) as i64;
                    // 7919 is prime and does not divide `ROWS`, so this visits
                    // every key in 0..ROWS exactly once.
                    (ordinal * 7_919 + partition as i64) % rows
                })
                .collect::<Vec<_>>();
            let payloads = keys
                .iter()
                .map(|key| format!("{key:0width$}", width = PAYLOAD_BYTES))
                .collect::<Vec<_>>();
            RecordBatch::try_new(
                schema(),
                vec![
                    Arc::new(Int64Array::from(keys)),
                    Arc::new(StringArray::from(payloads)),
                ],
            )
            .unwrap()
        })
        .collect()
}

fn keys(batch: &RecordBatch) -> &Int64Array {
    batch.column(0).as_any().downcast_ref().unwrap()
}

/// Asserts that `batches` are exactly the sorted input of one partition.
fn assert_sorted_partition(batches: &[RecordBatch]) {
    let sorted = batches
        .iter()
        .flat_map(|batch| keys(batch).values().to_vec())
        .collect::<Vec<_>>();
    assert_eq!(sorted, (0..ROWS as i64).collect::<Vec<_>>());
    for batch in batches {
        let payloads = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for (row, key) in keys(batch).values().iter().enumerate() {
            assert_eq!(payloads.value(row).parse::<i64>().unwrap(), *key);
        }
    }
}

async fn drain(mut stream: SendableRecordBatchStream, first: RecordBatch) -> Vec<RecordBatch> {
    let mut batches = vec![first];
    while let Some(batch) = stream.next().await {
        batches.push(batch.unwrap());
    }
    batches
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_final_merge_pass_leaves_the_pool_to_the_rest_of_the_query() {
    let spill = TempDir::new().unwrap();
    let (session, _graph) = session(&spill);
    let (task_ctx, release) = session.query_task_context().unwrap();
    assert_eq!(
        task_ctx.runtime_env().disk_manager.max_spill_merge_fan_in(),
        SPILL_MERGE_FAN_IN
    );
    let inputs = (0..PARTITIONS).map(partition_input).collect::<Vec<_>>();
    let source = MemorySourceConfig::try_new_exec(&inputs, schema(), None).unwrap();
    let ordering = LexOrdering::new(vec![PhysicalSortExpr::new_default(
        col("key", &schema()).unwrap(),
    )])
    .unwrap();
    let sort: Arc<dyn ExecutionPlan> =
        Arc::new(SortExec::new(ordering, source).with_preserve_partitioning(true));

    // Partition 0 sorts its input and opens its final pass, which holds its
    // selection until the partition's output has been read.
    let mut first_partition = sort.execute(0, Arc::clone(&task_ctx)).unwrap();
    let first_batch = first_partition.next().await.unwrap().unwrap();
    let pass_bytes = task_ctx.memory_pool().reserved();

    let scan = MemoryConsumer::new("PropertyScan").register(task_ctx.memory_pool());
    scan.try_grow(SCAN_BYTES).unwrap_or_else(|error| {
        panic!("a merge pass holding {pass_bytes} bytes refused the scan its batch: {error}")
    });

    // Partition 1 sorts and merges its input while both are held.
    let mut second_partition = sort.execute(1, Arc::clone(&task_ctx)).unwrap();
    let second_batch = second_partition
        .next()
        .await
        .unwrap()
        .unwrap_or_else(|error| panic!("partition 1 failed within the pool: {error}"));
    drop(scan);

    assert_sorted_partition(&drain(first_partition, first_batch).await);
    assert_sorted_partition(&drain(second_partition, second_batch).await);

    let spills = sort.metrics().unwrap().spill_count().unwrap_or_default();
    assert!(
        spills > 4 * PARTITIONS,
        "every partition merges several spilled runs: {spills} spills"
    );
    assert_eq!(task_ctx.memory_pool().reserved(), 0);
    // Every spill file, intermediate passes' included, is deleted once the
    // plan and its context are gone.
    drop(sort);
    drop(task_ctx);
    release.expect("the session spills").released().await;
    assert_eq!(
        spill_files_under(spill.path()),
        Vec::<std::path::PathBuf>::new()
    );
}

/// The regular files under `dir`, at any depth. The session's own working
/// directory lives as long as the session and is not a spill file.
fn spill_files_under(dir: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

//! The store a late-attached column is retained in, and the operator that
//! resolves its references (#2388).

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, Int32Array, Int64Array, ListArray, UInt64Array};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::error::DataFusionError;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryPool};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use futures::TryStreamExt;

use super::{ATTACH_BATCH_BYTES, LateAttachExec, WideValueStore, encode_reference};

/// A `List<Int64>` of `rows` rows, row `r` holding `width` copies of `r`.
fn wide_lists(rows: usize, width: usize) -> ArrayRef {
    let values: Vec<i64> = (0..rows)
        .flat_map(|row| std::iter::repeat_n(row as i64, width))
        .collect();
    Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int64, false)),
        OffsetBuffer::from_lengths(std::iter::repeat_n(width, rows)),
        Arc::new(Int64Array::from(values)),
        None,
    ))
}

#[test]
fn a_retained_column_is_charged_once_and_refused_beyond_the_pool() {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
    let store = WideValueStore::default();
    // Two rows of 20,000 values: about 320 KB.
    let fits = wide_lists(2, 20_000);
    let first = store.retain(&fits, &pool).expect("fits the pool");
    let charged = pool.reserved();
    assert!(charged >= 320_000, "charged {charged}");
    // Every batch an expansion emits from one input batch shares its entry and
    // its charge.
    assert_eq!(store.retain(&fits, &pool).unwrap(), first);
    assert_eq!(pool.reserved(), charged);
    // Two rows of 100,000 values do not fit what is left of 1 MiB.
    let refused = store.retain(&wide_lists(2, 100_000), &pool);
    assert!(
        matches!(refused, Err(DataFusionError::ResourcesExhausted(_))),
        "{refused:?}"
    );
    assert_eq!(pool.reserved(), charged, "a refused column stays uncharged");
    drop(store);
    assert_eq!(pool.reserved(), 0, "the store releases its charge");
}

#[tokio::test]
async fn attached_batches_are_bounded_and_resolve_every_reference() {
    let session = SessionContext::new();
    let context = session.task_ctx();
    let store = Arc::new(WideValueStore::default());
    // Three rows of 1 MiB each (131,072 eight-byte values).
    let lists = wide_lists(3, 131_072);
    let batch = store.retain(&lists, context.memory_pool()).unwrap();
    let rows: Vec<Option<u32>> = (0..40)
        .map(|index| (index % 7 != 3).then_some(index % 3))
        .collect();
    let references: UInt64Array = rows
        .iter()
        .map(|row| row.map(|row| encode_reference(batch, row)))
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("seq", DataType::Int32, false),
        Field::new("wide", DataType::UInt64, true),
    ]));
    let input = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from_iter_values(0..40)),
            Arc::new(references),
        ],
    )
    .unwrap();
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![input]], schema, None).unwrap();
    let field = Arc::new(Field::new("wide", lists.data_type().clone(), true));
    let attach = LateAttachExec::try_new(source, 1, field, Arc::clone(&store)).unwrap();
    let before = context.memory_pool().reserved();
    let batches: Vec<RecordBatch> = attach
        .execute(0, Arc::clone(&context))
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(batches.len() > 1, "40 MiB of values came out in one batch");
    let mut seq = 0;
    for out in &batches {
        let wide = out.column(1);
        assert!(
            wide.get_array_memory_size() <= ATTACH_BATCH_BYTES + (1 << 20),
            "an attached batch holds {} bytes",
            wide.get_array_memory_size()
        );
        let wide = wide.as_any().downcast_ref::<ListArray>().unwrap();
        let order = out.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
        for index in 0..out.num_rows() {
            assert_eq!(order.value(index), seq, "rows keep their order");
            match rows[seq as usize] {
                None => assert!(wide.is_null(index), "a null reference resolves to null"),
                Some(row) => {
                    let value = wide.value(index);
                    let value = value.as_any().downcast_ref::<Int64Array>().unwrap();
                    assert_eq!(value.len(), 131_072);
                    assert!(value.values().iter().all(|v| *v == i64::from(row)));
                }
            }
            seq += 1;
        }
    }
    assert_eq!(seq, 40);
    assert_eq!(
        context.memory_pool().reserved(),
        before,
        "the attached values are released once handed on"
    );
}

/// One large list among many empty ones: the attached batches are sized by
/// each referenced row, not by the column's average row.
#[tokio::test]
async fn a_large_row_among_small_ones_still_bounds_each_attached_batch() {
    let session = SessionContext::new();
    let context = session.task_ctx();
    let store = Arc::new(WideValueStore::default());
    // Row 0 holds 1 MiB (131,072 values); rows 1..1024 are empty, so the
    // column's average row is about 1 KiB.
    let rows = 1024;
    let mut lengths = vec![0_usize; rows];
    lengths[0] = 131_072;
    let lists: ArrayRef = Arc::new(ListArray::new(
        Arc::new(Field::new_list_field(DataType::Int64, false)),
        OffsetBuffer::from_lengths(lengths),
        Arc::new(Int64Array::from(vec![7_i64; 131_072])),
        None,
    ));
    let batch = store.retain(&lists, context.memory_pool()).unwrap();
    // Every path repeats the one large row: 64 MiB of values in all.
    let references = UInt64Array::from_iter_values((0..64).map(|_| encode_reference(batch, 0)));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "wide",
        DataType::UInt64,
        true,
    )]));
    let input = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(references)]).unwrap();
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![input]], schema, None).unwrap();
    let field = Arc::new(Field::new("wide", lists.data_type().clone(), true));
    let attach = LateAttachExec::try_new(source, 0, field, store).unwrap();
    let batches: Vec<RecordBatch> = attach
        .execute(0, context)
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 64);
    for out in &batches {
        let bytes = out.column(0).get_array_memory_size();
        assert!(
            bytes <= ATTACH_BATCH_BYTES + (1 << 20),
            "an attached batch holds {bytes} bytes"
        );
    }
}

/// The copy is charged before it is made: a pool that cannot hold one
/// attached batch refuses it with a resource error.
#[tokio::test]
async fn an_attached_batch_the_pool_cannot_hold_is_refused() {
    use datafusion::execution::runtime_env::RuntimeEnvBuilder;
    let store = Arc::new(WideValueStore::default());
    let lists = wide_lists(1, 131_072);
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(GreedyMemoryPool::new(3 << 20)))
        .build_arc()
        .unwrap();
    let context = Arc::new(datafusion::execution::TaskContext::default().with_runtime(runtime));
    let batch = store.retain(&lists, context.memory_pool()).unwrap();
    // Three copies of a 1 MiB row need 3 MiB beside the 1 MiB retained.
    let references = UInt64Array::from_iter_values((0..3).map(|_| encode_reference(batch, 0)));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "wide",
        DataType::UInt64,
        true,
    )]));
    let input = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(references)]).unwrap();
    let source: Arc<dyn ExecutionPlan> =
        MemorySourceConfig::try_new_exec(&[vec![input]], schema, None).unwrap();
    let field = Arc::new(Field::new("wide", lists.data_type().clone(), true));
    let attach = LateAttachExec::try_new(source, 0, field, store).unwrap();
    let result: Result<Vec<RecordBatch>, _> =
        attach.execute(0, context).unwrap().try_collect().await;
    assert!(
        matches!(result, Err(DataFusionError::ResourcesExhausted(_))),
        "{result:?}"
    );
}

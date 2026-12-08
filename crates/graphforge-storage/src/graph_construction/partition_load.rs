//! Worker-local partition loads with coordinator-owned publication (#1456,
//! work item 1).
//!
//! Every parallelism attempt on the construction path (#1429, #1448) died on
//! the same shape: `&mut GraphConstructionEvidence` threaded through every
//! stage, and a whole-struct clone / mutate / write-back across an fsync in
//! `finish_optional`. Concurrent lanes lose updates even under a mutex.
//!
//! This module separates the two halves that were conflated:
//!
//! * **Workers return their own results and local counters.** A load never
//!   sees the shared evidence. It returns the sorted partition plus a
//!   [`PartitionLoadCounters`], whose merge into the evidence is explicit
//!   and total ([`PartitionLoadCounters::merge_into`]): plain sums add,
//!   per-partition maxima take `max`.
//! * **One coordinator owns the checkpoint, the allocation ledger and
//!   publication.** [`consume_in_partition_order_weighted`] runs the loads on a bounded
//!   pool and hands each result to the calling thread in canonical partition
//!   index order, so scheduling cannot change output. The ordered critical
//!   section is the coordinator's consume step; decoding, sorting and the bulk
//!   read happen outside it. No worker touches the allocation ledger, so the
//!   exact coexistence peak stays what it was.
//!
//! Two figures that are not the same figure:
//!
//! * The **observed** allocation peak is evidence. It is exact and depends on
//!   interleaving, which is why the ledger append stays ordered on the
//!   coordinator (two workers each installing and removing 100 bytes peak at
//!   100 or 200 depending on overlap; per-worker maxima are 100 and 100 either
//!   way and cannot reconstruct which).
//! * A **reservation bound** is what an admission gate needs. It is
//!   order-independent by construction. For materialized partitions it is
//!   [`materialized_records_bound`]: `min(workers, partitions)` times the
//!   largest partition, which the scheduler's window guarantees is never
//!   exceeded.
//!
//! Cancellation needs no `Send` bound on the caller's `FnMut() -> bool`: the
//! callback stays on the coordinator, which polls it in the consume step and
//! while it waits for the next partition, and the pool observes a stop flag.
//! Workers poll the flag between records so an abandoned load exits promptly.

use super::{
    GraphConstructionEvidence, account_cache_release, account_sequential_read, reject_cancelled,
    storage,
};
use graphforge_core::GfError;
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

/// Concurrent partition jobs per fixed-width family finish: one partition
/// loading and sorting while the coordinator writes the previous one.
///
/// This is a scheduling decision, not a recorded format parameter: the
/// durable partition count and splitters are unchanged by it, and the
/// schedule-independence tests hold the evidence and output bytes equal
/// across worker counts. With an instance admission, a finish leases one
/// worker per partition up to the admission's limit instead, and the window's
/// weight bound, not the worker count, bounds the materialized partitions; see
/// [`consume_in_partition_order_weighted`].
pub(super) const PARTITION_LOAD_WORKERS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// How often a load polls the stop flag, in records.
const STOP_POLL_RECORDS: usize = 4096;

/// How often the coordinator polls the caller's cancellation while it waits
/// for a partition to be delivered (#1581, measured against the candidates in
/// #1508 F15: a cancel 50 ms into a 500 ms head load must not return 450 ms
/// late).
const CANCEL_POLL: Duration = Duration::from_millis(1);

/// Evidence a worker accumulates while loading one partition, kept apart from
/// the shared [`GraphConstructionEvidence`] until the coordinator merges it.
///
/// Every field here is either a plain sum or a per-partition maximum, so the
/// merge is commutative: the same set of loads produces the same evidence in
/// every consume order. The allocation ledger is deliberately absent; a load
/// installs nothing. An external load (#1585) writes run temporaries, which
/// are transient scratch like unsealed spill temporaries: they are counted
/// here and in the evidence, and unlinked before the partition is released,
/// but never installed in the ledger.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct PartitionLoadCounters {
    /// Spill length on disk, credited to `merge_read_blocks` as whole blocks.
    pub(super) spill_bytes: u64,
    /// Records decoded from the spill; also this partition's size for the
    /// `peak_partition_records` maximum.
    pub(super) records: u64,
    /// Payload bytes actually read from the descriptor.
    pub(super) read_bytes: u64,
    /// Non-empty read submissions actually completed.
    pub(super) read_operations: u64,
    /// Page-cache release boundaries observed while reading.
    pub(super) cache_release: graphforge_filesystem::FileCacheReleaseEvidence,
    /// Sorted runs an external load wrote (#1585); zero for a resident load.
    pub(super) external_runs: u64,
    /// Bytes written to those runs; the merge reads each byte once.
    pub(super) external_run_bytes: u64,
    /// Records in the largest run: what an external load held in memory.
    pub(super) external_peak_run_records: u64,
}

impl PartitionLoadCounters {
    /// Fold this load into the shared evidence. Total: every counter a load
    /// accumulates lands here, and nothing else is touched.
    ///
    /// Fields written: `merge_read_blocks`, `merge_read_records`,
    /// `merge_read_bytes`, `merge_read_operations`, `cache_release_operations`,
    /// `cache_release_unsupported_operations`, `cache_released_bytes`,
    /// `peak_cache_release_window_bytes` (max), `peak_partition_records`
    /// (max), and for an external load (#1585) `external_partitions`,
    /// `external_runs` and `external_run_bytes`. The test
    /// `merge_is_total_and_touches_nothing_else` pins that list.
    ///
    /// `peak_partition_records` is the records materialized at once: the whole
    /// partition for a resident load, the largest run for an external one.
    pub(super) fn merge_into(
        self,
        evidence: &mut GraphConstructionEvidence,
    ) -> Result<(), GfError> {
        account_sequential_read(self.spill_bytes, evidence)?;
        evidence.merge_read_records = evidence
            .merge_read_records
            .checked_add(self.records)
            .ok_or_else(|| storage("merge read record count overflows"))?;
        if (self.read_bytes == 0) != (self.read_operations == 0) {
            return Err(storage("fixed-run read bytes and submissions disagree"));
        }
        evidence.merge_read_bytes = evidence
            .merge_read_bytes
            .checked_add(self.read_bytes)
            .ok_or_else(|| storage("merge read byte count overflows"))?;
        evidence.merge_read_operations = evidence
            .merge_read_operations
            .checked_add(self.read_operations)
            .ok_or_else(|| storage("merge read operation count overflows"))?;
        account_cache_release(self.cache_release, evidence)?;
        let materialized = if self.external_runs == 0 {
            self.records
        } else {
            evidence.external_partitions = evidence
                .external_partitions
                .checked_add(1)
                .ok_or_else(|| storage("external partition count overflows"))?;
            evidence.external_runs = evidence
                .external_runs
                .checked_add(self.external_runs)
                .ok_or_else(|| storage("external run count overflows"))?;
            evidence.external_run_bytes = evidence
                .external_run_bytes
                .checked_add(self.external_run_bytes)
                .ok_or_else(|| storage("external run byte count overflows"))?;
            self.external_peak_run_records
        };
        evidence.peak_partition_records = evidence.peak_partition_records.max(materialized);
        Ok(())
    }
}

/// Reservation bound on simultaneously materialized fixed-width records under
/// [`consume_in_partition_order`]: never more than `min(workers, partitions)`
/// partitions exist at once, and none is larger than the largest.
///
/// This is the order-independent figure an admission gate may reserve
/// against. It is a bound, not an observation: the observed maximum is at
/// most this in every schedule, and equal to it only when the largest
/// partitions happen to coincide. `None` on overflow.
///
/// Test-only for now: no production budget governs materialized partition
/// records (`max_run_records` bounds staged runs, not partitions), so there
/// is no admission gate to hand this to yet. It is defined here, next to the
/// window that guarantees it, so the gate that arrives computes this figure
/// rather than a smaller one.
#[cfg(test)]
pub(super) fn materialized_records_bound(
    workers: NonZeroUsize,
    partitions: usize,
    peak_partition_records: u64,
) -> Option<u64> {
    let slots = u64::try_from(workers.get().min(partitions)).ok()?;
    slots.checked_mul(peak_partition_records)
}

struct State<T> {
    /// Next partition index to hand to a worker. Dispatch is in index order.
    next: usize,
    /// Partitions the coordinator has consumed and dropped.
    released: usize,
    /// Loaded partitions awaiting the coordinator, keyed by index.
    ready: BTreeMap<usize, Result<T, GfError>>,
    /// Workers that have not exited. The coordinator refuses to wait on a
    /// partition no worker can deliver.
    live_workers: usize,
    /// Summed weight of partitions dispatched and not yet released (#1448).
    window_weight: u64,
}

struct Shared<T> {
    state: Mutex<State<T>>,
    changed: Condvar,
    /// Set once by the coordinator when it stops consuming, for any reason.
    stop: AtomicBool,
}

impl<T> Shared<T> {
    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn wait<'a>(&'a self, guard: MutexGuard<'a, State<T>>) -> MutexGuard<'a, State<T>> {
        self.changed
            .wait(guard)
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Bounded wait, so the coordinator can poll the caller's cancellation
    /// between naps instead of sleeping until some worker happens to deliver.
    fn wait_bounded<'a>(&'a self, guard: MutexGuard<'a, State<T>>) -> MutexGuard<'a, State<T>> {
        let (guard, _) = self
            .changed
            .wait_timeout(guard, CANCEL_POLL)
            .unwrap_or_else(PoisonError::into_inner);
        guard
    }

    /// Release dispatch capacity only after a successful coordinator consume.
    fn release_consumed(&self, consumed: Result<(), GfError>, weight: u64) -> Result<(), GfError> {
        consumed?;
        let mut state = self.lock();
        state.released += 1;
        state.window_weight = state.window_weight.saturating_sub(weight);
        drop(state);
        self.changed.notify_all();
        Ok(())
    }
}

/// Stops the pool however the coordinator leaves it, including by unwinding
/// out of `consume`. Without it a panicking `consume` never sets `stop`, the
/// workers wait for window capacity forever, and the scope never joins
/// (#1564).
///
/// `stop` is published under the pool mutex. A worker reads `stop` under that
/// mutex and then waits on `changed`, which releases it atomically, so a stop
/// set without the mutex could land between the worker's read and its wait:
/// the notification would find no waiter and the worker would sleep forever
/// (#2383). The coordinator holds no pool guard when this drops.
struct StopOnExit<'a, T>(&'a Shared<T>);

impl<T> Drop for StopOnExit<'_, T> {
    fn drop(&mut self) {
        let state = self.0.lock();
        self.0.stop.store(true, Ordering::Release);
        drop(state);
        self.0.changed.notify_all();
    }
}

/// Decrements the live-worker count however the worker exits.
struct LiveWorker<'a, T>(&'a Shared<T>);

impl<T> Drop for LiveWorker<'_, T> {
    fn drop(&mut self) {
        let mut state = self.0.lock();
        state.live_workers -= 1;
        drop(state);
        self.0.changed.notify_all();
    }
}

fn worker<T, L>(
    shared: &Shared<T>,
    partitions: usize,
    window: usize,
    weights: &[u64],
    weight_budget: u64,
    load: &L,
) where
    L: Fn(usize, &AtomicBool) -> Result<T, GfError>,
{
    let _live = LiveWorker(shared);
    loop {
        let index = {
            let mut state = shared.lock();
            loop {
                if shared.stop.load(Ordering::Acquire) || state.next >= partitions {
                    return;
                }
                // Backpressure: running loads plus loaded-but-unconsumed
                // results plus the partition being consumed never exceed the
                // window. A slow first partition therefore holds the pool at
                // `window` materialized partitions, not `partitions - 1`
                // (#1448 measured exactly that defect).
                // Weight backpressure (#1448): past the first partition in
                // the window, a dispatch must also keep the window's summed
                // weight within the budget, so many small partitions may load
                // at once but large ones are held to what the budget allows.
                let weight = weights.get(state.next).copied().unwrap_or(0);
                let fits = state.next == state.released
                    || state.window_weight.saturating_add(weight) <= weight_budget;
                if state.next < state.released + window && fits {
                    break;
                }
                state = shared.wait(state);
            }
            let index = state.next;
            state.next += 1;
            state.window_weight = state
                .window_weight
                .saturating_add(weights.get(index).copied().unwrap_or(0));
            index
        };
        // A panicking load is this partition's error. Unwinding instead would
        // leave `index` undelivered while the other workers stay live, and the
        // coordinator would wait for it forever (#1564).
        let result = catch_unwind(AssertUnwindSafe(|| load(index, &shared.stop)))
            .unwrap_or_else(|_| Err(storage("partition load panicked")));
        let mut state = shared.lock();
        state.ready.insert(index, result);
        drop(state);
        shared.changed.notify_all();
    }
}

/// Load `partitions` on `workers` threads and consume every result on the
/// calling thread in partition index order.
///
/// `load(index, stop)` runs on a worker; it may poll `stop` and abandon the
/// load once it is set. `consume(index, value)` runs on the calling thread and
/// may therefore borrow non-`Send` state: the shared evidence, the output
/// writer and the caller's cancellation callback. `value` is dropped when
/// `consume` returns and only then is its slot released to the pool.
///
/// Bound: at any instant at most `workers` partitions are materialized,
/// counting loads in flight, loaded results not yet consumed, and the one
/// being consumed. This is the `threads` bound #1448's reorder buffer claimed
/// and did not deliver.
///
/// The first error, in partition order for loads or immediately for
/// `consume`, stops dispatch, sets `stop`, and is returned after every worker
/// has exited. A load that fails after an earlier partition already failed is
/// never observed. A panicking load is that partition's error; a panicking
/// `consume` stops the pool and resumes on the caller once every worker has
/// exited.
///
/// `cancelled` is the caller's cancellation callback. Like `consume` it stays
/// on the calling thread and needs no `Send`: the coordinator polls it every
/// [`CANCEL_POLL`] while it waits for the next partition, so a cancel that
/// lands during the head load is not held hostage by that load (#1581). On
/// cancel the pool sets `stop` and returns the `construction cancelled` error
/// after every worker has exited, exactly like any other stop.
#[cfg(test)]
pub(super) fn consume_in_partition_order<T, L, C, K>(
    partitions: usize,
    workers: NonZeroUsize,
    load: L,
    cancelled: K,
    consume: C,
) -> Result<(), GfError>
where
    T: Send,
    L: Fn(usize, &AtomicBool) -> Result<T, GfError> + Sync,
    C: FnMut(usize, T) -> Result<(), GfError>,
    K: FnMut() -> bool,
{
    consume_in_partition_order_weighted(partitions, workers, &[], 0, load, cancelled, consume)
}

/// Load `partitions` on `workers` threads and consume every result on the
/// calling thread in partition index order, with a second, weight bound on
/// the window (#1448). The count-only window's contract, documented on
/// `consume_in_partition_order`, holds unchanged.
///
/// `weights[index]` is partition `index`'s materialization weight, in the
/// same unit as `weight_budget`. Besides the `workers` count, a partition is
/// dispatched only while the summed weight of every dispatched, unreleased
/// partition, itself included, stays within `weight_budget`; the first
/// partition of an empty window is always dispatched. With `workers` above
/// two and a budget of two partition budgets, the materialized peak is the
/// same as two workers' whenever partitions are budget-sized, and small
/// partitions still load concurrently. Missing weights count as zero.
pub(super) fn consume_in_partition_order_weighted<T, L, C, K>(
    partitions: usize,
    workers: NonZeroUsize,
    weights: &[u64],
    weight_budget: u64,
    load: L,
    mut cancelled: K,
    mut consume: C,
) -> Result<(), GfError>
where
    T: Send,
    L: Fn(usize, &AtomicBool) -> Result<T, GfError> + Sync,
    C: FnMut(usize, T) -> Result<(), GfError>,
    K: FnMut() -> bool,
{
    if partitions == 0 {
        return Ok(());
    }
    let window = workers.get();
    let shared = Shared {
        state: Mutex::new(State {
            next: 0,
            released: 0,
            ready: BTreeMap::new(),
            live_workers: window,
            window_weight: 0,
        }),
        changed: Condvar::new(),
        stop: AtomicBool::new(false),
    };
    #[cfg(any(test, feature = "test-support"))]
    let digest_context = graphforge_core::hash_observation::operation::Context::capture();
    let lifecycle_context = crate::lifecycle_io::CaptureContext::current();
    std::thread::scope(|scope| {
        for _ in 0..window {
            scope.spawn(|| {
                #[cfg(any(test, feature = "test-support"))]
                let _digest_guard = digest_context.attach();
                let _lifecycle_capture = lifecycle_context.attach();
                worker(&shared, partitions, window, weights, weight_budget, &load);
            });
        }
        let _stop = StopOnExit(&shared);
        (|| -> Result<(), GfError> {
            for index in 0..partitions {
                let loaded = {
                    let mut state = shared.lock();
                    // Charged only when the coordinator actually blocks: the
                    // time consumption waits on loading (#1448).
                    let _waiting = (!state.ready.contains_key(&index)).then(|| {
                        crate::concurrency_attribution::RegionScope::named("partition_load_wait")
                    });
                    loop {
                        if let Some(loaded) = state.ready.remove(&index) {
                            break loaded;
                        }
                        if state.live_workers == 0 {
                            return Err(storage(
                                "partition loaders exited before every partition was delivered",
                            ));
                        }
                        // A ready result and a worker failure are the stronger
                        // claims, in partition order; past them, notice a
                        // cancel now rather than when the load being waited
                        // on finally finishes (#1581). Setting `stop` makes
                        // the workers abandon their loads, and the scope's
                        // join makes the return joined, as for any error.
                        if let Err(cancelled) = reject_cancelled(&mut cancelled) {
                            shared.stop.store(true, Ordering::Release);
                            shared.changed.notify_all();
                            return Err(cancelled);
                        }
                        state = shared.wait_bounded(state);
                    }
                };
                shared.release_consumed(
                    consume(index, loaded?),
                    weights.get(index).copied().unwrap_or(0),
                )?;
            }
            Ok(())
        })()
    })
}

/// Poll the stop flag once every [`STOP_POLL_RECORDS`] records of a load.
pub(super) fn abandon_if_stopped(records: usize, stop: &AtomicBool) -> Result<(), GfError> {
    if records.is_multiple_of(STOP_POLL_RECORDS) && stop.load(Ordering::Acquire) {
        return Err(storage("partition load abandoned after coordinator stop"));
    }
    Ok(())
}

#[cfg(test)]
mod tests;

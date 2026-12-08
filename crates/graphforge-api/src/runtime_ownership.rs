//! Runtime lifetime, synchronous execution, and query admission.

use super::{GfError, GraphForge, GraphWorkspace, NormalizedResourcePolicy, resource_policy};
use std::sync::Arc;

impl GraphForge {
    /// Normalized execution resource policy for this instance (#337).
    #[must_use]
    pub fn resource_policy(&self) -> &NormalizedResourcePolicy {
        &self.resource_policy
    }

    /// Safe aggregate diagnostics for the instance resource policy (#337).
    #[must_use]
    pub fn resource_diagnostics(&self) -> resource_policy::ResourcePolicyDiagnostics {
        resource_policy::ResourcePolicyDiagnostics {
            mode: self.resource_policy.mode,
            tokio_worker_threads: self.resource_policy.tokio_worker_threads,
            target_partitions: self.resource_policy.target_partitions,
            batch_size: self.resource_policy.batch_size,
            memory_budget_bytes: self.resource_policy.memory_budget_bytes,
            memory_budget_source: self.resource_policy.memory_budget_source,
            spill_enabled: self.resource_policy.spill_enabled,
            io_concurrency: self.resource_policy.io_concurrency,
            compute_threads: self.resource_policy.compute_threads,
            max_concurrent_heavy_queries: self.resource_policy.max_concurrent_heavy_queries,
            heavy_query_available: self.heavy_query_admission.available_permits(),
            construction_cpu_reserve: self.resource_policy.construction_cpu_reserve,
            construction_cpu_limit: self.construction_cpu_admission.limit(),
            construction_cpu_in_use: self.construction_cpu_admission.in_use(),
            construction_cpu_peak: self.construction_cpu_admission.peak(),
            observed_logical_cpus: self.resource_policy.observed_logical_cpus,
            retained_inventory_metadata_bytes: self
                .property_inventory_for_session()
                .retained_metadata_bytes(),
            retained_topology_bytes: self
                .adjacency_provider_for_session()
                .retained_topology_bytes(),
        }
    }

    /// Session resources for one query. Spill follows the policy (#1595):
    /// disabled means no disk at all; a configured directory is used as given;
    /// otherwise a durable project spills into its scratch directory and an
    /// in-memory instance into the scratch of its private temporary project
    /// (#1985), each capped per query.
    ///
    /// # Errors
    /// Returns the error from acquiring the project scratch directory.
    pub(super) fn session_resource_config(
        &self,
    ) -> Result<graphforge_exec::SessionResourceConfig, GfError> {
        let policy = &self.resource_policy;
        let (spill_enabled, spill_directory, spill_max_bytes) = if !policy.spill_enabled {
            (false, None, None)
        } else if let Some(directory) = &policy.spill_directory {
            (true, Some(directory.clone()), policy.spill_max_bytes)
        } else if let Some(scratch) = self.query_spill_directory()? {
            (
                true,
                Some(scratch),
                Some(
                    policy
                        .spill_max_bytes
                        .unwrap_or(graphforge_storage::query_spill::DEFAULT_QUERY_SPILL_MAX_BYTES),
                ),
            )
        } else {
            (false, None, None)
        };
        Ok(graphforge_exec::SessionResourceConfig {
            target_partitions: policy.target_partitions,
            batch_size: policy.batch_size,
            memory_budget_bytes: policy.memory_budget_bytes,
            spill_enabled,
            spill_directory,
            spill_max_bytes,
            io_concurrency: policy.io_concurrency,
        })
    }

    /// Session resources for a plan that is rendered, never executed
    /// (EXPLAIN): the same knobs with no spill, so planning never acquires
    /// scratch it cannot use.
    pub(super) fn planning_resource_config(&self) -> graphforge_exec::SessionResourceConfig {
        let policy = &self.resource_policy;
        graphforge_exec::SessionResourceConfig {
            target_partitions: policy.target_partitions,
            batch_size: policy.batch_size,
            memory_budget_bytes: policy.memory_budget_bytes,
            spill_enabled: false,
            spill_directory: None,
            spill_max_bytes: None,
            io_concurrency: policy.io_concurrency,
        }
    }

    /// The project scratch directory for query spill, acquired on first use.
    /// `None` for a path-backed facade that is not a durable project; read-only
    /// views of one (checkpoints, inspection) spill like any query.
    fn query_spill_directory(&self) -> Result<Option<std::path::PathBuf>, GfError> {
        // An in-memory instance is an ephemeral project in a private temporary
        // directory that its drop removes with everything under it, so its
        // scratch lives there like a durable project's lives in its own
        // directory, under the same cap and the same reclaim (#1985).
        let project = match (&self.path, &self.tempdir) {
            (Some(project), _) => {
                if self.lifecycle_mode
                    != graphforge_storage::filesystem_admission::ProjectLifecycleMode::Durable
                {
                    return Ok(None);
                }
                project.as_path()
            }
            (None, Some(tempdir)) => tempdir.path(),
            (None, None) => return Ok(None),
        };
        let mut slot = self
            .query_spill
            .lock()
            .map_err(|_| GfError::Storage("query spill directory lock poisoned".into()))?;
        if slot.is_none() {
            *slot = Some(graphforge_storage::query_spill::QuerySpillDirectory::acquire(project)?);
        }
        Ok(slot.as_ref().map(|scratch| scratch.path().to_path_buf()))
    }

    pub(super) fn admit_heavy_query(
        &self,
    ) -> Result<resource_policy::HeavyQueryPermit<'_>, GfError> {
        self.graph_visibility.health.check()?;
        self.heavy_query_admission.try_acquire()
    }

    pub(super) fn admit_heavy_query_owned(
        &self,
    ) -> Result<tokio::sync::OwnedSemaphorePermit, GfError> {
        self.graph_visibility.health.check()?;
        self.heavy_query_admission.try_acquire_owned()
    }

    /// Drive a future on the instance's runtime from a synchronous caller.
    ///
    /// `Handle::block_on` panics if the calling thread is already inside a Tokio
    /// runtime (e.g. an async test/harness like the cucumber BDD runner), so in
    /// that case run on a scoped thread — outside any ambient runtime — that
    /// blocks on our (multi-thread) runtime's handle instead.
    pub(super) fn block_on<T, F>(&self, fut: F) -> Result<T, GfError>
    where
        T: Send,
        F: std::future::Future<Output = Result<T, GfError>> + Send,
    {
        let handle = self.runtime.handle().clone();
        if tokio::runtime::Handle::try_current().is_ok() {
            let capture_session = graphforge_exec::demand::bound_capture_session();
            let digest_context = graphforge_core::hash_observation::OperationContext::capture();
            let lifecycle_context = graphforge_storage::lifecycle_io::CaptureContext::current();
            std::thread::scope(|s| {
                s.spawn(|| {
                    let _digest_guard = digest_context.attach();
                    let _lifecycle_capture = lifecycle_context.attach();
                    graphforge_exec::demand::set_bound_capture_session(capture_session);
                    handle.block_on(fut)
                })
                .join()
                .map_err(|_| GfError::Execution("execution thread panicked".into()))?
            })
        } else {
            handle.block_on(fut)
        }
    }
}

/// A long-lived multi-thread Tokio runtime that shuts down **without blocking**
/// on drop.
///
/// `GraphForge` owns this for its lifetime so a streaming query's background
/// tasks (repartition/coalesce) run on worker threads that outlive the call
/// that created the stream — a per-call runtime would cancel them mid-stream.
///
/// Dropping a bare `tokio::runtime::Runtime` from inside an async context panics
/// ("Cannot drop a runtime in a context where blocking is not allowed"), and a
/// `GraphForge` may well be dropped inside someone else's async task (e.g. the
/// cucumber harness). The `Drop` here calls `shutdown_background`, which returns
/// immediately and never blocks, so dropping is safe from any context.
#[derive(Debug)]
pub(super) struct OwnedRuntime(Option<tokio::runtime::Runtime>);

impl OwnedRuntime {
    fn handle(&self) -> &tokio::runtime::Handle {
        self.0
            .as_ref()
            .expect("runtime present until drop")
            .handle()
    }
}

impl Drop for OwnedRuntime {
    fn drop(&mut self) {
        if let Some(rt) = self.0.take() {
            rt.shutdown_background();
        }
    }
}

/// An opaque guard that keeps a [`GraphForge`]'s Tokio runtime and on-disk graph
/// workspace alive after the instance is dropped, so a detached
/// [`execute_stream_owned`](GraphForge::execute_stream_owned) stream can still
/// be driven to completion (e.g. a lazy `pyarrow.RecordBatchReader`, #587).
///
/// Cheap to clone (`Arc` bumps). The runtime shuts down and temp workspaces are
/// removed only once the `GraphForge` and all guards have dropped. Streaming
/// Parquet scans (#339) open fragment paths at pull time, so pinning the
/// workspace is required for the same lifetime contract MemTable planning had.
#[derive(Clone, Debug)]
pub struct RuntimeGuard {
    pub(super) runtime: Arc<OwnedRuntime>,
    /// Private mutable graph workspace hydrated for this facade (`dir`).
    /// Held solely so `TempDir` cleanup waits until stream consumers finish.
    #[allow(dead_code)]
    pub(super) workspace: GraphWorkspace,
    /// In-memory project root, when the facade is not path-backed.
    #[allow(dead_code)]
    pub(super) tempdir: Option<Arc<tempfile::TempDir>>,
}

impl RuntimeGuard {
    /// Drive a future to completion on the guarded runtime from a synchronous
    /// caller.
    ///
    /// `Handle::block_on` panics if the calling thread is already inside a Tokio
    /// runtime, so — mirroring [`GraphForge::block_on`] — detect that and run on
    /// a scoped thread outside any ambient runtime. A panic inside `fut` resumes
    /// on the caller (callers across an FFI boundary must guard with
    /// `catch_unwind`).
    pub fn block_on<F>(&self, fut: F) -> F::Output
    where
        F: std::future::Future + Send,
        F::Output: Send,
    {
        let handle = self.runtime.handle().clone();
        if tokio::runtime::Handle::try_current().is_ok() {
            let capture_session = graphforge_exec::demand::bound_capture_session();
            let digest_context = graphforge_core::hash_observation::OperationContext::capture();
            let lifecycle_context = graphforge_storage::lifecycle_io::CaptureContext::current();
            std::thread::scope(|s| {
                s.spawn(|| {
                    let _digest_guard = digest_context.attach();
                    let _lifecycle_capture = lifecycle_context.attach();
                    graphforge_exec::demand::set_bound_capture_session(capture_session);
                    handle.block_on(fut)
                })
                .join()
                .unwrap_or_else(|payload| std::panic::resume_unwind(payload))
            })
        } else {
            handle.block_on(fut)
        }
    }
}

/// Build the instance's long-lived multi-thread runtime.
pub(super) fn build_runtime(
    policy: &resource_policy::NormalizedResourcePolicy,
) -> Result<Arc<OwnedRuntime>, GfError> {
    policy
        .build_tokio_runtime()
        .map(|rt| Arc::new(OwnedRuntime(Some(rt))))
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "knowledge", feature = "provenance"))]
mod spill_tests;

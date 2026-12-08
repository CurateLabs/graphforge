//! Returning the heap's free pages to the operating system when a heavy
//! operation ends (#2389).
//!
//! A query allocates its transient state (Arrow buffers, hash tables, sort
//! runs) on the runtime's worker threads, and frees it when it finishes. glibc
//! serves each thread from one of up to eight arenas per CPU and keeps what is
//! freed into an arena resident for reuse: it returns only the free space at
//! the top of a heap, never a free page between live chunks. The next query
//! frees and allocates on other threads, in other arenas and at other offsets,
//! so the free-but-resident memory of each query adds to that of the ones
//! before it. Between executions the process then holds far more than its live
//! structures, and each query's peak rises by that amount.
//!
//! Measured on the SNB BI SF1 `BI16b` bindings run in one process at a 4 GiB
//! limit: the allocator's live bytes stayed at about 160 MiB (decoded topology,
//! inventory metadata) after every execution, while its free-but-resident bytes
//! grew from 1.27 GiB to 2.68 GiB over eight executions, and the peak resident
//! set from 1.8 GiB to 3.75 GiB. Releasing the free pages after each execution
//! returned the resident set to about 0.35 GiB and kept every peak at 1.8 GiB.
//!
//! [`HeapRelease`] therefore asks the allocator to return every whole free
//! page when a heavy operation (a query, an analyst verb, a public stream)
//! ends, so that what a process retains between executions is its live
//! structures, which the read-cache budgets bound. The cost is proportional to
//! the memory returned. Allocators other than glibc's need no call: on other
//! targets the release does nothing.

/// Returns the heap's free pages to the operating system when dropped. Hold it
/// in the frame or value whose drop frees the operation's transient state,
/// declared so that it drops after that state.
#[derive(Debug)]
pub(crate) struct HeapRelease;

impl Drop for HeapRelease {
    fn drop(&mut self) {
        release_free_heap_pages();
    }
}

/// Return every whole free page of every allocator arena to the operating
/// system.
pub(crate) fn release_free_heap_pages() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        unsafe extern "C" {
            fn malloc_trim(pad: usize) -> std::ffi::c_int;
        }
        // SAFETY: `malloc_trim` takes no pointer and has no precondition. It
        // locks each arena while it walks it, so it is safe to call from any
        // thread while other threads allocate and free. Its result only says
        // whether any memory was returned.
        unsafe {
            malloc_trim(0);
        }
    }
}

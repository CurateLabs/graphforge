//! The peak resident memory of one child process, read as it is reaped.
//!
//! `getrusage(RUSAGE_CHILDREN)` folds in every child this process has reaped,
//! from any thread. `cargo test`, which the coverage build uses, runs a
//! binary's tests as threads of one process, so that peak would include the
//! children of other tests (#2415). `wait4` on the child's own pid reports that
//! child alone, with the descendants it reaped itself.

use std::io;
use std::os::unix::process::ExitStatusExt;
use std::process::{Child, ExitStatus};

/// A reaped child.
pub struct Reaped {
    pub status: ExitStatus,
    /// The child's whole-life peak resident memory, in bytes.
    pub peak_resident_bytes: u64,
}

/// Reap `child` with `wait4` and `options` (`0` blocks, `libc::WNOHANG` does
/// not): `None` only when `WNOHANG` finds it still running. Once this returns
/// `Some`, the child is gone: do not wait on or kill it through `child`.
pub fn reap(child: &Child, options: libc::c_int) -> Option<Reaped> {
    let pid = libc::pid_t::try_from(child.id()).expect("a pid fits pid_t");
    loop {
        let mut status = 0;
        // SAFETY: `wait4` only writes the status and the zeroed `rusage` it is
        // given.
        let (reaped, usage) = unsafe {
            let mut usage = std::mem::zeroed::<libc::rusage>();
            (libc::wait4(pid, &mut status, options, &mut usage), usage)
        };
        if reaped == pid {
            // `ru_maxrss` is in KiB on Linux.
            let kib = u64::try_from(usage.ru_maxrss).expect("non-negative");
            return Some(Reaped {
                status: ExitStatus::from_raw(status),
                peak_resident_bytes: kib * 1024,
            });
        }
        if reaped == 0 {
            return None;
        }
        let error = io::Error::last_os_error();
        assert_eq!(
            error.kind(),
            io::ErrorKind::Interrupted,
            "wait4({pid}) failed: {error}"
        );
    }
}

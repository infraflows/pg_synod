//! Flow control on the primary: the worker publishes a delay computed from the sync quorum's
//! replay lag (see `cluster::flow`), and every client transaction that wrote something sleeps
//! that long after its commit, before the client is told.

use std::ffi::c_long;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use pgrx::prelude::*;
use pgrx::{PgAtomic, pg_shmem_init};

// SAFETY: the name is unique to this extension.
static DELAY_US: PgAtomic<AtomicU64> = unsafe { PgAtomic::new(c"pg_synod_flow_delay") };

/// Longest single sleep, so a backend told to die does not keep sleeping.
const NAP: Duration = Duration::from_millis(10);

/// Reserves the shared delay. Called once from `_PG_init`.
pub fn init() {
    pg_shmem_init!(DELAY_US);
}

/// Sets the delay committing write transactions get; called by the worker every cycle.
pub fn publish(delay: Duration) {
    let us = u64::try_from(delay.as_micros()).unwrap_or(u64::MAX);
    DELAY_US.get().store(us, Ordering::Relaxed);
}

pub fn current() -> Duration {
    Duration::from_micros(DELAY_US.get().load(Ordering::Relaxed))
}

/// Sleeps for the published delay. Called at commit of a client transaction that wrote WAL;
/// interrupts are held off there, so it stops early by itself when the backend is told to
/// die or to cancel.
pub fn throttle() {
    let delay = current();
    // SAFETY: a plain read of a backend-local global.
    if delay.is_zero() || unsafe { pg_sys::MyBackendType } != pg_sys::BackendType::B_BACKEND {
        return;
    }
    let deadline = Instant::now() + delay;
    loop {
        // SAFETY: flags set by signal handlers; read volatile, as the server does.
        let pending = unsafe {
            std::ptr::read_volatile(&raw const pg_sys::ProcDiePending) != 0
                || std::ptr::read_volatile(&raw const pg_sys::QueryCancelPending) != 0
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if pending || left.is_zero() {
            return;
        }
        let us = c_long::try_from(left.min(NAP).as_micros()).unwrap_or(c_long::MAX);
        // SAFETY: a plain sleep.
        unsafe { pg_sys::pg_usleep(us) };
    }
}

//! Fencing: once the controller decides this node must not serve, new connections are refused
//! until the server restarts.

use std::ffi::{c_int, c_void};
use std::sync::atomic::{AtomicBool, Ordering};

use pgrx::prelude::*;
use pgrx::{PgAtomic, pg_shmem_init};

// SAFETY: the name is unique to this extension.
static FENCED: PgAtomic<AtomicBool> = unsafe { PgAtomic::new(c"pg_synod_fenced") };

/// `ClientAuthentication_hook_type` from `libpq/auth.h`, which pgrx does not bind. The first
/// argument is a `Port *`, passed through untouched.
type ClientAuthenticationHook = Option<unsafe extern "C-unwind" fn(*mut c_void, c_int)>;

unsafe extern "C-unwind" {
    /// Exported by the server (PGDLLIMPORT); resolved when the library is loaded.
    static mut ClientAuthentication_hook: ClientAuthenticationHook;
}

static mut PREV_CLIENT_AUTHENTICATION: ClientAuthenticationHook = None;

/// Reserves the shared flag and installs the authentication hook. Called once from `_PG_init`.
pub fn init() {
    pg_shmem_init!(FENCED);
    // SAFETY: _PG_init runs single-threaded in the postmaster before any backend exists.
    unsafe {
        PREV_CLIENT_AUTHENTICATION = ClientAuthentication_hook;
        ClientAuthentication_hook = Some(refuse_when_fenced);
    }
}

pub fn set_fenced() {
    FENCED.get().store(true, Ordering::SeqCst);
}

pub fn is_fenced() -> bool {
    FENCED.get().load(Ordering::SeqCst)
}

#[pg_guard]
unsafe extern "C-unwind" fn refuse_when_fenced(port: *mut c_void, status: c_int) {
    // SAFETY: the previous hook, if any, was installed by another library for this signature.
    unsafe {
        if let Some(previous) = PREV_CLIENT_AUTHENTICATION {
            previous(port, status);
        }
    }
    if is_fenced() {
        ereport!(
            PgLogLevel::FATAL,
            PgSqlErrorCode::ERRCODE_CANNOT_CONNECT_NOW,
            "pg_synod: this node is fenced and shutting down"
        );
    }
}

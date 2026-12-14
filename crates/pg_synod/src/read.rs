//! Read consistency on standbys.
//!
//! - BEFORE: a statement waits until this standby has replayed every transaction the primary
//!   acknowledged before the statement started (`synod.read_consistency = before`, or
//!   `synod.wait_for_primary()`).
//! - Read-your-writes: a client passes the LSN `synod.last_commit_lsn()` gave it on the primary
//!   to `synod.wait_for_lsn()` on a standby.
//!
//! The primary keeps its commit position in shared memory: every committing backend raises it
//! to the end of its commit record before the client is told, and the worker raises it to the
//! flush position every cycle, which covers COMMIT PREPARED and a freshly promoted primary.
//! The group communication server hands it to standbys while the primary holds its lease.

use std::cell::{Cell, RefCell};
use std::ffi::{c_int, c_long, c_void};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use consensus::Channel;
use consensus::CommitProbe;
use pgrx::prelude::*;
use pgrx::{PgAtomic, pg_shmem_init};
use protocol::PROTOCOL_VERSION;
use protocol::synod::v1 as pb;
use protocol::synod::v1::node_service_client::NodeServiceClient;

use crate::guc::{self, ReadConsistency};

// SAFETY: the name is unique to this extension.
static COMMIT_LSN: PgAtomic<AtomicU64> = unsafe { PgAtomic::new(c"pg_synod_commit_lsn") };

static mut PREV_EXECUTOR_START: pg_sys::ExecutorStart_hook_type = None;

/// Longest single attempt to get the primary's commit position, so cancel requests are seen.
const ATTEMPT: Duration = Duration::from_secs(1);
/// Pause between attempts while the primary cannot answer, e.g. during a failover.
const RETRY_PAUSE: Duration = Duration::from_millis(50);

thread_local! {
    /// End of this backend's latest commit record already published.
    static PUBLISHED: Cell<u64> = const { Cell::new(0) };
    /// Start time of the statement that last waited, so its nested queries do not wait again.
    static WAITED_STATEMENT: Cell<pg_sys::TimestampTz> = const { Cell::new(0) };
    /// gRPC client of this node's group communication server, kept for the session.
    static LOCAL: RefCell<Option<LocalClient>> = const { RefCell::new(None) };
}

/// Reserves the commit position and installs the commit callback and the executor hook.
/// Called once from `_PG_init`; backends inherit both from the postmaster.
pub fn init() {
    pg_shmem_init!(COMMIT_LSN);
    // SAFETY: _PG_init runs single-threaded in the postmaster before any backend exists.
    unsafe {
        pg_sys::RegisterXactCallback(Some(publish_commit), std::ptr::null_mut());
        PREV_EXECUTOR_START = pg_sys::ExecutorStart_hook;
        pg_sys::ExecutorStart_hook = Some(executor_start);
    }
}

/// Raises the commit position to `flush_lsn`. Called by the worker while this node is a
/// primary, before it reports anything that could make the cluster treat it as one.
pub fn seed(flush_lsn: u64) {
    COMMIT_LSN.get().fetch_max(flush_lsn, Ordering::SeqCst);
}

/// The commit position for the group communication server: none until this node has been a
/// primary since the server started.
pub fn commit_probe() -> CommitProbe {
    CommitProbe::new(|| Some(COMMIT_LSN.get().load(Ordering::SeqCst)).filter(|&lsn| lsn > 0))
}

#[pg_guard]
unsafe extern "C-unwind" fn publish_commit(event: pg_sys::XactEvent::Type, _arg: *mut c_void) {
    if event != pg_sys::XactEvent::XACT_EVENT_COMMIT {
        return;
    }
    // SAFETY: a plain read of a backend-local global, set by RecordTransactionCommit.
    let end = unsafe { pg_sys::XactLastCommitEnd };
    // Read-only transactions leave it unchanged and cost one comparison.
    if end > PUBLISHED.get() {
        PUBLISHED.set(end);
        COMMIT_LSN.get().fetch_max(end, Ordering::SeqCst);
        // Only transactions that wrote are slowed down.
        crate::flow::throttle();
    }
}

#[pg_guard]
unsafe extern "C-unwind" fn executor_start(query_desc: *mut pg_sys::QueryDesc, eflags: c_int) {
    if waits_before(eflags) {
        if let Err(e) = wait_for_primary_until(deadline(None)) {
            fail(&e);
        }
        // SAFETY: the executor owns query_desc, whose snapshot is registered by CreateQueryDesc.
        unsafe { refresh_snapshot(query_desc) };
    }
    // SAFETY: the previous hook, if any, was installed by another library for this signature.
    unsafe {
        match PREV_EXECUTOR_START {
            Some(previous) => previous(query_desc, eflags),
            None => pg_sys::standard_ExecutorStart(query_desc, eflags),
        }
    }
}

/// In READ COMMITTED the statement's snapshot was taken before the wait: replaces it with a new
/// one. The caller pushed that snapshot as the active one too and pops it after ExecutorStart,
/// which expects both to be the same; replace that as well.
///
/// # Safety
///
/// `query_desc` is a valid query descriptor whose snapshot, if any, is registered.
unsafe fn refresh_snapshot(query_desc: *mut pg_sys::QueryDesc) {
    // SAFETY: as the caller guarantees; FreeQueryDesc later unregisters whatever snapshot the
    // descriptor holds, and the caller's PopActiveSnapshot pops the one pushed here.
    unsafe {
        let stale = (*query_desc).snapshot;
        if stale.is_null() {
            return;
        }
        let mut fresh = pg_sys::GetTransactionSnapshot();
        if pg_sys::ActiveSnapshotSet() && pg_sys::GetActiveSnapshot() == stale {
            pg_sys::PopActiveSnapshot();
            pg_sys::PushActiveSnapshot(fresh);
            // PushActiveSnapshot copies the static transaction snapshot; use that copy.
            fresh = pg_sys::GetActiveSnapshot();
        }
        (*query_desc).snapshot = pg_sys::RegisterSnapshot(fresh);
        pg_sys::UnregisterSnapshot(stale);
    }
}

/// Whether this executor start is the first of a client statement that must wait for BEFORE.
fn waits_before(eflags: c_int) -> bool {
    if guc::READ_CONSISTENCY.get() != ReadConsistency::Before {
        return false;
    }
    // SAFETY: plain reads of backend-local globals and of shared recovery state.
    unsafe {
        if pg_sys::MyBackendType != pg_sys::BackendType::B_BACKEND
            || (eflags as u32) & pg_sys::EXEC_FLAG_EXPLAIN_ONLY != 0
            // The transaction snapshot is already fixed; see synod.read_consistency.
            || pg_sys::XactIsoLevel >= pg_sys::XACT_REPEATABLE_READ as c_int
            || !pg_sys::RecoveryInProgress()
        {
            return false;
        }
        let started = pg_sys::GetCurrentStatementStartTimestamp();
        WAITED_STATEMENT.replace(started) != started
    }
}

fn deadline(timeout_ms: Option<i32>) -> Instant {
    let ms = timeout_ms
        .unwrap_or_else(|| guc::READ_WAIT_TIMEOUT_MS.get())
        .max(0);
    Instant::now() + Duration::from_millis(u64::try_from(ms).unwrap_or(0))
}

fn fail(message: &str) -> ! {
    ereport!(
        PgLogLevel::ERROR,
        PgSqlErrorCode::ERRCODE_QUERY_CANCELED,
        format!("pg_synod: canceling statement due to read consistency timeout: {message}")
    );
    unreachable!("ereport(ERROR) does not return")
}

fn in_recovery() -> bool {
    // SAFETY: reads shared recovery state.
    unsafe { pg_sys::RecoveryInProgress() }
}

fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

/// Sleeps on the process latch for at most `pause`, then handles interrupts.
fn nap(pause: Duration) {
    let ms = c_long::try_from(pause.as_millis())
        .unwrap_or(c_long::MAX)
        .max(1);
    let events = pg_sys::WL_LATCH_SET | pg_sys::WL_TIMEOUT | pg_sys::WL_EXIT_ON_PM_DEATH;
    // SAFETY: MyLatch is this backend's own latch.
    unsafe {
        pg_sys::WaitLatch(
            pg_sys::MyLatch,
            events as c_int,
            ms,
            pg_sys::PG_WAIT_EXTENSION,
        );
        pg_sys::ResetLatch(pg_sys::MyLatch);
    }
    check_for_interrupts!();
}

/// Waits until this standby has replayed up to `target`, or is no longer a standby. Returns
/// false at the deadline.
fn wait_for_replay(target: u64, deadline: Instant) -> bool {
    let mut pause = Duration::from_millis(1);
    loop {
        // SAFETY: reads shared recovery state.
        if !in_recovery() || unsafe { pg_sys::GetXLogReplayRecPtr(std::ptr::null_mut()) } >= target
        {
            return true;
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return false;
        }
        nap(pause.min(left));
        pause = (pause * 2).min(Duration::from_millis(10));
    }
}

/// BEFORE: waits until this standby has replayed every transaction the primary acknowledged
/// before the call. Returns the primary's commit position it waited for.
fn wait_for_primary_until(deadline: Instant) -> Result<u64, String> {
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        match ask_commit_position(left.min(ATTEMPT)) {
            Ok(target) if wait_for_replay(target, deadline) => return Ok(target),
            Ok(target) => {
                return Err(format!(
                    "this standby has not replayed up to the primary's {}",
                    format_lsn(target)
                ));
            }
            Err(e) if Instant::now() + RETRY_PAUSE >= deadline => {
                return Err(format!("cannot get the primary's commit position: {e}"));
            }
            Err(_) => nap(RETRY_PAUSE),
        }
    }
}

struct LocalClient {
    address: String,
    runtime: tokio::runtime::Runtime,
    client: NodeServiceClient<Channel>,
}

impl LocalClient {
    fn connect(address: &str) -> Result<LocalClient, String> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("cannot create runtime: {e}"))?;
        let transport = guc::transport()?;
        let endpoint = transport
            .endpoint(address)?
            .connect_timeout(Duration::from_secs(1));
        // connect_lazy spawns the channel's worker onto the current runtime.
        let channel = {
            let _entered = runtime.enter();
            endpoint.connect_lazy()
        };
        Ok(LocalClient {
            address: address.to_owned(),
            runtime,
            client: NodeServiceClient::new(transport.authenticated(channel)),
        })
    }
}

/// Asks this node's group communication server, which forwards to the primary.
fn ask_commit_position(timeout: Duration) -> Result<u64, String> {
    let address = guc::local_address();
    if address.is_empty() {
        return Err("synod.local_address is not set".into());
    }
    LOCAL.with_borrow_mut(|slot| {
        if slot.as_ref().is_none_or(|local| local.address != address) {
            *slot = Some(LocalClient::connect(&address)?);
        }
        let local = slot.as_ref().expect("client was just set");
        let mut client = local.client.clone();
        let request = pb::GetCommitPositionRequest {
            protocol_version: PROTOCOL_VERSION,
            forwarded: false,
        };
        let reply = local.runtime.block_on(async move {
            tokio::time::timeout(timeout, client.get_commit_position(request)).await
        });
        match reply {
            Ok(Ok(reply)) => reply
                .into_inner()
                .position
                .map(|p| p.lsn)
                .ok_or_else(|| "the reply has no position".to_owned()),
            Ok(Err(status)) => Err(status.message().to_owned()),
            Err(_) => Err(format!("no answer within {} ms", timeout.as_millis())),
        }
    })
}

/// End of this session's latest commit record, NULL until it commits a transaction that
/// wrote something. For read-your-writes, pass it to synod.wait_for_lsn() on a standby.
#[pg_extern(sql = r#"
CREATE FUNCTION "last_commit_lsn"() RETURNS pg_lsn
VOLATILE PARALLEL RESTRICTED LANGUAGE c AS 'MODULE_PATHNAME', '@FUNCTION_NAME@';
"#)]
fn last_commit_lsn() -> Option<i64> {
    // SAFETY: a plain read of a backend-local global. pg_lsn is passed like a bigint.
    let end = unsafe { pg_sys::XactLastCommitEnd };
    (end > 0).then_some(end as i64)
}

/// Waits until this standby has replayed up to `lsn`; true at once on a primary. Returns false
/// when `timeout_ms` (default synod.read_wait_timeout) passes first.
#[pg_extern(sql = r#"
CREATE FUNCTION "wait_for_lsn"("lsn" pg_lsn, "timeout_ms" integer DEFAULT NULL) RETURNS boolean
VOLATILE PARALLEL RESTRICTED LANGUAGE c AS 'MODULE_PATHNAME', '@FUNCTION_NAME@';
"#)]
fn wait_for_lsn(lsn: Option<i64>, timeout_ms: Option<i32>) -> bool {
    let Some(lsn) = lsn else {
        error!("synod.wait_for_lsn: lsn must not be NULL");
    };
    wait_for_replay(lsn as u64, deadline(timeout_ms))
}

/// BEFORE on demand: waits until this standby has replayed every transaction the primary
/// acknowledged before the call, and returns the primary's commit position; on a primary,
/// returns its flush position. Fails when `timeout_ms` (default synod.read_wait_timeout)
/// passes first. Call it before a REPEATABLE READ transaction, whose snapshot the first
/// statement fixes.
#[pg_extern(sql = r#"
CREATE FUNCTION "wait_for_primary"("timeout_ms" integer DEFAULT NULL) RETURNS pg_lsn
VOLATILE PARALLEL RESTRICTED LANGUAGE c AS 'MODULE_PATHNAME', '@FUNCTION_NAME@';
"#)]
fn wait_for_primary(timeout_ms: Option<i32>) -> i64 {
    if !in_recovery() {
        // SAFETY: reads shared WAL state.
        return unsafe { pg_sys::GetFlushRecPtr(std::ptr::null_mut()) } as i64;
    }
    match wait_for_primary_until(deadline(timeout_ms)) {
        Ok(lsn) => lsn as i64,
        Err(e) => fail(&e),
    }
}

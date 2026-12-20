//! The pg_synod background worker.
//!
//! The worker's main thread is the only thread allowed to call PostgreSQL. It runs the Raft
//! node on a tokio runtime whose threads never touch PostgreSQL. Each cycle it observes the
//! local server, runs the controller loop when group communication is on, and publishes the
//! local and Raft status to shared memory.

use std::net::SocketAddr;
use std::time::Duration;

use consensus::{NodeConfig, RaftRole, SynodNode};
use pgrx::bgworkers::{
    BackgroundWorker, BackgroundWorkerBuilder, BgWorkerStartTime, SignalWakeFlags,
};
use pgrx::prelude::*;

use crate::control::ControlLoop;
use crate::shmem::RaftState;
use crate::{files, guc, observe, read, shmem};

/// Registers the worker. Called once from `_PG_init`.
pub fn register() {
    BackgroundWorkerBuilder::new("pg_synod")
        .set_type("pg_synod")
        .set_library("pg_synod")
        .set_function("pg_synod_worker_main")
        .enable_shmem_access(None)
        // The controller reads settings and statistics and calls pg_promote() through SPI.
        .enable_spi_access()
        // Hot standbys must run the worker too: it is what follows, freezes and promotes them.
        .set_start_time(BgWorkerStartTime::ConsistentState)
        .set_restart_time(Some(Duration::from_secs(1)))
        .load();
}

#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn pg_synod_worker_main(_arg: pg_sys::Datum) {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    BackgroundWorker::connect_worker_to_spi(Some(&guc::database()), None);
    log!(
        "pg_synod worker started (node_name = {:?})",
        guc::node_name()
    );
    warn_on_invalid_settings();

    let mut raft = RaftNode::start();
    loop {
        tick(raft.as_mut());
        if !BackgroundWorker::wait_latch(Some(tick_interval())) {
            break;
        }
        if BackgroundWorker::sighup_received() {
            // SAFETY: background workers must reload the configuration file themselves.
            unsafe { pg_sys::ProcessConfigFile(pg_sys::GucContext::PGC_SIGHUP) };
            warn_on_invalid_settings();
            if let Some(raft) = &raft {
                reload_cluster_secret(&raft.node);
            }
        }
    }
    if let Some(mut raft) = raft {
        // The server is shutting down: let the callback release what it took, e.g. a VIP.
        raft.control.stop_callbacks();
        raft.stop();
    }
    log!("pg_synod worker exiting");
}

/// The Raft node, the runtime it runs on and the controller loop that drives this server.
/// The longest the Raft node may take to stop; redb commits every write durably, so stopping
/// short of a clean close is safe.
const NODE_STOP_TIMEOUT: Duration = Duration::from_secs(15);

struct RaftNode {
    runtime: tokio::runtime::Runtime,
    node: SynodNode,
    control: ControlLoop,
}

impl RaftNode {
    /// Starts the node when `synod.node_id` is set. A node that cannot start raises an error,
    /// which ends the worker; the postmaster restarts it after the restart interval.
    fn start() -> Option<Self> {
        let id = guc::node_id()?;
        let address = guc::local_address();
        let listen_addr: SocketAddr = match address.parse() {
            Ok(addr) => addr,
            Err(e) => {
                warning!(
                    "pg_synod: synod.local_address {address:?} is not host:port ({e}); group communication stays off"
                );
                return None;
            }
        };

        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("pg_synod-raft")
            .on_thread_start(block_signals)
            .enable_all()
            .build()
            .unwrap_or_else(|e| error!("pg_synod: cannot create the Raft runtime: {e}"));
        let mut config = NodeConfig::new(
            id,
            listen_addr,
            files::data_dir().join("pg_synod").join("raft.redb"),
        );
        config.advertise_addr = Some(address.clone());
        config.lease = guc::lease_config();
        config.transport = guc::transport().unwrap_or_else(|e| error!("pg_synod: {e}"));
        config.allow_insecure = guc::ALLOW_INSECURE.get();
        config.commit_probe = Some(read::commit_probe());
        config.http_listen = guc::http_address();
        config.http_security = guc::http_security().unwrap_or_else(|e| error!("pg_synod: {e}"));
        config.extra_metrics = Some(consensus::MetricsProbe::new(extension_metrics));
        let node = runtime
            .block_on(SynodNode::start(config))
            .unwrap_or_else(|e| error!("pg_synod: cannot start Raft node {id}: {e}"));
        log!("pg_synod: Raft node {id} listening on {address}");
        Some(RaftNode {
            runtime,
            node,
            control: ControlLoop::new(id),
        })
    }

    /// Stops the Raft node, within a bound: the server waits for this worker to exit before it
    /// can shut down, so nothing here may wait for peers that cannot be reached.
    fn stop(self) {
        let stopped = self.runtime.block_on(async {
            tokio::time::timeout(NODE_STOP_TIMEOUT, self.node.shutdown()).await
        });
        match stopped {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warning!("pg_synod: Raft node shutdown: {e}"),
            Err(_) => warning!(
                "pg_synod: Raft node shutdown did not finish within {} s; exiting anyway",
                NODE_STOP_TIMEOUT.as_secs()
            ),
        }
        self.runtime.shutdown_timeout(Duration::from_secs(1));
    }
}

/// The extension's own metrics for `/metrics`. Runs on the Raft runtime's threads: shared
/// memory atomics only, no PostgreSQL calls.
fn extension_metrics() -> String {
    use consensus::metrics::gauge_text;
    let mut out = gauge_text(
        "synod_flow_control_delay_seconds",
        "Delay each committing write transaction currently gets from flow control.",
        crate::flow::current().as_secs_f64(),
    );
    if let Some(lsn) = read::commit_probe().read() {
        out.push_str(&gauge_text(
            "synod_commit_position_bytes",
            "Primary only: WAL position at or after every acknowledged commit.",
            lsn as f64,
        ));
    }
    out
}

fn raft_status(node: &SynodNode) -> (RaftState, u64, u64) {
    let status = node.raft_status();
    let state = match status.role {
        RaftRole::Learner => RaftState::Learner,
        RaftRole::Follower => RaftState::Follower,
        RaftRole::Candidate => RaftState::Candidate,
        RaftRole::Leader => RaftState::Leader,
        RaftRole::Shutdown => RaftState::Shutdown,
    };
    (state, status.leader.unwrap_or(0), status.term)
}

/// Keeps every signal on the worker's main thread, where PostgreSQL's handlers expect it.
pub(crate) fn block_signals() {
    // SAFETY: sigfillset initializes the set before pthread_sigmask reads it; both only touch
    // the calling thread's signal mask.
    unsafe {
        let mut set = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
        libc::sigfillset(set.as_mut_ptr());
        libc::pthread_sigmask(libc::SIG_BLOCK, set.as_ptr(), std::ptr::null_mut());
    }
}

fn tick(raft: Option<&mut RaftNode>) {
    let obs = observe::observe();
    if !obs.in_recovery {
        read::seed(obs.position.lsn.0);
    }
    let (raft_state, raft_leader_id, raft_term) = match raft {
        Some(r) => {
            r.control.run_cycle(&r.runtime, &r.node, &obs);
            raft_status(&r.node)
        }
        None => (RaftState::Off, 0, 0),
    };
    shmem::publish(shmem::LocalStatus {
        observed: true,
        // SAFETY: plain reads of process-local globals / the current time.
        worker_pid: unsafe { pg_sys::MyProcPid },
        last_tick: unsafe { pg_sys::GetCurrentTimestamp() },
        in_recovery: obs.in_recovery,
        timeline: obs.position.timeline.0,
        flush_lsn: obs.position.lsn.0,
        replay_lsn: obs.replay_lsn.0,
        wal_receiver_streaming: obs.wal_receiver_streaming,
        raft_running: raft_state != RaftState::Off,
        raft_state,
        raft_leader_id,
        raft_term,
        flow_delay_us: u64::try_from(crate::flow::current().as_micros()).unwrap_or(u64::MAX),
    });
}

fn tick_interval() -> Duration {
    Duration::from_millis(u64::try_from(guc::TICK_INTERVAL_MS.get()).unwrap_or(500))
}

/// Re-reads synod.auth_secret_file, e.g. during a rotation. A file that cannot be used keeps
/// the previous secret in force.
fn reload_cluster_secret(node: &SynodNode) {
    match guc::cluster_secret() {
        Ok(secret) => {
            let (before, after) = (node.has_cluster_secret(), secret.is_some());
            node.set_cluster_secret(secret);
            match (before, after) {
                (false, true) => {
                    log!("pg_synod: group communication now requires the cluster secret")
                }
                (true, false) => {
                    warning!("pg_synod: group communication no longer requires a cluster secret")
                }
                _ => {}
            }
        }
        Err(e) => warning!("pg_synod: {e}; keeping the previous cluster secret"),
    }
}

fn warn_on_invalid_settings() {
    if let Err(e) = guc::lease_config().validate() {
        warning!("pg_synod: {e}");
    }
    if guc::FAILOVER_SLOTS.get() && !guc::SERVER_SYNCS_SLOTS {
        warning!("pg_synod: synod.failover_slots needs PostgreSQL 17 or later; ignored");
    }
    // Members that joined before bootstrap and join refused such a server.
    if guc::node_id().is_some()
        && let Some(blocker) = guc::rewind_blocker()
    {
        warning!("pg_synod: {blocker}");
    }
    let name = guc::node_name();
    if name.is_empty() {
        warning!("pg_synod: synod.node_name is not set");
    } else if let Err(e) = cluster::member::validate_name(&name) {
        warning!("pg_synod: {e}");
    }
}

//! The controller loop: each worker cycle builds a [`LocalObservation`], asks
//! [`cluster::Controller`] for actions and carries them out.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::{Duration, Instant};

use cluster::{Action, ArchiveMode, ClusterState, Controller, LocalObservation, Term, WalReceiver};
use consensus::SynodNode;
use pgrx::bgworkers::BackgroundWorker;
use pgrx::prelude::*;
use protocol::synod::v1 as pb;

use crate::observe::Observation;
use crate::{callback, fence, files, flow, guc, spi};

/// How long a proposal may take before the cycle moves on; the controller proposes again on a
/// later cycle if the state has not changed.
const PROPOSE_TIMEOUT: Duration = Duration::from_secs(2);
/// How often the primary compares the extension's SQL version with the library's.
const SQL_VERSION_CHECK: Duration = Duration::from_secs(60);
/// How long managed.conf may be written yet not in effect before the worker explains why.
const CONF_EFFECT_GRACE: Duration = Duration::from_secs(5);
/// How long replay must stand still, with the wal_receiver stopped, for the rest of the
/// received WAL to count as an incomplete record.
const REPLAY_STALL: Duration = Duration::from_secs(2);
/// How often a standby looks for leftover replication slots.
const SLOT_SWEEP_INTERVAL: Duration = Duration::from_secs(60);

pub struct ControlLoop {
    controller: Controller,
    data_dir: PathBuf,
    /// The last term whose WAL marker was written.
    marked_term: Option<Term>,
    /// Set once a shutdown was requested; nothing else is done afterwards.
    stopping: bool,
    /// Since when managed.conf has been on disk but not in effect.
    conf_not_in_effect_since: Option<Instant>,
    conf_problem_reported: bool,
    /// The last problem logged, to avoid repeating it every cycle.
    last_problem: Option<String>,
    flow: cluster::flow::FlowControl,
    /// When this node last made progress: the wal_receiver seen streaming, replay moving, or
    /// the node not in recovery.
    progressed_at: Instant,
    /// Whether the wal_receiver streamed at the previous cycle.
    was_streaming: bool,
    /// When this node last looked for leftover slots as a standby.
    slot_sweep_at: Instant,
    /// The replay position last seen and since when it has not moved.
    replay_seen: (cluster::Lsn, Instant),
    /// The oldest segment last seen waiting for the archiver, and since when.
    archive_seen: (Option<cluster::Lsn>, Instant),
    /// Whether this server accepts each cluster setting value checked so far.
    setting_checks: BTreeMap<(String, String), bool>,
    /// When the extension's SQL version was last compared with this library's.
    sql_version_checked: Option<Instant>,
    /// The outdated SQL version last reported, to say it once.
    sql_version_reported: Option<String>,
    callbacks: callback::Callbacks,
    /// What callbacks are told about the cluster, as of the latest cycle.
    callback_context: callback::Context,
}

impl ControlLoop {
    pub fn new(id: u64) -> Self {
        ControlLoop {
            controller: Controller::new(cluster::NodeId(id)),
            data_dir: files::data_dir(),
            marked_term: None,
            stopping: false,
            conf_not_in_effect_since: None,
            conf_problem_reported: false,
            last_problem: None,
            flow: cluster::flow::FlowControl::default(),
            progressed_at: Instant::now(),
            was_streaming: false,
            slot_sweep_at: Instant::now(),
            replay_seen: (cluster::Lsn(0), Instant::now()),
            archive_seen: (None, Instant::now()),
            setting_checks: BTreeMap::new(),
            sql_version_checked: None,
            sql_version_reported: None,
            callbacks: callback::Callbacks::new(),
            callback_context: callback::Context::default(),
        }
    }

    /// Cluster settings this server rejects. Each value is checked once, and a rejection is
    /// logged with the server's reason; managed.conf leaves those settings out.
    fn rejected_settings(&mut self, state: &ClusterState) -> BTreeSet<String> {
        self.setting_checks
            .retain(|(name, value), _| state.settings.get(name) == Some(value));
        let mut rejected = BTreeSet::new();
        for (name, value) in &state.settings {
            let key = (name.clone(), value.clone());
            let accepted = *self.setting_checks.entry(key).or_insert_with(|| {
                let accepted = BackgroundWorker::transaction(|| {
                    guc::server_accepts(name, value, pgrx::pg_sys::LOG)
                });
                if !accepted {
                    warning!(
                        "pg_synod: this server rejects the cluster setting {name} = {value:?}; leaving it out of managed.conf"
                    );
                }
                accepted
            });
            if !accepted {
                rejected.insert(name.clone());
            }
        }
        rejected
    }

    /// While this node is the settled primary: the replay lag flow control works from.
    fn quorum_replay_lag(
        &self,
        state: &cluster::ClusterState,
        obs: &Observation,
        replay: &std::collections::BTreeMap<String, cluster::Lsn>,
    ) -> Option<u64> {
        let primary = state
            .epoch
            .as_ref()
            .is_some_and(|e| e.primary == self.controller.me());
        if obs.in_recovery || !primary || state.transition.is_some() {
            return None;
        }
        let sync = &state.sync.as_ref()?.current;
        let replays = sync
            .standbys
            .iter()
            .filter_map(|id| state.members.get(id))
            .filter_map(|m| replay.get(&m.name).copied());
        cluster::flow::quorum_replay_lag(sync.k, obs.position.lsn, replays)
    }

    pub fn run_cycle(
        &mut self,
        runtime: &tokio::runtime::Runtime,
        node: &SynodNode,
        obs: &Observation,
    ) {
        if self.stopping {
            flow::publish(std::time::Duration::ZERO);
            return;
        }
        let Some(sql) = spi::observe(!obs.in_recovery) else {
            return;
        };
        let (archive_mode, wal_segment_size) = archive_settings();
        let archives = match archive_mode {
            ArchiveMode::On => !obs.in_recovery,
            ArchiveMode::Always => true,
            ArchiveMode::Off => false,
        };
        let backlog = if archives {
            self.archive_backlog(wal_segment_size)
        } else {
            self.archive_seen = (None, Instant::now());
            None
        };
        let waiting = backlog.map_or(0, |(_, n)| n);
        let stalled_for = if waiting > 0 {
            self.archive_seen.1.elapsed()
        } else {
            Duration::ZERO
        };
        // The archive slot keeps what lies between its restart_lsn and this node's WAL.
        let here = if obs.in_recovery {
            obs.replay_lsn
        } else {
            obs.position.lsn
        };
        let retained = sql
            .slot_positions
            .get(cluster::render::ARCHIVE_SLOT)
            .map_or(0, |slot| here.0.saturating_sub(slot.0));
        node.set_local_status(Some(pb::NodeStatus {
            in_recovery: obs.in_recovery,
            position: Some(obs.position.into()),
            replay_lsn: obs.replay_lsn.0,
            wal_receiver_streaming: obs.wal_receiver_streaming,
            pending_restart: sql.pending_restart.clone(),
            archive_waiting: waiting,
            archive_stalled_ms: u64::try_from(stalled_for.as_millis()).unwrap_or(u64::MAX),
            archive_stalled: waiting > 0 && stalled_for >= guc::archive_stall_timeout(),
            archive_failed_count: sql.archive_failed_count,
            archive_slot_retained_bytes: retained,
        }));

        let state = node.cluster_state().borrow().as_ref().clone();
        self.note_membership(&state);
        self.check_sql_version(!obs.in_recovery);
        self.report_role(&state, obs, node.lease_valid());
        // A wal_receiver that the primary turns away (the WAL it asks for is gone) streams
        // for an instant every few seconds: only two cycles in a row count as streaming, or
        // such a standby would never be found stuck.
        // Replay moving counts too: a standby restoring WAL from the archive catches up
        // without streaming.
        if (obs.wal_receiver_streaming && self.was_streaming) || !obs.in_recovery {
            self.progressed_at = Instant::now();
        }
        self.was_streaming = obs.wal_receiver_streaming;
        if self.replay_seen.0 != obs.replay_lsn {
            self.replay_seen = (obs.replay_lsn, Instant::now());
            self.progressed_at = Instant::now();
        }
        // The primary's progress: the oldest segment waiting, or else the one being written.
        let writing = cluster::Lsn(obs.position.lsn.0 / wal_segment_size * wal_segment_size);
        let unarchived_from = (archive_mode == ArchiveMode::On && !obs.in_recovery)
            .then_some(backlog)
            .flatten()
            .map(|(oldest, _)| oldest.map_or(writing, |o| o.min(writing)));
        let local = LocalObservation {
            in_recovery: obs.in_recovery,
            position: obs.position,
            replay_lsn: obs.replay_lsn,
            wal_receiver: if obs.wal_receiver_streaming {
                WalReceiver::Streaming
            } else {
                WalReceiver::Stopped
            },
            managed: sql.managed,
            managed_on_disk: crate::managed_conf::read(&self.data_dir),
            lease_valid: node.lease_valid(),
            diverged: false,
            timeline_history: files::timeline_history(&self.data_dir, obs.position.timeline),
            replication: sql.replication,
            stale_logical_slots: sql.stale_logical_slots,
            no_progress_for: self.progressed_at.elapsed(),
            rejected_settings: self.rejected_settings(&state),
            restarted_for: files::restarted_for(&self.data_dir),
            slot_positions: sql.slot_positions.clone(),
            replay_stalled: !obs.wal_receiver_streaming
                && self.replay_seen.1.elapsed() >= REPLAY_STALL,
            archive_mode,
            unarchived_from,
            rearchived: files::rearchived(&self.data_dir),
            wal_segment_size,
            checkpoint_timeline: sql.checkpoint_timeline,
        };

        self.controller.set_failover_slots(guc::failover_slots());
        self.controller.set_reclone_after(guc::reclone_after());
        let actions = self.controller.plan(&state, &local);
        let lag = self.quorum_replay_lag(&state, obs, &sql.replay);
        flow::publish(self.flow.update(&guc::flow_config(), lag));
        let writes_conf = actions
            .iter()
            .any(|a| matches!(a, Action::WriteManagedConf(_)));
        // Standbys keep no member slots; a demoted primary's, or one a clone made on this
        // standby, goes after the grace period. Promotion reconciles slots itself.
        let reconciles = actions
            .iter()
            .any(|a| matches!(a, Action::ReconcileSlots(_)));
        if obs.in_recovery && !reconciles && self.slot_sweep_at.elapsed() >= SLOT_SWEEP_INTERVAL {
            self.slot_sweep_at = Instant::now();
            spi::reconcile_slots(&Default::default());
        }
        for action in actions {
            self.execute(runtime, node, action);
            if self.stopping {
                return;
            }
        }
        if !writes_conf {
            self.conf_not_in_effect_since = None;
        }
    }

    /// The segments waiting for this server's archiver: the oldest, and how many. Notes when
    /// the oldest last changed, which is how long the archiver has been stuck on it.
    fn archive_backlog(&mut self, segment_size: u64) -> Option<(Option<cluster::Lsn>, u32)> {
        match files::archive_backlog(&self.data_dir, segment_size) {
            Ok(backlog) => {
                if self.archive_seen.0 != backlog.0 {
                    self.archive_seen = (backlog.0, Instant::now());
                }
                Some(backlog)
            }
            Err(e) => {
                self.problem(format!("cannot read the archive status: {e}"));
                None
            }
        }
    }

    fn note_membership(&mut self, state: &ClusterState) {
        let me = cluster::NodeId(self.controller.me().0);
        if state.cluster_id.is_some() && state.members.contains_key(&me) {
            if let Err(e) = files::mark_member(&self.data_dir) {
                self.problem(format!("cannot record cluster membership: {e}"));
            }
        }
    }

    fn execute(&mut self, runtime: &tokio::runtime::Runtime, node: &SynodNode, action: Action) {
        match action {
            Action::WriteManagedConf(conf) => {
                match crate::managed_conf::write(&self.data_dir, &conf) {
                    Ok(true) => {
                        log!(
                            "pg_synod: managed.conf now sets primary_conninfo = {:?}, synchronous_standby_names = {:?}",
                            conf.primary_conninfo.as_deref().unwrap_or(""),
                            conf.synchronous_standby_names
                        );
                        reload_configuration();
                        self.conf_not_in_effect_since = Some(Instant::now());
                        self.conf_problem_reported = false;
                    }
                    Ok(false) => self.check_conf_in_effect(),
                    Err(e) => self.problem(format!("cannot write managed.conf: {e}")),
                }
            }
            Action::Promote => {
                log!("pg_synod: promoting this node to primary");
                if !spi::promote() {
                    self.problem("promotion did not complete".into());
                }
            }
            Action::Checkpoint => spi::request_checkpoint(),
            Action::EmitTermMarker(term) => {
                if self.marked_term != Some(term) && spi::emit_term_marker(term) {
                    self.marked_term = Some(term);
                }
            }
            Action::ReconcileSlots(slots) => spi::reconcile_slots(&slots),
            Action::DropLogicalSlots(slots) => spi::drop_logical_slots(&slots),
            Action::AdvanceSlots(targets) => spi::advance_slots(&targets),
            Action::Rearchive { timeline, segments } => {
                let (_, size) = archive_settings();
                match files::rearchive(&self.data_dir, timeline, &segments, size) {
                    Ok(done) => {
                        if done.marked > 0 {
                            log!(
                                "pg_synod: handed {} WAL segments of earlier timelines to the archiver, which the previous primary may not have archived",
                                done.marked
                            );
                        }
                        if !done.missing.is_empty() {
                            warning!(
                                "pg_synod: {} WAL segments the previous primary may not have archived are gone from pg_wal (first {}); the archive lacks them unless it archived them after all",
                                done.missing.len(),
                                done.missing[0]
                            );
                        }
                    }
                    Err(e) => self.problem(format!("cannot hand WAL back to the archiver: {e}")),
                }
            }
            Action::Fence => {
                if !fence::is_fenced() {
                    fence::set_fenced();
                    let terminated = spi::terminate_clients();
                    log!("pg_synod: fenced this node, terminated {terminated} client sessions");
                }
                // A virtual IP must leave this node before another one is promoted.
                let job = self.callback_job();
                self.callbacks.demote(job);
                self.log_callbacks();
            }
            Action::ShutdownForDemotion => {
                log!("pg_synod: shutting down so this node restarts as a standby");
                self.stop_server();
            }
            Action::ShutdownForRestart { id } => match files::mark_restart(&self.data_dir, id) {
                Ok(()) => {
                    log!("pg_synod: shutting down for rolling restart {id}");
                    self.stop_server();
                }
                Err(e) => self.problem(format!("cannot record the rolling restart: {e}")),
            },
            Action::ClearRestartMarker => {
                if let Err(e) = files::clear_restart_mark(&self.data_dir) {
                    self.problem(format!("cannot clear the rolling restart record: {e}"));
                }
            }
            Action::RequestRewind { source_conninfo } => {
                fence::set_fenced();
                match files::request_rewind(&self.data_dir, &source_conninfo) {
                    Ok(()) => {
                        log!(
                            "pg_synod: this node's WAL diverged from the primary; shutting down for synod preflight to rewind it"
                        );
                        self.stop_server();
                    }
                    Err(e) => self.problem(format!("cannot write the rewind marker: {e}")),
                }
            }
            Action::RequestReclone { source_conninfo } => {
                fence::set_fenced();
                match files::request_reclone(&self.data_dir, &source_conninfo) {
                    Ok(()) => {
                        log!(
                            "pg_synod: this standby has neither streamed from the primary nor replayed WAL for {:?}; shutting down for synod preflight to copy the data directory afresh",
                            self.progressed_at.elapsed()
                        );
                        self.stop_server();
                    }
                    Err(e) => self.problem(format!("cannot write the reclone marker: {e}")),
                }
            }
            Action::Propose(command) => {
                // The timer must be created inside the runtime.
                let proposal = node.propose(command.clone());
                let result = runtime
                    .block_on(async { tokio::time::timeout(PROPOSE_TIMEOUT, proposal).await });
                match result {
                    Ok(Ok(())) => debug1!("pg_synod: proposed {command:?}"),
                    Ok(Err(consensus::Error::Rejected(reason))) => {
                        debug1!("pg_synod: {command:?} was rejected: {reason}")
                    }
                    Ok(Err(e)) => self.problem(format!("proposing {command:?}: {e}")),
                    Err(_) => self.problem(format!("proposing {command:?} timed out")),
                }
            }
        }
    }

    /// Explains, once, why managed.conf has been on disk for a while without taking effect.
    fn check_conf_in_effect(&mut self) {
        let since = *self
            .conf_not_in_effect_since
            .get_or_insert_with(Instant::now);
        if self.conf_problem_reported || since.elapsed() < CONF_EFFECT_GRACE {
            return;
        }
        self.conf_problem_reported = true;
        let why = spi::managed_conf_problem().unwrap_or_else(|| "the reason is unknown".into());
        warning!("pg_synod: managed.conf is not taking effect: {why}");
    }

    fn stop_server(&mut self) {
        self.stopping = true;
        self.stop_callbacks();
        // SAFETY: signals the postmaster, whose pid never changes while this worker runs.
        unsafe { libc::kill(pg_sys::PostmasterPid, libc::SIGINT) };
    }

    /// Reports this node's role to the callback script once it is clear: a standby is a
    /// replica, a writable node is the primary once the cluster recorded it and it holds its
    /// lease. A writable node that may not be primary is fenced, which reports `demoted`.
    fn report_role(&mut self, state: &ClusterState, obs: &Observation, lease_valid: bool) {
        let me = self.controller.me();
        let Some(member) = state.members.get(&me).filter(|m| m.role.has_data()) else {
            return;
        };
        let primary = state.epoch.as_ref().map(|e| e.primary);
        self.callback_context = callback::Context {
            cluster: state.cluster_id.clone().unwrap_or_default(),
            node: member.name.clone(),
            node_id: me.0,
            zone: member.zone.clone(),
            primary: primary
                .and_then(|id| state.members.get(&id))
                .map(|m| m.name.clone())
                .unwrap_or_default(),
            timeline: obs.position.timeline.0,
        };
        let role = if obs.in_recovery {
            callback::Role::Replica
        } else if state.transition.is_none() && primary == Some(me) && lease_valid {
            callback::Role::Primary
        } else {
            self.log_callbacks();
            return;
        };
        let job = self.callback_job();
        self.callbacks.observe(role, job);
        self.log_callbacks();
    }

    /// Builds the callback job for an action and role, if a script is set.
    fn callback_job(
        &self,
    ) -> impl FnOnce(callback::Action, callback::Role) -> Option<callback::Job> + use<> {
        let script = guc::callback();
        let context = self.callback_context.clone();
        let data_dir = self.data_dir.clone();
        let timeout = guc::callback_timeout();
        move |action, role| {
            Some(callback::Job {
                script: script?,
                action,
                role,
                context,
                data_dir,
                timeout,
            })
        }
    }

    /// Runs `on_stop` before the server stops, once, and waits for it.
    pub fn stop_callbacks(&mut self) {
        let job = self.callback_job();
        self.callbacks.stop(job);
        self.log_callbacks();
    }

    fn log_callbacks(&self) {
        for outcome in self.callbacks.take_outcomes() {
            if outcome.ok {
                log!("pg_synod: {}", outcome.message);
            } else {
                warning!("pg_synod: {}", outcome.message);
            }
        }
    }

    /// On the primary, once a minute: reminds to update the extension's SQL objects after
    /// the library was upgraded. Standbys receive the update through replication.
    fn check_sql_version(&mut self, primary: bool) {
        if !primary
            || self
                .sql_version_checked
                .is_some_and(|t| t.elapsed() < SQL_VERSION_CHECK)
        {
            return;
        }
        self.sql_version_checked = Some(Instant::now());
        let library = env!("CARGO_PKG_VERSION");
        match spi::extension_version() {
            Some(sql) if sql != library => {
                if self.sql_version_reported.as_deref() != Some(sql.as_str()) {
                    warning!(
                        "pg_synod: the extension's SQL objects are at version {sql}, the library at {library}; once every member runs {library}, run ALTER EXTENSION pg_synod UPDATE on the primary"
                    );
                    self.sql_version_reported = Some(sql);
                }
            }
            _ => self.sql_version_reported = None,
        }
    }

    fn problem(&mut self, message: String) {
        if self.last_problem.as_deref() != Some(message.as_str()) {
            warning!("pg_synod: {message}");
            self.last_problem = Some(message);
        }
    }
}

/// The server's archive_mode, and its wal_segment_size in bytes.
fn archive_settings() -> (ArchiveMode, u64) {
    // SAFETY: plain settings of this process, read on its only thread that touches them.
    let (mode, size) = unsafe { (pg_sys::XLogArchiveMode, pg_sys::wal_segment_size) };
    let mode = match mode as u32 {
        pg_sys::ArchiveMode::ARCHIVE_MODE_ON => ArchiveMode::On,
        pg_sys::ArchiveMode::ARCHIVE_MODE_ALWAYS => ArchiveMode::Always,
        _ => ArchiveMode::Off,
    };
    (mode, u64::try_from(size).unwrap_or(16 << 20).max(1))
}

/// The same as `pg_reload_conf()`.
fn reload_configuration() {
    // SAFETY: signals the postmaster, whose pid never changes while this worker runs.
    unsafe { libc::kill(pg_sys::PostmasterPid, libc::SIGHUP) };
}

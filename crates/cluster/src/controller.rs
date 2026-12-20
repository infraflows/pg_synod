//! Per-node controller: turns cluster state and local observations into PostgreSQL actions.
//!
//! Reconcile style: every cycle, the main thread of the pg_synod process's bgworker collects a
//! [`LocalObservation`], calls [`Controller::plan`], and executes the returned [`Action`]s. plan
//! does no IO and can be called repeatedly; the same action keeps being returned until the
//! state moves on, so the executor must be idempotent.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use crate::member::{AdminState, Member, Role};
use crate::render;
use crate::state::{ClusterState, Command, Phase, TimelineSwitch, Transition};
use crate::sync::SyncState;
use crate::types::{Lsn, NodeId, TimelineId, WalPosition};

/// Settings owned exclusively by the controller, written to `$PGDATA/pg_synod/managed.conf`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ManagedConf {
    pub primary_conninfo: Option<String>,
    pub primary_slot_name: Option<String>,
    pub synchronous_standby_names: String,
    // Logical slot failover (PostgreSQL 17+). `None` leaves a setting out of the file and
    // unchecked: the server may not know it, or `synod.failover_slots` is off.
    /// Standby: synchronize failover-enabled logical slots from the primary.
    pub sync_replication_slots: Option<bool>,
    /// Standby: required by slot synchronization.
    pub hot_standby_feedback: Option<bool>,
    /// Primary: physical slots of the failover candidates, which logical walsenders wait for.
    pub synchronized_standby_slots: Option<String>,
    /// Cluster-wide settings (`ClusterState::settings`) this server accepts. Written before
    /// the settings above; only compared on disk, since the server normalizes values.
    pub settings: BTreeMap<String, String>,
}

impl ManagedConf {
    /// Renders the full contents of managed.conf.
    pub fn render_file(&self) -> String {
        let opt = |v: &Option<String>| render::quote_guc_string(v.as_deref().unwrap_or(""));
        let mut file = String::from("# Managed by pg_synod. Do not edit.\n");
        if !self.settings.is_empty() {
            file.push_str("# Cluster-wide settings (synod.set_setting).\n");
            for (name, value) in &self.settings {
                file.push_str(&format!("{name} = {}\n", render::quote_guc_string(value)));
            }
            file.push_str("# Replication, set by the controller.\n");
        }
        file.push_str(&format!(
            "primary_conninfo = {}\n\
             primary_slot_name = {}\n\
             synchronous_standby_names = {}\n",
            opt(&self.primary_conninfo),
            opt(&self.primary_slot_name),
            render::quote_guc_string(&self.synchronous_standby_names),
        ));
        let on_off = |b: bool| if b { "'on'" } else { "'off'" };
        if let Some(sync) = self.sync_replication_slots {
            file.push_str(&format!("sync_replication_slots = {}\n", on_off(sync)));
        }
        if let Some(feedback) = self.hot_standby_feedback {
            file.push_str(&format!("hot_standby_feedback = {}\n", on_off(feedback)));
        }
        if let Some(slots) = &self.synchronized_standby_slots {
            let slots = render::quote_guc_string(slots);
            file.push_str(&format!("synchronized_standby_slots = {slots}\n"));
        }
        file
    }

    /// Whether these settings, in effect, carry out `desired`; settings `desired` leaves out
    /// are not compared.
    pub fn satisfies(&self, desired: &ManagedConf) -> bool {
        fn managed<T: PartialEq>(effective: &Option<T>, desired: &Option<T>) -> bool {
            desired.is_none() || effective == desired
        }
        self.primary_conninfo == desired.primary_conninfo
            && self.primary_slot_name == desired.primary_slot_name
            && self.synchronous_standby_names == desired.synchronous_standby_names
            && managed(
                &self.sync_replication_slots,
                &desired.sync_replication_slots,
            )
            && managed(&self.hot_standby_feedback, &desired.hot_standby_feedback)
            && managed(
                &self.synchronized_standby_slots,
                &desired.synchronized_standby_slots,
            )
    }

    /// Parses what [`ManagedConf::render_file`] wrote; `None` for anything else.
    pub fn parse_file(text: &str) -> Option<ManagedConf> {
        let mut conf = ManagedConf::default();
        // render_file always writes these three; a file without them is not ours.
        let mut required = 0;
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let (name, value) = line.split_once('=')?;
            let value = render::unquote_guc_string(value.trim())?;
            let optional = (!value.is_empty()).then(|| value.clone());
            let on_off = || match value.as_str() {
                "on" => Some(true),
                "off" => Some(false),
                _ => None,
            };
            let name = name.trim();
            if matches!(
                name,
                "primary_conninfo" | "primary_slot_name" | "synchronous_standby_names"
            ) {
                required += 1;
            }
            match name {
                "primary_conninfo" => conf.primary_conninfo = optional,
                "primary_slot_name" => conf.primary_slot_name = optional,
                "synchronous_standby_names" => conf.synchronous_standby_names = value,
                "sync_replication_slots" => conf.sync_replication_slots = Some(on_off()?),
                "hot_standby_feedback" => conf.hot_standby_feedback = Some(on_off()?),
                "synchronized_standby_slots" => conf.synchronized_standby_slots = Some(value),
                other if crate::settings::validate_name(other).is_ok() => {
                    conf.settings.insert(other.to_owned(), value);
                }
                _ => return None,
            }
        }
        (required == 3).then_some(conf)
    }
}

/// The server's `archive_mode`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ArchiveMode {
    #[default]
    Off,
    /// Only the primary archives; standbys mark the WAL they receive as archived.
    On,
    /// Every server archives what it has: nothing for pg_synod to do.
    Always,
}

/// Complete WAL segments of one timeline, `[from, to)`, both on segment boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalSegments {
    pub timeline: TimelineId,
    pub from: Lsn,
    pub to: Lsn,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalReceiver {
    Stopped,
    Streaming,
}

/// Observation of the local PostgreSQL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalObservation {
    pub in_recovery: bool,
    /// End of persisted WAL: the flush LSN on a primary, the received-and-flushed LSN on a standby.
    ///
    /// The timeline must be **the timeline of the last flushed record** (received_tli on a
    /// standby), not the newest downloaded timeline history (recoveryTargetTLI). Comparing
    /// (timeline, LSN) in elections is correct for the same reason Raft compares (last term,
    /// index), and depends on this definition.
    pub position: WalPosition,
    pub replay_lsn: Lsn,
    pub wal_receiver: WalReceiver,
    /// Managed settings currently **in effect**, read from GUCs rather than from the file.
    pub managed: ManagedConf,
    /// The contents of managed.conf, or `None` if it is missing or unreadable. A written but
    /// not yet reloaded file can differ from what is in effect; a setting counts as applied
    /// only when both agree.
    pub managed_on_disk: Option<ManagedConf>,
    /// Whether the primary lease is valid.
    pub lease_valid: bool,
    /// Whether local WAL has diverged from the current primary's timeline and needs pg_rewind.
    pub diverged: bool,
    /// Timeline switches leading to the current timeline, from its history file, oldest
    /// first; empty on a timeline without a history file.
    pub timeline_history: Vec<TimelineSwitch>,
    /// Primary only: flushed LSN per standby (application_name), from pg_stat_replication.
    pub replication: BTreeMap<String, Lsn>,
    /// Standby only, PostgreSQL 17+: logical slots with failover enabled that slot
    /// synchronization does not manage. A standby cannot create those, so they are left from
    /// when this node was a primary; they would block synchronizing the primary's slots of the
    /// same names and hold back the primary's vacuum through hot_standby_feedback.
    pub stale_logical_slots: BTreeSet<String>,
    /// How long this standby has made no progress: since the wal_receiver last streamed or
    /// replay last moved (as when restoring WAL from an archive), or since the embedder
    /// started observing.
    pub no_progress_for: Duration,
    /// Cluster-wide settings this server rejects (unknown name, or a value it cannot parse);
    /// they are left out of managed.conf here.
    pub rejected_settings: BTreeSet<String>,
    /// The rolling restart this server last shut down for, from its marker file.
    pub restarted_for: Option<u64>,
    /// Whether replay has not moved for a while with the wal_receiver stopped: what is left
    /// between it and `position` is the incomplete tail of a record that will never arrive,
    /// as when the primary died mid-record.
    pub replay_stalled: bool,
    /// restart_lsn of the local physical slots kept for external consumers and for the
    /// archive, by slot name.
    pub slot_positions: BTreeMap<String, Lsn>,
    pub archive_mode: ArchiveMode,
    /// A server that archives: the start of the oldest WAL segment it has not archived yet,
    /// or of the segment being written when it is up to date.
    pub unarchived_from: Option<Lsn>,
    /// The timeline whose ancestors' segments this node last handed to its archiver (see
    /// [`Action::Rearchive`]), from its marker file.
    pub rearchived: Option<TimelineId>,
    /// The server's `wal_segment_size`, in bytes.
    pub wal_segment_size: u64,
    /// The timeline of the latest checkpoint in pg_control, where the server's pg_rewind takes
    /// the timeline of a source from (PostgreSQL 15; later versions also look at the minimum
    /// recovery point); `None` where that does not matter.
    pub checkpoint_timeline: Option<TimelineId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Atomically rewrite managed.conf and reload.
    WriteManagedConf(ManagedConf),
    /// `pg_promote(wait => true)`。
    Promote,
    /// Ask for an immediate checkpoint, without waiting for it.
    Checkpoint,
    /// Write a term marker into WAL with `pg_logical_emit_message`, once per term.
    EmitTermMarker(crate::Term),
    /// Make exactly these `synod_`-prefixed physical replication slots exist; drop the rest.
    ReconcileSlots(BTreeSet<String>),
    /// Drop these logical replication slots.
    DropLogicalSlots(BTreeSet<String>),
    /// Move these physical slots forward to the given positions (never past replay).
    AdvanceSlots(BTreeMap<String, Lsn>),
    /// A new primary archives what its predecessor may not have: these segments of earlier
    /// timelines, which it received as a standby and marked archived, go back to its archiver
    /// (archive status `.done` becomes `.ready`). Then `timeline` is recorded as handled.
    Rearchive {
        timeline: TimelineId,
        segments: Vec<WalSegments>,
    },
    /// Terminate all client sessions and refuse new connections.
    Fence,
    /// Shut down the postmaster. Safe boot makes it come back as a standby.
    ShutdownForDemotion,
    /// Record that this server restarts for rolling restart `id`, then shut the postmaster
    /// down; the service manager starts it again.
    ShutdownForRestart { id: u64 },
    /// Remove the record of a rolling restart once it counted, or no longer can.
    ClearRestartMarker,
    /// Write the needs_rewind marker and shut down the postmaster; `synod preflight` then runs
    /// pg_rewind.
    RequestRewind { source_conninfo: String },
    /// Write the needs_reclone marker and shut down the postmaster; `synod preflight` then
    /// copies the data directory afresh from the source, keeping this node's identity.
    RequestReclone { source_conninfo: String },
    /// Propose a command to the Raft leader.
    Propose(Command),
}

#[derive(Debug, Clone)]
pub struct Controller {
    me: NodeId,
    /// Local flush LSN when the current sync config took effect: (config version, LSN).
    sync_applied: Option<(u64, Lsn)>,
    /// Database slot synchronization connects to, when logical slot failover is on.
    failover_slots: Option<String>,
    /// How long a standby may fail to stream from a settled primary before it asks to be
    /// copied afresh; `None` never.
    reclone_after: Option<Duration>,
}

impl Controller {
    pub fn new(me: NodeId) -> Self {
        Controller {
            me,
            sync_applied: None,
            failover_slots: None,
            reclone_after: None,
        }
    }

    /// Turns on automatic re-cloning: a standby that has not streamed for `after` while the
    /// cluster has a settled primary, typically because the WAL it needs is gone, asks to be
    /// copied afresh from the primary. Its data holds nothing the primary lacks.
    pub fn set_reclone_after(&mut self, after: Option<Duration>) {
        self.reclone_after = after;
    }

    /// Turns on logical slot failover (PostgreSQL 17+): standbys that can be elected
    /// synchronize failover-enabled logical slots through `dbname`, and the primary holds
    /// logical walsenders back until those standbys have the WAL.
    pub fn with_failover_slots(mut self, dbname: Option<String>) -> Self {
        self.set_failover_slots(dbname);
        self
    }

    /// See [`Controller::with_failover_slots`]; the setting can change at reload.
    pub fn set_failover_slots(&mut self, dbname: Option<String>) {
        self.failover_slots = dbname;
    }

    pub fn me(&self) -> NodeId {
        self.me
    }

    pub fn plan(&mut self, state: &ClusterState, obs: &LocalObservation) -> Vec<Action> {
        let restarting = state
            .restart
            .as_ref()
            .filter(|r| r.current == Some(self.me))
            .map(|r| r.id);
        let mut actions = self.plan_role(state, obs);
        let Some(id) = restarting else {
            if obs.restarted_for.is_some() {
                actions.push(Action::ClearRestartMarker);
            }
            return actions;
        };
        if obs.restarted_for == Some(id) {
            actions.push(Action::Propose(Command::RestartDone { id, node: self.me }));
            return actions;
        }
        // A primary that has to go anyway (a switchover's demotion) restarts for the plan too.
        if let Some(i) = actions
            .iter()
            .position(|a| *a == Action::ShutdownForDemotion)
        {
            actions[i] = Action::ShutdownForRestart { id };
            return actions;
        }
        let me = state.members.get(&self.me);
        let primary = state.primary();
        if state.transition.is_some() || !me.is_some_and(|m| m.role.has_data()) {
            return actions;
        }
        // A standby restarts now; the primary waits for the leader to switch it over, unless
        // there is nobody to switch over to.
        let alone = !state
            .members
            .keys()
            .any(|id| *id != self.me && state.is_electable(*id));
        if primary != Some(self.me) || alone {
            return vec![Action::ShutdownForRestart { id }];
        }
        actions
    }

    /// Everything but rolling restarts.
    fn plan_role(&mut self, state: &ClusterState, obs: &LocalObservation) -> Vec<Action> {
        let Some(member) = state.members.get(&self.me) else {
            return Vec::new();
        };
        if !member.role.has_data() {
            return Vec::new();
        }
        let Some(epoch) = state.epoch.as_ref() else {
            return Vec::new();
        };

        // Accepting writes while not allowed to be primary: fence first, then shut down to demote.
        // A standby cluster has no primary at all: its leader stays in recovery.
        if !obs.in_recovery && (state.upstream.is_some() || !self.may_be_primary(state, obs)) {
            self.sync_applied = None;
            return vec![Action::Fence, Action::ShutdownForDemotion];
        }

        match &state.transition {
            Some(t) => self.plan_transition(state, t, obs),
            // The designated primary is in recovery, so it restarted (safe boot): request re-election
            // right away.
            None if epoch.primary == self.me && state.upstream.is_some() => {
                self.plan_standby_leader(state, obs)
            }
            None if epoch.primary == self.me && obs.in_recovery => {
                vec![Action::Propose(Command::BeginFailover {
                    term: state.latest_term().next(),
                })]
            }
            None if epoch.primary == self.me => self.plan_primary(state, obs),
            None => self.plan_standby(state, obs, epoch.primary),
        }
    }

    fn may_be_primary(&self, state: &ClusterState, obs: &LocalObservation) -> bool {
        match &state.transition {
            None => state.epoch.as_ref().is_some_and(|e| e.primary == self.me) && obs.lease_valid,
            Some(t) => matches!(t.phase, Phase::Promoting { winner, .. } if winner == self.me),
        }
    }

    fn plan_transition(
        &mut self,
        state: &ClusterState,
        t: &Transition,
        obs: &LocalObservation,
    ) -> Vec<Action> {
        match t.phase {
            Phase::Draining if t.from == self.me => self.freeze_and_report(state, t, obs),
            Phase::Draining => self.plan_standby(state, obs, t.from),
            Phase::Collecting => self.freeze_and_report(state, t, obs),
            Phase::Promoting { winner, .. } if winner == self.me => {
                self.plan_promotion(state, t, obs)
            }
            Phase::Promoting { winner, .. } => self.plan_standby(state, obs, winner),
        }
    }

    /// Stops the wal_receiver and reports the position once it has stopped.
    fn freeze_and_report(
        &mut self,
        state: &ClusterState,
        t: &Transition,
        obs: &LocalObservation,
    ) -> Vec<Action> {
        self.sync_applied = None;
        let frozen = self.base_conf(state, obs);
        if !conf_applied(obs, &frozen) {
            return vec![Action::WriteManagedConf(frozen)];
        }
        if obs.wal_receiver != WalReceiver::Stopped {
            return Vec::new();
        }
        if t.reports.get(&self.me) == Some(&obs.position) {
            return Vec::new();
        }
        vec![Action::Propose(Command::ReportFrozen {
            term: t.term,
            node: self.me,
            position: obs.position,
        })]
    }

    /// Standby cluster leader: stream from the upstream, and keep the slots of the members
    /// that stream from here.
    fn plan_standby_leader(&mut self, state: &ClusterState, obs: &LocalObservation) -> Vec<Action> {
        self.sync_applied = None;
        let (Some(upstream), Some(me)) = (state.upstream.as_ref(), state.members.get(&self.me))
        else {
            return Vec::new();
        };
        let desired = ManagedConf {
            primary_conninfo: Some(render::upstream_conninfo(upstream, &me.name)),
            primary_slot_name: upstream.slot.clone(),
            ..self.base_conf(state, obs)
        };
        let mut actions = vec![Action::ReconcileSlots(self.peer_slots(state))];
        if !conf_applied(obs, &desired) {
            actions.push(Action::WriteManagedConf(desired));
        }
        actions
    }

    fn plan_promotion(
        &mut self,
        state: &ClusterState,
        t: &Transition,
        obs: &LocalObservation,
    ) -> Vec<Action> {
        if state.upstream.is_some() {
            // A new standby leader takes over without promoting: it streams from the upstream
            // once that is in effect, and stays on the upstream's timeline.
            let mut actions = self.plan_standby_leader(state, obs);
            if actions.len() == 1 && obs.in_recovery {
                actions.push(Action::Propose(Command::Promoted {
                    term: t.term,
                    node: self.me,
                    timeline: obs.position.timeline,
                    history: obs.timeline_history.clone(),
                }));
            }
            return actions;
        }
        let Some(sync) = state.sync.as_ref() else {
            return Vec::new();
        };
        if obs.in_recovery {
            // The sync config must be in effect before promoting, or the first commits after promotion
            // would lack majority protection.
            let desired = self.primary_conf(state, sync, obs);
            // Physical slots can be created on a standby and survive the promotion. The other
            // members already point at the winner, so the slots go first: their streams then
            // start with the promotion instead of after a failed connection and a retry.
            let slots = Action::ReconcileSlots(self.peer_slots(state));
            if !conf_applied(obs, &desired) {
                return vec![slots, Action::WriteManagedConf(desired)];
            }
            // Replay what was received first, unless what is left is an incomplete record that
            // will never be: promotion drops that tail.
            if obs.replay_lsn < obs.position.lsn && !obs.replay_stalled {
                return vec![slots];
            }
            return vec![slots, Action::Promote];
        }
        let mut actions = vec![
            Action::EmitTermMarker(t.term),
            Action::ReconcileSlots(self.peer_slots(state)),
        ];
        // The history file of the new timeline appears with the promotion; wait for it.
        let has_history = obs
            .timeline_history
            .last()
            .is_some_and(|s| s.to == obs.position.timeline);
        // The other members rewind from here only once the promotion is recorded. pg_rewind of
        // PostgreSQL 15 takes a source's timeline from its latest checkpoint, and the one the
        // promotion starts is spread out: a member rewound before it ends gets a data directory
        // that cannot start. So record the promotion only after a checkpoint on this timeline.
        let checkpointed = obs
            .checkpoint_timeline
            .is_none_or(|tli| tli >= obs.position.timeline);
        if has_history && !checkpointed {
            actions.push(Action::Checkpoint);
        }
        if has_history && checkpointed {
            actions.extend(self.rearchive(state, obs));
            actions.push(Action::Propose(Command::Promoted {
                term: t.term,
                node: self.me,
                timeline: obs.position.timeline,
                history: obs.timeline_history.clone(),
            }));
        }
        actions
    }

    fn plan_primary(&mut self, state: &ClusterState, obs: &LocalObservation) -> Vec<Action> {
        let Some(sync) = state.sync.as_ref() else {
            return Vec::new();
        };
        let desired = self.primary_conf(state, sync, obs);
        if !conf_applied(obs, &desired) {
            self.sync_applied = None;
            return vec![Action::WriteManagedConf(desired)];
        }

        let mut actions = vec![Action::ReconcileSlots(self.peer_slots(state))];
        if self.rearchive_pending(state, obs) {
            // Until the earlier timelines' segments are back with the archiver, this node's
            // own progress would claim them archived.
            actions.extend(self.rearchive(state, obs));
        } else {
            actions.extend(self.archive_report(state, obs));
        }
        actions.extend(advance_archive_slot(state, obs, Lsn(u64::MAX)));
        // The external consumers' progress, for the standbys' copies of their slots.
        let moved: BTreeMap<String, Lsn> = state
            .external_slots
            .iter()
            .filter_map(|(name, reported)| {
                let here = *obs.slot_positions.get(&render::external_slot_name(name))?;
                let behind = reported.is_none_or(|r| here.0 >= r.0 + EXTERNAL_SLOT_REPORT_STEP);
                behind.then(|| (name.clone(), here))
            })
            .collect();
        if !moved.is_empty() {
            actions.push(Action::Propose(Command::ReportExternalSlots {
                node: self.me,
                positions: moved,
            }));
        }
        if !sync.unconfirmed.is_empty() {
            // WAL before the flush LSN at which the new config took effect may only have been acked
            // under the old config; the old config can go once k new-config standbys pass that point.
            let version = sync.current.version;
            let applied_at = match self.sync_applied {
                Some((v, lsn)) if v == version => lsn,
                _ => {
                    self.sync_applied = Some((version, obs.position.lsn));
                    obs.position.lsn
                }
            };
            let caught_up = sync
                .current
                .standbys
                .iter()
                .filter_map(|id| state.members.get(id))
                .filter(|m| {
                    obs.replication
                        .get(&m.name)
                        .is_some_and(|lsn| *lsn >= applied_at)
                })
                .count();
            if caught_up >= sync.current.k {
                actions.push(Action::Propose(Command::ConfirmSync { version }));
            }
        }
        actions
    }

    fn plan_standby(
        &mut self,
        state: &ClusterState,
        obs: &LocalObservation,
        primary: NodeId,
    ) -> Vec<Action> {
        self.sync_applied = None;
        let (Some(primary), Some(me)) = (state.members.get(&primary), state.members.get(&self.me))
        else {
            return Vec::new();
        };
        // During a transition the new timeline is not recorded yet, so a node already following
        // the promoted winner would look diverged; decide only once the epoch is settled.
        let diverged =
            obs.diverged || (state.transition.is_none() && state.is_diverged(obs.position));
        // Only a standby that can be elected needs the logical slots.
        let sync_slots = self.failover_slots.as_deref().filter(|_| is_candidate(me));
        let desired = ManagedConf {
            primary_conninfo: Some(render::primary_conninfo(primary, &me.name, sync_slots)),
            primary_slot_name: Some(render::slot_name(me.id)),
            synchronous_standby_names: String::new(),
            sync_replication_slots: sync_slots.map(|_| true),
            hot_standby_feedback: sync_slots.map(|_| true),
            synchronized_standby_slots: None,
            ..self.base_conf(state, obs)
        };
        let mut actions = Vec::new();
        if diverged {
            // The rewound copy can need the primary's WAL to become consistent, and this worker
            // only runs again once it is: point the server at the primary before it goes down.
            // The diverged server itself cannot follow that history, so nothing streams yet.
            if !conf_applied(obs, &desired) {
                actions.push(Action::WriteManagedConf(desired));
            }
            actions.push(Action::RequestRewind {
                source_conninfo: primary.pg_conninfo.clone(),
            });
            return actions;
        }
        if !conf_applied(obs, &desired) {
            actions.push(Action::WriteManagedConf(desired));
        } else if self.stuck(state, obs) {
            return vec![Action::RequestReclone {
                source_conninfo: primary.pg_conninfo.clone(),
            }];
        }
        if self.failover_slots.is_some() && !obs.stale_logical_slots.is_empty() {
            actions.push(Action::DropLogicalSlots(obs.stale_logical_slots.clone()));
        }
        actions.extend(self.external_slot_copies(state, me, obs));
        actions
    }

    /// The primary's settings: the sync standby list and, with logical slot failover, the
    /// physical slots logical walsenders wait for.
    fn primary_conf(
        &self,
        state: &ClusterState,
        sync: &SyncState,
        obs: &LocalObservation,
    ) -> ManagedConf {
        let synchronized_standby_slots = self.failover_slots.as_ref().map(|_| {
            render::slot_list(
                &standby_slots_to_wait_for(self.me, state, sync, obs),
                &state.members,
            )
        });
        ManagedConf {
            synchronous_standby_names: render::synchronous_standby_names(
                &sync.current,
                &state.members,
            ),
            synchronized_standby_slots,
            ..self.base_conf(state, obs)
        }
    }

    /// What every role writes: the cluster-wide settings this server accepts.
    fn base_conf(&self, state: &ClusterState, obs: &LocalObservation) -> ManagedConf {
        let settings = state
            .settings
            .iter()
            .filter(|(name, _)| !obs.rejected_settings.contains(*name))
            .map(|(name, value)| (name.clone(), value.clone()))
            .collect();
        ManagedConf {
            settings,
            ..ManagedConf::default()
        }
    }

    /// Whether this standby, following a settled primary with the right settings, has failed
    /// to stream for longer than allowed. During a transition streams stop on purpose, and a
    /// primary that is really gone gets failed over instead.
    fn stuck(&self, state: &ClusterState, obs: &LocalObservation) -> bool {
        self.reclone_after.is_some_and(|after| {
            state.transition.is_none()
                && obs.in_recovery
                && obs.wal_receiver == WalReceiver::Stopped
                && obs.no_progress_for >= after
        })
    }

    /// Replication slots the primary keeps: for the other data members, and for external
    /// consumers.
    fn peer_slots(&self, state: &ClusterState) -> BTreeSet<String> {
        state
            .members
            .values()
            .filter(|m| m.id != self.me && m.role.has_data())
            .map(|m| render::slot_name(m.id))
            .chain(
                state
                    .external_slots
                    .keys()
                    .map(|n| render::external_slot_name(n)),
            )
            .chain(state.archived.map(|_| render::ARCHIVE_SLOT.to_owned()))
            .collect()
    }

    /// Whether this primary still has to hand earlier timelines' segments to its archiver.
    fn rearchive_pending(&self, state: &ClusterState, obs: &LocalObservation) -> bool {
        state.archived.is_some()
            && obs.archive_mode == ArchiveMode::On
            && !obs.in_recovery
            && obs.rearchived != Some(obs.position.timeline)
    }

    /// The segments of earlier timelines a new primary archives: on each timeline it
    /// descends from, every complete segment from the last reported archiving position up to
    /// the switch to the next timeline. A timeline's first segment is left out unless the
    /// timeline starts on a boundary: a standby that followed the switch wrote that file only
    /// from the switch on. Its last, partial segment is PostgreSQL's to archive, as `.partial`.
    fn rearchive(&self, state: &ClusterState, obs: &LocalObservation) -> Option<Action> {
        if !self.rearchive_pending(state, obs) {
            return None;
        }
        let archived = state.archived?;
        let timeline = obs.position.timeline;
        // The history file of the current timeline names the ancestors; wait for it.
        if timeline.0 > 1 && obs.timeline_history.last().map(|s| s.to) != Some(timeline) {
            return None;
        }
        let size = obs.wal_segment_size.max(1);
        let mut begins = Lsn(0);
        let segments = obs
            .timeline_history
            .iter()
            .filter_map(|switch| {
                let begin = std::mem::replace(&mut begins, switch.at);
                let from = Lsn(archived.0.max(begin.0).div_ceil(size) * size);
                let to = Lsn(switch.at.0 / size * size);
                (from < to).then_some(WalSegments {
                    timeline: switch.from,
                    from,
                    to,
                })
            })
            .collect();
        Some(Action::Rearchive { timeline, segments })
    }

    /// The primary reports its archiving progress as it moves on by a segment, and that it
    /// stopped archiving with `archive_mode = on`.
    fn archive_report(&self, state: &ClusterState, obs: &LocalObservation) -> Option<Action> {
        let upto = match obs.archive_mode {
            ArchiveMode::On => Some(obs.unarchived_from?),
            ArchiveMode::Off | ArchiveMode::Always => None,
        };
        let moved = match (upto, state.archived) {
            (Some(now), Some(known)) => now > known,
            (now, known) => now != known,
        };
        moved.then_some(Action::Propose(Command::ReportArchived {
            node: self.me,
            upto,
        }))
    }

    /// A standby that can be elected keeps copies of the external slots, moved up to the
    /// primary's reported positions but never past its own replay: once elected, it still
    /// holds the WAL their consumers need.
    fn external_slot_copies(
        &self,
        state: &ClusterState,
        me: &Member,
        obs: &LocalObservation,
    ) -> Vec<Action> {
        if (state.external_slots.is_empty() && state.archived.is_none()) || !is_candidate(me) {
            return Vec::new();
        }
        let names: BTreeSet<String> = state
            .external_slots
            .keys()
            .map(|n| render::external_slot_name(n))
            .chain(state.archived.map(|_| render::ARCHIVE_SLOT.to_owned()))
            .collect();
        let mut advance: BTreeMap<String, Lsn> = state
            .external_slots
            .iter()
            .filter_map(|(name, reported)| {
                let slot = render::external_slot_name(name);
                let target = Lsn(reported.as_ref()?.0.min(obs.replay_lsn.0));
                let here = obs.slot_positions.get(&slot)?;
                (target.0 >= here.0 + EXTERNAL_SLOT_REPORT_STEP).then_some((slot, target))
            })
            .collect();
        if let Some(Action::AdvanceSlots(archive)) =
            advance_archive_slot(state, obs, obs.replay_lsn)
        {
            advance.extend(archive);
        }
        let mut actions = vec![Action::ReconcileSlots(names)];
        if !advance.is_empty() {
            actions.push(Action::AdvanceSlots(advance));
        }
        actions
    }
}

/// Whether `desired` is both on disk and in effect.
fn conf_applied(obs: &LocalObservation, desired: &ManagedConf) -> bool {
    obs.managed.satisfies(desired) && obs.managed_on_disk.as_ref() == Some(desired)
}

/// The standbys logical walsenders must wait for, so a consumer never gets WAL the next
/// primary may lack. An election picks the most advanced member of a set that meets every
/// active sync config's coverage, so WAL flushed by k standbys of each config is safe, as
/// commits are. synchronized_standby_slots waits for every slot it lists, so list the
/// connected members while they suffice and the whole quorum otherwise, when commits wait
/// too. A degraded cluster has accepted losing what only the primary has: no wait.
///
/// A config from before the last promotion can list `me`, the new primary: it has its own WAL.
fn standby_slots_to_wait_for(
    me: NodeId,
    state: &ClusterState,
    sync: &SyncState,
    obs: &LocalObservation,
) -> BTreeSet<NodeId> {
    if state.sync_degraded {
        return BTreeSet::new();
    }
    let connected = |id: &NodeId| {
        *id == me
            || state
                .members
                .get(id)
                .is_some_and(|m| obs.replication.contains_key(&m.name))
    };
    let quorum: BTreeSet<NodeId> = sync
        .active()
        .flat_map(|c| c.standbys.iter().copied())
        .filter(|id| *id != me)
        .collect();
    let enough = sync
        .active()
        .all(|c| c.standbys.iter().filter(|id| connected(id)).count() >= c.k);
    if enough {
        quorum.into_iter().filter(connected).collect()
    } else {
        quorum
    }
}

/// How far an external consumer must move on before the primary reports it: one WAL segment.
const EXTERNAL_SLOT_REPORT_STEP: u64 = 16 << 20;

/// Moves the archive slot up to the reported archiving position, but not past `limit`, once
/// that is a segment ahead: the slot keeps what is not archived yet, and no more.
fn advance_archive_slot(
    state: &ClusterState,
    obs: &LocalObservation,
    limit: Lsn,
) -> Option<Action> {
    let target = Lsn(state.archived?.0.min(limit.0));
    let here = obs.slot_positions.get(render::ARCHIVE_SLOT)?;
    let step = obs.wal_segment_size.max(1);
    (target.0 >= here.0 + step)
        .then(|| Action::AdvanceSlots([(render::ARCHIVE_SLOT.to_owned(), target)].into()))
}

/// Whether the member can be elected primary.
fn is_candidate(member: &Member) -> bool {
    member.role == Role::Voter && member.admin == AdminState::Online
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::tests::{cluster, pos};
    use crate::types::{Term, TimelineId};
    use crate::{Role, TimelineSwitch, WalPosition};

    fn standby_obs(lsn: u64) -> LocalObservation {
        LocalObservation {
            in_recovery: true,
            position: pos(lsn),
            replay_lsn: Lsn(lsn),
            wal_receiver: WalReceiver::Streaming,
            managed: ManagedConf::default(),
            managed_on_disk: Some(ManagedConf::default()),
            lease_valid: false,
            diverged: false,
            timeline_history: Vec::new(),
            replication: BTreeMap::new(),
            stale_logical_slots: BTreeSet::new(),
            no_progress_for: Duration::ZERO,
            rejected_settings: BTreeSet::new(),
            restarted_for: None,
            replay_stalled: false,
            slot_positions: BTreeMap::new(),
            archive_mode: ArchiveMode::Off,
            unarchived_from: None,
            rearchived: None,
            wal_segment_size: 16 << 20,
            checkpoint_timeline: None,
        }
    }

    fn primary_obs(state: &ClusterState, lsn: u64) -> LocalObservation {
        let sync = state.sync.as_ref().unwrap();
        let obs = LocalObservation {
            in_recovery: false,
            lease_valid: true,
            wal_receiver: WalReceiver::Stopped,
            managed: ManagedConf {
                synchronous_standby_names: render::synchronous_standby_names(
                    &sync.current,
                    &state.members,
                ),
                ..ManagedConf::default()
            },
            ..standby_obs(lsn)
        };
        with_conf(obs, None)
    }

    /// Sets the managed settings in effect and, by default, the same on disk.
    fn with_conf(mut obs: LocalObservation, conf: Option<ManagedConf>) -> LocalObservation {
        if let Some(conf) = conf {
            obs.managed = conf;
        }
        obs.managed_on_disk = Some(obs.managed.clone());
        obs
    }

    fn single_write(actions: Vec<Action>) -> ManagedConf {
        match actions.as_slice() {
            [Action::WriteManagedConf(conf)] => conf.clone(),
            other => panic!("expected a single WriteManagedConf, got {other:?}"),
        }
    }

    fn follow_pg1(name: &str) -> ManagedConf {
        ManagedConf {
            primary_conninfo: Some(format!(
                "host=10.0.0.1 port=5432 user=replicator application_name='{name}'"
            )),
            // Test members are named pg<id>.
            primary_slot_name: Some(format!("synod_pg_{}", name.trim_start_matches("pg"))),
            synchronous_standby_names: String::new(),
            ..ManagedConf::default()
        }
    }

    #[test]
    fn electable_standbys_synchronize_logical_slots() {
        let mut s = cluster(3);
        let learner = Member::new(4, "pg4", "10.0.0.4:7000", "host=10.0.0.1 port=5432");
        s.apply(Command::AddMember(learner.with_role(Role::Learner)))
            .unwrap();
        let mut c = Controller::new(NodeId(2)).with_failover_slots(Some("postgres".into()));
        let conf = single_write(c.plan(&s, &standby_obs(10)));
        let expected = ManagedConf {
            primary_conninfo: Some(
                "host=10.0.0.1 port=5432 user=replicator application_name='pg2' dbname='postgres'"
                    .into(),
            ),
            sync_replication_slots: Some(true),
            hot_standby_feedback: Some(true),
            ..follow_pg1("pg2")
        };
        assert_eq!(conf, expected);

        // A learner is never elected: it follows as usual and leaves the settings alone.
        let mut learner = Controller::new(NodeId(4)).with_failover_slots(Some("postgres".into()));
        assert_eq!(
            single_write(learner.plan(&s, &standby_obs(10))),
            follow_pg1("pg4")
        );
    }

    #[test]
    fn logical_walsenders_wait_for_a_connected_quorum() {
        let mut s = cluster(4); // ANY 1 (pg2, pg3, pg4)
        let mut c = Controller::new(NodeId(1)).with_failover_slots(Some("postgres".into()));
        let mut slots = |s: &ClusterState, connected: &[&str]| {
            let mut obs = primary_obs(s, 10);
            obs.replication = connected.iter().map(|n| (n.to_string(), Lsn(10))).collect();
            single_write(c.plan(s, &obs))
                .synchronized_standby_slots
                .unwrap()
        };
        assert_eq!(
            slots(&s, &["pg2", "pg3", "pg4"]),
            "synod_pg_2,synod_pg_3,synod_pg_4"
        );
        // One connected standby meets ANY 1: a lost one does not hold consumers back.
        assert_eq!(slots(&s, &["pg3"]), "synod_pg_3");
        // None connected: commits wait for the quorum, and so do consumers.
        assert_eq!(slots(&s, &[]), "synod_pg_2,synod_pg_3,synod_pg_4");
        // Learners are not in the quorum.
        s.apply(Command::SetRole {
            id: NodeId(4),
            role: Role::Learner,
        })
        .unwrap();
        let version = s.sync.as_ref().unwrap().current.version;
        s.apply(Command::ConfirmSync { version }).unwrap();
        assert_eq!(slots(&s, &["pg2", "pg4"]), "synod_pg_2");
        // Off: the setting is not managed at all.
        let mut off = Controller::new(NodeId(1));
        let obs = primary_obs(&s, 10);
        assert!(
            off.plan(&s, &obs)
                .iter()
                .all(|a| !matches!(a, Action::WriteManagedConf(_)))
        );
    }

    #[test]
    fn new_primary_does_not_wait_for_itself() {
        // Two data members: pg2 is promoted while the config that listed it is unconfirmed.
        let mut s = cluster(2);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        for (id, lsn) in [(1, 10), (2, 10)] {
            s.apply(Command::ReportFrozen {
                term: Term(2),
                node: NodeId(id),
                position: pos(lsn),
            })
            .unwrap();
        }
        s.apply(Command::Elect {
            term: Term(2),
            winner: NodeId(2),
            expected: pos(10),
        })
        .unwrap();
        let mut c = Controller::new(NodeId(2)).with_failover_slots(Some("postgres".into()));
        let conf = c
            .plan(&s, &standby_obs(10))
            .into_iter()
            .find_map(|a| match a {
                Action::WriteManagedConf(conf) => Some(conf),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            conf.synchronized_standby_slots.as_deref(),
            Some("synod_pg_1")
        );
    }

    #[test]
    fn rejoined_primary_drops_its_old_failover_slots() {
        let s = cluster(3);
        let mut obs = with_conf(standby_obs(10), Some(follow_pg1("pg2")));
        obs.stale_logical_slots = ["app".to_owned()].into();
        // Without logical slot failover, logical slots are none of pg_synod's business.
        assert!(Controller::new(NodeId(2)).plan(&s, &obs).is_empty());
        let mut c = Controller::new(NodeId(2)).with_failover_slots(Some("postgres".into()));
        let actions = c.plan(&s, &obs);
        assert_eq!(
            actions.last(),
            Some(&Action::DropLogicalSlots(obs.stale_logical_slots.clone()))
        );
    }

    #[test]
    fn settings_left_out_are_not_compared() {
        let s = cluster(3);
        // The server reports hot_standby_feedback whatever managed.conf says.
        let mut effective = follow_pg1("pg2");
        effective.hot_standby_feedback = Some(false);
        let mut obs = with_conf(standby_obs(10), Some(effective));
        obs.managed_on_disk = Some(follow_pg1("pg2"));
        assert!(Controller::new(NodeId(2)).plan(&s, &obs).is_empty());
        // Managed, it must be in effect too.
        let mut c = Controller::new(NodeId(2)).with_failover_slots(Some("postgres".into()));
        let desired = single_write(c.plan(&s, &obs));
        obs.managed_on_disk = Some(desired.clone());
        assert_eq!(c.plan(&s, &obs), vec![Action::WriteManagedConf(desired)]);
    }

    #[test]
    fn standby_that_cannot_stream_asks_to_be_recloned() {
        let mut s = cluster(3);
        let mut obs = with_conf(standby_obs(10), Some(follow_pg1("pg2")));
        obs.wal_receiver = WalReceiver::Stopped;
        obs.no_progress_for = Duration::from_secs(600);
        let mut c = Controller::new(NodeId(2));
        assert!(c.plan(&s, &obs).is_empty(), "off by default");

        c.set_reclone_after(Some(Duration::from_secs(300)));
        let reclone = Action::RequestReclone {
            source_conninfo: "host=10.0.0.1 port=5432 user=replicator".into(),
        };
        assert_eq!(c.plan(&s, &obs), vec![reclone]);

        obs.no_progress_for = Duration::from_secs(299);
        assert!(c.plan(&s, &obs).is_empty(), "not yet");
        obs.no_progress_for = Duration::from_secs(600);
        // Settings not in effect yet: fix those first.
        let mut unapplied = obs.clone();
        unapplied.managed_on_disk = None;
        assert!(matches!(
            c.plan(&s, &unapplied).as_slice(),
            [Action::WriteManagedConf(_)]
        ));
        // Streams stop during a transition on purpose.
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        assert!(
            !c.plan(&s, &obs)
                .iter()
                .any(|a| matches!(a, Action::RequestReclone { .. }))
        );
    }

    #[test]
    fn cluster_settings_go_to_every_role_unless_rejected() {
        let mut s = cluster(3);
        for (name, value) in [("work_mem", "64MB"), ("bogus_setting", "1")] {
            s.apply(Command::SetSetting {
                name: name.into(),
                value: Some(value.into()),
            })
            .unwrap();
        }
        let mut obs = standby_obs(10);
        obs.rejected_settings = ["bogus_setting".to_owned()].into();
        let only_work_mem: BTreeMap<String, String> =
            [("work_mem".to_owned(), "64MB".to_owned())].into();

        let standby = single_write(Controller::new(NodeId(2)).plan(&s, &obs));
        assert_eq!(standby.settings, only_work_mem);
        let mut primary_obs = primary_obs(&s, 10);
        primary_obs.rejected_settings = obs.rejected_settings.clone();
        let primary = single_write(Controller::new(NodeId(1)).plan(&s, &primary_obs));
        assert_eq!(primary.settings, only_work_mem);
        // Settings are compared on disk only: the server reports them normalized.
        let mut applied = with_conf(standby_obs(10), Some(follow_pg1("pg2")));
        applied.rejected_settings = obs.rejected_settings.clone();
        applied.managed_on_disk = Some(standby.clone());
        assert!(Controller::new(NodeId(2)).plan(&s, &applied).is_empty());

        // Frozen members keep them too.
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        let frozen = single_write(Controller::new(NodeId(3)).plan(&s, &obs));
        assert_eq!(frozen.settings, only_work_mem);
        assert_eq!(frozen.primary_conninfo, None);
        assert_eq!(ManagedConf::parse_file(&frozen.render_file()), Some(frozen));
    }

    #[test]
    fn standby_points_at_primary_with_its_own_slot() {
        let s = cluster(3);
        let mut c = Controller::new(NodeId(2));
        let mut obs = standby_obs(10);
        assert_eq!(
            c.plan(&s, &obs),
            vec![Action::WriteManagedConf(follow_pg1("pg2"))]
        );
        obs = with_conf(obs, Some(follow_pg1("pg2")));
        assert!(c.plan(&s, &obs).is_empty());
    }

    #[test]
    fn diverged_standby_requests_rewind() {
        let s = cluster(3);
        let obs = LocalObservation {
            diverged: true,
            ..standby_obs(10)
        };
        let actions = Controller::new(NodeId(3)).plan(&s, &obs);
        // It follows the primary first: the rewound copy may need its WAL to become consistent
        // before the worker runs again.
        let [Action::WriteManagedConf(conf), Action::RequestRewind { .. }] = actions.as_slice()
        else {
            panic!("{actions:?}");
        };
        assert_eq!(conf, &follow_pg1("pg3"));
        // Already following: only the rewind.
        let obs = with_conf(obs, Some(follow_pg1("pg3")));
        let actions = Controller::new(NodeId(3)).plan(&s, &obs);
        assert!(matches!(actions.as_slice(), [Action::RequestRewind { .. }]));
    }

    #[test]
    fn standby_behind_a_newer_timeline_switch_requests_rewind() {
        let mut s = cluster(3);
        let at = |tl: u32, lsn: u64| WalPosition {
            timeline: TimelineId(tl),
            lsn: Lsn(lsn),
        };
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        for node in [2, 3] {
            let position = at(1, 100);
            s.apply(Command::ReportFrozen {
                term: Term(2),
                node: NodeId(node),
                position,
            })
            .unwrap();
        }
        s.apply(Command::Elect {
            term: Term(2),
            winner: NodeId(2),
            expected: at(1, 100),
        })
        .unwrap();

        // pg1, the old primary, has WAL past the switch point. While the promotion is still in
        // flight it is not judged yet.
        let old_primary = LocalObservation {
            position: at(1, 120),
            ..standby_obs(120)
        };
        assert!(
            !Controller::new(NodeId(1))
                .plan(&s, &old_primary)
                .iter()
                .any(|a| matches!(a, Action::RequestRewind { .. }))
        );

        s.apply(Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history: vec![crate::state::tests::switch(1, 2, 100)],
        })
        .unwrap();
        let actions = Controller::new(NodeId(1)).plan(&s, &old_primary);
        assert!(
            matches!(
                actions.as_slice(),
                [Action::WriteManagedConf(_), Action::RequestRewind { .. }]
            ),
            "{actions:?}"
        );
        let caught_up = LocalObservation {
            position: at(1, 100),
            ..standby_obs(100)
        };
        let actions = Controller::new(NodeId(3)).plan(&s, &caught_up);
        assert!(
            matches!(actions.as_slice(), [Action::WriteManagedConf(_)]),
            "{actions:?}"
        );
    }

    #[test]
    fn primary_writes_quorum_and_keeps_slots() {
        let s = cluster(3);
        let mut c = Controller::new(NodeId(1));
        let obs = with_conf(primary_obs(&s, 10), Some(ManagedConf::default()));
        let conf = single_write(c.plan(&s, &obs));
        assert_eq!(conf.synchronous_standby_names, r#"ANY 1 ("pg2", "pg3")"#);

        let slots: BTreeSet<String> = ["synod_pg_2".into(), "synod_pg_3".into()].into();
        assert_eq!(
            c.plan(&s, &primary_obs(&s, 10)),
            vec![Action::ReconcileSlots(slots)]
        );
    }

    #[test]
    fn primary_confirms_sync_only_after_quorum_passes_switch_point() {
        let mut s = cluster(3);
        s.apply(Command::SetRole {
            id: NodeId(3),
            role: Role::Learner,
        })
        .unwrap();
        let version = s.sync.as_ref().unwrap().current.version;
        let mut c = Controller::new(NodeId(1));

        // The new config took effect at local flush LSN 100; pg2 is still at 90.
        let mut obs = primary_obs(&s, 100);
        obs.replication = [("pg2".into(), Lsn(90)), ("pg3".into(), Lsn(500))].into();
        let confirm = Action::Propose(Command::ConfirmSync { version });
        assert!(
            !c.plan(&s, &obs).contains(&confirm),
            "pg3 is no longer in the quorum"
        );

        // The primary writes on to 200; the switch point stays 100, so pg2 passing it confirms.
        obs.position = pos(200);
        obs.replication.insert("pg2".into(), Lsn(100));
        assert!(c.plan(&s, &obs).contains(&confirm));
    }

    #[test]
    fn sync_config_counts_as_applied_only_when_disk_agrees() {
        let mut s = cluster(3);
        s.apply(Command::SetRole {
            id: NodeId(3),
            role: Role::Learner,
        })
        .unwrap();
        let version = s.sync.as_ref().unwrap().current.version;
        let mut c = Controller::new(NodeId(1));
        let confirm = Action::Propose(Command::ConfirmSync { version });

        // What is in effect matches, but managed.conf still holds a different, not yet
        // reloaded config: rewrite it and do not confirm.
        let mut obs = primary_obs(&s, 100);
        obs.replication = [("pg2".into(), Lsn(500))].into();
        obs.managed_on_disk = Some(ManagedConf::default());
        let actions = c.plan(&s, &obs);
        assert!(
            matches!(actions.as_slice(), [Action::WriteManagedConf(_)]),
            "{actions:?}"
        );
        obs.managed_on_disk = None;
        assert!(
            !c.plan(&s, &obs).contains(&confirm),
            "a missing file is not applied either"
        );

        obs = with_conf(obs, None);
        assert!(c.plan(&s, &obs).contains(&confirm));
    }

    #[test]
    fn managed_conf_file_parses_back() {
        let conf = ManagedConf {
            primary_conninfo: Some("host=x password='it''s' application_name='pg2'".into()),
            primary_slot_name: Some("synod_pg_2".into()),
            synchronous_standby_names: r#"ANY 1 ("pg1", "pg3")"#.into(),
            ..ManagedConf::default()
        };
        assert_eq!(ManagedConf::parse_file(&conf.render_file()), Some(conf));
        let slots = ManagedConf {
            sync_replication_slots: Some(true),
            hot_standby_feedback: Some(false),
            synchronized_standby_slots: Some("synod_pg_2,synod_pg_3".into()),
            ..ManagedConf::default()
        };
        assert_eq!(ManagedConf::parse_file(&slots.render_file()), Some(slots));
        let empty = ManagedConf::default();
        assert_eq!(ManagedConf::parse_file(&empty.render_file()), Some(empty));
        assert_eq!(ManagedConf::parse_file("work_mem = '4MB'\n"), None);
    }

    #[test]
    fn old_primary_fences_when_failover_begins() {
        let mut s = cluster(3);
        let obs = primary_obs(&s, 10);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        let actions = Controller::new(NodeId(1)).plan(&s, &obs);
        assert_eq!(actions, vec![Action::Fence, Action::ShutdownForDemotion]);
    }

    #[test]
    fn primary_without_lease_fences() {
        let s = cluster(3);
        let obs = LocalObservation {
            lease_valid: false,
            ..primary_obs(&s, 10)
        };
        assert_eq!(
            Controller::new(NodeId(1)).plan(&s, &obs),
            vec![Action::Fence, Action::ShutdownForDemotion]
        );
    }

    /// cluster(3) with a rolling restart of every member in which `current` restarts now.
    fn restarting(current: u64) -> ClusterState {
        let mut s = cluster(3);
        s.apply(Command::BeginRestart {
            members: vec![NodeId(1), NodeId(2), NodeId(3)],
        })
        .unwrap();
        for node in [2, 3, 1] {
            s.apply(Command::RestartNext { id: 1 }).unwrap();
            if node == current {
                break;
            }
            s.apply(Command::RestartDone {
                id: 1,
                node: NodeId(node),
            })
            .unwrap();
        }
        s
    }

    #[test]
    fn standby_restarts_on_its_turn_and_reports_once_back() {
        let s = restarting(2);
        let following = with_conf(standby_obs(10), Some(follow_pg1("pg2")));
        assert_eq!(
            Controller::new(NodeId(2)).plan(&s, &following),
            vec![Action::ShutdownForRestart { id: 1 }]
        );
        // pg3 waits for its turn.
        let pg3 = with_conf(standby_obs(10), Some(follow_pg1("pg3")));
        assert!(Controller::new(NodeId(3)).plan(&s, &pg3).is_empty());
        // Back after the restart, pg2 reports it, and then lets the record go.
        let back = LocalObservation {
            restarted_for: Some(1),
            replay_stalled: false,
            slot_positions: BTreeMap::new(),
            ..following.clone()
        };
        assert_eq!(
            Controller::new(NodeId(2)).plan(&s, &back),
            vec![Action::Propose(Command::RestartDone {
                id: 1,
                node: NodeId(2)
            })]
        );
        let mut done = s.clone();
        done.apply(Command::RestartDone {
            id: 1,
            node: NodeId(2),
        })
        .unwrap();
        assert_eq!(
            Controller::new(NodeId(2)).plan(&done, &back),
            vec![Action::ClearRestartMarker]
        );
    }

    #[test]
    fn primary_waits_for_the_switchover_and_restarts_with_its_demotion() {
        let s = restarting(1);
        let obs = primary_obs(&s, 10);
        let actions = Controller::new(NodeId(1)).plan(&s, &obs);
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, Action::ShutdownForRestart { .. })),
            "{actions:?}"
        );
        let mut switching = s.clone();
        switching
            .apply(Command::BeginSwitchover {
                term: Term(2),
                target: NodeId(2),
            })
            .unwrap();
        assert_eq!(
            Controller::new(NodeId(1)).plan(&switching, &obs),
            vec![Action::Fence, Action::ShutdownForRestart { id: 1 }]
        );
    }

    #[test]
    fn a_lone_primary_restarts_in_place() {
        let mut s = cluster(1);
        s.apply(Command::BeginRestart {
            members: vec![NodeId(1)],
        })
        .unwrap();
        s.apply(Command::RestartNext { id: 1 }).unwrap();
        assert_eq!(
            Controller::new(NodeId(1)).plan(&s, &primary_obs(&s, 10)),
            vec![Action::ShutdownForRestart { id: 1 }]
        );
    }

    fn standby_cluster() -> ClusterState {
        let mut s = ClusterState::new();
        s.apply(Command::Bootstrap {
            cluster_id: "dr".into(),
            member: crate::state::tests::member(1),
            timeline: TimelineId(1),
            upstream: Some(crate::Upstream {
                conninfo: "host=upstream port=5432 user=replicator".into(),
                slot: Some("dr".into()),
            }),
            settings: Default::default(),
        })
        .unwrap();
        for id in [2, 3] {
            s.apply(Command::AddMember(crate::state::tests::member(id)))
                .unwrap();
        }
        s
    }

    fn leading(name: &str) -> ManagedConf {
        ManagedConf {
            primary_conninfo: Some(format!(
                "host=upstream port=5432 user=replicator application_name='{name}'"
            )),
            primary_slot_name: Some("dr".into()),
            ..ManagedConf::default()
        }
    }

    #[test]
    fn standby_leader_streams_from_the_upstream_and_others_from_it() {
        let s = standby_cluster();
        // The leader stays in recovery: it neither asks for an election nor promotes.
        let actions = Controller::new(NodeId(1)).plan(&s, &standby_obs(10));
        let slots: BTreeSet<String> = ["synod_pg_2".into(), "synod_pg_3".into()].into();
        assert_eq!(
            actions,
            vec![
                Action::ReconcileSlots(slots.clone()),
                Action::WriteManagedConf(leading("pg1"))
            ]
        );
        let applied = with_conf(standby_obs(10), Some(leading("pg1")));
        assert_eq!(
            Controller::new(NodeId(1)).plan(&s, &applied),
            vec![Action::ReconcileSlots(slots)]
        );
        // The others cascade from it as from a primary.
        assert_eq!(
            Controller::new(NodeId(2)).plan(&s, &standby_obs(10)),
            vec![Action::WriteManagedConf(follow_pg1("pg2"))]
        );
        // A writable member in a standby cluster is fenced, the leader too.
        let writable = LocalObservation {
            in_recovery: false,
            lease_valid: true,
            ..standby_obs(10)
        };
        assert_eq!(
            Controller::new(NodeId(1)).plan(&s, &writable),
            vec![Action::Fence, Action::ShutdownForDemotion]
        );
    }

    #[test]
    fn new_standby_leader_takes_over_without_promoting() {
        let mut s = standby_cluster();
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: pos(50),
        })
        .unwrap();
        let crate::Decision::Elect { winner, expected } = crate::decide(&s) else {
            panic!("no election");
        };
        s.apply(Command::Elect {
            term: Term(2),
            winner,
            expected,
        })
        .unwrap();
        assert_eq!(winner, NodeId(2));
        let mut c = Controller::new(NodeId(2));
        let actions = c.plan(&s, &standby_obs(50));
        assert!(
            actions.contains(&Action::WriteManagedConf(leading("pg2"))),
            "{actions:?}"
        );
        assert!(!actions.iter().any(|a| matches!(a, Action::Promote)));
        let applied = with_conf(standby_obs(50), Some(leading("pg2")));
        let actions = c.plan(&s, &applied);
        assert!(
            actions.iter().any(|a| matches!(
                a,
                Action::Propose(Command::Promoted {
                    node: NodeId(2),
                    timeline: TimelineId(1),
                    ..
                })
            )),
            "{actions:?}"
        );
    }

    #[test]
    fn external_slots_are_kept_by_the_primary_and_copied_by_candidates() {
        let mut s = cluster(3);
        s.apply(Command::SetExternalSlot {
            name: "dr".into(),
            present: true,
        })
        .unwrap();
        let mib = |n: u64| Lsn(n << 20);

        // The primary keeps the slot and reports its consumer once it moved a segment on.
        let mut obs = primary_obs(&s, 10);
        obs.slot_positions = [("synod_ext_dr".to_owned(), mib(100))].into();
        let actions = Controller::new(NodeId(1)).plan(&s, &obs);
        let Some(Action::ReconcileSlots(slots)) = actions.first() else {
            panic!("{actions:?}");
        };
        assert!(slots.contains("synod_ext_dr"), "{slots:?}");
        let report = Command::ReportExternalSlots {
            node: NodeId(1),
            positions: [("dr".to_owned(), mib(100))].into(),
        };
        assert!(actions.contains(&Action::Propose(report.clone())));
        s.apply(report).unwrap();
        obs.slot_positions = [("synod_ext_dr".to_owned(), mib(110))].into();
        let actions = Controller::new(NodeId(1)).plan(&s, &obs);
        assert!(
            !actions.iter().any(|a| matches!(a, Action::Propose(_))),
            "less than a segment: no report"
        );
        assert_eq!(
            s.apply(Command::ReportExternalSlots {
                node: NodeId(2),
                positions: Default::default()
            }),
            Err(crate::ApplyError::NotPrimary(NodeId(2)))
        );

        // A candidate keeps a copy and moves it up to the report, never past its replay.
        let mut standby = with_conf(standby_obs(80 << 20), Some(follow_pg1("pg2")));
        standby.slot_positions = [("synod_ext_dr".to_owned(), mib(20))].into();
        let actions = Controller::new(NodeId(2)).plan(&s, &standby);
        assert!(actions.contains(&Action::ReconcileSlots(["synod_ext_dr".to_owned()].into())));
        assert!(actions.contains(&Action::AdvanceSlots(
            [("synod_ext_dr".to_owned(), mib(80))].into()
        )));
        // A learner does not.
        s.apply(Command::SetRole {
            id: NodeId(3),
            role: Role::Learner,
        })
        .unwrap();
        let learner = with_conf(standby_obs(80 << 20), Some(follow_pg1("pg3")));
        assert!(
            !Controller::new(NodeId(3))
                .plan(&s, &learner)
                .iter()
                .any(|a| matches!(a, Action::ReconcileSlots(_) | Action::AdvanceSlots(_)))
        );
    }

    #[test]
    fn primary_reports_archiving_and_candidates_keep_unarchived_wal() {
        let mut s = cluster(3);
        let mib = |n: u64| Lsn(n << 20);
        let proposals = |actions: &[Action]| -> Vec<Command> {
            actions
                .iter()
                .filter_map(|a| match a {
                    Action::Propose(c) => Some(c.clone()),
                    _ => None,
                })
                .collect()
        };

        // Not archiving: nothing to report or keep.
        let mut obs = primary_obs(&s, 10);
        assert!(proposals(&Controller::new(NodeId(1)).plan(&s, &obs)).is_empty());

        // The first progress is reported; until then there is nothing to re-archive.
        obs.archive_mode = ArchiveMode::On;
        obs.unarchived_from = Some(mib(32));
        let report = Command::ReportArchived {
            node: NodeId(1),
            upto: Some(mib(32)),
        };
        let actions = Controller::new(NodeId(1)).plan(&s, &obs);
        assert_eq!(proposals(&actions), vec![report.clone()]);
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, Action::Rearchive { .. }))
        );
        s.apply(report).unwrap();

        // The primary keeps the archive slot, and hands its archiver the earlier timelines'
        // segments before it reports again: none on the first timeline.
        obs.unarchived_from = Some(mib(48));
        let actions = Controller::new(NodeId(1)).plan(&s, &obs);
        let Some(Action::ReconcileSlots(slots)) = actions.first() else {
            panic!("{actions:?}");
        };
        assert!(slots.contains("synod_archive"), "{slots:?}");
        assert!(actions.contains(&Action::Rearchive {
            timeline: TimelineId(1),
            segments: Vec::new(),
        }));
        assert!(proposals(&actions).is_empty());
        obs.rearchived = Some(TimelineId(1));
        let report = Command::ReportArchived {
            node: NodeId(1),
            upto: Some(mib(48)),
        };
        assert_eq!(
            proposals(&Controller::new(NodeId(1)).plan(&s, &obs)),
            vec![report.clone()]
        );
        s.apply(report).unwrap();
        // No progress, no report; and the slot follows the progress a segment at a time.
        obs.slot_positions = [("synod_archive".to_owned(), mib(16))].into();
        let actions = Controller::new(NodeId(1)).plan(&s, &obs);
        assert!(proposals(&actions).is_empty());
        assert!(actions.contains(&Action::AdvanceSlots(
            [("synod_archive".to_owned(), mib(48))].into()
        )));
        assert_eq!(
            s.apply(Command::ReportArchived {
                node: NodeId(2),
                upto: None
            }),
            Err(crate::ApplyError::NotPrimary(NodeId(2)))
        );

        // A candidate keeps the WAL not archived yet, never more than it replayed.
        let mut standby = with_conf(standby_obs(40 << 20), Some(follow_pg1("pg2")));
        standby.slot_positions = [("synod_archive".to_owned(), mib(0))].into();
        let actions = Controller::new(NodeId(2)).plan(&s, &standby);
        assert!(actions.contains(&Action::ReconcileSlots(["synod_archive".to_owned()].into())));
        assert!(actions.contains(&Action::AdvanceSlots(
            [("synod_archive".to_owned(), mib(40))].into()
        )));

        // Archiving turned off (or every server archiving itself): reported, slot dropped.
        obs.archive_mode = ArchiveMode::Always;
        let report = Command::ReportArchived {
            node: NodeId(1),
            upto: None,
        };
        assert_eq!(
            proposals(&Controller::new(NodeId(1)).plan(&s, &obs)),
            vec![report.clone()]
        );
        s.apply(report).unwrap();
        let actions = Controller::new(NodeId(2)).plan(&s, &standby);
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, Action::ReconcileSlots(_)))
        );
    }

    #[test]
    fn new_primary_rearchives_whole_segments_of_earlier_timelines() {
        let mut s = cluster(3);
        let mib = |n: u64| Lsn(n << 20);
        s.apply(Command::ReportArchived {
            node: NodeId(1),
            upto: Some(mib(48)),
        })
        .unwrap();
        let mut obs = primary_obs(&s, 10);
        obs.archive_mode = ArchiveMode::On;
        obs.position = WalPosition {
            timeline: TimelineId(3),
            lsn: mib(120),
        };
        let c = Controller::new(NodeId(1));
        assert_eq!(c.rearchive(&s, &obs), None, "wait for the history file");

        obs.timeline_history = vec![
            TimelineSwitch {
                from: TimelineId(1),
                to: TimelineId(2),
                at: Lsn(mib(70).0 + 0x100),
            },
            TimelineSwitch {
                from: TimelineId(2),
                to: TimelineId(3),
                at: Lsn(mib(100).0 + 5),
            },
        ];
        // Timeline 1 from the reported position to its last whole segment; timeline 2 from
        // its first whole segment on.
        assert_eq!(
            c.rearchive(&s, &obs),
            Some(Action::Rearchive {
                timeline: TimelineId(3),
                segments: vec![
                    WalSegments {
                        timeline: TimelineId(1),
                        from: mib(48),
                        to: mib(64),
                    },
                    WalSegments {
                        timeline: TimelineId(2),
                        from: mib(80),
                        to: mib(96),
                    },
                ],
            })
        );
        obs.rearchived = Some(TimelineId(3));
        assert_eq!(c.rearchive(&s, &obs), None, "once per timeline");
    }

    #[test]
    fn restarted_primary_asks_for_reelection() {
        let s = cluster(3);
        let actions = Controller::new(NodeId(1)).plan(&s, &standby_obs(10));
        assert_eq!(
            actions,
            vec![Action::Propose(Command::BeginFailover { term: Term(2) })]
        );
    }

    #[test]
    fn standby_freezes_then_reports_once() {
        let mut s = cluster(3);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        let mut c = Controller::new(NodeId(2));
        let mut obs = with_conf(standby_obs(42), Some(follow_pg1("pg2")));

        assert_eq!(
            c.plan(&s, &obs),
            vec![Action::WriteManagedConf(ManagedConf::default())]
        );
        obs = with_conf(obs, Some(ManagedConf::default()));
        assert!(c.plan(&s, &obs).is_empty(), "wait for wal_receiver to stop");
        obs.wal_receiver = WalReceiver::Stopped;
        let report = Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: pos(42),
        };
        assert_eq!(c.plan(&s, &obs), vec![Action::Propose(report.clone())]);

        s.apply(report).unwrap();
        assert!(c.plan(&s, &obs).is_empty());
    }

    #[test]
    fn winner_installs_quorum_before_promoting() {
        let mut s = cluster(3);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        for node in [2, 3] {
            s.apply(Command::ReportFrozen {
                term: Term(2),
                node: NodeId(node),
                position: pos(100),
            })
            .unwrap();
        }
        s.apply(Command::Elect {
            term: Term(2),
            winner: NodeId(2),
            expected: pos(100),
        })
        .unwrap();

        let mut c = Controller::new(NodeId(2));
        let mut obs = LocalObservation {
            wal_receiver: WalReceiver::Stopped,
            replay_lsn: Lsn(80),
            ..standby_obs(100)
        };
        let actions = c.plan(&s, &obs);
        let [Action::ReconcileSlots(_), Action::WriteManagedConf(conf)] = actions.as_slice() else {
            panic!("{actions:?}");
        };
        let conf = conf.clone();
        assert_eq!(conf.synchronous_standby_names, r#"ANY 1 ("pg1", "pg3")"#);

        obs = with_conf(obs, Some(conf));
        let waiting = c.plan(&s, &obs);
        assert!(
            matches!(waiting.as_slice(), [Action::ReconcileSlots(_)]),
            "wait for replay"
        );
        // Unless replay stalled on an incomplete record that will never arrive.
        let stalled = LocalObservation {
            replay_stalled: true,
            ..obs.clone()
        };
        assert!(c.plan(&s, &stalled).contains(&Action::Promote));
        obs.replay_lsn = Lsn(100);
        let slots: BTreeSet<String> = ["synod_pg_1".into(), "synod_pg_3".into()].into();
        assert_eq!(
            c.plan(&s, &obs),
            vec![Action::ReconcileSlots(slots), Action::Promote]
        );

        obs.in_recovery = false;
        obs.timeline_history = vec![crate::state::tests::switch(1, 2, 100)];
        obs.position = WalPosition {
            timeline: TimelineId(2),
            lsn: Lsn(101),
        };
        let promoted = Action::Propose(Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history: vec![crate::state::tests::switch(1, 2, 100)],
        });
        let actions = c.plan(&s, &obs);
        assert!(actions.contains(&promoted));

        // Where pg_rewind reads a source's timeline from its latest checkpoint (PostgreSQL
        // 15), the promotion is recorded only once a checkpoint ran on the new timeline.
        obs.checkpoint_timeline = Some(TimelineId(1));
        let actions = c.plan(&s, &obs);
        assert!(actions.contains(&Action::Checkpoint), "{actions:?}");
        assert!(!actions.contains(&promoted), "{actions:?}");
        obs.checkpoint_timeline = Some(TimelineId(2));
        let actions = c.plan(&s, &obs);
        assert!(!actions.contains(&Action::Checkpoint), "{actions:?}");
        assert!(actions.contains(&promoted), "{actions:?}");

        // The other nodes switch to following the winner.
        let follow = Controller::new(NodeId(3)).plan(&s, &standby_obs(100));
        let conf = single_write(follow);
        assert!(conf.primary_conninfo.unwrap().starts_with("host=10.0.0.2 "));
    }

    #[test]
    fn managed_conf_file_is_quoted() {
        let conf = follow_pg1("pg2");
        assert_eq!(
            conf.render_file(),
            "# Managed by pg_synod. Do not edit.\n\
             primary_conninfo = 'host=10.0.0.1 port=5432 user=replicator application_name=''pg2'''\n\
             primary_slot_name = 'synod_pg_2'\n\
             synchronous_standby_names = ''\n"
        );
    }
}

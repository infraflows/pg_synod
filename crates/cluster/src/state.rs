//! Cluster state machine.
//!
//! Every [`Command`] in the Raft log is applied with [`ClusterState::apply`] on every node in
//! the same order.
//! apply must be deterministic: no clock reads, no IO. A failed command leaves the state
//! unchanged.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::election::{Decision, decide};
use crate::member::{AdminState, InvalidName, Member, Role, validate_name, validate_zone};
use crate::sync::{SyncConfig, SyncState};
use crate::types::{Lsn, NodeId, Term, TimelineId, WalPosition};

/// The cluster feature level this build implements.
///
/// Rolling upgrades rely on it. Every member records the level its software supports, and the
/// cluster runs at the level all of them support: the Raft leader raises it once the last
/// member is upgraded. A command a release adds gets that release's level from
/// [`Command::min_level`] and is refused until the cluster runs at it, so a member still on
/// the older release never meets a log entry it cannot read. Once raised, the level never
/// goes down: members on an older release can no longer start or join.
///
/// Raise it, and give new commands the new level, whenever a release adds a command or a new
/// meaning to existing data. Added fields need no new level as long as older releases may
/// ignore them; they must be `#[serde(default)]` so data from older releases still reads.
pub const LEVEL: u32 = 1;

/// The level of data written before levels existed, and of every cluster at first.
pub(crate) fn first_level() -> u32 {
    1
}

/// The current primary epoch (the most recently completed promotion).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Epoch {
    pub primary: NodeId,
    pub term: Term,
    pub timeline: TimelineId,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TransitionKind {
    Failover,
    Switchover { target: NodeId },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Phase {
    /// Switchover only: the old primary terminates sessions and shuts down while standbys receive
    /// its last WAL.
    Draining,
    /// Data members stop their wal_receiver and report their WAL position.
    Collecting,
    /// A winner has been elected and is being promoted.
    Promoting {
        winner: NodeId,
        expected: WalPosition,
    },
}

/// A primary transition (failover or planned switchover).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transition {
    pub term: Term,
    pub kind: TransitionKind,
    /// The primary being replaced.
    pub from: NodeId,
    pub phase: Phase,
    /// WAL positions reported after freezing.
    pub reports: BTreeMap<NodeId, WalPosition>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Command {
    /// Initializes the cluster from a running primary.
    Bootstrap {
        cluster_id: String,
        member: Member,
        timeline: TimelineId,
        /// A standby cluster: `member` is a standby of this upstream and leads the cluster as
        /// its standby leader. See [`Upstream`].
        #[serde(default)]
        upstream: Option<Upstream>,
        /// Cluster-wide settings the cluster starts with, such as those of the cluster a
        /// restored backup came from.
        #[serde(default)]
        settings: BTreeMap<String, String>,
    },
    AddMember(Member),
    /// Only non-voters outside every active sync config can be removed: demote to learner first,
    /// wait for the primary to confirm, then remove.
    RemoveMember {
        id: NodeId,
    },
    SetRole {
        id: NodeId,
        role: Role,
    },
    SetAdmin {
        id: NodeId,
        admin: AdminState,
    },
    SetWeight {
        id: NodeId,
        weight: u8,
    },
    BeginFailover {
        term: Term,
    },
    BeginSwitchover {
        term: Term,
        target: NodeId,
    },
    ReportFrozen {
        term: Term,
        node: NodeId,
        position: WalPosition,
    },
    Elect {
        term: Term,
        winner: NodeId,
        expected: WalPosition,
    },
    Promoted {
        term: Term,
        node: NodeId,
        timeline: TimelineId,
        /// Every timeline switch leading to `timeline`, from its history file, oldest first.
        /// It may include switches the cluster never recorded, made by a winner that promoted
        /// and failed before reporting it.
        history: Vec<TimelineSwitch>,
    },
    /// The primary confirms the current sync config is in effect and k of its standbys have
    /// flushed past the WAL position at which it took effect.
    ConfirmSync {
        version: u64,
    },
    SetSyncMode {
        mode: SyncMode,
    },
    /// Maintenance mode: while paused, the leader starts no automatic failover or failback,
    /// and a restarted primary is elected again in preference to its standbys.
    SetFailoverPaused {
        paused: bool,
    },
    /// Starts a rolling restart of these data members, e.g. for settings that need one: the
    /// standbys one at a time, then the primary, which hands over to a restarted standby
    /// first. See [`RollingRestart`].
    BeginRestart {
        members: Vec<NodeId>,
    },
    /// Leader: the next member of the rolling restart goes, once the cluster is healthy.
    RestartNext {
        id: u64,
    },
    /// A member restarted for rolling restart `id`.
    RestartDone {
        id: u64,
        node: NodeId,
    },
    CancelRestart,
    /// Standby cluster: change where the standby leader replicates from, or with `None` turn
    /// the cluster into an ordinary one (disaster recovery): the standby leader is then
    /// elected again and promoted. An ordinary cluster cannot become a standby cluster.
    SetUpstream {
        upstream: Option<Upstream>,
    },
    /// Adds (or with `present: false` removes) a physical slot kept for a consumer outside the
    /// cluster, such as a standby cluster, named `synod_ext_<name>` (see
    /// [`ClusterState::external_slots`]).
    SetExternalSlot {
        name: String,
        present: bool,
    },
    /// The primary's restart_lsn of each external slot, reported as its consumer moves on.
    ReportExternalSlots {
        node: NodeId,
        positions: BTreeMap<String, Lsn>,
    },
    /// The primary's WAL archiving progress (see [`ClusterState::archived`]): the start of
    /// the oldest segment not yet archived, or `None` when it does not archive with
    /// `archive_mode = on`.
    ReportArchived {
        node: NodeId,
        upto: Option<Lsn>,
    },
    /// Relaxed mode only: run without synchronous standbys (or again with them). Proposed by
    /// the leader when none of the primary's sync standbys is available, and when one is back.
    SetSyncDegraded {
        degraded: bool,
    },
    /// Sets a cluster-wide PostgreSQL setting, or removes it with `None`.
    SetSetting {
        name: String,
        value: Option<String>,
    },
    SetZone {
        id: NodeId,
        zone: String,
    },
    SetZonePriority(ZonePriority),
    /// A member reports the feature level its software supports, after a restart on another
    /// release.
    ReportLevel {
        id: NodeId,
        level: u32,
    },
    /// Raises the cluster feature level once every member supports it; proposed by the Raft
    /// leader.
    RaiseLevel {
        level: u32,
    },
}

impl Command {
    /// The cluster feature level a command needs. Every command of a release that raised
    /// [`LEVEL`] gets the new level here; older ones keep theirs.
    pub fn min_level(&self) -> u32 {
        match self {
            Command::Bootstrap { .. }
            | Command::AddMember(_)
            | Command::RemoveMember { .. }
            | Command::SetRole { .. }
            | Command::SetAdmin { .. }
            | Command::SetWeight { .. }
            | Command::BeginFailover { .. }
            | Command::BeginSwitchover { .. }
            | Command::ReportFrozen { .. }
            | Command::Elect { .. }
            | Command::Promoted { .. }
            | Command::ConfirmSync { .. }
            | Command::SetSyncMode { .. }
            | Command::SetFailoverPaused { .. }
            | Command::BeginRestart { .. }
            | Command::RestartNext { .. }
            | Command::RestartDone { .. }
            | Command::CancelRestart
            | Command::SetUpstream { .. }
            | Command::SetExternalSlot { .. }
            | Command::ReportExternalSlots { .. }
            | Command::ReportArchived { .. }
            | Command::SetSyncDegraded { .. }
            | Command::SetSetting { .. }
            | Command::SetZone { .. }
            | Command::SetZonePriority(_)
            | Command::ReportLevel { .. }
            | Command::RaiseLevel { .. } => 1,
        }
    }
}

/// What happens when the primary has no synchronous standby left.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum SyncMode {
    /// Commits wait for a synchronous standby, however long it takes: no committed data is
    /// ever lost (RPO = 0).
    #[default]
    Strict,
    /// After every sync standby has been unavailable for the failover timeout, the primary
    /// commits asynchronously until one is back. While degraded there is no automatic
    /// failover, since no standby is known to hold every commit.
    Relaxed,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ApplyError {
    #[error("cluster is not bootstrapped")]
    NotBootstrapped,
    #[error("cluster is already bootstrapped")]
    AlreadyBootstrapped,
    #[error("bootstrap member must be a voter")]
    BootstrapNotVoter,
    #[error(transparent)]
    InvalidName(#[from] InvalidName),
    #[error("member {0} already exists")]
    DuplicateId(NodeId),
    #[error("member name {0:?} is already taken")]
    DuplicateName(String),
    #[error("unknown member {0}")]
    UnknownMember(NodeId),
    #[error("member {0} is the primary")]
    IsPrimary(NodeId),
    #[error("member {0} is a voter; demote it to learner first")]
    StillVoter(NodeId),
    #[error("member {0} is still in an unconfirmed sync config")]
    InSyncConfig(NodeId),
    #[error("cannot change role between witness and data-bearing roles")]
    InvalidRoleChange,
    #[error("member {0} does not hold data")]
    NotDataMember(NodeId),
    #[error("member {0} cannot be elected")]
    NotElectable(NodeId),
    #[error("a primary transition is in progress")]
    TransitionInProgress,
    #[error("no primary transition is in progress")]
    NoTransition,
    #[error("stale term: expected {expected}, got {got}")]
    StaleTerm { expected: Term, got: Term },
    #[error("command does not fit the current transition phase")]
    WrongPhase,
    #[error("timeline history does not end with the switch to {expected}")]
    BadTimelineHistory { expected: TimelineId },
    #[error("promoted timeline {got} does not advance past {current}")]
    TimelineNotAdvanced {
        current: TimelineId,
        got: TimelineId,
    },
    #[error("proposed election does not match the decision: {0}")]
    ElectionMismatch(String),
    #[error("stale sync config version: current {current}, got {got}")]
    StaleSyncVersion { current: u64, got: u64 },
    #[error("replication can only be degraded in relaxed sync mode")]
    SyncModeStrict,
    #[error("{0}")]
    InvalidSetting(String),
    #[error("invalid zone {0:?}")]
    InvalidZone(String),
    #[error("zone {0:?} is listed twice")]
    DuplicateZone(String),
    #[error(
        "the cluster runs at feature level {cluster}; this needs level {needed}, which it reaches once every member is upgraded"
    )]
    LevelTooLow { needed: u32, cluster: u32 },
    #[error("software supporting feature level {level} cannot run in a cluster at level {cluster}")]
    BelowClusterLevel { level: u32, cluster: u32 },
    #[error("member {member} only supports feature level {supported}")]
    MemberBelowLevel { member: NodeId, supported: u32 },
    #[error("a rolling restart is already in progress")]
    RestartInProgress,
    #[error("no rolling restart {0} is in progress")]
    NoSuchRestart(u64),
    #[error("a rolling restart needs at least one data member")]
    NothingToRestart,
    #[error("member {0} is not the one restarting now")]
    NotRestarting(NodeId),
    #[error("an ordinary cluster cannot become a standby cluster")]
    NotStandbyCluster,
    #[error("the upstream conninfo must not be empty")]
    EmptyUpstream,
    #[error("member {0} is not the settled primary")]
    NotPrimary(NodeId),
}

/// One timeline switch made by a promotion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TimelineSwitch {
    pub from: TimelineId,
    pub to: TimelineId,
    /// The parent timeline's WAL ends here on the new timeline.
    pub at: Lsn,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterState {
    pub cluster_id: Option<String>,
    pub members: BTreeMap<NodeId, Member>,
    pub epoch: Option<Epoch>,
    pub sync: Option<SyncState>,
    pub transition: Option<Transition>,
    /// Every promotion's timeline switch, oldest first.
    pub timeline_history: Vec<TimelineSwitch>,
    pub sync_mode: SyncMode,
    /// Whether the primary currently runs without synchronous standbys (relaxed mode only).
    pub sync_degraded: bool,
    /// Cluster-wide PostgreSQL settings every data member writes into managed.conf.
    pub settings: BTreeMap<String, String>,
    /// Where the primary should run; see [`ZonePriority`].
    pub zone_priority: ZonePriority,
    /// Cluster feature level; see [`LEVEL`]. 0 before bootstrap, and in data from before
    /// levels existed: read it with [`ClusterState::level`].
    #[serde(default)]
    pub level: u32,
    /// Maintenance mode; see [`Command::SetFailoverPaused`].
    #[serde(default)]
    pub failover_paused: bool,
    /// The rolling restart in progress, if any.
    #[serde(default)]
    pub restart: Option<RollingRestart>,
    /// Id of the latest rolling restart.
    #[serde(default)]
    pub restart_seq: u64,
    /// Standby cluster: where the standby leader replicates from; `None` for an ordinary
    /// cluster.
    #[serde(default)]
    pub upstream: Option<Upstream>,
    /// Physical slots kept for consumers outside the cluster, by name, with the primary's
    /// latest reported restart_lsn. The primary keeps each one, and every standby that can be
    /// elected keeps a copy advanced up to that position, so that a new primary still holds
    /// the WAL the consumer needs.
    #[serde(default)]
    pub external_slots: BTreeMap<String, Option<Lsn>>,
    /// WAL archiving with `archive_mode = on`: every segment before this position has been
    /// archived, as the primary last reported. Standbys mark the WAL they receive as archived
    /// without archiving it, so every standby that can be elected keeps the WAL from here on,
    /// and a new primary archives the segments of earlier timelines from here on: a failover
    /// leaves no gap in the archive. `None` when the primary does not archive that way.
    #[serde(default)]
    pub archived: Option<Lsn>,
}

/// The upstream of a standby cluster, typically the primary of another pg_synod cluster in
/// another region. The cluster's epoch primary is then a standby leader: it stays in recovery
/// and streams from the upstream, and the other members stream from it. Failover moves the
/// standby leader role without a promotion; [`Command::SetUpstream`] with `None` promotes
/// the cluster for disaster recovery.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Upstream {
    /// libpq conninfo of the upstream server, without application_name.
    pub conninfo: String,
    /// A physical replication slot on the upstream for this cluster, if one was created.
    #[serde(default)]
    pub slot: Option<String>,
}

/// A rolling restart: data members restart one at a time, standbys first and the primary
/// last. The leader moves on to the next member once every data member reports and every
/// standby streams; the primary's turn starts with a switchover to a restarted standby, whose
/// demotion restarts it. Each member reports its own restart, so no clocks are compared.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RollingRestart {
    /// Tells this restart from earlier ones: a member restarted for an earlier one does not
    /// count.
    pub id: u64,
    /// Members still to restart, in order; `current` is the first while it restarts.
    pub remaining: Vec<NodeId>,
    /// The member restarting now.
    pub current: Option<NodeId>,
}

/// Zones in order of preference for the primary. Elections prefer a better zone among the
/// members that hold the most WAL, and never trade WAL for a zone. With `failback_after_ms`
/// set, the Raft leader also switches the primary back to a better zone once a member there
/// has caught up and stayed healthy that long.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZonePriority {
    pub zones: Vec<String>,
    pub failback_after_ms: Option<u64>,
}

impl ZonePriority {
    /// Rank of `zone`: its position in the list, after every listed zone if unlisted. Equal
    /// for every zone when there is no list.
    pub fn rank(&self, zone: &str) -> usize {
        self.zones
            .iter()
            .position(|z| z == zone)
            .unwrap_or(self.zones.len())
    }
}

impl ClusterState {
    pub fn new() -> Self {
        Self::default()
    }

    /// The cluster feature level; see [`LEVEL`].
    pub fn level(&self) -> u32 {
        self.level.max(first_level())
    }

    /// The level every member supports, if above the cluster's: the leader raises it.
    pub fn level_to_raise(&self) -> Option<u32> {
        let supported = self.members.values().map(|m| m.level).min()?;
        (self.cluster_id.is_some() && supported > self.level()).then_some(supported)
    }

    /// The order a rolling restart of `members` takes: the standbys by id, then the primary.
    pub fn restart_order(&self, members: &[NodeId]) -> Result<Vec<NodeId>, ApplyError> {
        let mut wanted = std::collections::BTreeSet::new();
        for id in members {
            if !self.member(*id)?.role.has_data() {
                return Err(ApplyError::NotDataMember(*id));
            }
            wanted.insert(*id);
        }
        let primary = self.primary();
        let mut order: Vec<NodeId> = wanted
            .iter()
            .copied()
            .filter(|id| Some(*id) != primary)
            .collect();
        order.extend(primary.filter(|p| wanted.contains(p)));
        if order.is_empty() {
            return Err(ApplyError::NothingToRestart);
        }
        Ok(order)
    }

    fn restart_mut(&mut self, id: u64) -> Result<&mut RollingRestart, ApplyError> {
        self.restart
            .as_mut()
            .filter(|r| r.id == id)
            .ok_or(ApplyError::NoSuchRestart(id))
    }

    pub fn member_by_name(&self, name: &str) -> Option<&Member> {
        self.members.values().find(|m| m.name == name)
    }

    /// Highest term used so far; the next transition uses it plus one.
    pub fn latest_term(&self) -> Term {
        match (&self.transition, &self.epoch) {
            (Some(t), _) => t.term,
            (None, Some(e)) => e.term,
            (None, None) => Term(0),
        }
    }

    /// Whether a node can be elected primary: online, holds data, and at least one of:
    /// - it is a voter;
    /// - it is still in an active sync config (just demoted to learner, may hold commits);
    /// - it is the current primary itself (its WAL is a superset of every commit).
    pub fn is_electable(&self, id: NodeId) -> bool {
        let Some(m) = self.members.get(&id) else {
            return false;
        };
        let in_sync = self.sync.as_ref().is_some_and(|s| s.involves(id));
        let is_primary = self.primary() == Some(id);
        m.admin == AdminState::Online
            && m.role.has_data()
            && (m.role == Role::Voter || in_sync || is_primary)
    }

    /// Whether WAL ending at `position` has diverged from the current primary's history, so the
    /// node must be rewound before it can follow.
    ///
    /// Walking back from the current timeline gives the end of every ancestor timeline. WAL on
    /// an ancestor up to that end is shared; WAL beyond it, or on a timeline outside the chain
    /// (an abandoned branch, or a timeline newer than the current one), is not.
    pub fn is_diverged(&self, position: WalPosition) -> bool {
        // A standby cluster follows its upstream's history, which it does not record.
        if self.upstream.is_some() {
            return false;
        }
        let Some(epoch) = &self.epoch else {
            return false;
        };
        let mut timeline = epoch.timeline;
        if position.timeline == timeline {
            return false;
        }
        for switch in self.timeline_history.iter().rev() {
            if switch.to != timeline {
                continue;
            }
            if switch.from == position.timeline {
                return position.lsn > switch.at;
            }
            timeline = switch.from;
        }
        true
    }

    /// Applies one command. On failure the state is left unchanged.
    pub fn apply(&mut self, cmd: Command) -> Result<(), ApplyError> {
        let mut next = self.clone();
        next.apply_in_place(cmd)?;
        *self = next;
        Ok(())
    }

    fn apply_in_place(&mut self, cmd: Command) -> Result<(), ApplyError> {
        if self.cluster_id.is_some() && cmd.min_level() > self.level() {
            return Err(ApplyError::LevelTooLow {
                needed: cmd.min_level(),
                cluster: self.level(),
            });
        }
        match cmd {
            Command::Bootstrap {
                cluster_id,
                member,
                timeline,
                upstream,
                settings,
            } => {
                if upstream
                    .as_ref()
                    .is_some_and(|u| u.conninfo.trim().is_empty())
                {
                    return Err(ApplyError::EmptyUpstream);
                }
                for (name, value) in &settings {
                    crate::settings::validate_setting(name, value)
                        .map_err(ApplyError::InvalidSetting)?;
                }
                if self.cluster_id.is_some() {
                    return Err(ApplyError::AlreadyBootstrapped);
                }
                validate_name(&member.name)?;
                if member.role != Role::Voter {
                    return Err(ApplyError::BootstrapNotVoter);
                }
                let id = member.id;
                self.level = member.level.max(first_level());
                self.members.insert(id, member);
                self.epoch = Some(Epoch {
                    primary: id,
                    term: Term(1),
                    timeline,
                });
                self.sync = Some(SyncState::new(SyncConfig::for_primary(
                    1,
                    id,
                    &self.members,
                )));
                self.cluster_id = Some(cluster_id);
                self.upstream = upstream;
                self.settings = settings;
            }
            Command::AddMember(member) => {
                self.require_stable()?;
                validate_name(&member.name)?;
                if member.level < self.level() {
                    return Err(ApplyError::BelowClusterLevel {
                        level: member.level,
                        cluster: self.level(),
                    });
                }
                if self.members.contains_key(&member.id) {
                    return Err(ApplyError::DuplicateId(member.id));
                }
                if self.member_by_name(&member.name).is_some() {
                    return Err(ApplyError::DuplicateName(member.name));
                }
                self.members.insert(member.id, member);
                self.refresh_sync();
            }
            Command::RemoveMember { id } => {
                self.require_stable()?;
                let m = self.member(id)?;
                if self.primary() == Some(id) {
                    return Err(ApplyError::IsPrimary(id));
                }
                if m.role == Role::Voter {
                    return Err(ApplyError::StillVoter(id));
                }
                if self.sync.as_ref().is_some_and(|s| s.involves(id)) {
                    return Err(ApplyError::InSyncConfig(id));
                }
                self.members.remove(&id);
                if let Some(r) = &mut self.restart {
                    r.remaining.retain(|n| *n != id);
                    if r.current == Some(id) {
                        r.current = None;
                    }
                    if r.remaining.is_empty() {
                        self.restart = None;
                    }
                }
            }
            Command::SetRole { id, role } => {
                self.require_stable()?;
                let current = self.member(id)?.role;
                if self.primary() == Some(id) {
                    return Err(ApplyError::IsPrimary(id));
                }
                if current.has_data() != role.has_data() {
                    return Err(ApplyError::InvalidRoleChange);
                }
                self.member_mut(id)?.role = role;
                self.refresh_sync();
            }
            Command::SetAdmin { id, admin } => self.member_mut(id)?.admin = admin,
            Command::SetWeight { id, weight } => self.member_mut(id)?.weight = weight,
            Command::BeginFailover { term } => {
                let mut from = self.primary().ok_or(ApplyError::NotBootstrapped)?;
                if let Some(t) = &self.transition {
                    // If the winner dies before promoting, or the old primary never demotes during a
                    // switchover, a new term may take over.
                    let promoting = matches!(t.phase, Phase::Promoting { .. });
                    let stuck_draining = matches!(t.kind, TransitionKind::Switchover { .. })
                        && t.phase == Phase::Draining;
                    if !promoting && !stuck_draining {
                        return Err(ApplyError::TransitionInProgress);
                    }
                    // A winner may have promoted, served and committed without its promotion
                    // being recorded. It, not the recorded primary, is the one being replaced:
                    // only its own report is a superset of every commit.
                    if let Phase::Promoting { winner, .. } = t.phase {
                        from = winner;
                    }
                }
                self.check_next_term(term)?;
                self.transition = Some(Transition {
                    term,
                    kind: TransitionKind::Failover,
                    from,
                    phase: Phase::Collecting,
                    reports: BTreeMap::new(),
                });
            }
            Command::BeginSwitchover { term, target } => {
                self.require_stable()?;
                self.check_next_term(term)?;
                let from = self.primary().ok_or(ApplyError::NotBootstrapped)?;
                let t = self.member(target)?;
                if target == from {
                    return Err(ApplyError::IsPrimary(target));
                }
                if t.role != Role::Voter || t.admin != AdminState::Online {
                    return Err(ApplyError::NotElectable(target));
                }
                self.transition = Some(Transition {
                    term,
                    kind: TransitionKind::Switchover { target },
                    from,
                    phase: Phase::Draining,
                    reports: BTreeMap::new(),
                });
            }
            Command::ReportFrozen {
                term,
                node,
                position,
            } => {
                if !self.member(node)?.role.has_data() {
                    return Err(ApplyError::NotDataMember(node));
                }
                // A position may be on a timeline newer than the recorded one: a winner that
                // promoted, was followed and failed before reporting its promotion.
                let t = self.transition_mut(term)?;
                match t.phase {
                    Phase::Draining if node == t.from => t.phase = Phase::Collecting,
                    Phase::Collecting => {}
                    _ => return Err(ApplyError::WrongPhase),
                }
                t.reports.insert(node, position);
            }
            Command::Elect {
                term,
                winner,
                expected,
            } => {
                if self.transition_mut(term)?.phase != Phase::Collecting {
                    return Err(ApplyError::WrongPhase);
                }
                // Recompute and reject results proposed by a stale leader or a faulty implementation.
                match decide(self) {
                    Decision::Elect {
                        winner: w,
                        expected: e,
                    } if w == winner && e == expected => {}
                    other => return Err(ApplyError::ElectionMismatch(format!("{other:?}"))),
                }
                // The winner must install the new sync config before promoting. The old config stays
                // unconfirmed: if the winner dies before others catch up with it, the next election still
                // needs coverage under the old config.
                // A new primary starts with synchronous standbys; the leader degrades again if
                // they stay unavailable.
                self.sync_degraded = false;
                let sync = self.sync.as_mut().ok_or(ApplyError::NotBootstrapped)?;
                let version = sync.current.version + 1;
                sync.transition_to(SyncConfig::for_primary(version, winner, &self.members));
                if self.upstream.is_some() {
                    sync.unconfirmed.clear();
                }
                self.transition_mut(term)?.phase = Phase::Promoting { winner, expected };
            }
            Command::Promoted {
                term,
                node,
                timeline,
                history,
            } => {
                let current = self
                    .epoch
                    .as_ref()
                    .ok_or(ApplyError::NotBootstrapped)?
                    .timeline;
                let t = self.transition_mut(term)?;
                let Phase::Promoting { winner, expected } = t.phase else {
                    return Err(ApplyError::WrongPhase);
                };
                if winner != node {
                    return Err(ApplyError::WrongPhase);
                }
                if self.upstream.is_some() {
                    // A standby leader takes over without promoting: it stays on the
                    // upstream's history, which may have moved on to a newer timeline.
                    if timeline < current {
                        return Err(ApplyError::TimelineNotAdvanced {
                            current,
                            got: timeline,
                        });
                    }
                    self.epoch = Some(Epoch {
                        primary: node,
                        term,
                        timeline,
                    });
                    self.transition = None;
                    self.timeline_history = history;
                    return Ok(());
                }
                if timeline <= current {
                    return Err(ApplyError::TimelineNotAdvanced {
                        current,
                        got: timeline,
                    });
                }
                // The chain must leave the timeline the winner was elected on and end at the new
                // one. Timelines in between are the winner's own: it promoted, restarted (as a
                // standby, by safe boot) before the promotion was recorded, and promoted again.
                let ends_here = history.last().is_some_and(|s| s.to == timeline);
                let leaves_elected = history.iter().any(|s| s.from == expected.timeline);
                if !ends_here || !leaves_elected {
                    return Err(ApplyError::BadTimelineHistory { expected: timeline });
                }
                self.epoch = Some(Epoch {
                    primary: node,
                    term,
                    timeline,
                });
                self.transition = None;
                // The winner's history file is the authoritative chain of the new timeline.
                self.timeline_history = history;
            }
            Command::ConfirmSync { version } => {
                let sync = self.sync.as_mut().ok_or(ApplyError::NotBootstrapped)?;
                if !sync.confirm(version) {
                    let current = sync.current.version;
                    return Err(ApplyError::StaleSyncVersion {
                        current,
                        got: version,
                    });
                }
            }
            Command::SetSetting { name, value } => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                match value {
                    Some(value) => {
                        crate::settings::validate_setting(&name, &value)
                            .map_err(ApplyError::InvalidSetting)?;
                        self.settings.insert(name, value);
                    }
                    None => {
                        self.settings.remove(&name);
                    }
                }
            }
            Command::ReportLevel { id, level } => {
                if level < self.level() {
                    return Err(ApplyError::BelowClusterLevel {
                        level,
                        cluster: self.level(),
                    });
                }
                self.member_mut(id)?.level = level;
            }
            Command::RaiseLevel { level } => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                if let Some(m) = self.members.values().find(|m| m.level < level) {
                    return Err(ApplyError::MemberBelowLevel {
                        member: m.id,
                        supported: m.level,
                    });
                }
                // Never down; raising to the current level changes nothing.
                self.level = self.level().max(level);
            }
            Command::SetZone { id, zone } => {
                validate_zone(&zone).map_err(|_| ApplyError::InvalidZone(zone.clone()))?;
                self.member_mut(id)?.zone = zone;
            }
            Command::SetZonePriority(priority) => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                for (i, zone) in priority.zones.iter().enumerate() {
                    validate_zone(zone).map_err(|_| ApplyError::InvalidZone(zone.clone()))?;
                    if zone.is_empty() {
                        return Err(ApplyError::InvalidZone(zone.clone()));
                    }
                    if priority.zones[..i].contains(zone) {
                        return Err(ApplyError::DuplicateZone(zone.clone()));
                    }
                }
                self.zone_priority = priority;
            }
            Command::BeginRestart { members } => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                if self.restart.is_some() {
                    return Err(ApplyError::RestartInProgress);
                }
                let remaining = self.restart_order(&members)?;
                self.restart_seq += 1;
                self.restart = Some(RollingRestart {
                    id: self.restart_seq,
                    remaining,
                    current: None,
                });
            }
            Command::RestartNext { id } => {
                let r = self.restart_mut(id)?;
                if r.current.is_none() {
                    r.current = r.remaining.first().copied();
                }
            }
            Command::RestartDone { id, node } => {
                let r = self.restart_mut(id)?;
                if r.current != Some(node) {
                    return Err(ApplyError::NotRestarting(node));
                }
                r.remaining.retain(|n| *n != node);
                r.current = None;
                if r.remaining.is_empty() {
                    self.restart = None;
                }
            }
            Command::CancelRestart => {
                if self.restart.take().is_none() {
                    return Err(ApplyError::NoSuchRestart(self.restart_seq));
                }
            }
            Command::SetUpstream { upstream } => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                if self.upstream.is_none() {
                    return Err(ApplyError::NotStandbyCluster);
                }
                if upstream
                    .as_ref()
                    .is_some_and(|u| u.conninfo.trim().is_empty())
                {
                    return Err(ApplyError::EmptyUpstream);
                }
                self.upstream = upstream;
            }
            Command::SetExternalSlot { name, present } => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                validate_name(&name)?;
                if present {
                    self.external_slots.entry(name).or_insert(None);
                } else {
                    self.external_slots.remove(&name);
                }
            }
            Command::ReportExternalSlots { node, positions } => {
                if self.primary() != Some(node) || self.transition.is_some() {
                    return Err(ApplyError::NotPrimary(node));
                }
                for (name, lsn) in positions {
                    if let Some(known) = self.external_slots.get_mut(&name) {
                        *known = Some(lsn);
                    }
                }
            }
            Command::ReportArchived { node, upto } => {
                if self.primary() != Some(node) || self.transition.is_some() {
                    return Err(ApplyError::NotPrimary(node));
                }
                self.archived = upto;
            }
            Command::SetFailoverPaused { paused } => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                self.failover_paused = paused;
            }
            Command::SetSyncMode { mode } => {
                if self.cluster_id.is_none() {
                    return Err(ApplyError::NotBootstrapped);
                }
                self.sync_mode = mode;
                if mode == SyncMode::Strict && self.sync_degraded {
                    self.sync_degraded = false;
                    self.refresh_sync();
                }
            }
            Command::SetSyncDegraded { degraded } => {
                self.require_stable()?;
                if degraded && self.sync_mode != SyncMode::Relaxed {
                    return Err(ApplyError::SyncModeStrict);
                }
                if self.sync_degraded != degraded {
                    self.sync_degraded = degraded;
                    self.refresh_sync();
                }
            }
        }
        Ok(())
    }

    /// The primary of the current epoch.
    pub fn primary(&self) -> Option<NodeId> {
        self.epoch.as_ref().map(|e| e.primary)
    }

    fn member(&self, id: NodeId) -> Result<&Member, ApplyError> {
        self.members.get(&id).ok_or(ApplyError::UnknownMember(id))
    }

    fn member_mut(&mut self, id: NodeId) -> Result<&mut Member, ApplyError> {
        self.members
            .get_mut(&id)
            .ok_or(ApplyError::UnknownMember(id))
    }

    /// Bootstrapped and no primary transition in progress.
    fn require_stable(&self) -> Result<(), ApplyError> {
        if self.cluster_id.is_none() {
            return Err(ApplyError::NotBootstrapped);
        }
        if self.transition.is_some() {
            return Err(ApplyError::TransitionInProgress);
        }
        Ok(())
    }

    fn check_next_term(&self, term: Term) -> Result<(), ApplyError> {
        let expected = self.latest_term().next();
        if term == expected {
            Ok(())
        } else {
            Err(ApplyError::StaleTerm {
                expected,
                got: term,
            })
        }
    }

    fn transition_mut(&mut self, term: Term) -> Result<&mut Transition, ApplyError> {
        let t = self.transition.as_mut().ok_or(ApplyError::NoTransition)?;
        if t.term != term {
            return Err(ApplyError::StaleTerm {
                expected: t.term,
                got: term,
            });
        }
        Ok(t)
    }

    /// Recomputes the sync config after a member or role change.
    fn refresh_sync(&mut self) {
        let Some(primary) = self.primary() else {
            return;
        };
        let degraded = self.sync_degraded;
        let Some(sync) = self.sync.as_mut() else {
            return;
        };
        let version = sync.current.version + 1;
        let next = if degraded {
            SyncConfig {
                version,
                standbys: Default::default(),
                k: 0,
            }
        } else {
            SyncConfig::for_primary(version, primary, &self.members)
        };
        // Degrading is an ordinary config change: the old config stays unconfirmed until the
        // primary runs the new one, so commits made under it are still covered.
        sync.transition_to(next);
        // A standby cluster commits nothing of its own: there is nothing to cover.
        if self.upstream.is_some() {
            sync.unconfirmed.clear();
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn member(id: u64) -> Member {
        Member::new(
            id,
            format!("pg{id}"),
            format!("10.0.0.{id}:7432"),
            format!("host=10.0.0.{id} port=5432 user=replicator"),
        )
    }

    /// A bootstrapped cluster with every sync config confirmed and pg1 as primary.
    pub(crate) fn cluster(n: u64) -> ClusterState {
        let mut s = ClusterState::new();
        s.apply(Command::Bootstrap {
            cluster_id: "test".into(),
            member: member(1),
            timeline: TimelineId(1),
            upstream: None,
            settings: Default::default(),
        })
        .unwrap();
        for id in 2..=n {
            s.apply(Command::AddMember(member(id))).unwrap();
        }
        let version = s.sync.as_ref().unwrap().current.version;
        s.apply(Command::ConfirmSync { version }).unwrap();
        s
    }

    pub(crate) fn switch(from: u32, to: u32, at: u64) -> TimelineSwitch {
        TimelineSwitch {
            from: TimelineId(from),
            to: TimelineId(to),
            at: Lsn(at),
        }
    }

    pub(crate) fn pos(lsn: u64) -> WalPosition {
        WalPosition {
            timeline: TimelineId(1),
            lsn: Lsn(lsn),
        }
    }

    #[test]
    fn bootstrap_starts_with_valid_cluster_settings() {
        let bootstrap = |settings: &[(&str, &str)]| Command::Bootstrap {
            cluster_id: "restored".into(),
            member: member(1),
            timeline: TimelineId(4),
            upstream: None,
            settings: settings
                .iter()
                .map(|(n, v)| ((*n).to_owned(), (*v).to_owned()))
                .collect(),
        };
        let mut s = ClusterState::new();
        assert!(matches!(
            s.apply(bootstrap(&[("recovery_target_time", "2026-12-18")])),
            Err(ApplyError::InvalidSetting(_))
        ));
        assert_eq!(s, ClusterState::new());
        s.apply(bootstrap(&[
            ("work_mem", "64MB"),
            ("restore_command", "cp /a/%f %p"),
        ]))
        .unwrap();
        assert_eq!(s.settings.get("work_mem").map(String::as_str), Some("64MB"));
        assert_eq!(s.settings.len(), 2);
    }

    #[test]
    fn adding_voters_grows_the_sync_quorum() {
        let s = cluster(5);
        let sync = s.sync.as_ref().unwrap();
        assert_eq!(sync.current.standbys.len(), 4);
        assert_eq!(sync.current.k, 2);
        assert!(sync.unconfirmed.is_empty());
    }

    #[test]
    fn failed_command_leaves_state_untouched() {
        let mut s = cluster(3);
        let before = s.clone();
        let dup_name = Member {
            id: NodeId(9),
            ..member(2)
        };
        assert_eq!(
            s.apply(Command::AddMember(dup_name)),
            Err(ApplyError::DuplicateName("pg2".into()))
        );
        assert_eq!(s, before);
    }

    #[test]
    fn removal_requires_demotion_and_confirmation() {
        let mut s = cluster(3);
        let id = NodeId(3);
        assert_eq!(
            s.apply(Command::RemoveMember { id: NodeId(1) }),
            Err(ApplyError::IsPrimary(NodeId(1)))
        );
        assert_eq!(
            s.apply(Command::RemoveMember { id }),
            Err(ApplyError::StillVoter(id))
        );

        s.apply(Command::SetRole {
            id,
            role: Role::Learner,
        })
        .unwrap();
        assert_eq!(
            s.apply(Command::RemoveMember { id }),
            Err(ApplyError::InSyncConfig(id))
        );

        let version = s.sync.as_ref().unwrap().current.version;
        s.apply(Command::ConfirmSync { version }).unwrap();
        s.apply(Command::RemoveMember { id }).unwrap();
        assert!(!s.members.contains_key(&id));
    }

    #[test]
    fn witness_cannot_become_a_data_member() {
        let mut s = cluster(3);
        s.apply(Command::AddMember(member(4).with_role(Role::Witness)))
            .unwrap();
        let err = s.apply(Command::SetRole {
            id: NodeId(4),
            role: Role::Voter,
        });
        assert_eq!(err, Err(ApplyError::InvalidRoleChange));
    }

    #[test]
    fn full_failover_cycle() {
        let mut s = cluster(3);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        assert_eq!(
            s.apply(Command::AddMember(member(4))),
            Err(ApplyError::TransitionInProgress)
        );

        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: pos(100),
        })
        .unwrap();
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(3),
            position: pos(90),
        })
        .unwrap();
        let wrong = s.apply(Command::Elect {
            term: Term(2),
            winner: NodeId(3),
            expected: pos(90),
        });
        assert!(matches!(wrong, Err(ApplyError::ElectionMismatch(_))));
        s.apply(Command::Elect {
            term: Term(2),
            winner: NodeId(2),
            expected: pos(100),
        })
        .unwrap();

        let sync = s.sync.as_ref().unwrap();
        assert_eq!(sync.current.standbys, [NodeId(1), NodeId(3)].into());
        assert_eq!(
            sync.unconfirmed.len(),
            1,
            "old config stays until the new primary confirms"
        );

        let stale = s.apply(Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(1),
            history: vec![switch(1, 1, 100)],
        });
        assert!(matches!(stale, Err(ApplyError::TimelineNotAdvanced { .. })));
        s.apply(Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history: vec![switch(1, 2, 100)],
        })
        .unwrap();
        assert_eq!(
            s.epoch,
            Some(Epoch {
                primary: NodeId(2),
                term: Term(2),
                timeline: TimelineId(2)
            })
        );
        assert!(s.transition.is_none());
    }

    #[test]
    fn divergence_follows_the_timeline_chain() {
        let mut s = cluster(3);
        let at = |tl: u32, lsn: u64| WalPosition {
            timeline: TimelineId(tl),
            lsn: Lsn(lsn),
        };
        assert!(
            !s.is_diverged(at(1, 999)),
            "anything on the current timeline is shared"
        );

        // Term 2: pg2 promotes, timeline 1 -> 2 at 100.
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
        s.apply(Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history: vec![switch(1, 2, 100)],
        })
        .unwrap();

        assert!(
            !s.is_diverged(at(1, 100)),
            "up to the switch point is shared"
        );
        assert!(s.is_diverged(at(1, 101)), "the old primary's tail is not");
        assert!(!s.is_diverged(at(2, 500)));
        assert!(
            s.is_diverged(at(3, 1)),
            "a timeline newer than the primary's"
        );
    }

    #[test]
    fn cluster_settings_are_checked_and_can_be_removed() {
        let mut s = cluster(3);
        let set = |name: &str, value: Option<&str>| Command::SetSetting {
            name: name.into(),
            value: value.map(Into::into),
        };
        s.apply(set("work_mem", Some("64MB"))).unwrap();
        s.apply(set("work_mem", Some("128MB"))).unwrap();
        assert_eq!(
            s.settings.get("work_mem").map(String::as_str),
            Some("128MB")
        );
        assert!(matches!(
            s.apply(set("primary_conninfo", Some("host=x"))),
            Err(ApplyError::InvalidSetting(_))
        ));
        s.apply(set("work_mem", None)).unwrap();
        assert!(s.settings.is_empty());
        assert_eq!(
            ClusterState::new().apply(set("work_mem", Some("1MB"))),
            Err(ApplyError::NotBootstrapped)
        );
    }

    #[test]
    fn feature_level_rises_once_every_member_supports_it() {
        let mut s = cluster(3);
        assert_eq!(s.level(), LEVEL);
        assert_eq!(s.level_to_raise(), None);
        let next = LEVEL + 1;
        // A rolling upgrade: members report the new level one by one.
        s.apply(Command::ReportLevel {
            id: NodeId(2),
            level: next,
        })
        .unwrap();
        assert_eq!(
            s.apply(Command::RaiseLevel { level: next }),
            Err(ApplyError::MemberBelowLevel {
                member: NodeId(1),
                supported: LEVEL
            })
        );
        assert_eq!(s.level_to_raise(), None);
        for id in [1, 3] {
            s.apply(Command::ReportLevel {
                id: NodeId(id),
                level: next,
            })
            .unwrap();
        }
        assert_eq!(s.level_to_raise(), Some(next));
        s.apply(Command::RaiseLevel { level: next }).unwrap();
        assert_eq!(s.level(), next);

        // Older software can no longer join or come back.
        let old = Member {
            level: LEVEL,
            ..member(4)
        };
        assert_eq!(
            s.apply(Command::AddMember(old)),
            Err(ApplyError::BelowClusterLevel {
                level: LEVEL,
                cluster: next
            })
        );
        assert!(
            s.apply(Command::ReportLevel {
                id: NodeId(2),
                level: LEVEL
            })
            .is_err()
        );
        // Never down.
        s.apply(Command::RaiseLevel { level: LEVEL }).unwrap();
        assert_eq!(s.level(), next);
    }

    #[test]
    fn data_from_before_levels_runs_at_the_first_level() {
        let s = cluster(1);
        let mut json: serde_json::Value = serde_json::to_value(&s).unwrap();
        json.as_object_mut().unwrap().remove("level");
        json["members"]["1"]
            .as_object_mut()
            .unwrap()
            .remove("level");
        let old: ClusterState = serde_json::from_value(json).unwrap();
        assert_eq!(old.level(), 1);
        assert_eq!(old.members[&NodeId(1)].level, 1);
    }

    #[test]
    fn zones_and_their_priority() {
        let mut s = cluster(3);
        s.apply(Command::SetZone {
            id: NodeId(2),
            zone: "dc-2".into(),
        })
        .unwrap();
        assert_eq!(s.members[&NodeId(2)].zone, "dc-2");
        assert!(
            s.apply(Command::SetZone {
                id: NodeId(2),
                zone: "dc 2".into()
            })
            .is_err()
        );
        let priority = ZonePriority {
            zones: vec!["dc-1".into(), "dc-2".into()],
            failback_after_ms: Some(60_000),
        };
        s.apply(Command::SetZonePriority(priority.clone())).unwrap();
        assert_eq!(s.zone_priority, priority);
        assert_eq!(
            (
                priority.rank("dc-1"),
                priority.rank("dc-2"),
                priority.rank("")
            ),
            (0, 1, 2)
        );
        let twice = ZonePriority {
            zones: vec!["a".into(), "a".into()],
            failback_after_ms: None,
        };
        assert_eq!(
            s.apply(Command::SetZonePriority(twice)),
            Err(ApplyError::DuplicateZone("a".into()))
        );
        assert_eq!(ZonePriority::default().rank("anything"), 0);
    }

    #[test]
    fn relaxed_mode_degrades_through_an_ordinary_config_change() {
        let mut s = cluster(2);
        let degrade = Command::SetSyncDegraded { degraded: true };
        assert_eq!(s.apply(degrade.clone()), Err(ApplyError::SyncModeStrict));

        s.apply(Command::SetSyncMode {
            mode: SyncMode::Relaxed,
        })
        .unwrap();
        s.apply(degrade).unwrap();
        let sync = s.sync.as_ref().unwrap();
        assert_eq!((sync.current.k, sync.current.standbys.len()), (0, 0));
        assert_eq!(
            sync.unconfirmed.len(),
            1,
            "commits made under k = 1 stay covered"
        );

        // Back to synchronous replication when a standby returns.
        s.apply(Command::SetSyncDegraded { degraded: false })
            .unwrap();
        let sync = s.sync.as_ref().unwrap();
        assert_eq!(sync.current.standbys, [NodeId(2)].into());
        assert_eq!(sync.unconfirmed.len(), 2);

        // Strict mode turns a degradation off right away.
        s.apply(Command::SetSyncDegraded { degraded: true })
            .unwrap();
        s.apply(Command::SetSyncMode {
            mode: SyncMode::Strict,
        })
        .unwrap();
        assert!(!s.sync_degraded);
        assert_eq!(s.sync.as_ref().unwrap().current.k, 1);
    }

    #[test]
    fn degraded_cluster_needs_the_old_primary_to_fail_over() {
        let mut s = cluster(2);
        s.apply(Command::SetSyncMode {
            mode: SyncMode::Relaxed,
        })
        .unwrap();
        s.apply(Command::SetSyncDegraded { degraded: true })
            .unwrap();
        let version = s.sync.as_ref().unwrap().current.version;
        s.apply(Command::ConfirmSync { version }).unwrap();

        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: pos(90),
        })
        .unwrap();
        assert!(
            matches!(crate::decide(&s), crate::Decision::Wait { .. }),
            "pg2 may lack commits"
        );
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(1),
            position: pos(120),
        })
        .unwrap();
        assert!(matches!(crate::decide(&s), crate::Decision::Elect { .. }));
        let elect = match crate::decide(&s) {
            crate::Decision::Elect { winner, expected } => Command::Elect {
                term: Term(2),
                winner,
                expected,
            },
            other => panic!("{other:?}"),
        };
        s.apply(elect).unwrap();
        assert!(!s.sync_degraded, "a new primary starts synchronous");
    }

    #[test]
    fn terms_must_advance_by_one() {
        let mut s = cluster(3);
        let err = s.apply(Command::BeginFailover { term: Term(5) });
        assert_eq!(
            err,
            Err(ApplyError::StaleTerm {
                expected: Term(2),
                got: Term(5)
            })
        );
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        // The collecting phase cannot be superseded, or the reports received so far would be lost.
        assert_eq!(
            s.apply(Command::BeginFailover { term: Term(3) }),
            Err(ApplyError::TransitionInProgress)
        );
    }

    #[test]
    fn promoting_winner_can_be_superseded() {
        let mut s = cluster(3);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: pos(100),
        })
        .unwrap();
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(3),
            position: pos(100),
        })
        .unwrap();
        s.apply(Command::Elect {
            term: Term(2),
            winner: NodeId(2),
            expected: pos(100),
        })
        .unwrap();

        s.apply(Command::BeginFailover { term: Term(3) }).unwrap();
        let t = s.transition.as_ref().unwrap();
        assert_eq!(
            (t.term, t.from, t.phase),
            (Term(3), NodeId(2), Phase::Collecting)
        );
        assert!(t.reports.is_empty());
    }

    #[test]
    fn standby_cluster_moves_its_leader_without_promoting() {
        let upstream = Upstream {
            conninfo: "host=upstream port=5432 user=replicator".into(),
            slot: None,
        };
        let mut s = ClusterState::new();
        s.apply(Command::Bootstrap {
            cluster_id: "dr".into(),
            member: member(1),
            timeline: TimelineId(3),
            upstream: Some(upstream.clone()),
            settings: Default::default(),
        })
        .unwrap();
        for id in [2, 3] {
            s.apply(Command::AddMember(member(id))).unwrap();
        }
        assert!(
            s.sync.as_ref().unwrap().unconfirmed.is_empty(),
            "nothing to cover"
        );
        // The upstream's history is not this cluster's to judge.
        assert!(!s.is_diverged(pos(100)));

        // The standby leader fails: one report suffices, and the most advanced member leads
        // on the timeline the upstream is on, which may have moved on.
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(3),
            position: WalPosition {
                timeline: TimelineId(4),
                lsn: Lsn(500),
            },
        })
        .unwrap();
        let Decision::Elect { winner, expected } = decide(&s) else {
            panic!("{:?}", decide(&s));
        };
        assert_eq!(winner, NodeId(3));
        s.apply(Command::Elect {
            term: Term(2),
            winner,
            expected,
        })
        .unwrap();
        s.apply(Command::Promoted {
            term: Term(2),
            node: NodeId(3),
            timeline: TimelineId(4),
            history: Vec::new(),
        })
        .unwrap();
        assert_eq!(s.epoch.as_ref().unwrap().primary, NodeId(3));
        assert_eq!(s.epoch.as_ref().unwrap().timeline, TimelineId(4));

        // Disaster recovery: the cluster becomes an ordinary one, and cannot go back.
        s.apply(Command::SetUpstream { upstream: None }).unwrap();
        assert_eq!(s.upstream, None);
        assert_eq!(
            s.apply(Command::SetUpstream {
                upstream: Some(upstream)
            }),
            Err(ApplyError::NotStandbyCluster)
        );
    }

    #[test]
    fn rolling_restart_goes_standbys_first_and_one_at_a_time() {
        let mut s = cluster(3);
        s.apply(Command::BeginRestart {
            members: vec![NodeId(1), NodeId(3), NodeId(2)],
        })
        .unwrap();
        let r = s.restart.clone().unwrap();
        assert_eq!(
            r.remaining,
            [NodeId(2), NodeId(3), NodeId(1)],
            "primary last"
        );
        assert_eq!((r.id, r.current), (1, None));
        assert_eq!(
            s.apply(Command::BeginRestart {
                members: vec![NodeId(2)]
            }),
            Err(ApplyError::RestartInProgress)
        );
        // Nobody may report before its turn.
        assert_eq!(
            s.apply(Command::RestartDone {
                id: 1,
                node: NodeId(2)
            }),
            Err(ApplyError::NotRestarting(NodeId(2)))
        );
        s.apply(Command::RestartNext { id: 1 }).unwrap();
        assert_eq!(s.restart.as_ref().unwrap().current, Some(NodeId(2)));
        // A second RestartNext while one restarts changes nothing.
        s.apply(Command::RestartNext { id: 1 }).unwrap();
        assert_eq!(s.restart.as_ref().unwrap().current, Some(NodeId(2)));
        assert_eq!(
            s.apply(Command::RestartNext { id: 7 }),
            Err(ApplyError::NoSuchRestart(7))
        );
        for node in [2, 3, 1] {
            s.apply(Command::RestartNext { id: 1 }).unwrap();
            s.apply(Command::RestartDone {
                id: 1,
                node: NodeId(node),
            })
            .unwrap();
        }
        assert_eq!(s.restart, None, "done");

        // The next one gets a new id; a member removed meanwhile leaves the plan.
        s.apply(Command::BeginRestart {
            members: vec![NodeId(2), NodeId(3)],
        })
        .unwrap();
        assert_eq!(s.restart.as_ref().unwrap().id, 2);
        s.apply(Command::SetRole {
            id: NodeId(3),
            role: Role::Learner,
        })
        .unwrap();
        let version = s.sync.as_ref().unwrap().current.version;
        s.apply(Command::ConfirmSync { version }).unwrap();
        s.apply(Command::RemoveMember { id: NodeId(3) }).unwrap();
        assert_eq!(s.restart.as_ref().unwrap().remaining, [NodeId(2)]);
        s.apply(Command::CancelRestart).unwrap();
        assert_eq!(s.restart, None);
        assert_eq!(
            s.apply(Command::CancelRestart),
            Err(ApplyError::NoSuchRestart(2))
        );
        assert_eq!(
            s.apply(Command::BeginRestart { members: vec![] }),
            Err(ApplyError::NothingToRestart)
        );
    }

    #[test]
    fn switchover_moves_to_collecting_when_old_primary_reports() {
        let mut s = cluster(3);
        s.apply(Command::BeginSwitchover {
            term: Term(2),
            target: NodeId(3),
        })
        .unwrap();
        let early = s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: pos(1),
        });
        assert_eq!(early, Err(ApplyError::WrongPhase));
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(1),
            position: pos(200),
        })
        .unwrap();
        assert_eq!(s.transition.as_ref().unwrap().phase, Phase::Collecting);
    }

    #[test]
    fn reports_from_an_unrecorded_newer_timeline_are_accepted() {
        let mut s = cluster(3);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        let ahead = WalPosition {
            timeline: TimelineId(2),
            lsn: Lsn(1),
        };
        s.apply(Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: ahead,
        })
        .unwrap();
    }

    #[test]
    fn promotion_must_report_a_matching_history() {
        let mut s = cluster(3);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        for node in [2, 3] {
            let position = pos(100);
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
            expected: pos(100),
        })
        .unwrap();
        let promoted = |history| Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history,
        };
        assert!(matches!(
            s.apply(promoted(vec![])),
            Err(ApplyError::BadTimelineHistory { .. })
        ));
        let wrong_parent = switch(3, 2, 100);
        assert!(s.apply(promoted(vec![wrong_parent])).is_err());
        s.apply(promoted(vec![switch(1, 2, 100)])).unwrap();
        assert_eq!(s.timeline_history, vec![switch(1, 2, 100)]);
    }

    #[test]
    fn winner_that_promoted_twice_is_accepted() {
        let mut s = cluster(3);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        for node in [2, 3] {
            let position = pos(100);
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
            expected: pos(100),
        })
        .unwrap();
        // pg2 promoted to timeline 2, restarted before reporting, and promoted again to 3.
        let history = vec![switch(1, 2, 100), switch(2, 3, 130)];
        let promoted = Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(3),
            history,
        };
        s.apply(promoted).unwrap();
        assert!(!s.is_diverged(WalPosition {
            timeline: TimelineId(2),
            lsn: Lsn(130)
        }));
        assert!(s.is_diverged(WalPosition {
            timeline: TimelineId(1),
            lsn: Lsn(101)
        }));
    }
}

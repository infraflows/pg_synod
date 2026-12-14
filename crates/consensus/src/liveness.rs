//! Heartbeats, the primary lease and the leader's duties.
//!
//! Every member sends its PostgreSQL status to the Raft leader at a fixed interval. When the
//! sender is the cluster's primary, the leader first confirms it is still leader with a
//! ReadIndex round and then grants a lease, which the primary counts from the moment it sent
//! the heartbeat. The leader fails the primary over once its heartbeats have stopped for the
//! failover timeout, which is longer than the lease plus clock drift, so a primary that lost
//! contact has fenced itself before a new one is promoted.

use std::collections::BTreeMap;
use std::sync::Arc;

use cluster::lease::{FailureDetector, LeaseConfig, Millis, PrimaryLease};
use cluster::{
    AdminState, ClusterState, Command, Decision, NodeId as MemberId, Phase, Role, SyncMode, Term,
    TransitionKind, decide,
};
use openraft::ServerState;
use openraft::async_runtime::WatchReceiver;
use openraft::raft::ReadPolicy;
use protocol::PROTOCOL_VERSION;
use protocol::synod::v1 as pb;
use protocol::synod::v1::node_service_client::NodeServiceClient;

use crate::error::Error;
use crate::node::{Inner, Route};
use crate::types::NodeId;

/// Latest heartbeat received from a node.
#[derive(Debug, Clone)]
pub(crate) struct Peer {
    pub(crate) last_seen: Millis,
    pub(crate) status: pb::NodeStatus,
}

/// The primary lease held by this node.
pub(crate) struct LeaseState {
    lease: PrimaryLease,
    /// The term in which this node was first seen as primary, and when.
    primary_since: Option<(Term, Millis)>,
}

impl LeaseState {
    pub(crate) fn new(config: &LeaseConfig) -> Self {
        LeaseState {
            lease: PrimaryLease::new(config),
            primary_since: None,
        }
    }
}

impl Inner {
    pub(crate) fn now_ms(&self) -> Millis {
        u64::try_from(self.started.elapsed().as_millis()).unwrap_or(Millis::MAX)
    }

    fn is_leader(&self) -> bool {
        let metrics = self.raft.metrics().borrow_watched().clone();
        metrics.state == ServerState::Leader && metrics.current_leader == Some(self.id)
    }

    /// Confirms with a quorum round that this node is still the leader.
    async fn confirm_leadership(&self) -> Result<(), Error> {
        self.raft
            .ensure_linearizable(ReadPolicy::ReadIndex)
            .await
            .map(|_| ())
            .map_err(Error::raft)
    }

    /// Handles a heartbeat on the leader: records the sender's status and, when the sender is
    /// the primary and no transition is under way, renews its lease.
    pub(crate) async fn accept_heartbeat(
        &self,
        from: NodeId,
        status: pb::NodeStatus,
    ) -> Result<pb::HeartbeatResponse, Error> {
        if !self.is_leader() {
            return Err(Error::Unavailable("not the leader".into()));
        }
        let healthy_primary = !status.in_recovery;
        self.peers.lock().expect("peers lock poisoned").insert(
            from,
            Peer {
                last_seen: self.now_ms(),
                status,
            },
        );

        let state = self.state.borrow().clone();
        let is_primary = state.epoch.as_ref().is_some_and(|e| e.primary.0 == from);
        let lease_granted = is_primary
            && healthy_primary
            && state.transition.is_none()
            && self.confirm_leadership().await.is_ok();
        Ok(pb::HeartbeatResponse {
            raft_leader_id: self.id,
            lease_granted,
            lease_ms: if lease_granted {
                self.lease_config.lease_ms
            } else {
                0
            },
        })
    }

    /// Whether this node may act as primary right now.
    pub(crate) fn lease_valid(&self) -> bool {
        let state = self.state.borrow().clone();
        let Some(epoch) = state.epoch.as_ref().filter(|e| e.primary.0 == self.id) else {
            return false;
        };
        if state.transition.is_some() {
            return false;
        }
        let now = self.now_ms();
        let mut lease = self.lease.lock().expect("lease lock poisoned");
        // A new primary gets one lease of grace to obtain its first renewal. The leader's
        // failure detector restarts at the same epoch change, so the grace ends well before
        // the leader could fail this node over.
        let since = match lease.primary_since {
            Some((term, since)) if term == epoch.term => since,
            _ => {
                lease.primary_since = Some((epoch.term, now));
                now
            }
        };
        lease.lease.is_valid(now) || now.saturating_sub(since) < self.lease_config.lease_ms
    }

    /// Latest heartbeat per node, as (milliseconds since it arrived, status).
    pub(crate) fn peer_statuses(&self) -> BTreeMap<NodeId, (Millis, pb::NodeStatus)> {
        let now = self.now_ms();
        self.peers
            .lock()
            .expect("peers lock poisoned")
            .iter()
            .map(|(id, p)| (*id, (now.saturating_sub(p.last_seen), p.status.clone())))
            .collect()
    }

    async fn send_heartbeat(&self) {
        let Some(status) = self.local_status.borrow().clone() else {
            return;
        };
        if !self.state.borrow().members.contains_key(&MemberId(self.id)) {
            return;
        }
        let sent_at = self.now_ms();
        let reply = match self.route() {
            Route::Local => self.accept_heartbeat(self.id, status).await,
            Route::Leader(addr) => {
                let request = pb::HeartbeatRequest {
                    protocol_version: PROTOCOL_VERSION,
                    node_id: self.id,
                    status: Some(status),
                };
                let call = async {
                    let mut client = NodeServiceClient::new(self.channel(&addr)?);
                    Ok::<_, Error>(client.heartbeat(request).await?.into_inner())
                };
                match tokio::time::timeout(self.timing.heartbeat_interval * 2, call).await {
                    Ok(reply) => reply,
                    Err(_) => Err(Error::Unavailable("heartbeat timed out".into())),
                }
            }
            Route::Unknown => Err(Error::Unavailable("leader unknown".into())),
        };
        if reply.is_ok_and(|r| r.lease_granted) {
            self.lease
                .lock()
                .expect("lease lock poisoned")
                .lease
                .renew(sent_at);
        }
    }
}

pub(crate) async fn heartbeat_loop(inner: Arc<Inner>) {
    let mut interval = tokio::time::interval(inner.timing.heartbeat_interval);
    loop {
        interval.tick().await;
        inner.send_heartbeat().await;
        report_level(&inner);
    }
}

/// How often a member retries reporting its software level.
const LEVEL_REPORT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(5);

/// Tells the cluster this node's software level when its record differs, e.g. after an
/// upgrade, so the leader can raise the cluster's level once every member has it.
fn report_level(inner: &Arc<Inner>) {
    let recorded = inner
        .state
        .borrow()
        .members
        .get(&MemberId(inner.id))
        .map(|m| m.level);
    if recorded.is_none_or(|level| level == inner.software_level) {
        return;
    }
    {
        let mut at = inner.level_reported_at.lock().expect("level report lock");
        if at.is_some_and(|at| at.elapsed() < LEVEL_REPORT_INTERVAL) {
            return;
        }
        *at = Some(std::time::Instant::now());
    }
    let inner = inner.clone();
    tokio::spawn(async move {
        let command = Command::ReportLevel {
            id: MemberId(inner.id),
            level: inner.software_level,
        };
        let _ = inner.propose(command).await;
    });
}

pub(crate) async fn duty_loop(inner: Arc<Inner>) {
    let mut interval = tokio::time::interval(inner.timing.duty_interval);
    let mut duties = Duties::default();
    loop {
        interval.tick().await;
        if inner.is_leader() {
            duties.run(&inner).await;
        } else {
            duties = Duties::default();
        }
    }
}

/// The leader's duties, with what it remembers between rounds. Reset whenever this node
/// stops being the leader, so a new leader always starts its timers from scratch.
#[derive(Default)]
struct Duties {
    /// When this node became the leader. Heartbeats go to the leader only, so a new leader
    /// has not heard from anyone yet.
    leader_since: Option<Millis>,
    /// Failure detector for the current (term, primary).
    detector: Option<((Term, MemberId), FailureDetector)>,
    /// When the current (term, phase) was first seen.
    phase_since: Option<((Term, u8), Millis)>,
    /// Since when, for the current (term, primary), no sync standby candidate is available.
    sync_unavailable_since: Option<((Term, MemberId), Millis)>,
    /// Since when, in the current term, this member in a better zone could take over.
    failback_since: Option<((Term, MemberId), Millis)>,
}

/// How far behind the primary's flush position a failback target may be: the switchover's
/// draining phase lets it receive the rest.
const FAILBACK_MAX_LAG: u64 = 16 << 20;

fn phase_tag(phase: &Phase) -> u8 {
    match phase {
        Phase::Draining => 0,
        Phase::Collecting => 1,
        Phase::Promoting { .. } => 2,
    }
}

impl Duties {
    async fn run(&mut self, inner: &Inner) {
        let state = inner.state.borrow().clone();
        let now = inner.now_ms();
        let peers = inner.peer_statuses();
        let leader_age = now.saturating_sub(*self.leader_since.get_or_insert(now));
        let command = match &state.transition {
            // Maintenance mode: no automatic failover or failback. Their timers start afresh
            // on resume, so time spent paused never counts towards a failover.
            None if state.failover_paused => {
                self.phase_since = None;
                self.detector = None;
                self.failback_since = None;
                self.watch_sync(inner, &state, &peers, now)
                    .or_else(|| watch_restart(inner, &state, &peers))
                    .or_else(|| {
                        state
                            .level_to_raise()
                            .map(|level| Command::RaiseLevel { level })
                    })
            }
            None => {
                self.phase_since = None;
                self.watch_primary(inner, &state, &peers, now)
                    .or_else(|| self.watch_sync(inner, &state, &peers, now))
                    .or_else(|| self.watch_zone(inner, &state, &peers, now))
                    .or_else(|| watch_restart(inner, &state, &peers))
                    .or_else(|| {
                        state
                            .level_to_raise()
                            .map(|level| Command::RaiseLevel { level })
                    })
            }
            Some(t) => {
                self.detector = None;
                let key = (t.term, phase_tag(&t.phase));
                let since = match self.phase_since {
                    Some((k, since)) if k == key => since,
                    _ => {
                        self.phase_since = Some((key, now));
                        now
                    }
                };
                let age = now.saturating_sub(since);
                match t.phase {
                    Phase::Collecting => elect(inner, &state, &peers, age, leader_age),
                    Phase::Draining | Phase::Promoting { .. } => {
                        let timeout = millis(inner.timing.transition_timeout);
                        (age >= timeout).then(|| Command::BeginFailover {
                            term: t.term.next(),
                        })
                    }
                }
            }
        };
        if let Some(command) = command {
            // Losing a race (a stale term, a decision someone else already made) is harmless;
            // the next round looks at the new state.
            let _ = inner.propose(command).await;
        }
    }

    /// Starts a failover when the primary's heartbeats have stopped for the failover timeout.
    fn watch_primary(
        &mut self,
        inner: &Inner,
        state: &ClusterState,
        peers: &BTreeMap<NodeId, (Millis, pb::NodeStatus)>,
        now: Millis,
    ) -> Option<Command> {
        let epoch = state.epoch.as_ref()?;
        let key = (epoch.term, epoch.primary);
        if self.detector.as_ref().is_none_or(|(k, _)| *k != key) {
            self.detector = Some((key, FailureDetector::new(&inner.lease_config, now)));
        }
        let (_, detector) = self.detector.as_mut()?;
        // A standby cluster's leader is alive while it reports, though in recovery.
        if let Some((age, status)) = peers.get(&epoch.primary.0)
            && (!status.in_recovery || state.upstream.is_some())
        {
            detector.observe(now.saturating_sub(*age));
        }
        let others = state
            .members
            .values()
            .any(|m| m.id != epoch.primary && m.role.has_data());
        (others && detector.should_fail_over(now)).then(|| Command::BeginFailover {
            term: state.latest_term().next(),
        })
    }
}

impl Duties {
    /// Relaxed mode: degrades replication once every sync standby candidate has been
    /// unavailable for the failover timeout while the primary is healthy, and restores it as
    /// soon as one streams again.
    fn watch_sync(
        &mut self,
        inner: &Inner,
        state: &ClusterState,
        peers: &BTreeMap<NodeId, (Millis, pb::NodeStatus)>,
        now: Millis,
    ) -> Option<Command> {
        let timeout = inner.lease_config.failover_timeout_ms;
        let epoch = state.epoch.as_ref()?;
        if state.sync_mode != SyncMode::Relaxed || state.upstream.is_some() {
            self.sync_unavailable_since = None;
            return None;
        }
        let fresh = |id: MemberId| {
            peers
                .get(&id.0)
                .filter(|(age, _)| *age < timeout)
                .map(|(_, s)| s)
        };
        let streaming =
            |id: MemberId| fresh(id).is_some_and(|s| s.in_recovery && s.wal_receiver_streaming);
        let candidates: Vec<MemberId> = state
            .members
            .values()
            .filter(|m| m.role == Role::Voter && m.id != epoch.primary)
            .map(|m| m.id)
            .collect();
        let any_streaming = candidates.iter().any(|id| streaming(*id));

        if state.sync_degraded {
            self.sync_unavailable_since = None;
            return any_streaming.then_some(Command::SetSyncDegraded { degraded: false });
        }
        let primary_healthy = fresh(epoch.primary).is_some_and(|s| !s.in_recovery);
        if candidates.is_empty() || any_streaming || !primary_healthy {
            self.sync_unavailable_since = None;
            return None;
        }
        let key = (epoch.term, epoch.primary);
        let since = match self.sync_unavailable_since {
            Some((k, since)) if k == key => since,
            _ => {
                self.sync_unavailable_since = Some((key, now));
                now
            }
        };
        (now.saturating_sub(since) >= timeout)
            .then_some(Command::SetSyncDegraded { degraded: true })
    }
}

impl Duties {
    /// Failback: once a member in a better zone than the primary's has been caught up and
    /// healthy for the configured time, switches the primary over to it.
    fn watch_zone(
        &mut self,
        inner: &Inner,
        state: &ClusterState,
        peers: &BTreeMap<NodeId, (Millis, pb::NodeStatus)>,
        now: Millis,
    ) -> Option<Command> {
        let target = failback_target(inner, state, peers);
        let (Some(target), Some(epoch), Some(delay)) = (
            target,
            state.epoch.as_ref(),
            state.zone_priority.failback_after_ms,
        ) else {
            self.failback_since = None;
            return None;
        };
        let key = (epoch.term, target);
        let since = match self.failback_since {
            Some((k, since)) if k == key => since,
            _ => {
                self.failback_since = Some((key, now));
                now
            }
        };
        (now.saturating_sub(since) >= delay).then(|| Command::BeginSwitchover {
            term: state.latest_term().next(),
            target,
        })
    }
}

/// The best member in a better zone than the primary's that could take over now: an online
/// voter, streaming with a fresh heartbeat, close behind a healthy primary.
fn failback_target(
    inner: &Inner,
    state: &ClusterState,
    peers: &BTreeMap<NodeId, (Millis, pb::NodeStatus)>,
) -> Option<MemberId> {
    let priority = &state.zone_priority;
    priority.failback_after_ms?;
    if priority.zones.is_empty() || state.sync_degraded {
        return None;
    }
    let epoch = state.epoch.as_ref()?;
    let primary = state.members.get(&epoch.primary)?;
    let fresh = |id: MemberId| {
        peers
            .get(&id.0)
            .filter(|(age, _)| *age < inner.lease_config.failover_timeout_ms)
            .map(|(_, s)| s)
    };
    let primary_status = fresh(primary.id).filter(|s| !s.in_recovery)?;
    let primary_lsn = primary_status.position?.lsn;
    let primary_rank = priority.rank(&primary.zone);
    state
        .members
        .values()
        .filter(|m| m.role == Role::Voter && m.admin == AdminState::Online)
        .filter(|m| priority.rank(&m.zone) < primary_rank)
        .filter(|m| {
            fresh(m.id).is_some_and(|s| {
                s.in_recovery
                    && s.wal_receiver_streaming
                    && s.position
                        .is_some_and(|p| primary_lsn.saturating_sub(p.lsn) <= FAILBACK_MAX_LAG)
            })
        })
        .min_by_key(|m| (priority.rank(&m.zone), std::cmp::Reverse(m.weight), m.id))
        .map(|m| m.id)
}

/// Drives a rolling restart: the next member goes once every data member reports and every
/// standby streams; on the primary's turn, a switchover to the best streaming standby,
/// preferring one that already restarted, restarts it through its demotion. A primary with
/// nobody to switch over to restarts in place on its own.
fn watch_restart(
    inner: &Inner,
    state: &ClusterState,
    peers: &BTreeMap<NodeId, (Millis, pb::NodeStatus)>,
) -> Option<Command> {
    let r = state.restart.as_ref()?;
    let primary = state.primary();
    let fresh = |id: MemberId| {
        peers
            .get(&id.0)
            .filter(|(age, _)| *age < inner.lease_config.failover_timeout_ms)
            .map(|(_, s)| s)
    };
    let streaming =
        |id: MemberId| fresh(id).is_some_and(|s| s.in_recovery && s.wal_receiver_streaming);
    match r.current {
        Some(current) if Some(current) == primary => state
            .members
            .values()
            .filter(|m| m.id != current && state.is_electable(m.id) && streaming(m.id))
            .max_by_key(|m| {
                (
                    !r.remaining.contains(&m.id),
                    m.weight,
                    std::cmp::Reverse(m.id),
                )
            })
            .map(|m| Command::BeginSwitchover {
                term: state.latest_term().next(),
                target: m.id,
            }),
        Some(_) => None,
        None => {
            let healthy = state
                .members
                .values()
                .filter(|m| m.role.has_data())
                .all(|m| {
                    if Some(m.id) == primary {
                        fresh(m.id).is_some_and(|s| !s.in_recovery || state.upstream.is_some())
                    } else {
                        streaming(m.id)
                    }
                });
            healthy.then_some(Command::RestartNext { id: r.id })
        }
    }
}

/// Proposes the election result once every live data member has reported, or once the grace
/// period has passed. A switchover waits up to the failover timeout for a live target, and so
/// does a failover in maintenance mode for the live old primary.
///
/// `age` is how long the collecting phase has lasted, `leader_age` how long this node has
/// been the leader.
fn elect(
    inner: &Inner,
    state: &ClusterState,
    peers: &BTreeMap<NodeId, (Millis, pb::NodeStatus)>,
    age: Millis,
    leader_age: Millis,
) -> Option<Command> {
    let t = state.transition.as_ref()?;
    let Decision::Elect { winner, expected } = decide(state) else {
        return None;
    };
    let timeout = inner.lease_config.failover_timeout_ms;
    // A member is presumed alive until a new leader has gone a failover timeout without its
    // heartbeat. A switchover often moves Raft leadership too (the old primary restarts), and
    // electing before the members have found the new leader would pick from partial reports.
    let alive = |id: MemberId| {
        leader_age < timeout || peers.get(&id.0).is_some_and(|(seen, _)| *seen < timeout)
    };
    let pending = |id: MemberId| {
        state.members.get(&id).is_some_and(|m| {
            m.role.has_data() && m.id != t.from && alive(m.id) && !t.reports.contains_key(&m.id)
        })
    };
    let waiting = state.members.keys().any(|id| pending(*id));
    let target_pending = match t.kind {
        TransitionKind::Switchover { target } => pending(target) && state.is_electable(target),
        // In maintenance mode the old primary is preferred (a restart in place): wait for its
        // report as for a switchover's target. Its standbys report sooner, and it is usually
        // the one that asked for this election right after restarting, before the leader saw
        // a heartbeat from it again; so its liveness is not asked.
        TransitionKind::Failover => {
            state.failover_paused && !t.reports.contains_key(&t.from) && state.is_electable(t.from)
        }
    };
    let ready = if target_pending {
        age >= timeout
    } else {
        !waiting || age >= millis(inner.timing.election_grace)
    };
    ready.then_some(Command::Elect {
        term: t.term,
        winner,
        expected,
    })
}

fn millis(d: std::time::Duration) -> Millis {
    u64::try_from(d.as_millis()).unwrap_or(Millis::MAX)
}

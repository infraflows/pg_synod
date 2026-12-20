//! Deterministic simulation: repeatedly write -> replicate -> commit -> replace the primary
//! under random faults, and check that no commit acknowledged to a client is ever lost.
//!
//! The data plane is a simplified model: WAL is a sequence of entries, the LSN is its length,
//! and the timeline is the term of the last entry.
//! The control plane uses the real state machine, election and primary controller from the
//! cluster crate.
//!
//! Two extra runs inject protocol bugs to prove the simulation really catches data loss.

use std::collections::BTreeSet;

use cluster::render;
use cluster::{
    Action, ClusterState, Command, Controller, Decision, LocalObservation, Lsn, ManagedConf,
    Member, NodeId, Role, SyncConfig, SyncMode, TimelineId, TimelineSwitch, WalPosition,
    WalReceiver, decide,
};

/// splitmix64: no dependencies and identical results on every platform.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Rng(seed ^ 0x5DEE_CE66_D1CE_4E5B)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next_u64() % n as u64) as usize
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next_u64() % 100 < percent
    }

    fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i + 1));
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Entry {
    term: u64,
    /// Globally increasing; 0 marks the timeline switch record written on promotion.
    seq: u64,
}

struct Node {
    name: String,
    up: bool,
    wal: Vec<Entry>,
}

impl Node {
    fn position(&self) -> WalPosition {
        let last = self.wal.last().expect("wal is never empty");
        WalPosition::new(last.term as u32, self.wal.len() as u64)
    }
}

/// The timeline history a node's WAL implies: one switch per promotion record.
fn history_of(wal: &[Entry]) -> Vec<TimelineSwitch> {
    (1..wal.len())
        .filter(|&i| wal[i].seq == 0)
        .map(|i| TimelineSwitch {
            from: TimelineId(wal[i - 1].term as u32),
            to: TimelineId(wal[i].term as u32),
            at: Lsn(i as u64),
        })
        .collect()
}

fn common_prefix(a: &[Entry], b: &[Entry]) -> usize {
    a.iter().zip(b).take_while(|(x, y)| x == y).count()
}

fn member(i: usize) -> Member {
    Member::new(
        i as u64,
        format!("pg{i}"),
        format!("sim:{i}"),
        format!("host=pg{i}"),
    )
}

/// Injected protocol bugs.
#[derive(Debug, Clone, Copy, Default)]
struct Faults {
    /// Confirm a sync config as soon as it changes, without waiting for the primary to apply it
    /// and for the new quorum to pass the switch point.
    eager_confirm: bool,
    /// Elect the first node that reports, without checking coverage.
    naive_election: bool,
}

struct World {
    rng: Rng,
    faults: Faults,
    nodes: Vec<Node>,
    brain: ClusterState,
    controllers: Vec<Controller>,
    primary: usize,
    /// Managed settings currently in effect on the primary, and the matching sync config.
    effective: ManagedConf,
    applied: SyncConfig,
    /// Written but not yet reloaded config.
    pending_write: Option<(ManagedConf, SyncConfig)>,
    /// Commits acknowledged to clients; always a prefix of the primary's WAL.
    committed: Vec<Entry>,
    /// Position just past the current primary's promotion record. Client commits all happen after
    /// promotion, so nothing is acknowledged until acks pass this point (like Raft committing only
    /// entries from its own term).
    promoted_at: usize,
    next_seq: u64,
    stopped: bool,
    failovers: usize,
    /// Promotions whose winner failed before the cluster recorded them.
    unrecorded: usize,
    /// Times replication was degraded to asynchronous.
    degradations: usize,
    /// Term of the timeline the world's primary writes on.
    world_term: u64,
    switchovers: usize,
    /// Event log, attached to errors to make failures easy to analyze.
    trace: Vec<String>,
}

type SimResult = Result<(), String>;

impl World {
    fn new(seed: u64, faults: Faults) -> Self {
        let mut rng = Rng::new(seed);
        let n = 3 + rng.below(3);
        let genesis = Entry { term: 1, seq: 0 };
        let nodes = (0..n)
            .map(|i| Node {
                name: format!("pg{i}"),
                up: true,
                wal: vec![genesis],
            })
            .collect();

        let mut brain = ClusterState::new();
        brain
            .apply(Command::Bootstrap {
                cluster_id: "sim".into(),
                member: member(0),
                timeline: TimelineId(1),
                upstream: None,
                settings: Default::default(),
            })
            .unwrap();
        for i in 1..n {
            brain.apply(Command::AddMember(member(i))).unwrap();
        }
        // The primary starts on the asynchronous bootstrap config; the controller rolls out the new one.
        let applied = brain.sync.as_ref().unwrap().unconfirmed[0].clone();

        let mut world = World {
            rng,
            faults,
            nodes,
            brain,
            controllers: (0..n).map(|i| Controller::new(NodeId(i as u64))).collect(),
            primary: 0,
            effective: ManagedConf::default(),
            applied,
            pending_write: None,
            committed: vec![genesis],
            promoted_at: 1,
            next_seq: 1,
            stopped: false,
            failovers: 0,
            unrecorded: 0,
            degradations: 0,
            world_term: 1,
            switchovers: 0,
            trace: Vec::new(),
        };
        world.maybe_eager_confirm();
        world
    }

    fn run(&mut self, steps: usize) -> SimResult {
        self.run_steps(steps).map_err(|e| {
            let tail = self.trace.len().saturating_sub(60);
            format!("{e}\n  trace:\n    {}", self.trace[tail..].join("\n    "))
        })
    }

    fn log(&mut self, event: String) {
        let wals: Vec<String> = self
            .nodes
            .iter()
            .map(|n| {
                format!(
                    "{}{}:{}",
                    n.name,
                    if n.up { "" } else { "(down)" },
                    n.wal.len()
                )
            })
            .collect();
        let line = format!(
            "{event} | primary=pg{} committed={} applied=v{}{:?}k{} | {}",
            self.primary,
            self.committed.len(),
            self.applied.version,
            self.applied
                .standbys
                .iter()
                .map(|id| id.0)
                .collect::<Vec<_>>(),
            self.applied.k,
            wals.join(" ")
        );
        self.trace.push(line);
    }

    fn run_steps(&mut self, steps: usize) -> SimResult {
        for _ in 0..steps {
            match self.rng.below(100) {
                0..=34 => self.write(),
                35..=69 => self.replicate_random(),
                70..=76 => self.toggle_standby(),
                77..=82 => self.change_role(),
                83..=87 => self.failover()?,
                88..=90 => self.switchover()?,
                91..=92 => self.toggle_sync_mode(),
                93..=95 => self.toggle_degraded(),
                96..=97 => self.shuffle_zones(),
                _ => {}
            }
            if self.stopped {
                break;
            }
            self.primary_tick();
            self.commit()?;
            self.check_divergence_prediction()?;
        }
        Ok(())
    }

    fn term(&self) -> u64 {
        self.world_term
    }

    fn write(&mut self) {
        if self.nodes[self.primary].up {
            for _ in 0..1 + self.rng.below(3) {
                self.local_write(self.primary);
            }
        }
    }

    fn local_write(&mut self, i: usize) {
        let entry = Entry {
            term: self.term(),
            seq: self.next_seq,
        };
        self.next_seq += 1;
        self.nodes[i].wal.push(entry);
    }

    fn replicate_random(&mut self) {
        let i = self.rng.below(self.nodes.len());
        if i != self.primary && self.nodes[i].up && self.nodes[self.primary].up {
            let max = 1 + self.rng.below(4);
            self.replicate(i, max);
        }
    }

    /// A standby pulls up to `max` WAL entries from the primary; a divergent tail is cut off first
    /// (the equivalent of pg_rewind).
    fn replicate(&mut self, i: usize, max: usize) {
        let source = self.nodes[self.primary].wal.clone();
        let node = &mut self.nodes[i];
        let shared = common_prefix(&source, &node.wal);
        node.wal.truncate(shared);
        let end = shared.saturating_add(max).min(source.len());
        node.wal.extend_from_slice(&source[shared..end]);
    }

    fn toggle_standby(&mut self) {
        let i = self.rng.below(self.nodes.len());
        if i != self.primary {
            self.nodes[i].up = !self.nodes[i].up;
            self.log(format!("toggle pg{i}"));
        }
    }

    /// Switches between strict and relaxed sync mode, at random moments.
    fn toggle_sync_mode(&mut self) {
        let mode = match self.brain.sync_mode {
            SyncMode::Strict => SyncMode::Relaxed,
            SyncMode::Relaxed => SyncMode::Strict,
        };
        self.brain.apply(Command::SetSyncMode { mode }).unwrap();
        self.maybe_eager_confirm();
        self.log(format!("sync mode {mode:?}"));
    }

    /// Moves a member to a random zone and reorders the zone preference: elections then break
    /// ties differently, which must never cost a committed write.
    fn shuffle_zones(&mut self) {
        const ZONES: [&str; 3] = ["a", "b", "c"];
        let i = self.rng.below(self.nodes.len());
        let zone = ZONES[self.rng.below(ZONES.len())];
        self.brain
            .apply(Command::SetZone {
                id: NodeId(i as u64),
                zone: zone.into(),
            })
            .unwrap();
        let mut zones: Vec<String> = ZONES.iter().map(|z| z.to_string()).collect();
        zones.rotate_left(self.rng.below(ZONES.len()));
        zones.truncate(1 + self.rng.below(ZONES.len()));
        self.brain
            .apply(Command::SetZonePriority(cluster::ZonePriority {
                zones,
                failback_after_ms: None,
            }))
            .unwrap();
        self.log(format!("pg{i} in zone {zone}"));
    }

    /// Degrades or restores synchronous replication whatever the standbys' real state: safety
    /// must not depend on the leader judging availability correctly.
    fn toggle_degraded(&mut self) {
        let degraded = !self.brain.sync_degraded;
        if self
            .brain
            .apply(Command::SetSyncDegraded { degraded })
            .is_ok()
        {
            self.maybe_eager_confirm();
            self.degradations += usize::from(degraded);
            self.log(format!("degraded = {degraded}"));
        }
    }

    fn change_role(&mut self) {
        let i = self.rng.below(self.nodes.len());
        if i == self.primary {
            return;
        }
        let id = NodeId(i as u64);
        let role = match self.brain.members[&id].role {
            Role::Voter => Role::Learner,
            _ => Role::Voter,
        };
        self.brain.apply(Command::SetRole { id, role }).unwrap();
        self.maybe_eager_confirm();
        let sync = self.brain.sync.as_ref().unwrap();
        let versions: Vec<u64> = sync.active().map(|c| c.version).collect();
        self.log(format!(
            "pg{i} -> {role:?}, active sync versions {versions:?}"
        ));
    }

    fn maybe_eager_confirm(&mut self) {
        let sync = self.brain.sync.as_ref().unwrap();
        if self.faults.eager_confirm && !sync.unconfirmed.is_empty() {
            let version = sync.current.version;
            self.brain.apply(Command::ConfirmSync { version }).unwrap();
        }
    }

    /// One primary controller cycle: roll out the sync config and confirm it took effect.
    fn primary_tick(&mut self) {
        let p = self.primary;
        if !self.nodes[p].up {
            return;
        }
        let source = &self.nodes[p].wal;
        let replication = self
            .nodes
            .iter()
            .enumerate()
            .filter(|(i, n)| *i != p && n.up)
            .map(|(_, n)| (n.name.clone(), Lsn(common_prefix(&n.wal, source) as u64)))
            .collect();
        let obs = LocalObservation {
            in_recovery: false,
            position: self.nodes[p].position(),
            replay_lsn: self.nodes[p].position().lsn,
            wal_receiver: WalReceiver::Stopped,
            managed: self.effective.clone(),
            managed_on_disk: Some(
                self.pending_write
                    .as_ref()
                    .map_or_else(|| self.effective.clone(), |(c, _)| c.clone()),
            ),
            lease_valid: true,
            diverged: false,
            timeline_history: Vec::new(),
            replication,
            stale_logical_slots: Default::default(),
            no_progress_for: std::time::Duration::ZERO,
            rejected_settings: Default::default(),
            restarted_for: None,
            replay_stalled: false,
            slot_positions: Default::default(),
            archive_mode: Default::default(),
            unarchived_from: None,
            rearchived: None,
            wal_segment_size: 16 << 20,
            checkpoint_timeline: None,
        };
        for action in self.controllers[p].plan(&self.brain, &obs) {
            match action {
                Action::WriteManagedConf(conf) => {
                    // The file is replaced at once; what is in effect changes on reload.
                    let cfg = self.brain.sync.as_ref().unwrap().current.clone();
                    self.pending_write = Some((conf, cfg));
                }
                Action::Propose(cmd @ Command::ConfirmSync { .. }) => {
                    if !self.faults.eager_confirm {
                        self.log(format!("{cmd:?}"));
                        self.brain.apply(cmd).unwrap();
                    }
                }
                Action::ReconcileSlots(_) => {}
                other => panic!("unexpected action for a healthy primary: {other:?}"),
            }
        }
        // Reload is delayed; until then the primary still commits under the old config.
        if self.pending_write.is_some() && self.rng.chance(40) {
            let (conf, cfg) = self.pending_write.take().unwrap();
            self.effective = conf;
            self.applied = cfg;
            self.log("sync config applied".into());
        }
    }

    /// Advances acknowledged commits under the sync config in effect on the primary.
    fn commit(&mut self) -> SimResult {
        let p = self.primary;
        if !self.nodes[p].up {
            return Ok(());
        }
        self.check_holds_committed(p, "primary")?;
        let source = &self.nodes[p].wal;
        let idx = if self.applied.k == 0 {
            source.len()
        } else {
            // Only standbys that are up can ack; acks given before going down were counted back then.
            let mut acked: Vec<usize> = self
                .applied
                .standbys
                .iter()
                .map(|id| &self.nodes[id.0 as usize])
                .filter(|n| n.up)
                .map(|n| common_prefix(&n.wal, source))
                .collect();
            acked.sort_unstable_by(|a, b| b.cmp(a));
            acked.get(self.applied.k - 1).copied().unwrap_or(0)
        };
        if idx >= self.promoted_at && idx > self.committed.len() {
            self.committed = source[..idx].to_vec();
            self.log(format!("commit -> {idx}"));
        }
        Ok(())
    }

    /// `ClusterState::is_diverged` must agree with the data: a node has diverged exactly when
    /// its WAL is not a prefix of the primary's.
    fn check_divergence_prediction(&self) -> SimResult {
        let primary = &self.nodes[self.primary].wal;
        for (i, node) in self.nodes.iter().enumerate() {
            let actual = common_prefix(&node.wal, primary) < node.wal.len();
            let predicted = self.brain.is_diverged(node.position());
            if actual != predicted {
                return Err(format!(
                    "pg{i} at {}: is_diverged says {predicted}, data says {actual}",
                    node.position()
                ));
            }
        }
        Ok(())
    }

    fn check_holds_committed(&self, i: usize, what: &str) -> SimResult {
        let shared = common_prefix(&self.nodes[i].wal, &self.committed);
        if shared < self.committed.len() {
            return Err(format!(
                "{what} pg{i} is missing committed entries: holds {shared} of {}",
                self.committed.len()
            ));
        }
        Ok(())
    }

    fn failover(&mut self) -> SimResult {
        let old = self.primary;
        if self.rng.chance(50) {
            // Network partition: the old primary is alive and keeps writing local WAL, but frozen
            // standbys no longer ack it.
            for _ in 0..self.rng.below(4) {
                self.local_write(old);
            }
        }
        self.nodes[old].up = false;
        self.pending_write = None;
        let term = self.brain.latest_term().next();
        self.brain.apply(Command::BeginFailover { term }).unwrap();
        self.log(format!("failover term {term}"));
        self.collect_and_elect(BTreeSet::new())
    }

    fn switchover(&mut self) -> SimResult {
        let old = self.primary;
        let targets: Vec<usize> = (0..self.nodes.len())
            .filter(|&i| {
                i != old
                    && self.nodes[i].up
                    && self.brain.members[&NodeId(i as u64)].role == Role::Voter
            })
            .collect();
        if targets.is_empty() || self.faults.naive_election {
            return Ok(());
        }
        let target = targets[self.rng.below(targets.len())];
        let term = self.brain.latest_term().next();
        self.brain
            .apply(Command::BeginSwitchover {
                term,
                target: NodeId(target as u64),
            })
            .unwrap();
        self.log(format!("switchover term {term} -> pg{target}"));

        // Draining: before the old primary shuts down, its wal_sender ships the remaining WAL to
        // standbys that are still connected.
        for i in 0..self.nodes.len() {
            if i != old && self.nodes[i].up && self.rng.chance(80) {
                self.replicate(i, usize::MAX);
            }
        }
        self.commit()?;
        self.pending_write = None;

        // The old primary restarts as a standby and reports first, then the target.
        let mut reported = BTreeSet::new();
        for i in [old, target] {
            let position = self.nodes[i].position();
            self.brain
                .apply(Command::ReportFrozen {
                    term,
                    node: NodeId(i as u64),
                    position,
                })
                .unwrap();
            reported.insert(i);
        }
        self.switchovers += 1;
        self.collect_and_elect(reported)
    }

    /// Collects reports in random order and tries to elect after each one; when nobody else can
    /// report, restarts a random node that is down.
    fn collect_and_elect(&mut self, mut reported: BTreeSet<usize>) -> SimResult {
        let term = self.brain.latest_term();
        for _ in 0..200 {
            if !reported.is_empty() && !self.faults.naive_election {
                match decide(&self.brain) {
                    Decision::Elect { winner, expected } => {
                        self.brain
                            .apply(Command::Elect {
                                term,
                                winner,
                                expected,
                            })
                            .unwrap();
                        return self.promote(winner.0 as usize);
                    }
                    Decision::Wait { .. } => {}
                    other => return Err(format!("unexpected decision: {other:?}")),
                }
            }

            let mut order: Vec<usize> = (0..self.nodes.len()).collect();
            self.rng.shuffle(&mut order);
            let next = order
                .into_iter()
                .find(|i| self.nodes[*i].up && !reported.contains(i) && self.rng.chance(60));
            match next {
                Some(i) => {
                    let position = self.nodes[i].position();
                    let node = NodeId(i as u64);
                    self.brain
                        .apply(Command::ReportFrozen {
                            term,
                            node,
                            position,
                        })
                        .unwrap();
                    reported.insert(i);
                    self.log(format!("report pg{i} {position}"));
                    if self.faults.naive_election {
                        self.stopped = true;
                        return self.check_holds_committed(i, "naively elected");
                    }
                }
                None => {
                    let down: Vec<usize> = (0..self.nodes.len())
                        .filter(|i| !self.nodes[*i].up)
                        .collect();
                    if !down.is_empty() {
                        let i = down[self.rng.below(down.len())];
                        self.nodes[i].up = true; // the old primary also comes back as a standby
                        self.log(format!("restart pg{i}"));
                    }
                }
            }
        }
        Err("primary transition did not converge".into())
    }

    fn promote(&mut self, winner: usize) -> SimResult {
        self.log(format!("elect pg{winner}"));
        self.check_holds_committed(winner, "elected")?;
        let term = self.brain.latest_term();
        let cfg = self.brain.sync.as_ref().unwrap().current.clone();

        // The controller installs the sync config before promoting; promotion writes the timeline
        // switch record.
        self.effective = ManagedConf {
            synchronous_standby_names: render::synchronous_standby_names(&cfg, &self.brain.members),
            ..ManagedConf::default()
        };
        self.applied = cfg;
        self.pending_write = None;
        self.nodes[winner].wal.push(Entry {
            term: term.0,
            seq: 0,
        });
        self.world_term = term.0;
        self.promoted_at = self.nodes[winner].wal.len();
        self.primary = winner;
        self.controllers[winner] = Controller::new(NodeId(winner as u64));

        if !self.faults.naive_election && self.rng.chance(12) {
            // The winner promotes and serves for a moment, possibly committing on its new
            // timeline, then fails before its promotion is recorded. A new term takes over.
            self.unrecorded += 1;
            self.log(format!("pg{winner} promoted but fails before reporting it"));
            for _ in 0..self.rng.below(6) {
                self.write();
                self.replicate_random();
                self.commit()?;
            }
            self.nodes[winner].up = false;
            let term = self.brain.latest_term().next();
            self.brain.apply(Command::BeginFailover { term }).unwrap();
            self.log(format!("supersede with term {term}"));
            return self.collect_and_elect(BTreeSet::new());
        }

        let timeline = TimelineId(term.0 as u32);
        let history = history_of(&self.nodes[winner].wal);
        self.brain
            .apply(Command::Promoted {
                term,
                node: NodeId(winner as u64),
                timeline,
                history,
            })
            .unwrap();
        self.maybe_eager_confirm();
        self.failovers += 1;
        Ok(())
    }
}

const SEEDS: u64 = 2_000;
const STEPS: usize = 400;

#[test]
fn correct_protocol_never_loses_committed_data() {
    let (mut transitions, mut switchovers, mut unrecorded, mut degradations) = (0, 0, 0, 0);
    for seed in 0..SEEDS {
        let mut world = World::new(seed, Faults::default());
        if let Err(e) = world.run(STEPS) {
            panic!("seed {seed}: {e}");
        }
        transitions += world.failovers;
        switchovers += world.switchovers;
        unrecorded += world.unrecorded;
        degradations += world.degradations;
    }
    println!(
        "{transitions} primary transitions ({switchovers} switchovers, {unrecorded} unrecorded \
         promotions) over {SEEDS} seeds"
    );
    assert!(
        unrecorded > SEEDS as usize,
        "too few unrecorded promotions: {unrecorded}"
    );
    println!("{degradations} degradations to asynchronous replication");
    assert!(
        degradations > SEEDS as usize,
        "too few degradations: {degradations}"
    );
    assert!(
        transitions > SEEDS as usize * 5,
        "too few transitions: {transitions}"
    );
    assert!(
        switchovers > SEEDS as usize,
        "too few switchovers: {switchovers}"
    );
}

fn count_violations(faults: Faults) -> usize {
    (0..SEEDS)
        .filter(|&seed| World::new(seed, faults).run(STEPS).is_err())
        .count()
}

#[test]
fn premature_sync_confirmation_is_caught() {
    let violations = count_violations(Faults {
        eager_confirm: true,
        ..Faults::default()
    });
    println!("eager confirm: {violations}/{SEEDS} seeds lost committed data");
    assert!(
        violations > 0,
        "the simulator should catch a premature ConfirmSync"
    );
}

#[test]
fn first_responder_election_is_caught() {
    let violations = count_violations(Faults {
        naive_election: true,
        ..Faults::default()
    });
    println!("naive election: {violations}/{SEEDS} seeds lost committed data");
    assert!(
        violations > 0,
        "the simulator should catch an election without coverage"
    );
}

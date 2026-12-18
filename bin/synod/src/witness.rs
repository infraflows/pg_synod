//! `synod witness`: a vote-only Raft member that runs no PostgreSQL.
//!
//! A witness gives an even number of data members, e.g. two data centers with one node each,
//! the odd vote that keeps a majority when one of them fails. It holds the Raft log, votes,
//! and may become the Raft leader, in which case it also runs the leader's duties (failure
//! detection, elections). It is never in the sync standby list and never becomes primary.
//!
//! On its first start the witness joins the cluster through a seed; later starts find
//! themselves in the replicated state and skip that step.

use std::future::Future;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use cluster::lease::LeaseConfig;
use cluster::{Member, NodeId, Role};
use consensus::{ClusterSecret, NodeConfig, RaftRole, SynodNode, Transport};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;

/// How long joining keeps retrying the seeds before giving up.
const JOIN_DEADLINE: Duration = Duration::from_secs(60);
const JOIN_RETRY: Duration = Duration::from_secs(2);
/// Bounds one AddMember call, which waits for the witness to catch up with the log.
const JOIN_RPC_TIMEOUT: Duration = Duration::from_secs(45);

pub struct Options {
    pub node_id: u64,
    pub node_name: String,
    /// Address to serve Raft and the administration API on.
    pub listen: SocketAddr,
    /// Address other members use to reach this witness; defaults to the bound address.
    pub advertise: Option<String>,
    /// Where to serve the HTTP health endpoints; `/health` passes while Raft knows a leader.
    pub http: Option<std::net::SocketAddr>,
    /// HTTPS and allowed client addresses for the HTTP endpoints.
    pub http_security: consensus::HttpSecurity,
    /// Directory for `raft.redb`.
    pub data_dir: PathBuf,
    /// Members to join through on the first start.
    pub seeds: Vec<String>,
    /// Must match the data members' synod.lease_time and synod.failover_timeout, since the
    /// witness runs failure detection when it is the leader.
    pub lease: LeaseConfig,
    /// Plaintext or mutual TLS, with or without the cluster secret, as the data members use.
    pub transport: Transport,
    /// Serve off loopback without TLS or a cluster secret.
    pub allow_insecure: bool,
    /// File the cluster secret came from, re-read on SIGHUP for a rotation.
    pub secret_file: Option<PathBuf>,
}

/// Runs the witness until `shutdown` completes. `log` receives one line per notable event.
pub async fn run(
    options: Options,
    shutdown: impl Future<Output = ()>,
    log: impl Fn(String),
) -> Result<(), String> {
    if options.node_id == 0 {
        return Err("--node-id must be greater than 0".into());
    }
    cluster::member::validate_name(&options.node_name).map_err(|e| e.to_string())?;
    options.lease.validate().map_err(|e| e.to_string())?;

    let mut config = NodeConfig::new(
        options.node_id,
        options.listen,
        options.data_dir.join("raft.redb"),
    );
    config.advertise_addr = options.advertise.clone();
    config.http_listen = options.http;
    config.http_security = options.http_security.clone();
    config.lease = options.lease;
    config.transport = options.transport.clone();
    config.allow_insecure = options.allow_insecure;
    let node = SynodNode::start(config)
        .await
        .map_err(|e| format!("cannot start: {e}"))?;
    let address = options
        .advertise
        .clone()
        .unwrap_or_else(|| node.local_addr().to_string());
    log(format!(
        "witness {} ({}) serving on {address}",
        options.node_id, options.node_name
    ));

    let me =
        Member::new(options.node_id, &options.node_name, &address, "").with_role(Role::Witness);
    tokio::pin!(shutdown);
    let result = tokio::select! {
        result = serve(&node, &me, &options.seeds, &options.transport, &log) => result,
        () = reload_secret_on_sighup(&node, options.secret_file.as_deref(), &log) => Ok(()),
        () = &mut shutdown => Ok(()),
    };
    log("witness shutting down".into());
    let stopped = node.shutdown().await.map_err(|e| format!("shutdown: {e}"));
    result.and(stopped)
}

/// Re-reads the cluster secret file on every SIGHUP; a file that cannot be used keeps the
/// previous secret in force. Never completes.
async fn reload_secret_on_sighup(node: &SynodNode, file: Option<&Path>, log: &impl Fn(String)) {
    use tokio::signal::unix::{SignalKind, signal};
    let (Some(file), Ok(mut hangup)) = (file, signal(SignalKind::hangup())) else {
        return std::future::pending().await;
    };
    while hangup.recv().await.is_some() {
        match ClusterSecret::from_file(file) {
            Ok(secret) => {
                node.set_cluster_secret(Some(secret));
                log("reloaded the cluster secret".into());
            }
            Err(e) => log(format!("{e}; keeping the previous cluster secret")),
        }
    }
    std::future::pending().await
}

/// Joins if needed, then reports Raft role changes until cancelled.
async fn serve(
    node: &SynodNode,
    me: &Member,
    seeds: &[String],
    transport: &Transport,
    log: &impl Fn(String),
) -> Result<(), String> {
    // A witness that joined before has Raft state of its own; its state machine may still be
    // re-applying the log right after a restart, so wait for it rather than join again.
    let initialized = node
        .raft()
        .is_initialized()
        .await
        .map_err(|e| e.to_string())?;
    let existing = if initialized {
        wait_for_self(node, me.id).await
    } else {
        None
    };
    match existing {
        Some(member) if member.role == Role::Witness => {
            log("already a member of the cluster".into())
        }
        Some(member) => {
            return Err(format!(
                "member {} exists with role {:?}, not as a witness",
                member.id, member.role
            ));
        }
        None if initialized => {
            return Err(
                "this witness has Raft state but is not a member; it may have been \
                        removed, so start it from an empty --data-dir with a new --node-id"
                    .into(),
            );
        }
        None => join(me, seeds, transport, log).await?,
    }

    let mut last = None;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        let status = node.raft_status();
        let now = (status.role, status.leader);
        if last != Some(now) {
            let leader = status
                .leader
                .map_or("unknown".to_owned(), |id| name_of(node, id));
            log(format!(
                "raft {} (term {}), leader {leader}",
                role_name(status.role),
                status.term
            ));
            last = Some(now);
        }
    }
}

/// Waits until the replicated state lists member `id`, for as long as joining would retry.
async fn wait_for_self(node: &SynodNode, id: NodeId) -> Option<Member> {
    let mut state = node.cluster_state();
    let wait = async {
        loop {
            if let Some(member) = state.borrow_and_update().members.get(&id) {
                return member.clone();
            }
            if state.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
        }
    };
    tokio::time::timeout(JOIN_DEADLINE, wait).await.ok()
}

fn role_name(role: RaftRole) -> &'static str {
    match role {
        RaftRole::Learner => "learner",
        RaftRole::Follower => "follower",
        RaftRole::Candidate => "candidate",
        RaftRole::Leader => "leader",
        RaftRole::Shutdown => "shut down",
    }
}

fn name_of(node: &SynodNode, id: u64) -> String {
    node.cluster_state()
        .borrow()
        .members
        .get(&NodeId(id))
        .map_or_else(|| format!("node {id}"), |m| m.name.clone())
}

/// Asks the seeds, in turn, to add this witness, until one succeeds or the deadline passes.
/// A rejection by the state machine (e.g. the id is taken) ends the attempt at once.
async fn join(
    me: &Member,
    seeds: &[String],
    transport: &Transport,
    log: &impl Fn(String),
) -> Result<(), String> {
    if seeds.is_empty() {
        return Err("not a member of any cluster yet; pass --seed to join one".into());
    }
    let deadline = tokio::time::Instant::now() + JOIN_DEADLINE;
    loop {
        for seed in seeds {
            match add_member(seed, me, transport).await {
                Ok(()) => {
                    log(format!("joined the cluster through {seed}"));
                    return Ok(());
                }
                Err(status) if status.code() == tonic::Code::FailedPrecondition => {
                    return Err(format!(
                        "{seed} refused to add this witness: {}",
                        status.message()
                    ));
                }
                Err(status) => log(format!(
                    "joining through {seed} failed: {}",
                    status.message()
                )),
            }
        }
        if tokio::time::Instant::now() >= deadline {
            return Err("could not join through any seed".into());
        }
        tokio::time::sleep(JOIN_RETRY).await;
    }
}

async fn add_member(seed: &str, me: &Member, transport: &Transport) -> Result<(), tonic::Status> {
    let endpoint = transport
        .endpoint(seed)
        .map_err(tonic::Status::invalid_argument)?
        .connect_timeout(Duration::from_secs(2))
        .timeout(JOIN_RPC_TIMEOUT);
    let channel = endpoint
        .connect()
        .await
        .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
    let request = pb::AddMemberRequest {
        member: Some(me.clone().into()),
    };
    AdminServiceClient::new(transport.authenticated(channel))
        .add_member(request)
        .await
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::{Arc, Mutex};

    use cluster::{
        ClusterState, Command, Lsn, Phase, Term, TimelineId, TimelineSwitch, WalPosition,
    };
    use consensus::Timing;
    use tokio::sync::oneshot;

    use super::*;

    const WAIT: Duration = Duration::from_secs(20);

    fn fast_lease() -> LeaseConfig {
        LeaseConfig {
            lease_ms: 400,
            max_drift_ms: 100,
            failover_timeout_ms: 1_000,
        }
    }

    fn fast_timing() -> Timing {
        Timing {
            heartbeat_interval: Duration::from_millis(100),
            duty_interval: Duration::from_millis(50),
            election_grace: Duration::from_millis(300),
            transition_timeout: Duration::from_secs(30),
        }
    }

    async fn data_node(id: u64, root: &Path) -> SynodNode {
        let mut config = NodeConfig::new(
            id,
            "127.0.0.1:0".parse().unwrap(),
            root.join(format!("n{id}/raft.redb")),
        );
        config.raft.heartbeat_interval = 100;
        config.raft.election_timeout_min = 500;
        config.raft.election_timeout_max = 1_000;
        config.lease = fast_lease();
        config.timing = fast_timing();
        SynodNode::start(config).await.unwrap()
    }

    fn any_port() -> SocketAddr {
        "127.0.0.1:0".parse().unwrap()
    }

    /// A port that was free a moment ago.
    fn free_port() -> SocketAddr {
        std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    fn status(in_recovery: bool) -> pb::NodeStatus {
        pb::NodeStatus {
            in_recovery,
            position: Some(pb::WalPosition {
                timeline: 1,
                lsn: 100,
            }),
            replay_lsn: 100,
            wal_receiver_streaming: in_recovery,
            pending_restart: Vec::new(),
            ..Default::default()
        }
    }

    fn state(node: &SynodNode) -> ClusterState {
        node.cluster_state().borrow().as_ref().clone()
    }

    async fn wait_until(what: &str, mut check: impl FnMut() -> bool) {
        let deadline = tokio::time::Instant::now() + WAIT;
        while !check() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// A witness running in the background: its stop handle, its log and its task.
    type RunningWitness = (
        oneshot::Sender<()>,
        Arc<Mutex<Vec<String>>>,
        tokio::task::JoinHandle<Result<(), String>>,
    );

    /// Starts a witness in the background.
    fn spawn_witness(root: &Path, listen: SocketAddr, seeds: Vec<String>) -> RunningWitness {
        let options = Options {
            node_id: 9,
            node_name: "witness".into(),
            listen,
            advertise: None,
            data_dir: root.join("witness"),
            seeds,
            lease: fast_lease(),
            http: None,
            http_security: Default::default(),
            transport: Transport::plaintext(),
            allow_insecure: false,
            secret_file: None,
        };
        let (stop, stopped) = oneshot::channel::<()>();
        let lines = Arc::new(Mutex::new(Vec::new()));
        let sink = lines.clone();
        let task = tokio::spawn(run(
            options,
            async {
                let _ = stopped.await;
            },
            move |line| {
                sink.lock().unwrap().push(line);
            },
        ));
        (stop, lines, task)
    }

    /// Two data members and a witness: losing the primary's member still leaves a majority,
    /// so the other data member takes over.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn two_data_members_and_a_witness_survive_losing_the_primary() {
        let root = tempfile::tempdir().unwrap();
        let n1 = data_node(1, root.path()).await;
        let n2 = data_node(2, root.path()).await;
        let member = |n: &SynodNode| {
            let id = n.id();
            Member::new(
                id,
                format!("pg{id}"),
                n.local_addr().to_string(),
                format!("host=pg{id}"),
            )
        };
        n1.bootstrap("test".into(), member(&n1), TimelineId(1))
            .await
            .unwrap();
        n1.add_member(member(&n2)).await.unwrap();

        let (stop, log, task) =
            spawn_witness(root.path(), any_port(), vec![n1.local_addr().to_string()]);
        wait_until("witness joined", || {
            state(&n1)
                .members
                .get(&NodeId(9))
                .is_some_and(|m| m.role == Role::Witness)
        })
        .await;
        let sync = state(&n1).sync.unwrap();
        assert_eq!(
            sync.current.standbys,
            [NodeId(2)].into(),
            "the witness is never a sync standby"
        );
        let version = sync.current.version;
        n1.propose(Command::ConfirmSync { version }).await.unwrap();

        n1.set_local_status(Some(status(false)));
        n2.set_local_status(Some(status(true)));
        tokio::time::sleep(Duration::from_millis(500)).await;

        // pg1's server and its database go away together.
        n1.shutdown().await.unwrap();
        wait_until("failover", || {
            state(&n2).transition.is_some_and(|t| t.term == Term(2))
        })
        .await;
        let report = Command::ReportFrozen {
            term: Term(2),
            node: NodeId(2),
            position: WalPosition {
                timeline: TimelineId(1),
                lsn: Lsn(100),
            },
        };
        n2.propose(report).await.unwrap();
        wait_until("pg2 elected", || {
            state(&n2).transition.is_some_and(
                |t| matches!(t.phase, Phase::Promoting { winner, .. } if winner == NodeId(2)),
            )
        })
        .await;
        let history = vec![TimelineSwitch {
            from: TimelineId(1),
            to: TimelineId(2),
            at: Lsn(100),
        }];
        let promoted = Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history,
        };
        n2.propose(promoted).await.unwrap();
        wait_until("pg2 is primary", || {
            state(&n2).epoch.is_some_and(|e| e.primary == NodeId(2))
        })
        .await;

        let _ = stop.send(());
        task.await.unwrap().unwrap();
        let log = log.lock().unwrap().clone();
        assert!(
            log.iter()
                .any(|l| l.starts_with("joined the cluster through")),
            "{log:?}"
        );
        assert!(log.iter().any(|l| l.starts_with("raft ")), "{log:?}");
        n2.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restart_skips_joining_and_a_taken_id_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let n1 = data_node(1, root.path()).await;
        let m1 = Member::new(1, "pg1", n1.local_addr().to_string(), "host=pg1");
        n1.bootstrap("test".into(), m1, TimelineId(1))
            .await
            .unwrap();
        let seed = vec![n1.local_addr().to_string()];
        // Restarts reuse the witness's address, as a real deployment does.
        let listen = free_port();

        let (stop, _, task) = spawn_witness(root.path(), listen, seed.clone());
        wait_until("witness joined", || {
            state(&n1).members.contains_key(&NodeId(9))
        })
        .await;
        let _ = stop.send(());
        task.await.unwrap().unwrap();

        // Same data directory: already a member, no seed needed.
        let (stop, log, task) = spawn_witness(root.path(), listen, vec![]);
        let deadline = tokio::time::Instant::now() + WAIT;
        while !log
            .lock()
            .unwrap()
            .iter()
            .any(|l| l == "already a member of the cluster")
        {
            if task.is_finished() || tokio::time::Instant::now() > deadline {
                let lines = log.lock().unwrap().clone();
                panic!(
                    "witness did not restart as a member: {lines:?}, task: {:?}",
                    task.await
                );
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let _ = stop.send(());
        task.await.unwrap().unwrap();

        // A fresh data directory with the same id: the cluster refuses the duplicate.
        let other = tempfile::tempdir().unwrap();
        let (_stop, _, task) = spawn_witness(other.path(), any_port(), seed);
        let err = task.await.unwrap().unwrap_err();
        assert!(err.contains("refused"), "{err}");
        n1.shutdown().await.unwrap();
    }
}

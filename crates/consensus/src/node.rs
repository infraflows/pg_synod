//! A running pg_synod Raft node: storage, Raft core and gRPC server.
//!
//! Writes may be issued on any node. A node that is not the leader forwards the request to
//! the leader it knows about and retries for a while when no leader is known yet.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::transport::Channel;
use cluster::lease::LeaseConfig;
use cluster::{ClusterState, Command, Member, NodeId as MemberId, Role, TimelineId};
use openraft::async_runtime::WatchReceiver;
use openraft::error::{ClientWriteError, RaftError};
use openraft::{BasicNode, ChangeMembers, Config, ServerState, SnapshotPolicy};
use protocol::PROTOCOL_VERSION;
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;
use protocol::synod::v1::node_service_client::NodeServiceClient;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;

use crate::codec;
use crate::error::Error;
use crate::liveness::{self, LeaseState, Peer};
use crate::network::NetworkFactory;
use crate::server;
use crate::store;
use crate::transport::Transport;
use crate::types::{NodeId, Raft, Request};

/// How long a write keeps retrying while no leader is known.
const LEADER_WAIT: Duration = Duration::from_secs(10);
const RETRY_INTERVAL: Duration = Duration::from_millis(100);
const RPC_TIMEOUT: Duration = Duration::from_secs(10);
/// How long adding a member waits for it to catch up with the log.
const CATCH_UP_TIMEOUT: Duration = Duration::from_secs(30);

/// Reads the embedding PostgreSQL's commit position: a WAL position at or after the end of
/// every transaction it has acknowledged, or `None` while it is not a primary that has
/// published one. Called from the gRPC server's threads, so it must not call into PostgreSQL.
#[derive(Clone)]
pub struct CommitProbe(Arc<dyn Fn() -> Option<u64> + Send + Sync>);

impl CommitProbe {
    pub fn new(read: impl Fn() -> Option<u64> + Send + Sync + 'static) -> Self {
        CommitProbe(Arc::new(read))
    }

    pub fn read(&self) -> Option<u64> {
        (self.0)()
    }
}

impl std::fmt::Debug for CommitProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CommitProbe")
    }
}

/// Extra metrics from the embedder, in the Prometheus text exposition format, appended to
/// `/metrics`. Called from the HTTP server's threads, so it must not call into PostgreSQL.
#[derive(Clone)]
pub struct MetricsProbe(Arc<dyn Fn() -> String + Send + Sync>);

impl MetricsProbe {
    pub fn new(render: impl Fn() -> String + Send + Sync + 'static) -> Self {
        MetricsProbe(Arc::new(render))
    }

    pub(crate) fn render(&self) -> String {
        (self.0)()
    }
}

impl std::fmt::Debug for MetricsProbe {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MetricsProbe")
    }
}

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub id: NodeId,
    /// Address to bind the gRPC server to; port 0 picks a free port.
    pub listen_addr: SocketAddr,
    /// Address other nodes use to reach this one; defaults to the bound address.
    pub advertise_addr: Option<String>,
    /// redb database file holding the Raft log and state machine.
    pub data_path: PathBuf,
    pub raft: Config,
    /// Primary lease and failure detection timing.
    pub lease: LeaseConfig,
    pub timing: Timing,
    /// Plaintext or mutual TLS, with or without a cluster secret, for this node's server and
    /// every connection it makes.
    pub transport: Transport,
    /// Serve on a non-loopback address without TLS or a cluster secret, letting anyone who can
    /// reach the port run the cluster. Off by default: such a node refuses to start.
    pub allow_insecure: bool,
    /// Answers GetCommitPosition while this node is the primary; `None` on a witness.
    pub commit_probe: Option<CommitProbe>,
    /// Where to serve the HTTP health endpoints (see the `http` module); `None` serves none.
    pub http_listen: Option<SocketAddr>,
    /// HTTPS and allowed client addresses for the HTTP endpoints.
    pub http_security: crate::HttpSecurity,
    /// Metrics of the embedder's own, appended to `/metrics`.
    pub extra_metrics: Option<MetricsProbe>,
    /// Highest cluster feature level this node supports: `cluster::LEVEL`, or another value
    /// in tests that play an older or newer release.
    pub software_level: u32,
}

/// Timing of the node's own background loops.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// How often a node reports its status to the leader.
    pub heartbeat_interval: Duration,
    /// How often the leader runs its duties.
    pub duty_interval: Duration,
    /// How long the leader waits for reports from live members once an election could be
    /// decided.
    pub election_grace: Duration,
    /// How long a promotion or switchover drain may take before a new term takes over.
    pub transition_timeout: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Timing {
            heartbeat_interval: Duration::from_millis(500),
            duty_interval: Duration::from_millis(200),
            election_grace: Duration::from_secs(1),
            transition_timeout: Duration::from_secs(30),
        }
    }
}

impl NodeConfig {
    /// A configuration with default Raft, lease and loop timing.
    pub fn new(id: NodeId, listen_addr: SocketAddr, data_path: PathBuf) -> Self {
        NodeConfig {
            id,
            listen_addr,
            advertise_addr: None,
            data_path,
            raft: Self::default_raft(),
            lease: LeaseConfig::default(),
            timing: Timing::default(),
            transport: Transport::plaintext(),
            allow_insecure: false,
            commit_probe: None,
            http_listen: None,
            http_security: crate::HttpSecurity::default(),
            extra_metrics: None,
            software_level: cluster::LEVEL,
        }
    }

    /// Raft timing suited to a small control-plane cluster.
    pub fn default_raft() -> Config {
        Config {
            cluster_name: "pg_synod".into(),
            heartbeat_interval: 200,
            election_timeout_min: 1_000,
            election_timeout_max: 2_000,
            snapshot_policy: SnapshotPolicy::LogsSinceLast(500),
            // A member cut off from the others must not raise its term with every election it
            // cannot win: back in touch, that term would depose a healthy leader, and the
            // primary's lease could lapse during the new election and force a failover.
            enable_pre_vote: Some(true),
            ..Config::default()
        }
    }
}

/// Raft role of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftRole {
    Learner,
    Follower,
    Candidate,
    Leader,
    Shutdown,
}

/// A summary of the latest Raft metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RaftStatus {
    pub role: RaftRole,
    pub leader: Option<NodeId>,
    pub term: u64,
}

/// State shared by the node handle and its gRPC services.
pub(crate) struct Inner {
    pub(crate) id: NodeId,
    pub(crate) addr: String,
    pub(crate) raft: Raft,
    pub(crate) state: watch::Receiver<Arc<ClusterState>>,
    /// Time base for leases and failure detection.
    pub(crate) started: Instant,
    pub(crate) lease_config: LeaseConfig,
    pub(crate) timing: Timing,
    /// Latest heartbeat per node; only filled on the leader.
    pub(crate) peers: Mutex<BTreeMap<NodeId, Peer>>,
    /// This node's own status, set by the embedding process and sent with heartbeats.
    pub(crate) local_status: watch::Sender<Option<pb::NodeStatus>>,
    /// When `local_status` was last set to a status.
    local_status_at: Mutex<Option<Instant>>,
    pub(crate) lease: Mutex<LeaseState>,
    pub(crate) transport: Transport,
    pub(crate) commit_probe: Option<CommitProbe>,
    pub(crate) extra_metrics: Option<MetricsProbe>,
    pub(crate) software_level: u32,
    /// When this node last proposed its software level, to retry at a modest pace.
    pub(crate) level_reported_at: Mutex<Option<Instant>>,
    /// Channels by member address; see [`Inner::channel`].
    channels: Mutex<BTreeMap<String, Channel>>,
}

pub struct SynodNode {
    inner: Arc<Inner>,
    local_addr: SocketAddr,
    stop_server: Option<oneshot::Sender<()>>,
    server: Option<JoinHandle<Result<(), tonic::transport::Error>>>,
    loops: Vec<JoinHandle<()>>,
    http_addr: Option<SocketAddr>,
    /// Set once every holder of the storage has dropped it and the database file is unlocked.
    storage: store::ClosedSignal,
}

/// How long shutdown lets open connections end before closing them.
const SERVER_STOP_TIMEOUT: Duration = Duration::from_secs(2);

/// How long shutdown waits for background tasks to release the storage.
const STORAGE_RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

impl SynodNode {
    /// Opens storage, starts the Raft core and serves `raft.v1` and `synod.v1` on the
    /// configured address.
    pub async fn start(config: NodeConfig) -> Result<Self, Error> {
        if !config.allow_insecure
            && !config.listen_addr.ip().is_loopback()
            && !config.transport.is_tls()
            && !config.transport.has_secret()
        {
            return Err(Error::Invalid(format!(
                "refusing to serve group communication on {} without mutual TLS or a cluster \
                 secret: anyone who can reach it could take over the cluster. Configure one, \
                 listen on a loopback address, or explicitly allow insecure operation",
                config.listen_addr
            )));
        }
        let listener = TcpListener::bind(config.listen_addr).await?;
        let local_addr = listener.local_addr()?;
        let http = match config.http_listen {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let http_addr = http.as_ref().map(TcpListener::local_addr).transpose()?;
        let addr = config
            .advertise_addr
            .clone()
            .unwrap_or_else(|| local_addr.to_string());

        config
            .lease
            .validate()
            .map_err(|e| Error::Invalid(e.to_string()))?;
        let (log_store, state_machine) = store::open(&config.data_path, config.id)?;
        let storage = log_store.closed_signal();
        let state = state_machine.subscribe();
        let level = state.borrow().level();
        if level > config.software_level {
            return Err(Error::Invalid(format!(
                "the cluster runs at feature level {level}, but this pg_synod supports up to \
                 level {}; upgrade it",
                config.software_level
            )));
        }
        let raft_config = Arc::new(config.raft.clone().validate().map_err(Error::raft)?);
        let raft = Raft::new(
            config.id,
            raft_config,
            NetworkFactory::new(config.transport.clone()),
            log_store,
            state_machine,
        )
        .await
        .map_err(Error::raft)?;

        let inner = Arc::new(Inner {
            id: config.id,
            addr,
            raft,
            state,
            started: Instant::now(),
            lease_config: config.lease,
            timing: config.timing,
            peers: Mutex::new(BTreeMap::new()),
            local_status: watch::channel(None).0,
            local_status_at: Mutex::new(None),
            lease: Mutex::new(LeaseState::new(&config.lease)),
            transport: config.transport.clone(),
            commit_probe: config.commit_probe.clone(),
            extra_metrics: config.extra_metrics.clone(),
            software_level: config.software_level,
            level_reported_at: Mutex::new(None),
            channels: Mutex::new(BTreeMap::new()),
        });
        let (stop_server, stopped) = oneshot::channel();
        let server = tokio::spawn(server::serve(inner.clone(), listener, async {
            let _ = stopped.await;
        }));
        let mut loops = vec![
            tokio::spawn(liveness::heartbeat_loop(inner.clone())),
            tokio::spawn(liveness::duty_loop(inner.clone())),
        ];
        if let Some(listener) = http {
            loops.push(tokio::spawn(crate::http::serve(
                inner.clone(),
                listener,
                config.http_security.clone(),
            )));
        }
        Ok(SynodNode {
            inner,
            local_addr,
            stop_server: Some(stop_server),
            server: Some(server),
            loops,
            http_addr,
            storage,
        })
    }

    pub fn id(&self) -> NodeId {
        self.inner.id
    }

    /// Address the gRPC server is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// The replicated cluster state, updated after every applied batch.
    pub fn cluster_state(&self) -> watch::Receiver<Arc<ClusterState>> {
        self.inner.state.clone()
    }

    pub fn raft(&self) -> &Raft {
        &self.inner.raft
    }

    pub fn raft_status(&self) -> RaftStatus {
        let metrics = self.inner.raft.metrics().borrow_watched().clone();
        let role = match metrics.state {
            ServerState::Learner => RaftRole::Learner,
            ServerState::Follower => RaftRole::Follower,
            ServerState::Candidate => RaftRole::Candidate,
            ServerState::Leader => RaftRole::Leader,
            ServerState::Shutdown => RaftRole::Shutdown,
        };
        RaftStatus {
            role,
            leader: metrics.current_leader,
            term: metrics.current_term,
        }
    }

    /// Publishes this node's PostgreSQL status; it is sent to the leader with every heartbeat.
    /// `None` stops the heartbeats, as if the database were down.
    pub fn set_local_status(&self, status: Option<pb::NodeStatus>) {
        if status.is_some() {
            *self.inner.local_status_at.lock().expect("status time lock") = Some(Instant::now());
        }
        self.inner.local_status.send_replace(status);
    }

    /// Address the HTTP health endpoints are bound to, if served.
    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http_addr
    }

    /// Replaces the cluster secret this node signs its calls with and requires of incoming
    /// ones, e.g. after its file was edited for a rotation.
    pub fn set_cluster_secret(&self, secret: Option<crate::ClusterSecret>) {
        self.inner.transport.set_secret(secret);
    }

    pub fn has_cluster_secret(&self) -> bool {
        self.inner.transport.has_secret()
    }

    /// Whether this node holds the primary lease: it is the cluster's primary and the leader
    /// renewed its lease recently, or it became primary less than one lease ago.
    pub fn lease_valid(&self) -> bool {
        self.inner.lease_valid()
    }

    /// Initializes a new cluster with this node as its only member and primary.
    pub async fn bootstrap(
        &self,
        cluster_id: String,
        member: Member,
        timeline: TimelineId,
    ) -> Result<(), Error> {
        self.inner
            .bootstrap(cluster_id, member, timeline, None, BTreeMap::new())
            .await
    }

    /// Initializes a standby cluster: this node, a standby of `upstream`, is its only member
    /// and its standby leader.
    pub async fn bootstrap_standby(
        &self,
        cluster_id: String,
        member: Member,
        timeline: TimelineId,
        upstream: cluster::Upstream,
    ) -> Result<(), Error> {
        self.inner
            .bootstrap(
                cluster_id,
                member,
                timeline,
                Some(upstream),
                BTreeMap::new(),
            )
            .await
    }

    /// Commits `command`, forwarding it to the leader if needed.
    pub async fn propose(&self, command: Command) -> Result<(), Error> {
        self.inner.propose(command).await
    }

    pub async fn add_member(&self, member: Member) -> Result<(), Error> {
        self.inner.add_member(member).await
    }

    pub async fn remove_member(&self, id: MemberId) -> Result<(), Error> {
        self.inner.remove_member(id).await
    }

    pub async fn set_role(&self, id: MemberId, role: Role) -> Result<(), Error> {
        self.inner.set_role(id, role).await
    }

    /// Stops the background loops, the gRPC server and the Raft core, and returns once the
    /// storage is closed, so the same data directory can be opened again right away.
    pub async fn shutdown(mut self) -> Result<(), Error> {
        // Wait for the aborted loops to finish so their references to the node, and through
        // it to the storage, are gone: the database stays locked until the last one drops.
        for task in self.loops.drain(..) {
            task.abort();
            let _ = task.await;
        }
        if let Some(stop) = self.stop_server.take() {
            let _ = stop.send(());
        }
        if let Some(server) = self.server.take() {
            // A graceful stop waits for every connection to end, and a peer cut off by a
            // partition never ends its own: it does not even see the server's GOAWAY.
            let abort = server.abort_handle();
            if tokio::time::timeout(SERVER_STOP_TIMEOUT, server)
                .await
                .is_err()
            {
                abort.abort();
            }
        }
        self.inner.raft.shutdown().await.map_err(Error::raft)?;

        // Tasks openraft and the server spawned may still hold the storage for a moment.
        let storage = self.storage.clone();
        drop(self);
        let deadline = tokio::time::Instant::now() + STORAGE_RELEASE_TIMEOUT;
        while !storage.is_closed() {
            if tokio::time::Instant::now() >= deadline {
                return Err(Error::Raft("storage still in use after shutdown".into()));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}

/// Where a write should go next.
pub(crate) enum Route {
    Local,
    Leader(String),
    Unknown,
}

impl Inner {
    /// This node's status, unless the embedder has not reported one for a failover timeout:
    /// then its database, or the process reporting for it, is stuck.
    pub(crate) fn fresh_local_status(&self) -> Option<pb::NodeStatus> {
        let at = *self.local_status_at.lock().expect("status time lock");
        let max_age = Duration::from_millis(self.lease_config.failover_timeout_ms);
        let fresh = at.is_some_and(|at| at.elapsed() < max_age);
        self.local_status.borrow().clone().filter(|_| fresh)
    }

    /// A channel to the member at `addr`, shared by every call to it: it connects on first
    /// use, reconnects after failures, and saves a TCP and TLS handshake per call.
    pub(crate) fn channel(&self, addr: &str) -> Result<Channel, Error> {
        let mut channels = self.channels.lock().expect("channel cache lock");
        if let Some(channel) = channels.get(addr) {
            return Ok(channel.clone());
        }
        let endpoint = self
            .transport
            .endpoint(addr)
            .map_err(Error::Invalid)?
            .connect_timeout(Duration::from_secs(1))
            .timeout(RPC_TIMEOUT);
        let channel = self.transport.authenticated(endpoint.connect_lazy());
        channels.insert(addr.to_owned(), channel.clone());
        Ok(channel)
    }

    pub(crate) fn route(&self) -> Route {
        let metrics = self.raft.metrics().borrow_watched().clone();
        match metrics.current_leader {
            Some(leader) if leader == self.id => Route::Local,
            Some(leader) => match metrics.membership_config.membership().get_node(&leader) {
                Some(node) => Route::Leader(node.addr.clone()),
                None => Route::Unknown,
            },
            None => Route::Unknown,
        }
    }

    /// Runs `local` on the leader or `remote` against the leader's address, retrying while
    /// the leader is unknown or changing.
    async fn on_leader<T, L, LF, R, RF>(&self, local: L, remote: R) -> Result<T, Error>
    where
        L: Fn() -> LF,
        LF: Future<Output = Result<T, Error>>,
        R: Fn(String) -> RF,
        RF: Future<Output = Result<T, Error>>,
    {
        let deadline = tokio::time::Instant::now() + LEADER_WAIT;
        loop {
            let result = match self.route() {
                Route::Local => local().await,
                Route::Leader(addr) => remote(addr).await,
                Route::Unknown => Err(Error::Unavailable("leader unknown".into())),
            };
            match result {
                Err(Error::Unavailable(msg)) if tokio::time::Instant::now() < deadline => {
                    let _ = msg;
                    tokio::time::sleep(RETRY_INTERVAL).await;
                }
                other => return other,
            }
        }
    }

    pub(crate) async fn propose(&self, command: Command) -> Result<(), Error> {
        let command = &command;
        self.on_leader(
            || async move { self.write_local(command.clone()).await },
            |addr| async move {
                let request = pb::ProposeRequest {
                    protocol_version: PROTOCOL_VERSION,
                    from_node_id: self.id,
                    command: codec::encode_json(command)?,
                };
                let reply = NodeServiceClient::new(self.channel(&addr)?)
                    .propose(request)
                    .await?;
                match reply.into_inner().rejected_reason {
                    reason if reason.is_empty() => Ok(()),
                    reason => Err(Error::Rejected(reason)),
                }
            },
        )
        .await
    }

    /// Commits `command` on this node, which must be the leader.
    async fn write_local(&self, command: Command) -> Result<(), Error> {
        // A command the cluster's level does not have yet must not reach the log: members
        // still on an older release could not read it.
        let level = self.state.borrow().level();
        if command.min_level() > level {
            return Err(Error::Rejected(
                cluster::ApplyError::LevelTooLow {
                    needed: command.min_level(),
                    cluster: level,
                }
                .to_string(),
            ));
        }
        let response = self
            .raft
            .client_write(Request(command))
            .await
            .map_err(write_error)?;
        match response.data.rejected {
            None => Ok(()),
            Some(reason) => Err(Error::Rejected(reason)),
        }
    }

    pub(crate) async fn bootstrap(
        &self,
        cluster_id: String,
        member: Member,
        timeline: TimelineId,
        upstream: Option<cluster::Upstream>,
        settings: BTreeMap<String, String>,
    ) -> Result<(), Error> {
        if member.id.0 != self.id {
            return Err(Error::Invalid(format!(
                "member id {} does not match this node's id {}",
                member.id, self.id
            )));
        }
        if self.raft.is_initialized().await.map_err(Error::raft)? {
            return Err(Error::Rejected(
                "this node already belongs to a cluster".into(),
            ));
        }
        let nodes = BTreeMap::from([(self.id, BasicNode::new(&self.addr))]);
        self.raft.initialize(nodes).await.map_err(Error::raft)?;
        // A single-node cluster elects itself; wait for that before the first write.
        self.propose(Command::Bootstrap {
            cluster_id,
            member,
            timeline,
            upstream,
            settings,
        })
        .await
    }

    pub(crate) async fn add_member(&self, member: Member) -> Result<(), Error> {
        let member = &member;
        self.on_leader(
            || async move { self.add_member_local(member.clone()).await },
            |addr| async move {
                let request = pb::AddMemberRequest {
                    member: Some(member.clone().into()),
                };
                AdminServiceClient::new(self.channel(&addr)?)
                    .add_member(request)
                    .await?;
                Ok(())
            },
        )
        .await
    }

    async fn add_member_local(&self, member: Member) -> Result<(), Error> {
        // Check what the state machine would reject before touching the Raft membership.
        let mut preview = self.state.borrow().as_ref().clone();
        preview
            .apply(Command::AddMember(member.clone()))
            .map_err(|e| Error::Rejected(e.to_string()))?;

        let id = member.id.0;
        let node = BasicNode::new(&member.raft_addr);
        tokio::time::timeout(CATCH_UP_TIMEOUT, self.raft.add_learner(id, node, true))
            .await
            .map_err(|_| Error::Unavailable(format!("member {id} did not catch up in time")))?
            .map_err(write_error)?;

        if let Err(e) = self.write_local(Command::AddMember(member.clone())).await {
            // Undo the Raft membership change so the two stay consistent.
            let _ = self
                .change_membership(ChangeMembers::RemoveNodes(BTreeSet::from([id])), false)
                .await;
            return Err(e);
        }
        if member.role.votes() {
            self.change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([id])), false)
                .await?;
        }
        Ok(())
    }

    pub(crate) async fn remove_member(&self, id: MemberId) -> Result<(), Error> {
        self.on_leader(
            || async move { self.remove_member_local(id).await },
            |addr| async move {
                let request = pb::RemoveMemberRequest { id: id.0 };
                AdminServiceClient::new(self.channel(&addr)?)
                    .remove_member(request)
                    .await?;
                Ok(())
            },
        )
        .await
    }

    async fn remove_member_local(&self, id: MemberId) -> Result<(), Error> {
        self.write_local(Command::RemoveMember { id }).await?;
        let ids = BTreeSet::from([id.0]);
        if self.is_voter(id.0) {
            self.change_membership(ChangeMembers::RemoveVoters(ids), false)
                .await
        } else {
            self.change_membership(ChangeMembers::RemoveNodes(ids), false)
                .await
        }
    }

    pub(crate) async fn set_role(&self, id: MemberId, role: Role) -> Result<(), Error> {
        self.on_leader(
            || async move { self.set_role_local(id, role).await },
            |addr| async move {
                let request = pb::SetRoleRequest {
                    id: id.0,
                    role: pb::Role::from(role).into(),
                };
                AdminServiceClient::new(self.channel(&addr)?)
                    .set_role(request)
                    .await?;
                Ok(())
            },
        )
        .await
    }

    async fn set_role_local(&self, id: MemberId, role: Role) -> Result<(), Error> {
        self.write_local(Command::SetRole { id, role }).await?;
        let ids = BTreeSet::from([id.0]);
        match (role.votes(), self.is_voter(id.0)) {
            (true, false) => {
                self.change_membership(ChangeMembers::AddVoterIds(ids), false)
                    .await
            }
            // Keep the node as a learner so it goes on receiving the log.
            (false, true) => {
                self.change_membership(ChangeMembers::RemoveVoters(ids), true)
                    .await
            }
            _ => Ok(()),
        }
    }

    fn is_voter(&self, id: NodeId) -> bool {
        let metrics = self.raft.metrics().borrow_watched().clone();
        metrics
            .membership_config
            .membership()
            .voter_ids()
            .any(|v| v == id)
    }

    async fn change_membership(
        &self,
        change: ChangeMembers<NodeId, BasicNode>,
        retain: bool,
    ) -> Result<(), Error> {
        self.raft
            .change_membership(change, retain)
            .await
            .map_err(write_error)?;
        Ok(())
    }
}

/// Maps a failed write; losing leadership becomes [`Error::Unavailable`] so it is retried.
fn write_error(
    e: RaftError<crate::types::TypeConfig, ClientWriteError<crate::types::TypeConfig>>,
) -> Error {
    if e.forward_to_leader().is_some() {
        Error::Unavailable(e.to_string())
    } else {
        Error::raft(e)
    }
}

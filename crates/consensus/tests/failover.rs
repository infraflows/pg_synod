//! The leader's duties: lease renewal, failure detection, election and stuck promotions.
//!
//! There is no PostgreSQL here: each node's database status is set directly, and the commands
//! a node controller would send are proposed by the test.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use cluster::lease::LeaseConfig;
use cluster::{
    ClusterState, Command, Lsn, Member, NodeId, Phase, Term, TimelineId, TimelineSwitch,
    TransitionKind, WalPosition, ZonePriority,
};
use consensus::{CommitProbe, MetricsProbe, NodeConfig, SynodNode, Timing};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;
use protocol::synod::v1::node_service_client::NodeServiceClient;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

fn config(id: u64, root: &Path, transition_timeout: Duration) -> NodeConfig {
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut config = NodeConfig::new(id, listen, root.join(format!("node{id}/raft.redb")));
    config.raft.heartbeat_interval = 100;
    config.raft.election_timeout_min = 500;
    config.raft.election_timeout_max = 1_000;
    config.lease = LeaseConfig {
        lease_ms: 400,
        max_drift_ms: 100,
        failover_timeout_ms: 1_000,
    };
    config.timing = Timing {
        heartbeat_interval: Duration::from_millis(100),
        duty_interval: Duration::from_millis(50),
        election_grace: Duration::from_millis(300),
        transition_timeout,
    };
    // Every database claims a commit position; only the primary's may be served.
    config.commit_probe = Some(CommitProbe::new(move || Some(1_000 + id)));
    config.http_listen = Some("127.0.0.1:0".parse().unwrap());
    config.extra_metrics = Some(MetricsProbe::new(move || {
        consensus::metrics::gauge_text("test_embedder_gauge", "Set by the embedder.", id as f64)
    }));
    config
}

/// Sends a raw HTTP request to `node`'s health endpoints; returns (status code, body).
async fn http(node: &SynodNode, request: &str) -> (u16, String) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = tokio::net::TcpStream::connect(node.http_addr().unwrap())
        .await
        .unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await.unwrap();
    let code = reply[9..12].parse().unwrap();
    let body = reply.split_once("\r\n\r\n").unwrap().1.to_owned();
    (code, body)
}

async fn get(node: &SynodNode, path: &str) -> u16 {
    http(node, &format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n"))
        .await
        .0
}

/// GetCommitPosition asked of `node`, as a reading backend asks its local member.
async fn commit_position(node: &SynodNode, forwarded: bool) -> Result<u64, tonic::Status> {
    let mut client = NodeServiceClient::connect(format!("http://{}", node.local_addr()))
        .await
        .unwrap();
    let request = pb::GetCommitPositionRequest {
        protocol_version: protocol::PROTOCOL_VERSION,
        forwarded,
    };
    let reply = client.get_commit_position(request).await?.into_inner();
    Ok(reply.position.unwrap().lsn)
}

fn status(in_recovery: bool, lsn: u64) -> pb::NodeStatus {
    pb::NodeStatus {
        in_recovery,
        position: Some(pb::WalPosition { timeline: 1, lsn }),
        replay_lsn: lsn,
        wal_receiver_streaming: in_recovery,
        pending_restart: Vec::new(),
        ..Default::default()
    }
}

fn pos(timeline: u32, lsn: u64) -> WalPosition {
    WalPosition {
        timeline: TimelineId(timeline),
        lsn: Lsn(lsn),
    }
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

fn state(node: &SynodNode) -> ClusterState {
    node.cluster_state().borrow().as_ref().clone()
}

/// pg1 primary, pg2 and pg3 standbys, every member heartbeating.
async fn three_nodes(root: &Path, transition_timeout: Duration) -> BTreeMap<u64, SynodNode> {
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(
            id,
            SynodNode::start(config(id, root, transition_timeout))
                .await
                .unwrap(),
        );
    }
    let member = |id: u64| {
        let addr = nodes[&id].local_addr().to_string();
        Member::new(id, format!("pg{id}"), addr, format!("host=pg{id}"))
    };
    let (m1, m2, m3) = (member(1), member(2), member(3));
    nodes[&1]
        .bootstrap("test".into(), m1, TimelineId(1))
        .await
        .unwrap();
    nodes[&1].add_member(m2).await.unwrap();
    nodes[&1].add_member(m3).await.unwrap();
    // What the primary's controller does once its standbys have caught up.
    let version = state(&nodes[&1]).sync.unwrap().current.version;
    nodes[&1]
        .propose(Command::ConfirmSync { version })
        .await
        .unwrap();
    nodes[&1].set_local_status(Some(status(false, 100)));
    nodes[&2].set_local_status(Some(status(true, 100)));
    nodes[&3].set_local_status(Some(status(true, 90)));
    nodes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn health_endpoints_follow_each_members_role() {
    let root = TempDir::new().unwrap();
    let nodes = three_nodes(root.path(), Duration::from_secs(30)).await;
    let (n1, n2, n3) = (&nodes[&1], &nodes[&2], &nodes[&3]);

    for (path, code) in [
        ("/primary", 200),
        ("/read-write", 200),
        ("/replica", 503),
        ("/read-only", 200),
        ("/sync", 503),
        ("/health", 200),
    ] {
        assert_eq!(get(n1, path).await, code, "pg1 {path}");
    }
    // ANY 1 (pg2, pg3): both standbys are in the quorum.
    for (path, code) in [
        ("/primary", 503),
        ("/replica", 200),
        ("/read-only", 200),
        ("/sync", 200),
        ("/async", 503),
    ] {
        assert_eq!(get(n2, path).await, code, "pg2 {path}");
    }
    // The primary's commit position is 1001: pg2 replayed to 100, pg3 to 90.
    assert_eq!(get(n2, "/replica?lag=1kB").await, 200);
    assert_eq!(get(n2, "/replica?lag=900").await, 503);
    assert_eq!(get(n3, "/replica?lag=911").await, 200);
    assert_eq!(get(n3, "/replica?lag=bogus").await, 400);
    assert_eq!(get(n3, "/no-such-check").await, 404);
    assert_eq!(http(n3, "POST /primary HTTP/1.1\r\n\r\n").await.0, 405);
    let (code, head) = http(n2, "HEAD /replica HTTP/1.1\r\n\r\n").await;
    assert_eq!((code, head.as_str()), (200, ""));

    let (code, body) = http(n2, "GET /status HTTP/1.1\r\n\r\n").await;
    let status: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(code, 200);
    assert_eq!(status["role"], "replica");
    assert_eq!(status["cluster"]["primary"], 1);
    assert_eq!(status["replay_lsn"], "0/64");

    // Prometheus metrics; the leader (pg1) also reports every member's heartbeat, once the
    // standbys' first ones have arrived.
    let deadline = tokio::time::Instant::now() + WAIT;
    let metrics = loop {
        let (code, metrics) = http(n1, "GET /metrics HTTP/1.1\r\n\r\n").await;
        assert_eq!(code, 200);
        if metrics.contains("synod_member_replay_lag_bytes{member=\"pg3\"}")
            || tokio::time::Instant::now() > deadline
        {
            break metrics;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    for line in [
        "synod_role{role=\"primary\"} 1",
        "synod_role{role=\"replica\"} 0",
        "synod_raft_leader 1",
        "synod_cluster_primary_id 1",
        "synod_members{role=\"voter\"} 3",
        "synod_sync_quorum_k 1",
        "synod_pg_flush_lsn_bytes 100",
        "synod_member_replay_lag_bytes{member=\"pg3\"} 10",
        "test_embedder_gauge 1",
    ] {
        assert!(
            metrics.lines().any(|l| l == line),
            "{line} missing from:\n{metrics}"
        );
    }
    let (_, follower) = http(n2, "GET /metrics HTTP/1.1\r\n\r\n").await;
    assert!(follower.contains("synod_role{role=\"replica\"} 1"));
    assert!(
        !follower.contains("synod_member_"),
        "only the leader reports members"
    );

    // No status from the database: it is down.
    n3.set_local_status(None);
    assert_eq!(get(n3, "/health").await, 503);
    assert_eq!(get(n3, "/replica").await, 503);

    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primary_fails_back_to_the_preferred_zone() {
    let root = TempDir::new().unwrap();
    let nodes = three_nodes(root.path(), Duration::from_secs(30)).await;
    // pg1, the primary, runs in dc2; pg3 in dc1 is the better place, pg2 has no zone.
    for (id, zone) in [(1, "dc2"), (3, "dc1")] {
        nodes[&1]
            .propose(Command::SetZone {
                id: NodeId(id),
                zone: zone.into(),
            })
            .await
            .unwrap();
    }
    nodes[&3].set_local_status(Some(status(true, 100)));
    let priority = |failback_after_ms| {
        Command::SetZonePriority(ZonePriority {
            zones: vec!["dc1".into(), "dc2".into()],
            failback_after_ms,
        })
    };

    // Without failback the primary stays.
    nodes[&1].propose(priority(None)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(state(&nodes[&2]).transition.is_none());

    nodes[&1].propose(priority(Some(600))).await.unwrap();
    let started = tokio::time::Instant::now();
    wait_until("failback to pg3", || {
        state(&nodes[&2]).transition.is_some_and(|t| {
            t.kind == TransitionKind::Switchover { target: NodeId(3) } && t.from == NodeId(1)
        })
    })
    .await;
    assert!(
        started.elapsed() >= Duration::from_millis(600),
        "waits the configured time"
    );

    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lost_primary_is_failed_over_and_new_primary_gets_the_lease() {
    let root = TempDir::new().unwrap();
    let nodes = three_nodes(root.path(), Duration::from_secs(30)).await;

    // The primary keeps its lease well past the initial grace, through renewals alone.
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(nodes[&1].lease_valid(), "primary renews its lease");
    assert!(!nodes[&2].lease_valid(), "only the primary holds a lease");

    // Member status from heartbeats is visible from any node.
    let mut admin = AdminServiceClient::connect(format!("http://{}", nodes[&3].local_addr()))
        .await
        .unwrap();
    let reply = admin
        .get_status(pb::GetStatusRequest {})
        .await
        .unwrap()
        .into_inner();
    let seen = reply.members.iter().filter(|m| m.status.is_some()).count();
    assert_eq!(seen, 3, "{reply:?}");

    // Standbys forward to the primary, which answers from its own database.
    assert_eq!(commit_position(&nodes[&3], false).await.unwrap(), 1_001);
    assert_eq!(commit_position(&nodes[&1], false).await.unwrap(), 1_001);
    assert!(
        commit_position(&nodes[&3], true).await.is_err(),
        "no second hop"
    );

    // The primary's database goes away: no more heartbeats.
    nodes[&1].set_local_status(None);
    wait_until("failover to start", || {
        state(&nodes[&2])
            .transition
            .is_some_and(|t| t.term == Term(2) && t.from == NodeId(1))
    })
    .await;
    wait_until("old primary's lease to lapse", || !nodes[&1].lease_valid()).await;
    assert_eq!(
        get(&nodes[&1], "/primary").await,
        503,
        "no primary during the failover"
    );
    let during = commit_position(&nodes[&3], false).await.unwrap_err();
    assert_eq!(during.code(), tonic::Code::Unavailable, "{during:?}");

    // The standbys' controllers report their frozen positions; pg2 is ahead and wins.
    for (id, lsn) in [(2, 100), (3, 90)] {
        let report = Command::ReportFrozen {
            term: Term(2),
            node: NodeId(id),
            position: pos(1, lsn),
        };
        nodes[&id].propose(report).await.unwrap();
    }
    wait_until("election", || {
        state(&nodes[&3]).transition.is_some_and(
            |t| matches!(t.phase, Phase::Promoting { winner, .. } if winner == NodeId(2)),
        )
    })
    .await;

    // pg2's controller promotes it and reports the new timeline.
    let promoted = Command::Promoted {
        term: Term(2),
        node: NodeId(2),
        timeline: TimelineId(2),
        history: vec![TimelineSwitch {
            from: TimelineId(1),
            to: TimelineId(2),
            at: Lsn(100),
        }],
    };
    nodes[&2].propose(promoted).await.unwrap();
    nodes[&2].set_local_status(Some(status(false, 101)));
    wait_until("new epoch", || {
        state(&nodes[&3])
            .epoch
            .is_some_and(|e| e.primary == NodeId(2))
    })
    .await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert!(nodes[&2].lease_valid(), "new primary renews its lease");
    assert_eq!(
        get(&nodes[&2], "/primary").await,
        200,
        "load balancers follow the new primary"
    );
    assert_eq!(get(&nodes[&1], "/primary").await, 503);
    assert_eq!(commit_position(&nodes[&3], false).await.unwrap(), 1_002);
    assert!(
        state(&nodes[&2]).is_diverged(pos(1, 120)),
        "old primary's tail is recognised"
    );

    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn switchover_waits_for_its_target_across_a_leader_change() {
    let root = TempDir::new().unwrap();
    let mut nodes = three_nodes(root.path(), Duration::from_secs(30)).await;
    let term = state(&nodes[&1]).latest_term().next();
    nodes[&1]
        .propose(Command::BeginSwitchover {
            term,
            target: NodeId(2),
        })
        .await
        .unwrap();

    // The old primary, also the Raft leader, restarts as a standby and reports; then its Raft
    // node goes away before the standbys report, so a new leader takes over that has not yet
    // heard a heartbeat from anyone.
    nodes[&1]
        .propose(Command::ReportFrozen {
            term,
            node: NodeId(1),
            position: pos(1, 100),
        })
        .await
        .unwrap();
    nodes.remove(&1).unwrap().shutdown().await.unwrap();
    let mut leader = 0;
    wait_until("a new leader", || {
        leader = [2, 3]
            .into_iter()
            .find(|id| nodes[id].raft_status().role == consensus::RaftRole::Leader)
            .unwrap_or(0);
        leader != 0
    })
    .await;

    // Past the election grace the new leader still waits: the target has not reported.
    tokio::time::sleep(Duration::from_millis(500)).await;
    let t = state(&nodes[&leader]).transition.unwrap();
    assert_eq!(t.phase, Phase::Collecting, "elected from partial reports");

    for (id, lsn) in [(2, 100), (3, 100)] {
        let report = Command::ReportFrozen {
            term,
            node: NodeId(id),
            position: pos(1, lsn),
        };
        nodes[&leader].propose(report).await.unwrap();
    }
    wait_until("the target to win", || {
        state(&nodes[&leader]).transition.is_some_and(
            |t| matches!(t.phase, Phase::Promoting { winner, .. } if winner == NodeId(2)),
        )
    })
    .await;

    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn maintenance_mode_pauses_automatic_failover() {
    let root = TempDir::new().unwrap();
    let nodes = three_nodes(root.path(), Duration::from_secs(30)).await;
    nodes[&2]
        .propose(Command::SetFailoverPaused { paused: true })
        .await
        .unwrap();
    wait_until("the pause to apply", || state(&nodes[&3]).failover_paused).await;

    // The primary's database goes away: well past the failover timeout (1 s), nothing starts.
    nodes[&1].set_local_status(None);
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(
        state(&nodes[&2]).transition.is_none(),
        "no failover while paused"
    );
    assert_eq!(state(&nodes[&2]).epoch.unwrap().primary, NodeId(1));

    // Resumed, the failure detector starts afresh and fails over as usual.
    nodes[&3]
        .propose(Command::SetFailoverPaused { paused: false })
        .await
        .unwrap();
    wait_until("failover after resuming", || {
        state(&nodes[&2])
            .transition
            .is_some_and(|t| t.from == NodeId(1))
    })
    .await;

    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standby_cluster_reads_wait_for_what_its_leader_received() {
    let root = TempDir::new().unwrap();
    let n1 = SynodNode::start(config(1, root.path(), Duration::from_secs(30)))
        .await
        .unwrap();
    let n2 = SynodNode::start(config(2, root.path(), Duration::from_secs(30)))
        .await
        .unwrap();
    let member = |node: &SynodNode, id: u64| {
        Member::new(
            id,
            format!("pg{id}"),
            node.local_addr().to_string(),
            format!("host=pg{id}"),
        )
    };
    let upstream = cluster::Upstream {
        conninfo: "host=upstream".into(),
        slot: None,
    };
    n1.bootstrap_standby("dr".into(), member(&n1, 1), TimelineId(1), upstream)
        .await
        .unwrap();
    n1.add_member(member(&n2, 2)).await.unwrap();
    // The standby leader is in recovery and holds no lease; what it received is the cluster's.
    n1.set_local_status(Some(status(true, 500)));
    n2.set_local_status(Some(status(true, 400)));
    assert_eq!(commit_position(&n1, false).await.unwrap(), 500);
    assert_eq!(
        commit_position(&n2, false).await.unwrap(),
        500,
        "forwarded to the standby leader"
    );
    n1.shutdown().await.unwrap();
    n2.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stuck_promotion_is_superseded_by_a_new_term() {
    let root = TempDir::new().unwrap();
    let nodes = three_nodes(root.path(), Duration::from_millis(800)).await;

    nodes[&1].set_local_status(None);
    wait_until("failover to start", || {
        state(&nodes[&2]).transition.is_some()
    })
    .await;
    for (id, lsn) in [(2, 100), (3, 90)] {
        let report = Command::ReportFrozen {
            term: Term(2),
            node: NodeId(id),
            position: pos(1, lsn),
        };
        nodes[&id].propose(report).await.unwrap();
    }
    wait_until("election", || {
        state(&nodes[&3])
            .transition
            .is_some_and(|t| matches!(t.phase, Phase::Promoting { .. }))
    })
    .await;

    // pg2 never reports its promotion; the leader starts term 3 after the timeout.
    wait_until("term 3", || {
        state(&nodes[&3])
            .transition
            .is_some_and(|t| t.term == Term(3) && t.phase == Phase::Collecting)
    })
    .await;

    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

/// Two data members in relaxed mode: losing the standby degrades replication after the
/// failover timeout, and its return restores it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn relaxed_mode_degrades_without_standbys_and_recovers() {
    let root = TempDir::new().unwrap();
    let n1 = SynodNode::start(config(1, root.path(), Duration::from_secs(30)))
        .await
        .unwrap();
    let n2 = SynodNode::start(config(2, root.path(), Duration::from_secs(30)))
        .await
        .unwrap();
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
    n1.set_local_status(Some(status(false, 100)));
    n2.set_local_status(Some(status(true, 100)));

    // Strict mode never degrades.
    n2.set_local_status(None);
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert!(
        !state(&n1).sync_degraded,
        "strict mode keeps waiting for the standby"
    );

    n1.propose(Command::SetSyncMode {
        mode: cluster::SyncMode::Relaxed,
    })
    .await
    .unwrap();
    wait_until("degraded", || state(&n1).sync_degraded).await;
    assert_eq!(state(&n1).sync.unwrap().current.k, 0);

    n2.set_local_status(Some(status(true, 100)));
    wait_until("restored", || !state(&n1).sync_degraded).await;
    assert_eq!(state(&n1).sync.unwrap().current.k, 1);

    n1.shutdown().await.unwrap();
    n2.shutdown().await.unwrap();
}

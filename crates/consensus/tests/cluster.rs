//! Multi-node tests over real gRPC on localhost.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use cluster::{ClusterState, Command, Member, NodeId, TimelineId};
use consensus::{Error, NodeConfig, SynodNode};
use openraft::SnapshotPolicy;
use openraft::async_runtime::WatchReceiver;
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);

fn member(id: u64, addr: SocketAddr) -> Member {
    Member::new(
        id,
        format!("pg{id}"),
        addr.to_string(),
        format!("host=pg{id}"),
    )
}

async fn start(id: u64, root: &Path, listen: SocketAddr) -> SynodNode {
    let raft = openraft::Config {
        heartbeat_interval: 100,
        election_timeout_min: 500,
        election_timeout_max: 1_000,
        // Snapshot and purge aggressively so later members can only catch up by snapshot.
        snapshot_policy: SnapshotPolicy::LogsSinceLast(5),
        max_in_snapshot_log_to_keep: 0,
        ..NodeConfig::default_raft()
    };
    let data_path = root.join(format!("node{id}")).join("raft.redb");
    let mut config = NodeConfig::new(id, listen, data_path);
    config.raft = raft;
    SynodNode::start(config).await.expect("node starts")
}

async fn wait_for(node: &SynodNode, what: &str, pred: impl Fn(&ClusterState) -> bool) {
    let mut state = node.cluster_state();
    let waited = tokio::time::timeout(WAIT, async {
        loop {
            if pred(&state.borrow_and_update()) {
                return;
            }
            state.changed().await.expect("state channel open");
        }
    })
    .await;
    assert!(
        waited.is_ok(),
        "timed out waiting for {what} on node {}",
        node.id()
    );
}

async fn wait_for_leader(nodes: &BTreeMap<u64, SynodNode>) -> u64 {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let leaders: Vec<Option<u64>> = nodes
            .values()
            .map(|n| n.raft().metrics().borrow_watched().current_leader)
            .collect();
        if let Some(Some(leader)) = leaders.first()
            && nodes.contains_key(leader)
            && leaders.iter().all(|l| l == &Some(*leader))
        {
            return *leader;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "no agreed leader: {leaders:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn weight(state: &ClusterState, id: u64) -> Option<u8> {
    state.members.get(&NodeId(id)).map(|m| m.weight)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_replicates_forwards_and_survives_leader_loss() {
    let root = TempDir::new().unwrap();
    let any_port: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut nodes = BTreeMap::new();

    let n1 = start(1, root.path(), any_port).await;
    n1.bootstrap("test".into(), member(1, n1.local_addr()), TimelineId(1))
        .await
        .unwrap();
    for w in 0..12 {
        n1.propose(Command::SetWeight {
            id: NodeId(1),
            weight: w,
        })
        .await
        .unwrap();
    }
    // The early log is purged, so the members added below must be sent a snapshot.
    let deadline = tokio::time::Instant::now() + WAIT;
    while n1
        .raft()
        .metrics()
        .borrow_watched()
        .purged
        .is_none_or(|p| p.index < 5)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "log was never purged"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    nodes.insert(1, n1);

    // pg2 joins through the leader; pg3 through pg2, which forwards to the leader.
    let n2 = start(2, root.path(), any_port).await;
    nodes[&1]
        .add_member(member(2, n2.local_addr()))
        .await
        .unwrap();
    nodes.insert(2, n2);
    let n3 = start(3, root.path(), any_port).await;
    nodes[&2]
        .add_member(member(3, n3.local_addr()))
        .await
        .unwrap();
    nodes.insert(3, n3);

    for node in nodes.values() {
        wait_for(node, "three members", |s| s.members.len() == 3).await;
        wait_for(node, "snapshot-era weight", |s| weight(s, 1) == Some(11)).await;
    }
    let sync = nodes[&3].cluster_state().borrow().sync.clone().unwrap();
    assert_eq!(sync.current.standbys, [NodeId(2), NodeId(3)].into());
    assert_eq!(sync.current.k, 1);

    // A follower's write is forwarded and applied everywhere.
    nodes[&3]
        .propose(Command::SetWeight {
            id: NodeId(3),
            weight: 77,
        })
        .await
        .unwrap();
    for node in nodes.values() {
        wait_for(node, "weight 77", |s| weight(s, 3) == Some(77)).await;
    }

    // State machine rejections come back as such, from any node.
    let err = nodes[&2]
        .propose(Command::RemoveMember { id: NodeId(1) })
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Rejected(ref m) if m.contains("primary")),
        "{err}"
    );

    // Stop the Raft leader; the other two elect a new one and keep committing.
    let leader = wait_for_leader(&nodes).await;
    let stopped = nodes.remove(&leader).unwrap();
    let stopped_addr = stopped.local_addr();
    stopped.shutdown().await.unwrap();
    let survivor = *nodes.keys().next().unwrap();
    nodes[&survivor]
        .propose(Command::SetWeight {
            id: NodeId(2),
            weight: 88,
        })
        .await
        .unwrap();
    for node in nodes.values() {
        wait_for(node, "weight 88", |s| weight(s, 2) == Some(88)).await;
    }

    // Restart the old leader from its own data at its old address: its state survived the
    // restart, and it catches up with what it missed.
    let restarted = start(leader, root.path(), stopped_addr).await;
    assert_eq!(
        restarted.cluster_state().borrow().members.len(),
        3,
        "state is durable"
    );
    wait_for(&restarted, "weight 88 after restart", |s| {
        weight(s, 2) == Some(88)
    })
    .await;
    nodes.insert(leader, restarted);
    wait_for_leader(&nodes).await;

    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bootstrap_is_refused_twice_and_for_a_foreign_member() {
    let root = TempDir::new().unwrap();
    let node = start(1, root.path(), "127.0.0.1:0".parse().unwrap()).await;
    let addr = node.local_addr();

    let foreign = node
        .bootstrap("test".into(), member(2, addr), TimelineId(1))
        .await;
    assert!(matches!(foreign, Err(Error::Invalid(_))), "{foreign:?}");

    node.bootstrap("test".into(), member(1, addr), TimelineId(1))
        .await
        .unwrap();
    let again = node
        .bootstrap("test".into(), member(1, addr), TimelineId(1))
        .await;
    assert!(matches!(again, Err(Error::Rejected(_))), "{again:?}");

    let state = node.cluster_state().borrow().clone();
    assert_eq!(state.epoch.as_ref().map(|e| e.primary), Some(NodeId(1)));
    node.shutdown().await.unwrap();
}

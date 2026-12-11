//! Rolling upgrades: members restart one by one on a release with a higher feature level,
//! played here by `NodeConfig::software_level`.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use cluster::{ClusterState, Command, Member, NodeId, TimelineId};
use consensus::{Error, NodeConfig, SynodNode};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
const OLD: u32 = cluster::LEVEL;
const NEW: u32 = cluster::LEVEL + 1;

async fn start(id: u64, root: &Path, listen: SocketAddr, level: u32) -> Result<SynodNode, Error> {
    let mut config = NodeConfig::new(id, listen, root.join(format!("node{id}/raft.redb")));
    config.raft.heartbeat_interval = 100;
    config.raft.election_timeout_min = 500;
    config.raft.election_timeout_max = 1_000;
    config.software_level = level;
    SynodNode::start(config).await
}

fn member(id: u64, node: &SynodNode, level: u32) -> Member {
    Member {
        level,
        ..Member::new(
            id,
            format!("pg{id}"),
            node.local_addr().to_string(),
            format!("host=pg{id}"),
        )
    }
}

async fn wait_for(node: &SynodNode, what: &str, pred: impl Fn(&ClusterState) -> bool) {
    let mut state = node.cluster_state();
    let waited = tokio::time::timeout(WAIT, async {
        while !pred(&state.borrow_and_update()) {
            state.changed().await.unwrap();
        }
    })
    .await;
    assert!(waited.is_ok(), "timed out waiting for {what}");
}

/// Restarts `id` from its data directory, at its address, on a release with `level`.
async fn restart(
    nodes: &mut BTreeMap<u64, SynodNode>,
    id: u64,
    root: &Path,
    level: u32,
) -> Result<(), Error> {
    let node = nodes.remove(&id).unwrap();
    let addr = node.local_addr();
    node.shutdown().await.unwrap();
    nodes.insert(id, start(id, root, addr, level).await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cluster_level_rises_after_the_last_member_upgrades_and_never_falls() {
    let root = TempDir::new().unwrap();
    let any: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(id, start(id, root.path(), any, OLD).await.unwrap());
    }
    let first = member(1, &nodes[&1], OLD);
    nodes[&1]
        .bootstrap("upgrade".into(), first, TimelineId(1))
        .await
        .unwrap();
    for id in 2..=3 {
        nodes[&1]
            .add_member(member(id, &nodes[&id], OLD))
            .await
            .unwrap();
    }
    assert_eq!(nodes[&1].cluster_state().borrow().level(), OLD);

    // Upgrade one member at a time: each reports its new level, the cluster's stays.
    for id in [3, 2] {
        restart(&mut nodes, id, root.path(), NEW).await.unwrap();
        wait_for(&nodes[&1], "the new level reported", |s| {
            s.members[&NodeId(id)].level == NEW
        })
        .await;
        assert_eq!(
            nodes[&1].cluster_state().borrow().level(),
            OLD,
            "pg1 is still old"
        );
    }
    // A member still on the old release may rejoin while some are old.
    restart(&mut nodes, 1, root.path(), OLD).await.unwrap();

    // The last one: the leader raises the cluster's level.
    restart(&mut nodes, 1, root.path(), NEW).await.unwrap();
    for node in nodes.values() {
        wait_for(node, "the cluster level raised", |s| s.level() == NEW).await;
    }

    // From now on the old release can neither come back nor join.
    let refused = restart(&mut nodes, 2, root.path(), OLD)
        .await
        .expect_err("refused");
    assert!(
        refused.to_string().contains("supports up to level"),
        "{refused}"
    );
    let addr: SocketAddr = nodes[&1].cluster_state().borrow().members[&NodeId(2)]
        .raft_addr
        .parse()
        .unwrap();
    nodes.insert(2, start(2, root.path(), addr, NEW).await.unwrap());
    let newcomer = start(4, root.path(), any, OLD).await.unwrap();
    let joined = nodes[&1].add_member(member(4, &newcomer, OLD)).await;
    assert!(joined.is_err(), "an old member cannot join: {joined:?}");
    nodes[&1]
        .propose(Command::SetWeight {
            id: NodeId(3),
            weight: 7,
        })
        .await
        .unwrap();

    newcomer.shutdown().await.unwrap();
    for (_, node) in nodes {
        node.shutdown().await.unwrap();
    }
}

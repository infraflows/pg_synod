//! The cluster secret: members prove they know it on every call, strangers are refused, the
//! secret rotates without a restart, and an unprotected port off loopback is refused.

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use cluster::{Command, Member, NodeId, TimelineId};
use consensus::{ClusterSecret, NodeConfig, SynodNode, Transport};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;
use tempfile::TempDir;

const OLD: &str = "old-secret-0123456789";
const NEW: &str = "new-secret-9876543210";

fn secret(text: &str) -> Option<ClusterSecret> {
    Some(ClusterSecret::parse(text).unwrap())
}

fn config(id: u64, root: &Path, listen: &str, transport: Transport) -> NodeConfig {
    let listen: SocketAddr = listen.parse().unwrap();
    let mut config = NodeConfig::new(id, listen, root.join(format!("n{id}/raft.redb")));
    config.raft.heartbeat_interval = 100;
    config.raft.election_timeout_min = 500;
    config.raft.election_timeout_max = 1_000;
    config.transport = transport;
    config
}

async fn start(id: u64, root: &Path, transport: Transport) -> SynodNode {
    SynodNode::start(config(id, root, "127.0.0.1:0", transport))
        .await
        .unwrap()
}

/// GetStatus through a client using `transport`; the gRPC code on failure.
async fn get_status(node: &SynodNode, transport: &Transport) -> Result<usize, tonic::Code> {
    let addr = node.local_addr().to_string();
    let channel = transport
        .endpoint(&addr)
        .unwrap()
        .timeout(Duration::from_secs(5))
        .connect()
        .await
        .unwrap();
    AdminServiceClient::new(transport.authenticated(channel))
        .get_status(pb::GetStatusRequest {})
        .await
        .map(|r| r.into_inner().members.len())
        .map_err(|s| s.code())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_prove_the_secret_and_strangers_are_refused() {
    let root = TempDir::new().unwrap();
    let members = Transport::plaintext().with_secret(secret(OLD));
    let n1 = start(1, root.path(), members.with_secret(secret(OLD))).await;
    let n2 = start(2, root.path(), members.with_secret(secret(OLD))).await;

    // Raft replication, forwarding and membership changes all carry the proof.
    let m1 = Member::new(1, "pg1", n1.local_addr().to_string(), "host=pg1");
    let m2 = Member::new(2, "pg2", n2.local_addr().to_string(), "host=pg2");
    n1.bootstrap("auth".into(), m1, TimelineId(1))
        .await
        .unwrap();
    n1.add_member(m2).await.unwrap();
    n2.propose(Command::SetWeight {
        id: NodeId(2),
        weight: 9,
    })
    .await
    .expect("a write forwarded from pg2 is accepted by the leader");

    assert_eq!(get_status(&n1, &members).await, Ok(2));
    assert_eq!(
        get_status(&n1, &Transport::plaintext()).await,
        Err(tonic::Code::Unauthenticated),
        "no proof"
    );
    let stranger = Transport::plaintext().with_secret(secret(NEW));
    assert_eq!(
        get_status(&n1, &stranger).await,
        Err(tonic::Code::Unauthenticated),
        "another secret"
    );

    // Rotation: accept both, sign with the new one, then drop the old one.
    let both = format!("{NEW}\n{OLD}\n");
    n1.set_cluster_secret(secret(&both));
    n2.set_cluster_secret(secret(&both));
    assert_eq!(get_status(&n1, &members).await, Ok(2), "old still accepted");
    assert_eq!(get_status(&n1, &stranger).await, Ok(2), "new accepted");
    n1.set_cluster_secret(secret(NEW));
    n2.set_cluster_secret(secret(NEW));
    assert_eq!(
        get_status(&n1, &members).await,
        Err(tonic::Code::Unauthenticated),
        "old dropped"
    );
    // The members still reach each other with the new secret.
    n1.propose(Command::SetWeight {
        id: NodeId(2),
        weight: 5,
    })
    .await
    .unwrap();
    n2.propose(Command::SetWeight {
        id: NodeId(1),
        weight: 5,
    })
    .await
    .expect("pg2 forwards with the new secret");

    n1.shutdown().await.unwrap();
    n2.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unprotected_port_off_loopback_needs_an_explicit_opt_in() {
    let root = TempDir::new().unwrap();
    let insecure = config(1, root.path(), "0.0.0.0:0", Transport::plaintext());
    let refused = SynodNode::start(insecure.clone()).await.err().unwrap();
    assert!(refused.to_string().contains("refusing"), "{refused}");

    let protected = config(
        1,
        root.path(),
        "0.0.0.0:0",
        Transport::plaintext().with_secret(secret(OLD)),
    );
    SynodNode::start(protected)
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();

    let mut allowed = insecure;
    allowed.allow_insecure = true;
    SynodNode::start(allowed)
        .await
        .unwrap()
        .shutdown()
        .await
        .unwrap();
}

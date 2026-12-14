//! Mutual TLS between members, and refusal of clients without a cluster certificate.

use std::net::SocketAddr;
use std::time::Duration;

use cluster::{Command, Member, NodeId, TimelineId};
use consensus::{NodeConfig, SynodNode, TlsMaterial, Transport};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
    KeyUsagePurpose,
};
use tempfile::TempDir;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint};

/// A certificate authority that issues member certificates for 127.0.0.1.
struct Ca {
    params: CertificateParams,
    key: KeyPair,
    pem: String,
}

impl Ca {
    fn new(name: &str) -> Ca {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![
            KeyUsagePurpose::KeyCertSign,
            KeyUsagePurpose::DigitalSignature,
        ];
        params.distinguished_name.push(DnType::CommonName, name);
        let key = KeyPair::generate().unwrap();
        let pem = params.self_signed(&key).unwrap().pem();
        Ca { params, key, pem }
    }

    fn issue(&self, name: &str) -> TlsMaterial {
        let mut params =
            CertificateParams::new(vec!["127.0.0.1".to_owned(), "localhost".to_owned()]).unwrap();
        params.distinguished_name.push(DnType::CommonName, name);
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate().unwrap();
        let issuer = Issuer::from_params(&self.params, &self.key);
        let cert = params.signed_by(&key, &issuer).unwrap();
        TlsMaterial {
            ca: self.pem.clone().into(),
            cert: cert.pem().into(),
            key: key.serialize_pem().into(),
        }
    }
}

async fn start(id: u64, root: &std::path::Path, transport: Transport) -> SynodNode {
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut config = NodeConfig::new(id, listen, root.join(format!("n{id}/raft.redb")));
    config.raft.heartbeat_interval = 100;
    config.raft.election_timeout_min = 500;
    config.raft.election_timeout_max = 1_000;
    config.transport = transport;
    SynodNode::start(config).await.unwrap()
}

async fn get_status(endpoint: Result<Endpoint, String>) -> Result<pb::GetStatusResponse, String> {
    let endpoint = endpoint?
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(5));
    let channel = endpoint
        .connect()
        .await
        .map_err(|e| format!("connect: {e:?}"))?;
    AdminServiceClient::new(channel)
        .get_status(pb::GetStatusRequest {})
        .await
        .map(tonic::Response::into_inner)
        .map_err(|e| format!("rpc: {e}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn members_talk_over_mutual_tls_and_refuse_strangers() {
    let root = TempDir::new().unwrap();
    let ca = Ca::new("pg_synod test CA");
    let n1 = start(1, root.path(), Transport::mutual_tls(ca.issue("pg1"))).await;
    let n2 = start(2, root.path(), Transport::mutual_tls(ca.issue("pg2"))).await;

    // Raft replication, forwarding and membership changes all run over TLS.
    let m1 = Member::new(1, "pg1", n1.local_addr().to_string(), "host=pg1");
    let m2 = Member::new(2, "pg2", n2.local_addr().to_string(), "host=pg2");
    n1.bootstrap("tls".into(), m1, TimelineId(1)).await.unwrap();
    n1.add_member(m2).await.unwrap();
    n2.propose(Command::SetWeight {
        id: NodeId(2),
        weight: 9,
    })
    .await
    .unwrap();
    let mut state = n1.cluster_state();
    tokio::time::timeout(Duration::from_secs(10), async {
        while state
            .borrow_and_update()
            .members
            .get(&NodeId(2))
            .is_none_or(|m| m.weight != 9)
        {
            state.changed().await.unwrap();
        }
    })
    .await
    .expect("write forwarded from pg2 is applied on pg1");

    let addr = n1.local_addr().to_string();
    let admin = Transport::mutual_tls(ca.issue("synod"));
    let reply = get_status(admin.endpoint(&addr))
        .await
        .expect("a cluster certificate is accepted");
    assert_eq!(reply.members.len(), 2);

    let plaintext = get_status(Transport::plaintext().endpoint(&addr)).await;
    assert!(plaintext.is_err(), "plaintext is refused");

    let no_client_cert = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&ca.pem));
    let anonymous = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(no_client_cert);
    assert!(
        get_status(anonymous.map_err(|e| e.to_string()))
            .await
            .is_err(),
        "a client needs a certificate"
    );

    let other = Ca::new("someone else's CA");
    let mut stranger = other.issue("stranger");
    stranger.ca = ca.pem.clone().into(); // trusts the cluster, but is not trusted by it
    let refused = get_status(Transport::mutual_tls(stranger).endpoint(&addr)).await;
    assert!(refused.is_err(), "a certificate from another CA is refused");

    n1.shutdown().await.unwrap();
    n2.shutdown().await.unwrap();
}

#[test]
fn tls_needs_all_three_files_or_none() {
    let dir = TempDir::new().unwrap();
    let file = dir.path().join("x.pem");
    std::fs::write(&file, "x").unwrap();
    assert!(!Transport::from_files(None, None, None).unwrap().is_tls());
    assert!(
        Transport::from_files(Some(&file), Some(&file), Some(&file))
            .unwrap()
            .is_tls()
    );
    assert!(Transport::from_files(Some(&file), None, None).is_err());
    let missing = dir.path().join("missing.pem");
    assert!(Transport::from_files(Some(&file), Some(&file), Some(&missing)).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_does_not_wait_for_a_peer_that_went_silent() {
    use tokio::io::AsyncWriteExt;
    let root = TempDir::new().unwrap();
    let node = start(1, root.path(), Transport::plaintext()).await;
    // A peer cut off by a partition: its HTTP/2 connection is open, and it will never see the
    // server's GOAWAY or close the connection.
    let mut silent = tokio::net::TcpStream::connect(node.local_addr())
        .await
        .unwrap();
    silent
        .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    tokio::time::timeout(Duration::from_secs(10), node.shutdown())
        .await
        .expect("shutdown finishes despite the silent connection")
        .unwrap();
    drop(silent);
}

//! The HTTP endpoints over HTTPS, and closed to client addresses outside the allow list.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use consensus::{AllowList, HttpSecurity, HttpTls, NodeConfig, SynodNode};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
use tokio_rustls::rustls::{self, ClientConfig, RootCertStore};

const REQUEST: &[u8] = b"GET /status HTTP/1.1\r\nHost: x\r\n\r\n";

async fn start(root: &std::path::Path, security: HttpSecurity) -> SynodNode {
    let listen: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let mut config = NodeConfig::new(1, listen, root.join("raft.redb"));
    config.http_listen = Some("127.0.0.1:0".parse().unwrap());
    config.http_security = security;
    SynodNode::start(config).await.unwrap()
}

/// Everything the server sends back to one request over plain TCP.
async fn plain_reply(node: &SynodNode) -> String {
    let mut stream = TcpStream::connect(node.http_addr().unwrap()).await.unwrap();
    let _ = stream.write_all(REQUEST).await;
    let mut reply = Vec::new();
    let _ = tokio::time::timeout(Duration::from_secs(5), stream.read_to_end(&mut reply)).await;
    String::from_utf8_lossy(&reply).into_owned()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn endpoints_over_https() {
    let root = TempDir::new().unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()]).unwrap();
    let tls = HttpTls::from_pem(
        cert.cert.pem().as_bytes(),
        cert.signing_key.serialize_pem().as_bytes(),
    )
    .unwrap();
    let node = start(
        root.path(),
        HttpSecurity {
            tls: Some(tls),
            allow: AllowList::default(),
        },
    )
    .await;

    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(cert.cert.der().to_vec()))
        .unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let tcp = TcpStream::connect(node.http_addr().unwrap()).await.unwrap();
    let mut stream = TlsConnector::from(Arc::new(config))
        .connect(ServerName::try_from("127.0.0.1").unwrap(), tcp)
        .await
        .expect("TLS handshake");
    stream.write_all(REQUEST).await.unwrap();
    let mut reply = Vec::new();
    let _ = stream.read_to_end(&mut reply).await;
    let reply = String::from_utf8_lossy(&reply);
    assert!(reply.starts_with("HTTP/1.1 200"), "{reply}");

    assert!(
        !plain_reply(&node).await.starts_with("HTTP/"),
        "plain HTTP gets no answer"
    );
    node.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_allowed_clients_get_an_answer() {
    let root = TempDir::new().unwrap();
    let allowed = start(
        &root.path().join("a"),
        HttpSecurity {
            tls: None,
            allow: AllowList::parse("10.0.0.0/8, 127.0.0.1").unwrap(),
        },
    )
    .await;
    assert!(plain_reply(&allowed).await.starts_with("HTTP/1.1 200"));
    allowed.shutdown().await.unwrap();

    let refused = start(
        &root.path().join("r"),
        HttpSecurity {
            tls: None,
            allow: AllowList::parse("10.0.0.0/8").unwrap(),
        },
    )
    .await;
    assert_eq!(plain_reply(&refused).await, "", "closed without a word");
    refused.shutdown().await.unwrap();
}

#[test]
fn https_needs_a_matching_certificate_and_key() {
    let a = rcgen::generate_simple_self_signed(vec!["a".to_owned()]).unwrap();
    let b = rcgen::generate_simple_self_signed(vec!["b".to_owned()]).unwrap();
    let pem =
        |c: &rcgen::CertifiedKey<rcgen::KeyPair>| (c.cert.pem(), c.signing_key.serialize_pem());
    let ((cert_a, key_a), (_, key_b)) = (pem(&a), pem(&b));
    assert!(HttpTls::from_pem(cert_a.as_bytes(), key_a.as_bytes()).is_ok());
    assert!(HttpTls::from_pem(cert_a.as_bytes(), key_b.as_bytes()).is_err());
    assert!(HttpTls::from_pem(b"", key_a.as_bytes()).is_err());
}

//! HTTP health endpoints for load balancers, named as Patroni's so existing HAProxy setups
//! work unchanged. A check passes with 200 and fails with 503; every answer carries this
//! node's status as JSON.
//!
//! | Path | 200 when |
//! |---|---|
//! | `/primary`, `/master`, `/read-write` | this node is the settled primary, holds its lease and accepts writes |
//! | `/replica`, `/standby` | this node is a streaming standby; with `?lag=<size>` its replay is also within that of the primary's commit position |
//! | `/read-only` | either of the above |
//! | `/sync`, `/synchronous` | a streaming standby in the current sync quorum |
//! | `/async`, `/asynchronous` | a streaming standby outside it |
//! | `/standby-leader` | this node is a standby cluster's settled leader, streaming from its upstream |
//! | `/health` | PostgreSQL is up and reporting; on a witness, Raft knows a leader |
//! | `/`, `/status` | always |
//! | `/metrics` | always: Prometheus metrics, see the `metrics` module |
//!
//! The server is deliberately minimal: one request per connection, GET and HEAD only.
//!
//! The endpoints show the topology (members, roles, replication lag) to whoever can reach
//! them. [`HttpSecurity`] can serve them over HTTPS and limit them to some client addresses;
//! a connection from any other address is closed before anything is read or sent.

use std::fmt;
use std::net::IpAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use cluster::{ClusterState, Lsn, Member, NodeId, Role};
use openraft::async_runtime::WatchReceiver;
use protocol::synod::v1 as pb;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{self, ServerConfig};

use crate::node::Inner;

/// How long a client may take to send its request.
const READ_TIMEOUT: Duration = Duration::from_secs(2);
/// Requests are a request line and a few headers.
const MAX_REQUEST: usize = 8 * 1024;
/// How long a `?lag=` check waits for the primary's commit position.
const LAG_TIMEOUT: Duration = Duration::from_secs(1);

/// HTTPS and client address restrictions for the health endpoints.
#[derive(Debug, Clone, Default)]
pub struct HttpSecurity {
    /// Serve HTTPS with this certificate; plain HTTP when `None`.
    pub tls: Option<HttpTls>,
    /// Client addresses that may connect.
    pub allow: AllowList,
}

/// A server certificate and key for HTTPS. Clients are not asked for certificates: load
/// balancers and monitoring check health, they do not need to prove who they are.
#[derive(Clone)]
pub struct HttpTls(TlsAcceptor);

impl fmt::Debug for HttpTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print key material.
        f.write_str("HttpTls")
    }
}

impl HttpTls {
    /// From a PEM certificate chain and its PEM private key.
    pub fn from_pem(cert: &[u8], key: &[u8]) -> Result<Self, String> {
        let chain = CertificateDer::pem_slice_iter(cert)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("reading the certificate: {e}"))?;
        if chain.is_empty() {
            return Err("the certificate file holds no certificate".into());
        }
        let key =
            PrivateKeyDer::from_pem_slice(key).map_err(|e| format!("reading the key: {e}"))?;
        // The same ring provider tonic's tls-ring uses between members. rustls deprecates it
        // for lacking post-quantum key exchange, which needs aws-lc-rs for the whole build.
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|e| format!("the certificate and key do not fit: {e}"))?;
        Ok(HttpTls(TlsAcceptor::from(Arc::new(config))))
    }

    pub fn from_files(cert: &Path, key: &Path) -> Result<Self, String> {
        let read = |path: &Path| {
            std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))
        };
        Self::from_pem(&read(cert)?, &read(key)?)
    }
}

/// Client addresses allowed to connect: IP addresses and CIDR blocks. Empty allows everyone.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AllowList(Vec<(IpAddr, u8)>);

impl AllowList {
    /// Entries separated by commas or whitespace, e.g. `10.0.0.0/8, 192.168.1.5, ::1`.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut entries = Vec::new();
        for entry in text.split(|c: char| c == ',' || c.is_whitespace()) {
            if entry.is_empty() {
                continue;
            }
            let bad = || format!("{entry:?} is not an IP address or CIDR block");
            let (addr, bits) = match entry.split_once('/') {
                Some((addr, bits)) => (addr, Some(bits.parse::<u8>().map_err(|_| bad())?)),
                None => (entry, None),
            };
            let addr: IpAddr = addr.parse().map_err(|_| bad())?;
            let max = if addr.is_ipv4() { 32 } else { 128 };
            let bits = bits.unwrap_or(max);
            if bits > max {
                return Err(bad());
            }
            entries.push((addr, bits));
        }
        Ok(AllowList(entries))
    }

    pub fn allows(&self, client: IpAddr) -> bool {
        // An IPv4 client on a dual-stack socket shows up as ::ffff:a.b.c.d.
        let client = client.to_canonical();
        self.0.is_empty()
            || self.0.iter().any(|(net, bits)| match (net, client) {
                (IpAddr::V4(net), IpAddr::V4(client)) => {
                    let mask = u32::MAX.checked_shl(32 - u32::from(*bits)).unwrap_or(0);
                    u32::from(*net) & mask == u32::from(client) & mask
                }
                (IpAddr::V6(net), IpAddr::V6(client)) => {
                    let mask = u128::MAX.checked_shl(128 - u32::from(*bits)).unwrap_or(0);
                    u128::from(*net) & mask == u128::from(client) & mask
                }
                _ => false,
            })
    }
}

pub(crate) async fn serve(inner: Arc<Inner>, listener: TcpListener, security: HttpSecurity) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                if !security.allow.allows(peer.ip()) {
                    continue;
                }
                let inner = inner.clone();
                let tls = security.tls.clone();
                tokio::spawn(async move {
                    let _ = match tls {
                        None => handle(&inner, stream).await,
                        Some(HttpTls(acceptor)) => {
                            match tokio::time::timeout(READ_TIMEOUT, acceptor.accept(stream)).await
                            {
                                Ok(Ok(stream)) => handle(&inner, stream).await,
                                _ => Ok(()),
                            }
                        }
                    };
                });
            }
            // Out of file descriptors and the like: back off instead of spinning.
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
}

async fn handle<S: AsyncRead + AsyncWrite + Unpin>(
    inner: &Inner,
    mut stream: S,
) -> std::io::Result<()> {
    let Ok(Ok(request)) = tokio::time::timeout(READ_TIMEOUT, read_request(&mut stream)).await
    else {
        return Ok(());
    };
    let (reply, head) = match parse_request(&request) {
        Some(("GET", path, query)) => (answer(inner, path, query).await, false),
        Some(("HEAD", path, query)) => (answer(inner, path, query).await, true),
        Some(_) => (Reply::error(405, "only GET and HEAD are supported"), false),
        None => (Reply::error(400, "malformed request"), false),
    };
    stream.write_all(&reply.render(head)).await?;
    stream.shutdown().await
}

async fn read_request<S: AsyncRead + Unpin>(stream: &mut S) -> std::io::Result<String> {
    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 1024];
    while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut chunk).await?;
        if n == 0 || buf.len() + n > MAX_REQUEST {
            return Err(std::io::ErrorKind::InvalidData.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Ok(String::from_utf8_lossy(&buf).into_owned())
}

/// (method, path, query) from the request line.
fn parse_request(request: &str) -> Option<(&str, &str, &str)> {
    let mut parts = request.lines().next()?.split_whitespace();
    let (method, target, version) = (parts.next()?, parts.next()?, parts.next()?);
    if !version.starts_with("HTTP/") || !target.starts_with('/') {
        return None;
    }
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    Some((method, path, query))
}

fn query_param<'a>(query: &'a str, name: &str) -> Option<&'a str> {
    query
        .split('&')
        .filter_map(|pair| pair.split_once('='))
        .find_map(|(key, value)| (key == name).then_some(value))
}

/// A size in bytes, optionally with a unit: `16777216`, `16MB`, `512kB`.
fn parse_size(text: &str) -> Option<u64> {
    let text = text.trim();
    let digits = text
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(text.len());
    let (number, unit) = text.split_at(digits);
    let multiplier: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "kb" => 1 << 10,
        "mb" => 1 << 20,
        "gb" => 1 << 30,
        _ => return None,
    };
    number.parse::<u64>().ok()?.checked_mul(multiplier)
}

async fn answer(inner: &Inner, path: &str, query: &str) -> Reply {
    let view = View::of(inner);
    if path == "/metrics" {
        return Reply {
            code: 200,
            content_type: crate::metrics::CONTENT_TYPE,
            body: crate::metrics::render(inner, &view),
        };
    }
    let max_lag = match query_param(query, "lag") {
        None => None,
        Some(text) => match parse_size(text) {
            Some(bytes) => Some(bytes),
            None => return Reply::error(400, "lag must be a size such as 16MB"),
        },
    };
    // Replay lag behind the primary's commit position; only fetched when asked for.
    let lag = match (max_lag, &view.local) {
        (Some(_), Some(local)) if view.is_replica() => {
            let position = tokio::time::timeout(LAG_TIMEOUT, inner.commit_position(false)).await;
            match position {
                Ok(Ok(position)) => Some(position.lsn.saturating_sub(local.replay_lsn)),
                _ => None,
            }
        }
        _ => None,
    };
    let replica_within_lag = view.is_replica()
        && match max_lag {
            None => true,
            Some(max) => lag.is_some_and(|lag| lag <= max),
        };
    let passes = match path.trim_end_matches('/') {
        "" | "/status" => true,
        "/primary" | "/master" | "/read-write" => view.is_primary(),
        "/replica" | "/standby" => replica_within_lag,
        "/read-only" => view.is_primary() || replica_within_lag,
        "/sync" | "/synchronous" => replica_within_lag && view.in_sync_quorum(),
        "/async" | "/asynchronous" => replica_within_lag && !view.in_sync_quorum(),
        "/standby-leader" | "/standby_leader" => view.is_standby_leader(),
        "/health" => view.is_healthy(),
        _ => return Reply::error(404, "no such endpoint"),
    };
    Reply::json(if passes { 200 } else { 503 }, &view.to_json(lag))
}

/// What the checks look at, taken at once from the node.
pub(crate) struct View {
    me: NodeId,
    pub(crate) state: Arc<ClusterState>,
    /// This node's PostgreSQL status, if the embedder reported one recently.
    pub(crate) local: Option<pb::NodeStatus>,
    pub(crate) lease_valid: bool,
    raft_leader: Option<u64>,
}

impl View {
    fn of(inner: &Inner) -> View {
        View {
            me: NodeId(inner.id),
            state: inner.state.borrow().clone(),
            local: inner.fresh_local_status(),
            lease_valid: inner.lease_valid(),
            raft_leader: inner.raft.metrics().borrow_watched().current_leader,
        }
    }

    pub(crate) fn member(&self) -> Option<&Member> {
        self.state.members.get(&self.me)
    }

    fn is_primary(&self) -> bool {
        self.local.as_ref().is_some_and(|s| !s.in_recovery)
            && self.lease_valid
            && self.state.transition.is_none()
            && self
                .state
                .epoch
                .as_ref()
                .is_some_and(|e| e.primary == self.me)
    }

    fn is_standby_leader(&self) -> bool {
        self.state.upstream.is_some()
            && self.state.transition.is_none()
            && self
                .state
                .epoch
                .as_ref()
                .is_some_and(|e| e.primary == self.me)
            && self
                .local
                .as_ref()
                .is_some_and(|s| s.in_recovery && s.wal_receiver_streaming)
    }

    fn is_replica(&self) -> bool {
        self.member().is_some_and(|m| m.role.has_data())
            && self
                .local
                .as_ref()
                .is_some_and(|s| s.in_recovery && s.wal_receiver_streaming)
    }

    fn in_sync_quorum(&self) -> bool {
        self.state
            .sync
            .as_ref()
            .is_some_and(|s| s.current.k > 0 && s.current.standbys.contains(&self.me))
    }

    fn is_witness(&self) -> bool {
        self.member().is_some_and(|m| m.role == Role::Witness)
    }

    fn is_healthy(&self) -> bool {
        if self.is_witness() {
            self.raft_leader.is_some()
        } else {
            self.local.is_some()
        }
    }

    pub(crate) fn role(&self) -> &'static str {
        if self.is_witness() {
            "witness"
        } else if self.is_primary() {
            "primary"
        } else if self.is_replica() {
            "replica"
        } else {
            match &self.local {
                None => "down",
                Some(s) if s.in_recovery => "standby",
                // Writable without being the settled primary: about to be fenced or promoted.
                Some(_) => "read-write",
            }
        }
    }

    fn to_json(&self, lag: Option<u64>) -> Value {
        let lsn = |v: u64| Lsn(v).to_string();
        let epoch = self.state.epoch.as_ref();
        json!({
            "node_id": self.me.0,
            "name": self.member().map(|m| m.name.clone()),
            "role": self.role(),
            "in_recovery": self.local.as_ref().map(|s| s.in_recovery),
            "streaming": self.local.as_ref().map(|s| s.wal_receiver_streaming),
            "timeline": self.local.as_ref().and_then(|s| s.position).map(|p| p.timeline),
            "flush_lsn": self.local.as_ref().and_then(|s| s.position).map(|p| lsn(p.lsn)),
            "replay_lsn": self.local.as_ref().map(|s| lsn(s.replay_lsn)),
            "replay_lag": lag,
            "lease_valid": self.lease_valid,
            "sync_standby": self.in_sync_quorum(),
            "cluster": {
                "id": self.state.cluster_id,
                "primary": epoch.map(|e| e.primary.0),
                "term": epoch.map(|e| e.term.0),
                "timeline": epoch.map(|e| e.timeline.0),
                "transition": self.state.transition.is_some(),
                "raft_leader": self.raft_leader,
                "failover_paused": self.state.failover_paused,
                "standby_cluster": self.state.upstream.is_some(),
            },
        })
    }
}

struct Reply {
    code: u16,
    content_type: &'static str,
    body: String,
}

impl Reply {
    fn json(code: u16, body: &Value) -> Reply {
        Reply {
            code,
            content_type: "application/json",
            body: format!("{body}\n"),
        }
    }

    fn error(code: u16, message: &str) -> Reply {
        Reply::json(code, &json!({ "error": message }))
    }

    fn render(&self, head: bool) -> Vec<u8> {
        let reason = match self.code {
            200 => "OK",
            400 => "Bad Request",
            404 => "Not Found",
            405 => "Method Not Allowed",
            _ => "Service Unavailable",
        };
        let mut out = format!(
            "HTTP/1.1 {} {reason}\r\nContent-Type: {}\r\nContent-Length: {}\r\n\
             Cache-Control: no-store\r\nConnection: close\r\n\r\n",
            self.code,
            self.content_type,
            self.body.len()
        );
        if !head {
            out.push_str(&self.body);
        }
        out.into_bytes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allow_list_matches_addresses_and_blocks() {
        let ip = |s: &str| s.parse::<IpAddr>().unwrap();
        assert!(
            AllowList::default().allows(ip("203.0.113.9")),
            "empty allows all"
        );
        let list = AllowList::parse("10.1.0.0/16, 192.168.1.5 2001:db8::/32,::1").unwrap();
        for ok in [
            "10.1.255.3",
            "192.168.1.5",
            "2001:db8::7",
            "::1",
            "::ffff:10.1.2.3",
        ] {
            assert!(list.allows(ip(ok)), "{ok}");
        }
        for no in ["10.2.0.1", "192.168.1.6", "2001:db9::1", "127.0.0.1"] {
            assert!(!list.allows(ip(no)), "{no}");
        }
        assert!(AllowList::parse("0.0.0.0/0").unwrap().allows(ip("8.8.8.8")));
        for bad in ["10.0.0.0/33", "10.0.0.x", "::/129", "1.2.3.4/"] {
            assert!(AllowList::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn parses_request_lines() {
        let request = "GET /replica?lag=16MB HTTP/1.1\r\nHost: x\r\n\r\n";
        assert_eq!(
            parse_request(request),
            Some(("GET", "/replica", "lag=16MB"))
        );
        assert_eq!(
            parse_request("HEAD / HTTP/1.0\r\n\r\n"),
            Some(("HEAD", "/", ""))
        );
        assert_eq!(parse_request("GET /x\r\n\r\n"), None, "no version");
        assert_eq!(parse_request("GET x HTTP/1.1\r\n\r\n"), None, "not a path");
    }

    #[test]
    fn parses_sizes_and_query_parameters() {
        assert_eq!(parse_size("1024"), Some(1024));
        assert_eq!(parse_size("16MB"), Some(16 << 20));
        assert_eq!(parse_size("512kB"), Some(512 << 10));
        assert_eq!(parse_size("1 gb"), Some(1 << 30));
        assert_eq!(parse_size("MB"), None);
        assert_eq!(parse_size("5TB"), None);
        assert_eq!(query_param("a=1&lag=2MB", "lag"), Some("2MB"));
        assert_eq!(query_param("a=1", "lag"), None);
    }

    #[test]
    fn head_replies_have_no_body() {
        let reply = Reply::error(404, "no such endpoint");
        let get = String::from_utf8(reply.render(false)).unwrap();
        let head = String::from_utf8(reply.render(true)).unwrap();
        assert!(get.starts_with("HTTP/1.1 404 Not Found\r\n"));
        assert!(get.ends_with("{\"error\":\"no such endpoint\"}\n"));
        assert!(head.ends_with("\r\n\r\n"));
        assert!(head.contains("Content-Length: 29\r\n"), "{head}");
    }
}

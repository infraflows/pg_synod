//! Transport security for every gRPC connection pg_synod makes.
//!
//! With TLS on, every server requires a client certificate signed by the cluster CA, and
//! every client verifies the server's certificate against the same CA and the host name or
//! IP address it dialled. A certificate therefore needs a subject alternative name for each
//! address other members use to reach that node.
//!
//! With a cluster secret, every call carries a proof that the caller knows the secret: an
//! HMAC-SHA256 of the current time, accepted within [`MAX_CLOCK_SKEW`]. The secret itself
//! never crosses the network, but without TLS a captured call can be replayed within that
//! window and its content is readable, so the secret complements TLS rather than replacing it.

use std::fmt;
use std::path::Path;
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ring::hmac;
use tonic::metadata::MetadataValue;
use tonic::service::Interceptor;
use tonic::service::interceptor::InterceptedService;
use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, ServerTlsConfig};
use tonic::{Request, Status};

/// A channel to another member: every call on it carries the cluster secret's proof when one
/// is configured.
pub type Channel = InterceptedService<tonic::transport::Channel, Authenticator>;

/// How far the caller's clock may be from the callee's.
pub const MAX_CLOCK_SKEW: Duration = Duration::from_secs(120);

/// Metadata key of the proof.
const AUTH_HEADER: &str = "synod-auth";
/// Prefix of the proof's value, and its version.
const AUTH_VERSION: &str = "v1";
/// Domain separation for the MAC input.
const MAC_CONTEXT: &[u8] = b"pg_synod cluster auth v1\0";
/// Shortest secret accepted, in bytes.
const MIN_SECRET_LEN: usize = 16;

/// PEM-encoded material for mutual TLS.
#[derive(Clone)]
pub struct TlsMaterial {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

/// The cluster secret: one or more keys. Calls are signed with the first and accepted with
/// any, so a secret can be rotated without downtime: add the new key as a second line on
/// every member, move it to the first line everywhere, then drop the old one.
#[derive(Clone)]
pub struct ClusterSecret {
    keys: Vec<hmac::Key>,
}

impl fmt::Debug for ClusterSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print key material.
        write!(f, "ClusterSecret({} keys)", self.keys.len())
    }
}

impl ClusterSecret {
    /// Keys from text: one per line; blank lines and lines starting with `#` are skipped, and
    /// surrounding whitespace is ignored.
    pub fn parse(text: &str) -> Result<Self, String> {
        let mut keys = Vec::new();
        for line in text.lines().map(str::trim) {
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if line.len() < MIN_SECRET_LEN {
                return Err(format!(
                    "a cluster secret must be at least {MIN_SECRET_LEN} bytes long"
                ));
            }
            keys.push(hmac::Key::new(hmac::HMAC_SHA256, line.as_bytes()));
        }
        if keys.is_empty() {
            return Err("the cluster secret file holds no secret".into());
        }
        Ok(ClusterSecret { keys })
    }

    /// Reads the secret file. It must not be writable by its group or accessible to others,
    /// as PostgreSQL requires of its own key files.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let bad = |e: String| format!("{}: {e}", path.display());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(path)
                .map_err(|e| bad(e.to_string()))?
                .permissions()
                .mode();
            if mode & 0o037 != 0 {
                return Err(bad(format!(
                    "permissions {:o} are too open; allow at most u=rw,g=r (0640)",
                    mode & 0o777
                )));
            }
        }
        let text = std::fs::read_to_string(path).map_err(|e| bad(e.to_string()))?;
        Self::parse(&text).map_err(bad)
    }

    /// The proof for a call made at `unix_ms`.
    fn proof(&self, unix_ms: u64) -> String {
        let tag = hmac::sign(&self.keys[0], &mac_input(unix_ms));
        format!("{AUTH_VERSION}.{unix_ms}.{}", hex(tag.as_ref()))
    }

    /// Checks a proof received at `now_ms`.
    fn verify(&self, proof: &str, now_ms: u64) -> Result<(), &'static str> {
        let mut parts = proof.split('.');
        let (Some(AUTH_VERSION), Some(at), Some(tag), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err("malformed proof");
        };
        let at: u64 = at.parse().map_err(|_| "malformed proof")?;
        let tag = unhex(tag).ok_or("malformed proof")?;
        let input = mac_input(at);
        if !self
            .keys
            .iter()
            .any(|key| hmac::verify(key, &input, &tag).is_ok())
        {
            return Err("the cluster secret does not match");
        }
        let skew = u128::from(now_ms.abs_diff(at));
        if skew > MAX_CLOCK_SKEW.as_millis() {
            return Err("the caller's clock is too far from this member's");
        }
        Ok(())
    }
}

fn mac_input(unix_ms: u64) -> Vec<u8> {
    let mut input = MAC_CONTEXT.to_vec();
    input.extend_from_slice(unix_ms.to_string().as_bytes());
    input
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok())
        .collect()
}

fn unix_ms() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// The secret shared by a transport and every channel and server made from it, so that a
/// reload reaches them all.
type SharedSecret = Arc<RwLock<Option<Arc<ClusterSecret>>>>;

fn current(secret: &SharedSecret) -> Option<Arc<ClusterSecret>> {
    secret.read().expect("cluster secret lock").clone()
}

/// Adds the proof to every outgoing call.
#[derive(Clone)]
pub struct Authenticator(SharedSecret);

impl Interceptor for Authenticator {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(secret) = current(&self.0) {
            let value = MetadataValue::try_from(secret.proof(unix_ms()))
                .map_err(|e| Status::internal(e.to_string()))?;
            request.metadata_mut().insert(AUTH_HEADER, value);
        }
        Ok(request)
    }
}

/// Rejects incoming calls without a valid proof while a secret is configured.
#[derive(Clone)]
pub(crate) struct Verifier(SharedSecret);

impl Interceptor for Verifier {
    fn call(&mut self, request: Request<()>) -> Result<Request<()>, Status> {
        let Some(secret) = current(&self.0) else {
            return Ok(request);
        };
        let proof = request
            .metadata()
            .get(AUTH_HEADER)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("the call carries no cluster secret proof"))?;
        secret
            .verify(proof, unix_ms())
            .map_err(|e| Status::unauthenticated(format!("cluster authentication failed: {e}")))?;
        Ok(request)
    }
}

/// How to connect to and serve other members: plaintext or mutual TLS, with or without a
/// cluster secret.
#[derive(Clone, Default)]
pub struct Transport {
    tls: Option<Arc<TlsMaterial>>,
    secret: SharedSecret,
}

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print key material.
        let tls = if self.tls.is_some() {
            "mutual TLS"
        } else {
            "plaintext"
        };
        let secret = if self.has_secret() {
            ", cluster secret"
        } else {
            ""
        };
        write!(f, "Transport({tls}{secret})")
    }
}

impl Transport {
    pub fn plaintext() -> Self {
        Transport::default()
    }

    pub fn mutual_tls(material: TlsMaterial) -> Self {
        Transport {
            tls: Some(Arc::new(material)),
            secret: SharedSecret::default(),
        }
    }

    /// Reads the CA certificate, this node's certificate and its key. All three or none must
    /// be given: none means plaintext.
    pub fn from_files(
        ca: Option<&Path>,
        cert: Option<&Path>,
        key: Option<&Path>,
    ) -> Result<Self, String> {
        let read = |path: &Path| {
            std::fs::read(path).map_err(|e| format!("cannot read {}: {e}", path.display()))
        };
        match (ca, cert, key) {
            (None, None, None) => Ok(Transport::plaintext()),
            (Some(ca), Some(cert), Some(key)) => Ok(Transport::mutual_tls(TlsMaterial {
                ca: read(ca)?,
                cert: read(cert)?,
                key: read(key)?,
            })),
            _ => Err(
                "TLS needs the CA file, the certificate file and the key file, or none of them"
                    .into(),
            ),
        }
    }

    /// The same transport with its own copy of `secret`, not shared with `self`.
    pub fn with_secret(&self, secret: Option<ClusterSecret>) -> Self {
        Transport {
            tls: self.tls.clone(),
            secret: Arc::new(RwLock::new(secret.map(Arc::new))),
        }
    }

    /// Replaces the secret of this transport and of every channel and server made from it,
    /// e.g. when the secret file is reloaded.
    pub fn set_secret(&self, secret: Option<ClusterSecret>) {
        *self.secret.write().expect("cluster secret lock") = secret.map(Arc::new);
    }

    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }

    pub fn has_secret(&self) -> bool {
        current(&self.secret).is_some()
    }

    /// An endpoint for the member at `addr` (host:port). Wrap the channel it makes with
    /// [`Transport::authenticated`].
    pub fn endpoint(&self, addr: &str) -> Result<Endpoint, String> {
        let bad = |e: tonic::transport::Error| format!("bad address {addr:?}: {e}");
        match &self.tls {
            None => Endpoint::from_shared(format!("http://{addr}")).map_err(bad),
            Some(tls) => {
                let config = ClientTlsConfig::new()
                    .ca_certificate(Certificate::from_pem(&tls.ca))
                    .identity(Identity::from_pem(&tls.cert, &tls.key));
                Endpoint::from_shared(format!("https://{addr}"))
                    .map_err(bad)?
                    .tls_config(config)
                    .map_err(|e| format!("TLS configuration: {e}"))
            }
        }
    }

    /// `channel` with the cluster secret's proof added to every call.
    pub fn authenticated(&self, channel: tonic::transport::Channel) -> Channel {
        InterceptedService::new(channel, Authenticator(self.secret.clone()))
    }

    /// Server-side TLS that requires a client certificate signed by the cluster CA.
    pub(crate) fn server_tls(&self) -> Option<ServerTlsConfig> {
        self.tls.as_ref().map(|tls| {
            ServerTlsConfig::new()
                .identity(Identity::from_pem(&tls.cert, &tls.key))
                .client_ca_root(Certificate::from_pem(&tls.ca))
        })
    }

    /// Server-side check of the cluster secret.
    pub(crate) fn verifier(&self) -> Verifier {
        Verifier(self.secret.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEY: &str = "0123456789abcdef-old";
    const NEW: &str = "fedcba9876543210-new";

    #[test]
    fn proof_round_trip_and_rejections() {
        let secret = ClusterSecret::parse(KEY).unwrap();
        let proof = secret.proof(1_000_000);
        assert!(proof.starts_with("v1.1000000."));
        assert_eq!(secret.verify(&proof, 1_000_000), Ok(()));
        assert_eq!(secret.verify(&proof, 1_000_000 + 120_000), Ok(()));
        assert!(secret.verify(&proof, 1_000_000 + 120_001).is_err(), "stale");
        assert!(
            secret.verify(&proof, 1_000_000 - 120_001).is_err(),
            "future"
        );

        let other = ClusterSecret::parse(NEW).unwrap();
        assert_eq!(
            other.verify(&proof, 1_000_000),
            Err("the cluster secret does not match")
        );
        // Moving the timestamp breaks the MAC.
        let forged = proof.replacen("1000000", "1000001", 1);
        assert!(secret.verify(&forged, 1_000_001).is_err());
        for bad in [
            "",
            "v1",
            "v1.x.00",
            "v2.1000000.00",
            "v1.1000000.0g",
            "a.b.c.d",
        ] {
            assert_eq!(
                secret.verify(bad, 1_000_000),
                Err("malformed proof"),
                "{bad}"
            );
        }
    }

    #[test]
    fn rotation_signs_with_the_first_key_and_accepts_any() {
        let old = ClusterSecret::parse(KEY).unwrap();
        let both = ClusterSecret::parse(&format!("# rotating\n{NEW}\n\n  {KEY}  \n")).unwrap();
        assert_eq!(both.verify(&old.proof(5), 5), Ok(()));
        assert_eq!(
            old.verify(&both.proof(5), 5),
            Err("the cluster secret does not match")
        );
        assert_eq!(both.verify(&both.proof(5), 5), Ok(()));
    }

    #[test]
    fn parse_rejects_short_and_empty_secrets() {
        assert!(ClusterSecret::parse("short").is_err());
        assert!(ClusterSecret::parse("# only a comment\n\n").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn secret_file_must_not_be_open_to_others() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::TempDir::new().unwrap();
        let path = dir.path().join("secret");
        std::fs::write(&path, format!("{KEY}\n")).unwrap();
        for (mode, ok) in [(0o600, true), (0o640, true), (0o644, false), (0o660, false)] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(ClusterSecret::from_file(&path).is_ok(), ok, "{mode:o}");
        }
    }
}

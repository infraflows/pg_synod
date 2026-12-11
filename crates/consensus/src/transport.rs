//! Transport security for every gRPC connection pg_synod makes.
//!
//! With TLS on, every server requires a client certificate signed by the cluster CA, and
//! every client verifies the server's certificate against the same CA and the host name or
//! IP address it dialled. A certificate therefore needs a subject alternative name for each
//! address other members use to reach that node.

use std::fmt;
use std::path::Path;
use std::sync::Arc;

use tonic::transport::{Certificate, ClientTlsConfig, Endpoint, Identity, ServerTlsConfig};

/// PEM-encoded material for mutual TLS.
#[derive(Clone)]
pub struct TlsMaterial {
    pub ca: Vec<u8>,
    pub cert: Vec<u8>,
    pub key: Vec<u8>,
}

/// How to connect to and serve other members: plaintext, or mutual TLS.
#[derive(Clone, Default)]
pub struct Transport {
    tls: Option<Arc<TlsMaterial>>,
}

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print key material.
        f.write_str(if self.tls.is_some() {
            "Transport(mutual TLS)"
        } else {
            "Transport(plaintext)"
        })
    }
}

impl Transport {
    pub fn plaintext() -> Self {
        Transport::default()
    }

    pub fn mutual_tls(material: TlsMaterial) -> Self {
        Transport {
            tls: Some(Arc::new(material)),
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

    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }

    /// An endpoint for the member at `addr` (host:port).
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

    /// Server-side TLS that requires a client certificate signed by the cluster CA.
    pub(crate) fn server_tls(&self) -> Option<ServerTlsConfig> {
        self.tls.as_ref().map(|tls| {
            ServerTlsConfig::new()
                .identity(Identity::from_pem(&tls.cert, &tls.key))
                .client_ca_root(Certificate::from_pem(&tls.ca))
        })
    }
}

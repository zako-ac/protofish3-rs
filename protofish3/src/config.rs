use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use protofish3_proto::ProtofishConfig;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use crate::error::{Error, Result};

pub const ALPN: &[u8] = b"protofish3";
pub const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

pub struct ServerConfig {
    pub bind_address: SocketAddr,
    pub cert_chain: Vec<CertificateDer<'static>>,
    pub private_key: PrivateKeyDer<'static>,
    pub protofish: ProtofishConfig,
    pub handshake_timeout: Duration,
}

impl ServerConfig {
    pub fn new(
        bind_address: SocketAddr,
        cert_chain: Vec<CertificateDer<'static>>,
        private_key: PrivateKeyDer<'static>,
    ) -> Self {
        Self {
            bind_address,
            cert_chain,
            private_key,
            protofish: ProtofishConfig::default(),
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
        }
    }
}

#[derive(Clone)]
pub struct ClientConfig {
    pub bind_address: SocketAddr,
    pub root_certificates: Vec<CertificateDer<'static>>,
    pub protofish: ProtofishConfig,
    pub handshake_timeout: Duration,
    /// Test-only escape hatch that skips server certificate verification.
    pub dangerously_skip_verification: bool,
}

impl ClientConfig {
    pub fn new(bind_address: SocketAddr) -> Self {
        Self {
            bind_address,
            root_certificates: Vec::new(),
            protofish: ProtofishConfig::default(),
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            dangerously_skip_verification: false,
        }
    }
}

pub(crate) fn build_quinn_server(config: &ServerConfig) -> Result<quinn::Endpoint> {
    let mut crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(config.cert_chain.clone(), config.private_key.clone_key())
        .map_err(|e| Error::Tls(e.to_string()))?;
    crypto.alpn_protocols = vec![ALPN.to_vec()];

    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(crypto)
            .map_err(|e| Error::Tls(e.to_string()))?,
    ));
    server_config.transport_config(Arc::new(build_transport(&config.protofish)));

    quinn::Endpoint::server(server_config, config.bind_address)
        .map_err(|e| Error::Endpoint(format!("server bind: {e}")))
}

pub(crate) fn build_quinn_client(config: &ClientConfig) -> Result<quinn::Endpoint> {
    let crypto = if config.dangerously_skip_verification {
        let mut crypto = rustls::ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(SkipServerVerification::new()))
            .with_no_client_auth();
        crypto.alpn_protocols = vec![ALPN.to_vec()];
        crypto
    } else {
        let mut roots = rustls::RootCertStore::empty();
        for cert in &config.root_certificates {
            roots
                .add(cert.clone())
                .map_err(|e| Error::Tls(format!("root cert: {e}")))?;
        }
        let mut crypto = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        crypto.alpn_protocols = vec![ALPN.to_vec()];
        crypto
    };

    let mut client_config = quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(crypto)
            .map_err(|e| Error::Tls(e.to_string()))?,
    ));
    client_config.transport_config(Arc::new(build_transport(&config.protofish)));

    let mut endpoint = quinn::Endpoint::client(config.bind_address)
        .map_err(|e| Error::Endpoint(format!("client bind: {e}")))?;
    endpoint.set_default_client_config(client_config);
    Ok(endpoint)
}

fn build_transport(pf: &ProtofishConfig) -> quinn::TransportConfig {
    let mut t = quinn::TransportConfig::default();
    if let Some(ka) = pf.keepalive_interval {
        t.keep_alive_interval(Some(ka));
    }
    if let Some(timeout) = pf.keepalive_timeout
        && let Ok(idle) = quinn::IdleTimeout::try_from(timeout)
    {
        t.max_idle_timeout(Some(idle));
    }
    t
}

#[derive(Debug)]
struct SkipServerVerification(Arc<rustls::crypto::CryptoProvider>);

impl SkipServerVerification {
    fn new() -> Self {
        Self(Arc::new(rustls::crypto::ring::default_provider()))
    }
}

impl rustls::client::danger::ServerCertVerifier for SkipServerVerification {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &rustls_pki_types::ServerName<'_>,
        _: &[u8],
        _: rustls_pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

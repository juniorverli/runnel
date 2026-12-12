//! TLS and client-certificate setup for the PostgreSQL wire client.
use postgres::config::SslMode;
use postgres::{Config, NoTls};
use runnel_core::execution::ExecutionError;
use std::sync::Arc;
use tokio_postgres_rustls::MakeRustlsConnect;

pub(super) fn connect_client(
    options: &mut Config,
    ssl_mode: SslMode,
    client_auth: Option<(
        Vec<rustls::pki_types::CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    )>,
) -> Result<postgres::Client, ExecutionError> {
    options.ssl_mode(ssl_mode);
    if ssl_mode == SslMode::Disable {
        options.connect(NoTls).map_err(|_| ExecutionError::Http)
    } else {
        let connector = tls_connector(client_auth)?;
        options.connect(connector).map_err(|_| ExecutionError::Http)
    }
}

/// A client certificate and key from the two PEM secrets, for mutual TLS.
pub(super) fn parse_client_auth(
    certificate_pem: &str,
    key_pem: &str,
) -> Result<
    (
        Vec<rustls::pki_types::CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    ),
    ExecutionError,
> {
    use rustls_pki_types::pem::PemObject;
    let certificates = rustls_pki_types::CertificateDer::pem_slice_iter(certificate_pem.as_bytes())
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| ExecutionError::Configuration)?;
    if certificates.is_empty() {
        return Err(ExecutionError::Configuration);
    }
    let key = rustls_pki_types::PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
        .map_err(|_| ExecutionError::Configuration)?;
    Ok((certificates, key))
}

/// Certificate and hostname validation against the platform trust store. It uses
/// the same verifier and aws-lc-rs provider as the workspace HTTP client.
fn tls_connector(
    client_auth: Option<(
        Vec<rustls::pki_types::CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    )>,
) -> Result<MakeRustlsConnect, ExecutionError> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = rustls_platform_verifier::Verifier::new(Arc::clone(&provider))
        .map_err(|_| ExecutionError::Configuration)?;
    let builder = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| ExecutionError::Configuration)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier));
    let config = match client_auth {
        Some((certificates, key)) => builder
            .with_client_auth_cert(certificates, key)
            .map_err(|_| ExecutionError::Configuration)?,
        None => builder.with_no_client_auth(),
    };
    Ok(MakeRustlsConnect::new(config))
}

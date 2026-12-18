//! Per-requester reqwest clients. The small shared cache also bounds retained
//! blocking runtimes and connection pools across worker handles.
use crate::egress::EgressPolicy;
use crate::hardened::{HardenedOptions, hardened_blocking_builder};
use crate::retirement::Retirement;
use runnel_core::InsecureHttpHosts;
use runnel_core::execution::{ExecutionError, HttpTransportOptions};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::{collections::VecDeque, sync::Arc, sync::Mutex, time::Duration};

const MAX_CLIENTS: usize = 8;

type CachedClient = (
    HttpTransportOptions,
    std::sync::Arc<reqwest::blocking::Client>,
);

/// Dropping a Tokio runtime normally can panic inside another runtime. A
/// streamed response may be dropped there, so its final owner shuts the timer
/// down without waiting on the dropping thread.
pub(crate) struct ReadTimer(Option<tokio::runtime::Runtime>);
impl ReadTimer {
    pub(crate) fn enter(&self) -> tokio::runtime::EnterGuard<'_> {
        self.0.as_ref().expect("read timer runtime").enter()
    }
}
impl Drop for ReadTimer {
    fn drop(&mut self) {
        if let Some(runtime) = self.0.take() {
            runtime.shutdown_background();
        }
    }
}

/// What a source client is built from: which destinations it may reach, which hosts it may reach
/// over plain HTTP, and which extra trust roots it adds to the platform's. Nothing here turns a
/// certificate check off.
#[derive(Clone, Debug)]
pub struct ClientSettings {
    pub(crate) egress: EgressPolicy,
    pub(crate) insecure_http_hosts: InsecureHttpHosts,
    pub(crate) extra_roots: Vec<reqwest::Certificate>,
    pub(crate) extra_roots_der: Vec<CertificateDer<'static>>,
}

impl ClientSettings {
    /// HTTPS only, the platform's trust roots, and the destinations `egress` allows.
    pub fn new(egress: EgressPolicy) -> Self {
        Self {
            egress,
            insecure_http_hosts: InsecureHttpHosts::none(),
            extra_roots: Vec::new(),
            extra_roots_der: Vec::new(),
        }
    }

    /// Accepts plain `http://` for the listed hosts, and only for them. The egress policy still
    /// decides which hosts may be reached; the list changes the scheme a host may use.
    #[must_use]
    pub fn insecure_http_hosts(mut self, hosts: InsecureHttpHosts) -> Self {
        self.insecure_http_hosts = hosts;
        self
    }

    /// Adds the certificates of a PEM bundle to the trusted roots. The platform's roots stay
    /// trusted and verification stays on. A buffer with no certificate is refused, so a wrong
    /// file is found when the client is built and not as a certificate failure later.
    pub fn extra_ca_pem(mut self, pem: &[u8]) -> Result<Self, ExecutionError> {
        let roots = reqwest::Certificate::from_pem_bundle(pem)
            .map_err(|_| ExecutionError::Configuration)?;
        if roots.is_empty() {
            return Err(ExecutionError::Configuration);
        }
        let ders = CertificateDer::pem_slice_iter(pem)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ExecutionError::Configuration)?;
        self.extra_roots.extend(roots);
        self.extra_roots_der.extend(ders);
        Ok(self)
    }
}

/// A client certificate chain and its private key as PEM text.
#[cfg(feature = "grpc")]
pub(crate) struct IdentityPem {
    pub(crate) chain: Vec<u8>,
    pub(crate) key: Vec<u8>,
}

pub(crate) struct ClientPolicies {
    root: Option<reqwest::Certificate>,
    root_der: Option<CertificateDer<'static>>,
    /// Trust roots added to the platform's.
    extra_roots: Vec<reqwest::Certificate>,
    extra_roots_der: Vec<CertificateDer<'static>>,
    /// The hosts a request may reach over plain HTTP. Empty: every request uses HTTPS.
    insecure_http_hosts: InsecureHttpHosts,
    #[cfg(test)]
    resolve: Option<(String, std::net::SocketAddr)>,
    /// Which destinations every built client may reach. Checked by the caller for each URL and,
    /// when strict, by the resolver for each name.
    egress: EgressPolicy,
    /// The client certificate every built client presents. Lock order: `clients`, then this.
    identity: Mutex<Option<reqwest::Identity>>,
    tls_identity: Mutex<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>>,
    clients: Mutex<VecDeque<CachedClient>>,
    read_timer: Mutex<Option<std::sync::Arc<ReadTimer>>>,
    retirement: Retirement,
}

impl ClientPolicies {
    pub(crate) fn new(
        root: Option<reqwest::Certificate>,
        root_der: Option<CertificateDer<'static>>,
    ) -> Result<Self, ExecutionError> {
        Self::with_policy_and_root_der(root, root_der, EgressPolicy::permissive())
    }

    pub(crate) fn with_policy(
        root: Option<reqwest::Certificate>,
        egress: EgressPolicy,
    ) -> Result<Self, ExecutionError> {
        Self::with_policy_and_root_der(root, None, egress)
    }

    fn with_policy_and_root_der(
        root: Option<reqwest::Certificate>,
        root_der: Option<CertificateDer<'static>>,
        egress: EgressPolicy,
    ) -> Result<Self, ExecutionError> {
        let policies = Self {
            root,
            root_der,
            extra_roots: Vec::new(),
            extra_roots_der: Vec::new(),
            insecure_http_hosts: InsecureHttpHosts::none(),
            #[cfg(test)]
            resolve: None,
            egress,
            identity: Mutex::new(None),
            tls_identity: Mutex::new(None),
            clients: Mutex::new(VecDeque::new()),
            read_timer: Mutex::new(None),
            retirement: Retirement::global().ok_or(ExecutionError::Http)?,
        };
        policies.client(&HttpTransportOptions::default())?;
        Ok(policies)
    }

    /// A policy set built from `settings`. Test fixtures that resolve a name to a loopback
    /// listener set `resolve`.
    pub(crate) fn with_settings(
        settings: ClientSettings,
        #[cfg(test)] resolve: Option<(String, std::net::SocketAddr)>,
    ) -> Result<Self, ExecutionError> {
        let policies = Self {
            root: None,
            root_der: None,
            extra_roots: settings.extra_roots,
            extra_roots_der: settings.extra_roots_der,
            insecure_http_hosts: settings.insecure_http_hosts,
            #[cfg(test)]
            resolve,
            egress: settings.egress,
            identity: Mutex::new(None),
            tls_identity: Mutex::new(None),
            clients: Mutex::new(VecDeque::new()),
            read_timer: Mutex::new(None),
            retirement: Retirement::global().ok_or(ExecutionError::Http)?,
        };
        policies.client(&HttpTransportOptions::default())?;
        Ok(policies)
    }

    pub(crate) fn egress(&self) -> &EgressPolicy {
        &self.egress
    }

    pub(crate) fn insecure_http_hosts(&self) -> &InsecureHttpHosts {
        &self.insecure_http_hosts
    }

    #[cfg(test)]
    pub(crate) fn with_resolution(
        root: reqwest::Certificate,
        host: String,
        address: std::net::SocketAddr,
    ) -> Result<Self, ExecutionError> {
        let policies = Self {
            root: Some(root),
            root_der: None,
            extra_roots: Vec::new(),
            extra_roots_der: Vec::new(),
            insecure_http_hosts: InsecureHttpHosts::none(),
            resolve: Some((host, address)),
            egress: EgressPolicy::permissive(),
            identity: Mutex::new(None),
            tls_identity: Mutex::new(None),
            clients: Mutex::new(VecDeque::new()),
            read_timer: Mutex::new(None),
            retirement: Retirement::global().ok_or(ExecutionError::Http)?,
        };
        policies.client(&HttpTransportOptions::default())?;
        Ok(policies)
    }

    #[cfg(test)]
    pub(crate) fn with_retirement(retirement: Retirement) -> Result<Self, ExecutionError> {
        let policies = Self {
            root: None,
            root_der: None,
            extra_roots: Vec::new(),
            extra_roots_der: Vec::new(),
            insecure_http_hosts: InsecureHttpHosts::none(),
            resolve: None,
            egress: EgressPolicy::permissive(),
            identity: Mutex::new(None),
            tls_identity: Mutex::new(None),
            clients: Mutex::new(VecDeque::new()),
            read_timer: Mutex::new(None),
            retirement,
        };
        policies.client(&HttpTransportOptions::default())?;
        Ok(policies)
    }

    pub(crate) fn set_identity(
        &self,
        identity: reqwest::Identity,
        tls_identity: (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>),
    ) -> Result<(), ExecutionError> {
        let mut clients = self.clients.lock().map_err(|_| ExecutionError::Http)?;
        let mut installed = self.identity.lock().map_err(|_| ExecutionError::Http)?;
        let probe = self.build(&HttpTransportOptions::default(), Some(&identity))?;
        let mut entries = std::mem::take(&mut *clients);
        while let Some((key, client)) = entries.pop_front() {
            if let Err(client) = self.retirement.try_retire(client) {
                // Retirement is saturated: keep the rest cached, under the previous identity.
                entries.push_front((key, client));
                *clients = entries;
                return Err(ExecutionError::Http);
            }
        }
        *installed = Some(identity);
        *self.tls_identity.lock().map_err(|_| ExecutionError::Http)? = Some(tls_identity);
        clients.push_back((HttpTransportOptions::default(), std::sync::Arc::new(probe)));
        Ok(())
    }

    /// The extra trust roots (the test root and the connection's `extra_ca_file` roots) as DER.
    #[cfg(feature = "grpc")]
    pub(crate) fn extra_roots_der(&self) -> Vec<CertificateDer<'static>> {
        self.root_der
            .iter()
            .chain(&self.extra_roots_der)
            .cloned()
            .collect()
    }

    /// The client identity as PEM text (the certificate chain, then the private key), for a
    /// transport that takes PEM. None when the connection sets no client certificate.
    #[cfg(feature = "grpc")]
    pub(crate) fn client_identity_pem(&self) -> Result<Option<IdentityPem>, ExecutionError> {
        use base64::Engine as _;
        let identity = self.tls_identity.lock().map_err(|_| ExecutionError::Http)?;
        let block = |label: &str, der: &[u8]| {
            let encoded = base64::engine::general_purpose::STANDARD.encode(der);
            let mut pem = format!("-----BEGIN {label}-----\n");
            for line in encoded.as_bytes().chunks(64) {
                pem.push_str(&String::from_utf8_lossy(line));
                pem.push('\n');
            }
            pem.push_str(&format!("-----END {label}-----\n"));
            pem
        };
        Ok(identity.as_ref().map(|(certs, key)| {
            let chain: String = certs
                .iter()
                .map(|cert| block("CERTIFICATE", cert.as_ref()))
                .collect();
            let label = match key {
                PrivateKeyDer::Pkcs1(_) => "RSA PRIVATE KEY",
                PrivateKeyDer::Sec1(_) => "EC PRIVATE KEY",
                _ => "PRIVATE KEY",
            };
            IdentityPem {
                chain: chain.into_bytes(),
                key: block(label, key.secret_der()).into_bytes(),
            }
        }))
    }

    /// Build a `rustls::ClientConfig` matching the trust roots and client identity of this policy
    /// set, for direct TLS sockets such as WebSocket upgrades.
    pub(crate) fn tls_config(&self) -> Result<Arc<rustls::ClientConfig>, ExecutionError> {
        use rustls_platform_verifier::BuilderVerifierExt;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| ExecutionError::Http)?;
        let builder = if self.root_der.is_some() || !self.extra_roots_der.is_empty() {
            let mut store = rustls::RootCertStore::empty();
            if let Some(root) = &self.root_der {
                store.add(root.clone()).map_err(|_| ExecutionError::Http)?;
            } else {
                let native = rustls_native_certs::load_native_certs();
                for cert in native.certs {
                    let _ = store.add(cert);
                }
            }
            for extra in &self.extra_roots_der {
                store.add(extra.clone()).map_err(|_| ExecutionError::Http)?;
            }
            builder.with_root_certificates(store)
        } else {
            builder
                .with_platform_verifier()
                .map_err(|_| ExecutionError::Http)?
        };
        let identity = self.tls_identity.lock().map_err(|_| ExecutionError::Http)?;
        let config = match identity.as_ref() {
            Some((certs, key)) => builder
                .with_client_auth_cert(certs.clone(), key.clone_key())
                .map_err(|_| ExecutionError::Http)?,
            None => builder.with_no_client_auth(),
        };
        Ok(Arc::new(config))
    }

    pub(crate) fn client(
        &self,
        options: &HttpTransportOptions,
    ) -> Result<std::sync::Arc<reqwest::blocking::Client>, ExecutionError> {
        if !options.validate() {
            return Err(ExecutionError::Unsupported);
        }
        // The total timeout is applied per request by the engine, so it is not part of the key.
        let options = &HttpTransportOptions {
            total_timeout: None,
            ..*options
        };
        let mut clients = self.clients.lock().map_err(|_| ExecutionError::Http)?;
        if let Some(index) = clients.iter().position(|(key, _)| key == options) {
            let entry = clients.remove(index).ok_or(ExecutionError::Http)?;
            let client = entry.1.clone();
            clients.push_back(entry);
            return Ok(client);
        }
        // A blocking reqwest client may wait indefinitely for DNS when its
        // runtime is dropped. Retire it on the bounded process-wide worker.
        // If the retirement queue is full, restore it and fail immediately.
        if clients.len() == MAX_CLIENTS {
            let (key, retired) = clients.pop_front().ok_or(ExecutionError::Http)?;
            if let Err(retired) = self.retirement.try_retire(retired) {
                clients.push_front((key, retired));
                return Err(ExecutionError::Http);
            }
        }
        let identity = self
            .identity
            .lock()
            .map_err(|_| ExecutionError::Http)?
            .clone();
        let client = std::sync::Arc::new(self.build(options, identity.as_ref())?);
        clients.push_back((*options, client.clone()));
        Ok(client)
    }

    /// Reqwest polls its async body from the calling thread in the blocking
    /// adapter. Its read timeout needs an entered, running timer runtime there.
    pub(crate) fn read_timer(&self) -> Result<std::sync::Arc<ReadTimer>, ExecutionError> {
        let mut timer = self.read_timer.lock().map_err(|_| ExecutionError::Http)?;
        if let Some(runtime) = &*timer {
            return Ok(runtime.clone());
        }
        let runtime = std::sync::Arc::new(ReadTimer(Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .enable_time()
                .build()
                .map_err(|_| ExecutionError::Http)?,
        )));
        *timer = Some(runtime.clone());
        Ok(runtime)
    }

    fn build(
        &self,
        options: &HttpTransportOptions,
        identity: Option<&reqwest::Identity>,
    ) -> Result<reqwest::blocking::Client, ExecutionError> {
        let mut builder = hardened_blocking_builder(&HardenedOptions {
            // The client refuses `http://` itself only when no host may use it. When some may,
            // `HttpsClient` checks each URL against the list before it is sent, and redirects
            // are never followed, so a request cannot leave the host that was checked.
            https_only: self.insecure_http_hosts.is_empty(),
            connect_timeout: Some(options.connect_timeout.unwrap_or(Duration::from_secs(10))),
            read_timeout: options.read_timeout,
            tcp_keepalive: options.tcp_keepalive,
            never_retry: false,
            root_certificate: self.root.clone(),
            client_identity: identity.cloned(),
            egress: Some(self.egress.clone()),
        });
        for root in &self.extra_roots {
            builder = builder.add_root_certificate(root.clone());
        }
        #[cfg(test)]
        let builder = match &self.resolve {
            Some((host, address)) => builder.resolve(host, *address),
            None => builder,
        };
        builder.build().map_err(|_| ExecutionError::Http)
    }

    #[cfg(test)]
    pub(crate) fn cached_options(&self) -> Vec<HttpTransportOptions> {
        self.clients
            .lock()
            .unwrap()
            .iter()
            .map(|(key, _)| *key)
            .collect()
    }
}

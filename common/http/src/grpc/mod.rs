//! gRPC server streams for streaming reads. Experimental; behind the `grpc` feature.
//!
//! # What is used
//!
//! * `tonic` (client only: the `channel` feature with `tls-aws-lc` and `tls-native-roots`; no
//!   server, no router, no code generation) for HTTP/2, gRPC framing, status handling and TLS.
//!   Its HTTP/2 is `h2` and its TLS is `rustls` with the `aws-lc-rs` provider and the platform's
//!   trust roots, which a default `runnel` build already links through the Secret Manager client,
//!   so the stack is the one the workspace has and no second TLS implementation is added.
//! * `prost-reflect` (the only new library) for descriptors and dynamic messages, with its
//!   `serde` feature for the canonical JSON mapping. Messages are decoded and encoded from a
//!   descriptor, never from generated types, so one build serves every API.
//!
//! # The rules of the host
//!
//! A call passes the checks every HTTP request passes: the URL shape, the plain-text rule
//! (`insecure_http_hosts`), and the egress policy (`network.allow_hosts`: a private, loopback,
//! link-local or metadata destination is refused unless named) both on the host's text and on the
//! addresses it resolves to. The connection is made to the address that passed, with the host
//! name kept for TLS and for the request's authority, so a name cannot resolve to something else
//! between the check and the connection. TLS verifies the certificate; no setting turns that off.
mod codec;
mod convert;
mod reflection;
mod status;
mod worker;

use crate::client_policy::ClientPolicies;
use runnel_core::execution::{
    ExecutionError, GrpcCall, GrpcFailure, GrpcMessages, GrpcSchema, safe_url,
};
use std::{
    net::SocketAddr,
    sync::{Arc, mpsc},
    time::Duration,
};
use tonic::{
    metadata::{MetadataKey, MetadataMap, MetadataValue},
    transport::{Certificate, ClientTlsConfig, Endpoint, Uri},
};

/// Names a gRPC client sets itself, or that belong to the connection and not to the call.
const RESERVED: &[&str] = &[
    "content-type",
    "content-length",
    "te",
    "host",
    "connection",
    "user-agent",
    "accept-encoding",
    "transfer-encoding",
    "upgrade",
    "keep-alive",
];

/// How long `open` waits for the connection and the message types together.
const SETUP_SLACK: Duration = Duration::from_secs(40);
/// How many resolved addresses are tried, in order.
const MAX_ADDRESSES: usize = 4;

fn metadata_of(call: &GrpcCall) -> Result<MetadataMap, GrpcFailure> {
    let configuration = || GrpcFailure::Host(ExecutionError::Configuration);
    let mut map = MetadataMap::new();
    for (name, value) in &call.metadata {
        let lower = name.to_ascii_lowercase();
        if RESERVED.contains(&lower.as_str())
            || lower.starts_with("grpc-")
            || lower.starts_with(':')
            || lower.ends_with("-bin")
        {
            return Err(configuration());
        }
        let key = MetadataKey::from_bytes(lower.as_bytes()).map_err(|_| configuration())?;
        let value: MetadataValue<_> = value.parse().map_err(|_| configuration())?;
        map.insert(key, value);
    }
    Ok(map)
}

/// A certificate failure is a configuration problem, not a connection to retry.
fn connect_failure(error: &tonic::transport::Error) -> GrpcFailure {
    let mut text = format!("{error:?}");
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        text.push_str(&format!(" {cause:?}"));
        source = cause.source();
    }
    if text.contains("InvalidCertificate") || text.contains("UnknownIssuer") {
        GrpcFailure::Host(ExecutionError::HttpCertificate)
    } else {
        GrpcFailure::Transient
    }
}

/// What the connection step needs, all owned: it runs on the call's thread.
struct Plan {
    scheme: &'static str,
    host: String,
    port: u16,
    ip_literal: Option<std::net::IpAddr>,
    tls: bool,
    egress: crate::egress::EgressPolicy,
    /// Extra trust roots as PEM text, which is what tonic takes.
    extra_ca_pem: Vec<Vec<u8>>,
    /// The connection's client certificate chain and private key as PEM text, when it sets one.
    client_identity_pem: Option<crate::client_policy::IdentityPem>,
    metadata: MetadataMap,
    method: String,
    schema: GrpcSchema,
    request: serde_json::Value,
    max_message_bytes: usize,
    connect_timeout: Duration,
    deadline: Option<Duration>,
    keep_alive: Option<runnel_core::execution::GrpcKeepAlive>,
}

async fn addresses(plan: &Plan) -> Result<Vec<SocketAddr>, GrpcFailure> {
    let found: Vec<SocketAddr> = match plan.ip_literal {
        Some(ip) => vec![SocketAddr::new(ip, plan.port)],
        None => tokio::time::timeout(
            plan.connect_timeout,
            tokio::net::lookup_host((plan.host.as_str(), plan.port)),
        )
        .await
        .map_err(|_| GrpcFailure::Transient)?
        .map_err(|_| GrpcFailure::Transient)?
        .collect(),
    };
    let allowed = plan
        .egress
        .filter_resolved(&plan.host, found)
        .map_err(|_| GrpcFailure::Host(ExecutionError::UnsafeRequest))?;
    if allowed.is_empty() {
        return Err(GrpcFailure::Transient);
    }
    Ok(allowed.into_iter().take(MAX_ADDRESSES).collect())
}

async fn connect(plan: &Plan) -> Result<tonic::transport::Channel, GrpcFailure> {
    let origin: Uri = format!("{}://{}:{}", plan.scheme, plan.host_for_uri(), plan.port)
        .parse()
        .map_err(|_| GrpcFailure::Host(ExecutionError::UnsafeRequest))?;
    // The window bounds what the server may send ahead of a reader that has stopped reading.
    let window =
        u32::try_from(plan.max_message_bytes.clamp(64 * 1024, 4 * 1024 * 1024)).unwrap_or(1 << 20);
    let mut last = GrpcFailure::Transient;
    for address in addresses(plan).await? {
        let mut endpoint = Endpoint::from_shared(format!("{}://{address}", plan.scheme))
            .map_err(|_| GrpcFailure::Host(ExecutionError::UnsafeRequest))?
            .origin(origin.clone())
            .connect_timeout(plan.connect_timeout)
            .tcp_nodelay(true)
            .initial_stream_window_size(window)
            .initial_connection_window_size(window);
        if let Some(keep_alive) = plan.keep_alive {
            endpoint = endpoint
                .http2_keep_alive_interval(keep_alive.interval)
                .keep_alive_timeout(keep_alive.timeout)
                .keep_alive_while_idle(true);
        }
        if plan.tls {
            let mut tls = ClientTlsConfig::new()
                .domain_name(plan.host.clone())
                .with_native_roots();
            for pem in &plan.extra_ca_pem {
                tls = tls.ca_certificate(Certificate::from_pem(pem));
            }
            if let Some(identity) = &plan.client_identity_pem {
                tls = tls.identity(tonic::transport::Identity::from_pem(
                    &identity.chain,
                    &identity.key,
                ));
            }
            endpoint = endpoint
                .tls_config(tls)
                .map_err(|_| GrpcFailure::Host(ExecutionError::Configuration))?;
        }
        match endpoint.connect().await {
            Ok(channel) => return Ok(channel),
            Err(error) => {
                last = connect_failure(&error);
                if matches!(last, GrpcFailure::Host(_)) {
                    return Err(last);
                }
            }
        }
    }
    Err(last)
}

impl Plan {
    /// The host as it is written in a URI: an IPv6 literal in brackets.
    fn host_for_uri(&self) -> String {
        if self.host.contains(':') {
            format!("[{}]", self.host)
        } else {
            self.host.clone()
        }
    }
}

async fn setup(plan: Plan) -> Result<worker::Session, GrpcFailure> {
    let channel = connect(&plan).await?;
    let pool = match &plan.schema {
        GrpcSchema::Descriptor(bytes) => convert::pool_from_descriptor(bytes)?,
        GrpcSchema::Reflection => {
            let service = plan
                .method
                .split_once('/')
                .map_or(plan.method.as_str(), |(service, _)| service);
            reflection::pool_for(&channel, &plan.metadata, service).await?
        }
    };
    let method = convert::find_method(&pool, &plan.method)?;
    let request = convert::encode_request(&method.input, plan.request)?;
    Ok(worker::Session {
        channel,
        metadata: plan.metadata,
        path: method.path,
        request,
        output: method.output,
        max_message_bytes: plan.max_message_bytes,
        deadline: plan.deadline,
    })
}

/// Open `call`: check it against the client's rules, connect, resolve the message types and
/// start reading on a thread of its own. Failures that can be known before the first message
/// (a refused host, a connection that cannot be made, a method that is not in the descriptor)
/// are returned here; the call's own status comes with the first read.
pub(crate) fn open(
    policies: &Arc<ClientPolicies>,
    call: &GrpcCall,
) -> Result<Box<dyn GrpcMessages>, GrpcFailure> {
    let host = GrpcFailure::Host;
    let url = safe_url(&call.url).map_err(host)?;
    if !policies.insecure_http_hosts().permits(&url) {
        return Err(host(ExecutionError::InsecureHttpRefused));
    }
    policies
        .egress()
        .check_url(&url)
        .map_err(|_| host(ExecutionError::UnsafeRequest))?;
    let tls = url.scheme() == "https";
    let (host_text, ip_literal) = match url.host() {
        Some(url::Host::Domain(name)) => (name.to_owned(), None),
        Some(url::Host::Ipv4(ip)) => (ip.to_string(), Some(ip.into())),
        Some(url::Host::Ipv6(ip)) => (ip.to_string(), Some(ip.into())),
        None => return Err(host(ExecutionError::UnsafeRequest)),
    };
    let plan = Plan {
        scheme: if tls { "https" } else { "http" },
        host: host_text,
        port: url
            .port_or_known_default()
            .ok_or(host(ExecutionError::UnsafeRequest))?,
        ip_literal,
        tls,
        egress: policies.egress().clone(),
        extra_ca_pem: policies
            .extra_roots_der()
            .iter()
            .map(|der| pem_of(der))
            .collect(),
        client_identity_pem: policies.client_identity_pem().map_err(host)?,
        metadata: metadata_of(call)?,
        method: call.method.clone(),
        schema: call.schema.clone(),
        request: call.request.clone(),
        max_message_bytes: call.max_message_bytes,
        connect_timeout: call.connect_timeout,
        deadline: call.deadline,
        keep_alive: call.keep_alive,
    };
    let shared = worker::Shared::new(call.max_message_bytes);
    let (ready, started) = mpsc::sync_channel::<Result<(), GrpcFailure>>(1);
    let wait = plan.connect_timeout.saturating_mul(2) + SETUP_SLACK;
    let thread_shared = shared.clone();
    std::thread::Builder::new()
        .name("runnel-grpc".into())
        .spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                let _ = ready.send(Err(GrpcFailure::Host(ExecutionError::Http)));
                return;
            };
            runtime.block_on(async move {
                match setup(plan).await {
                    Ok(session) => {
                        let _ = ready.send(Ok(()));
                        worker::pump(session, thread_shared).await;
                    }
                    Err(failure) => {
                        let _ = ready.send(Err(failure));
                    }
                }
            });
        })
        .map_err(|_| host(ExecutionError::Http))?;
    // Make the reader first so that dropping it, on a failure or a timeout, stops the thread.
    let reader = worker::Reader::new(shared);
    match started.recv_timeout(wait) {
        Ok(Ok(())) => Ok(Box::new(reader)),
        Ok(Err(failure)) => Err(failure),
        Err(_) => Err(GrpcFailure::Transient),
    }
}

/// A certificate as PEM text.
fn pem_of(der: &[u8]) -> Vec<u8> {
    use base64::Engine as _;
    let encoded = base64::engine::general_purpose::STANDARD.encode(der);
    let mut pem = String::from("-----BEGIN CERTIFICATE-----\n");
    for line in encoded.as_bytes().chunks(64) {
        pem.push_str(&String::from_utf8_lossy(line));
        pem.push('\n');
    }
    pem.push_str("-----END CERTIFICATE-----\n");
    pem.into_bytes()
}

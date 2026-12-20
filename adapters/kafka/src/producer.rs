//! The port to the brokers, and the one implementation of it: the `rskafka` client on a runtime
//! of its own.
//!
//! The run is blocking code. The client is asynchronous, so [`BrokerProducer`] keeps a
//! current-thread runtime and waits on each call, the way the MySQL adapter waits on its driver.
//! Every call is bounded by `request_timeout_seconds`.
//!
//! A message is acknowledged when every in-sync replica has written it (`acks=all`, which the
//! client fixes). The client does not offer an idempotent producer, so a request that the client
//! sends again after a lost connection can put a message into the log twice. That is within the
//! at-least-once delivery of the destination, and the page of the destination says where a
//! consumer sees it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use rskafka::client::partition::{
    Compression as WireCompression, PartitionClient, UnknownTopicHandling,
};
use rskafka::client::{Client, ClientBuilder, Credentials, SaslConfig};
use rskafka::record::Record;

use crate::config::{Compression, KafkaDestinationConfig, SaslMechanism};
use crate::message::OutgoingMessage;

/// Why a call to the brokers did not complete. None of them says whether the brokers kept part of
/// the request: after any of them the batch may or may not be in the topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProduceFailure {
    /// The brokers could not be reached, or refused the login or the request.
    Unreachable,
    /// The brokers did not answer in time.
    TimedOut,
    /// The topic does not exist or has no partition.
    UnknownTopic,
    /// The brokers answered, but not with one offset for each message of the request.
    Unconfirmed,
}

impl ProduceFailure {
    /// The closed reason class of the failure, as a failed run's event names it: `transport` for
    /// brokers that could not be reached or refused the login or the request, `timeout`,
    /// `not_found` for a topic that is not there, and `unconfirmed` for an answer that did not
    /// acknowledge every message. No class holds text.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Unreachable => "transport",
            Self::TimedOut => "timeout",
            Self::UnknownTopic => "not_found",
            Self::Unconfirmed => "unconfirmed",
        }
    }
}

/// What a run needs from the brokers.
pub trait TopicProducer {
    /// The partitions of `topic`, lowest first.
    ///
    /// # Errors
    /// `UnknownTopic` when the topic is not there; the other failures when the brokers cannot be
    /// asked.
    fn partitions(&mut self, topic: &str) -> Result<Vec<i32>, ProduceFailure>;

    /// Send `batch`, in order, to one partition. `Ok` only when the brokers acknowledged every
    /// message of the batch.
    ///
    /// # Errors
    /// The failure of the request. The batch may be in the topic.
    fn send(
        &mut self,
        topic: &str,
        partition: i32,
        batch: &[&OutgoingMessage],
    ) -> Result<(), ProduceFailure>;
}

/// Opens a producer for a run: the settings of the document and the password of the login, when the
/// document has one. The destination runtime holds one, so a test supplies its own.
pub type ProducerFactory = Arc<
    dyn Fn(&KafkaDestinationConfig, Option<&str>) -> Result<Box<dyn TopicProducer>, ProduceFailure>
        + Send
        + Sync,
>;

/// The factory of a build: the `rskafka` client.
pub fn broker_factory() -> ProducerFactory {
    Arc::new(|config: &KafkaDestinationConfig, password: Option<&str>| {
        BrokerProducer::connect(config, password)
            .map(|producer| Box::new(producer) as Box<dyn TopicProducer>)
    })
}

/// Certificate and hostname validation against the platform trust store, with the aws-lc-rs
/// provider of the workspace, as the PostgreSQL adapter does. A broker with a certificate of a
/// private authority needs that authority in the platform store.
fn tls_config() -> Result<Arc<rustls::ClientConfig>, ProduceFailure> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let verifier = rustls_platform_verifier::Verifier::new(Arc::clone(&provider))
        .map_err(|_| ProduceFailure::Unreachable)?;
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|_| ProduceFailure::Unreachable)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier))
        .with_no_client_auth();
    Ok(Arc::new(config))
}

/// The producer of a build: one client, one runtime, and the partition clients opened so far.
pub struct BrokerProducer {
    runtime: tokio::runtime::Runtime,
    client: Client,
    timeout: Duration,
    compression: WireCompression,
    partition_clients: BTreeMap<(String, i32), PartitionClient>,
}

impl BrokerProducer {
    /// Connect to the bootstrap servers, with TLS and the login the document asks for.
    ///
    /// # Errors
    /// `Unreachable` when no broker answers or the login is refused, `TimedOut` when none answers
    /// within `request_timeout_seconds`.
    pub fn connect(
        config: &KafkaDestinationConfig,
        password: Option<&str>,
    ) -> Result<Self, ProduceFailure> {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|_| ProduceFailure::Unreachable)?;
        let mut builder = ClientBuilder::new(config.bootstrap_servers.clone())
            .client_id(runnel_core::product::NAME);
        if config.tls {
            builder = builder.tls_config(tls_config()?);
        }
        if let Some(sasl) = &config.sasl {
            let credentials = Credentials::new(
                sasl.username.clone(),
                password.unwrap_or_default().to_owned(),
            );
            builder = builder.sasl_config(match sasl.mechanism {
                SaslMechanism::Plain => SaslConfig::Plain(credentials),
                SaslMechanism::ScramSha256 => SaslConfig::ScramSha256(credentials),
                SaslMechanism::ScramSha512 => SaslConfig::ScramSha512(credentials),
            });
        }
        let timeout = config.request_timeout;
        let client = runtime
            .block_on(async move { tokio::time::timeout(timeout, builder.build()).await })
            .map_err(|_| ProduceFailure::TimedOut)?
            .map_err(|_| ProduceFailure::Unreachable)?;
        Ok(Self {
            runtime,
            client,
            timeout,
            compression: match config.compression {
                Compression::None => WireCompression::NoCompression,
                Compression::Gzip => WireCompression::Gzip,
                Compression::Snappy => WireCompression::Snappy,
            },
            partition_clients: BTreeMap::new(),
        })
    }
}

impl TopicProducer for BrokerProducer {
    fn partitions(&mut self, topic: &str) -> Result<Vec<i32>, ProduceFailure> {
        let client = &self.client;
        let timeout = self.timeout;
        let topics = self
            .runtime
            .block_on(async move { tokio::time::timeout(timeout, client.list_topics()).await })
            .map_err(|_| ProduceFailure::TimedOut)?
            .map_err(|_| ProduceFailure::Unreachable)?;
        topics
            .into_iter()
            .find(|candidate| candidate.name == topic)
            .map(|found| found.partitions.into_iter().collect::<Vec<i32>>())
            .filter(|partitions| !partitions.is_empty())
            .ok_or(ProduceFailure::UnknownTopic)
    }

    fn send(
        &mut self,
        topic: &str,
        partition: i32,
        batch: &[&OutgoingMessage],
    ) -> Result<(), ProduceFailure> {
        let timeout = self.timeout;
        let compression = self.compression;
        let key = (topic.to_owned(), partition);
        if !self.partition_clients.contains_key(&key) {
            let client = &self.client;
            let name = topic.to_owned();
            let opened = self
                .runtime
                .block_on(async move {
                    tokio::time::timeout(
                        timeout,
                        client.partition_client(name, partition, UnknownTopicHandling::Error),
                    )
                    .await
                })
                .map_err(|_| ProduceFailure::TimedOut)?
                .map_err(|_| ProduceFailure::Unreachable)?;
            self.partition_clients.insert(key.clone(), opened);
        }
        let target = self
            .partition_clients
            .get(&key)
            .ok_or(ProduceFailure::Unreachable)?;
        let records: Vec<Record> = batch
            .iter()
            .map(|message| Record {
                key: message.key.clone(),
                value: Some(message.value.clone()),
                headers: message.headers.iter().cloned().collect(),
                timestamp: message.timestamp,
            })
            .collect();
        let sent = records.len();
        let offsets = self
            .runtime
            .block_on(async move {
                tokio::time::timeout(timeout, target.produce(records, compression)).await
            })
            .map_err(|_| ProduceFailure::TimedOut)?
            .map_err(|_| ProduceFailure::Unreachable)?;
        // One offset for each message is the brokers' acknowledgement of each message.
        if offsets.len() == sent {
            Ok(())
        } else {
            Err(ProduceFailure::Unconfirmed)
        }
    }
}

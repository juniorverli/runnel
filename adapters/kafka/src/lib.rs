//! The Kafka-compatible topic destination for Runnel (`type: kafka`).
//!
//! Each extracted record is produced as one message to one topic of Apache Kafka, Redpanda or
//! another broker that speaks the Kafka protocol. The key is the primary key of the record, the
//! value is the JSON row of the output contract, and the headers name the stream and the run. The
//! client is `rskafka`, which is written in Rust and does not link a C library; see
//! `docs/reference/destinations/kafka.md` for what it does not offer.

pub mod config;
pub mod destination;
pub mod message;
pub mod producer;
mod steps;

pub use config::KafkaDestinationConfig;
pub use destination::{
    KAFKA_COMMIT_PREFIX, KafkaDestinationRuntime, Stop, destination_config, publish_stream,
    register_destination,
};
pub use message::{OutgoingMessage, encode_message, message_key, murmur2, plan_batches};
pub use producer::{ProduceFailure, ProducerFactory, TopicProducer};

/// The destination type this crate registers.
pub const DESTINATION_TYPE: &str = "kafka";

/// Register the destination: its contract, its run-time and the reader of its receipts. Called by
/// the one registration every binary makes (`runnel-destinations`).
///
/// # Errors
/// The stable message of the registration the core rejected.
pub fn register() -> Result<(), &'static str> {
    register_destination()
}

#[cfg(test)]
#[path = "../tests/unit/kafka_tests.rs"]
mod tests;

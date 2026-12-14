//! The settings of a `type: kafka` destination document, read once and refused by path.
//!
//! The same document is read by `validate` (which reports the path of the first unusable value) and
//! by the run (which takes the typed settings). Nothing here opens a socket.

use std::net::IpAddr;
use std::time::Duration;

use runnel_core::commit::WriteMode;
use runnel_core::destinations::{self, ControlLocation};
use serde_json::Value;

/// The fields a destination document of this type may carry. `write_mode` and `schema` belong to
/// the pipeline; the manifest lists the others.
pub const SUPPORTED_FIELDS: &[&str] = &[
    "type",
    "bootstrap_servers",
    "topic",
    "tls",
    "sasl_mechanism",
    "sasl_username",
    "sasl_password_secret",
    "message_key",
    "compression",
    "max_message_bytes",
    "batch_max_records",
    "batch_max_bytes",
    "request_timeout_seconds",
    "control",
    "control_secret",
    "write_mode",
    "schema",
];

/// The most bootstrap servers one document names.
pub const MAX_BOOTSTRAP_SERVERS: usize = 16;
/// The longest topic name Kafka takes.
pub const MAX_TOPIC_BYTES: usize = 249;
/// The default of `max_message_bytes` and `batch_max_bytes`: under the 1 MiB that a broker takes by
/// default (`message.max.bytes`), with room for the framing of a batch.
pub const DEFAULT_MESSAGE_BYTES: usize = 1_000_000;
/// The default of `batch_max_records`.
pub const DEFAULT_BATCH_RECORDS: usize = 500;
/// The default of `request_timeout_seconds`.
pub const DEFAULT_REQUEST_TIMEOUT_SECONDS: u64 = 30;

/// The SASL mechanism the connection to the brokers authenticates with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SaslMechanism {
    Plain,
    ScramSha256,
    ScramSha512,
}

impl SaslMechanism {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "plain" => Some(Self::Plain),
            "scram-sha-256" => Some(Self::ScramSha256),
            "scram-sha-512" => Some(Self::ScramSha512),
            _ => None,
        }
    }
}

/// The login of a connection that authenticates: the mechanism, the user name and the reference of
/// the secret that holds the password.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sasl {
    pub mechanism: SaslMechanism,
    pub username: String,
    pub password_secret: String,
}

/// The compression of the batches a run sends. The codecs that need a C library are not offered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Snappy,
}

impl Compression {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "none" => Some(Self::None),
            "gzip" => Some(Self::Gzip),
            "snappy" => Some(Self::Snappy),
            _ => None,
        }
    }
}

/// Where the key of a message comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageKey {
    /// The primary key of the stream, when the stream declares one.
    PrimaryKey,
    /// No key: the messages of a run spread over the partitions in turn.
    None,
}

impl MessageKey {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "primary_key" => Some(Self::PrimaryKey),
            "none" => Some(Self::None),
            _ => None,
        }
    }
}

/// The typed settings of a `type: kafka` destination document.
#[derive(Clone, Debug)]
pub struct KafkaDestinationConfig {
    pub bootstrap_servers: Vec<String>,
    pub topic: String,
    pub tls: bool,
    pub sasl: Option<Sasl>,
    pub message_key: MessageKey,
    pub compression: Compression,
    pub max_message_bytes: usize,
    pub batch_max_records: usize,
    pub batch_max_bytes: usize,
    pub request_timeout: Duration,
    /// Where the commit pointer, the cursor and the receipts are kept. A topic holds none of them,
    /// so an incremental selection needs it.
    pub control: Option<ControlLocation>,
    pub mode: WriteMode,
    pub schema: Option<Value>,
}

/// The host and port of one `host:port` entry. The host of an address with colons is in brackets.
fn split_server(entry: &str) -> Option<(&str, u16)> {
    let (host, port) = entry.rsplit_once(':')?;
    let port: u16 = port.parse().ok().filter(|port| *port != 0)?;
    let (host, bracketed) = match host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
    {
        Some(inner) => (inner, true),
        None => (host, false),
    };
    let usable = !host.is_empty()
        && host.len() <= 253
        && host.bytes().all(|byte| {
            byte.is_ascii_alphanumeric()
                || matches!(byte, b'.' | b'-' | b'_')
                || (bracketed && byte == b':')
        });
    usable.then_some((host, port))
}

/// Whether the host names this machine: `localhost`, or a loopback address.
fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

/// Whether `name` is a topic name Kafka accepts: ASCII letters, digits, `.`, `_` and `-`, at most
/// 249 bytes, and neither `.` nor `..`.
pub fn valid_topic(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_TOPIC_BYTES
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn bounded_integer(
    value: &Value,
    path: &'static str,
    range: std::ops::RangeInclusive<u64>,
) -> Result<u64, &'static str> {
    value
        .as_u64()
        .filter(|number| range.contains(number))
        .ok_or(path)
}

impl KafkaDestinationConfig {
    /// Read the document.
    ///
    /// # Errors
    /// The path of the first value that is not usable, such as `/bootstrap_servers`.
    pub fn parse(value: &Value) -> Result<Self, &'static str> {
        let object = value.as_object().ok_or("/")?;
        if object
            .keys()
            .any(|key| !SUPPORTED_FIELDS.contains(&key.as_str()))
        {
            return Err("/");
        }
        let servers = value
            .get("bootstrap_servers")
            .and_then(Value::as_array)
            .filter(|list| !list.is_empty() && list.len() <= MAX_BOOTSTRAP_SERVERS)
            .ok_or("/bootstrap_servers")?;
        let mut bootstrap_servers = Vec::with_capacity(servers.len());
        let mut every_server_is_loopback = true;
        for entry in servers {
            let entry = entry.as_str().ok_or("/bootstrap_servers")?;
            let (host, _) = split_server(entry).ok_or("/bootstrap_servers")?;
            every_server_is_loopback &= is_loopback(host);
            if bootstrap_servers.iter().any(|seen| seen == entry) {
                return Err("/bootstrap_servers");
            }
            bootstrap_servers.push(entry.to_owned());
        }
        let topic = value
            .get("topic")
            .and_then(Value::as_str)
            .filter(|name| valid_topic(name))
            .ok_or("/topic")?
            .to_owned();
        let tls = match value.get("tls") {
            None => true,
            Some(flag) => flag.as_bool().ok_or("/tls")?,
        };
        let mechanism = match value.get("sasl_mechanism") {
            None => None,
            Some(text) => Some(
                text.as_str()
                    .and_then(SaslMechanism::parse)
                    .ok_or("/sasl_mechanism")?,
            ),
        };
        let username = match value.get("sasl_username") {
            None => None,
            Some(text) => Some(
                text.as_str()
                    .filter(|name| {
                        !name.is_empty() && name.len() <= 256 && !name.chars().any(char::is_control)
                    })
                    .ok_or("/sasl_username")?
                    .to_owned(),
            ),
        };
        let password_secret = match value.get("sasl_password_secret") {
            None => None,
            Some(text) => Some(
                text.as_str()
                    .filter(|reference| {
                        reference.len() <= 512
                            && runnel_core::secrets::reference_is_valid(reference)
                    })
                    .ok_or("/sasl_password_secret")?
                    .to_owned(),
            ),
        };
        let sasl = match (mechanism, username, password_secret) {
            (None, None, None) => None,
            (Some(mechanism), Some(username), Some(password_secret)) => Some(Sasl {
                mechanism,
                username,
                password_secret,
            }),
            (None, _, _) => return Err("/sasl_mechanism"),
            (Some(_), None, _) => return Err("/sasl_username"),
            (Some(_), Some(_), None) => return Err("/sasl_password_secret"),
        };
        // A login in clear text crosses the network only to a broker on this machine.
        if sasl.is_some() && !tls && !every_server_is_loopback {
            return Err("/tls");
        }
        let message_key = match value.get("message_key") {
            None => MessageKey::PrimaryKey,
            Some(text) => text
                .as_str()
                .and_then(MessageKey::parse)
                .ok_or("/message_key")?,
        };
        let compression = match value.get("compression") {
            None => Compression::None,
            Some(text) => text
                .as_str()
                .and_then(Compression::parse)
                .ok_or("/compression")?,
        };
        let max_message_bytes = match value.get("max_message_bytes") {
            None => DEFAULT_MESSAGE_BYTES,
            Some(number) => {
                bounded_integer(number, "/max_message_bytes", 1024..=16_777_216)? as usize
            }
        };
        let batch_max_bytes = match value.get("batch_max_bytes") {
            None => DEFAULT_MESSAGE_BYTES.max(max_message_bytes),
            Some(number) => {
                bounded_integer(number, "/batch_max_bytes", 1024..=67_108_864)? as usize
            }
        };
        // A batch holds at least one message, so it must be able to hold the largest one.
        if batch_max_bytes < max_message_bytes {
            return Err("/batch_max_bytes");
        }
        let batch_max_records = match value.get("batch_max_records") {
            None => DEFAULT_BATCH_RECORDS,
            Some(number) => bounded_integer(number, "/batch_max_records", 1..=10_000)? as usize,
        };
        let request_timeout = Duration::from_secs(match value.get("request_timeout_seconds") {
            None => DEFAULT_REQUEST_TIMEOUT_SECONDS,
            Some(number) => bounded_integer(number, "/request_timeout_seconds", 1..=300)?,
        });
        let control = ControlLocation::parse(value)?;
        let mode = match value.get("write_mode") {
            None => WriteMode::Append,
            Some(text) => text
                .as_str()
                .and_then(destinations::parse_write_mode)
                .filter(|mode| *mode == WriteMode::Append)
                .ok_or("/write_mode")?,
        };
        let schema = match value.get("schema") {
            None => None,
            Some(schema) if schema.get("type").and_then(Value::as_str) == Some("object") => {
                jsonschema::validator_for(schema).map_err(|_| "/schema")?;
                Some(schema.clone())
            }
            Some(_) => return Err("/schema"),
        };
        Ok(Self {
            bootstrap_servers,
            topic,
            tls,
            sasl,
            message_key,
            compression,
            max_message_bytes,
            batch_max_records,
            batch_max_bytes,
            request_timeout,
            control,
            mode,
            schema,
        })
    }
}

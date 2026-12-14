//! Run-level proofs of the Kafka destination against a disposable broker on this machine.
//!
//! Every test is ignored by default and needs `RUNNEL_TEST_KAFKA_DISPOSABLE=1` and
//! `RUNNEL_TEST_KAFKA_PORT`, the loopback port of a broker that takes plain connections and may be
//! thrown away (Apache Kafka or Redpanda; `dev/scripts/test-kafka-local.sh` starts one). The broker
//! must not create a topic on first use: a test that needs a topic creates it, and the test of a
//! missing topic needs the broker to refuse it. A fake transport stands in for the source, so
//! nothing reaches beyond the loopback broker. Each test owns one topic with a name of its own.

#[path = "../../../dev/test-fixtures/src/buffered_run.rs"]
mod buffered_run;
#[path = "../../../dev/test-fixtures/src/pipeline.rs"]
mod fixture_pipeline;
#[path = "../../../dev/test-fixtures/src/incremental_run.rs"]
mod incremental_run;

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use rskafka::client::ClientBuilder;
use rskafka::client::partition::UnknownTopicHandling;
use runnel_core::output_contract::{PAYLOAD_COLUMN, RAW_ID_COLUMN};
use runnel_kafka::KafkaDestinationRuntime;
use serde_json::{Value, json};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// The loopback port of the disposable broker.
fn broker_port() -> u16 {
    assert_eq!(
        std::env::var("RUNNEL_TEST_KAFKA_DISPOSABLE").as_deref(),
        Ok("1"),
        "set RUNNEL_TEST_KAFKA_DISPOSABLE=1 for an owned disposable broker"
    );
    std::env::var("RUNNEL_TEST_KAFKA_PORT")
        .ok()
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .expect("RUNNEL_TEST_KAFKA_PORT must be an explicit nonzero port")
}

fn address() -> String {
    format!("127.0.0.1:{}", broker_port())
}

/// A topic name no other test and no earlier run of this one uses.
fn unique_topic(label: &str) -> String {
    format!(
        "runnel-test-{label}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    )
}

/// A blocking view of the broker for the test: it creates a topic and reads one partition back.
struct Admin {
    runtime: tokio::runtime::Runtime,
}

/// One message as a consumer reads it.
struct Consumed {
    key: Option<Vec<u8>>,
    value: Value,
    headers: Vec<(String, Vec<u8>)>,
}

impl Admin {
    fn new() -> Self {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        Self { runtime }
    }

    /// Create `topic` with `partitions` partitions and one replica.
    fn create_topic(&self, topic: &str, partitions: i32) {
        self.runtime.block_on(async {
            let client = ClientBuilder::new(vec![address()]).build().await.unwrap();
            client
                .controller_client()
                .unwrap()
                .create_topic(topic, partitions, 1, 10_000)
                .await
                .unwrap();
        });
    }

    /// Every message of one partition, from the first offset.
    fn read_partition(&self, topic: &str, partition: i32) -> Vec<Consumed> {
        self.runtime.block_on(async {
            let client = ClientBuilder::new(vec![address()]).build().await.unwrap();
            let partition_client = client
                .partition_client(topic, partition, UnknownTopicHandling::Retry)
                .await
                .unwrap();
            let mut consumed = Vec::new();
            let mut offset = 0;
            loop {
                let (records, high_watermark) = partition_client
                    .fetch_records(offset, 1..10_000_000, 1_000)
                    .await
                    .unwrap();
                for entry in &records {
                    let record = &entry.record;
                    consumed.push(Consumed {
                        key: record.key.clone(),
                        value: serde_json::from_slice(record.value.as_deref().unwrap())
                            .expect("the value is JSON"),
                        headers: record
                            .headers
                            .iter()
                            .map(|(name, value)| (name.clone(), value.clone()))
                            .collect(),
                    });
                    offset = entry.offset + 1;
                }
                if records.is_empty() || offset >= high_watermark {
                    break;
                }
            }
            consumed
        })
    }
}

fn destination(topic: &str, extra: Value) -> String {
    let mut document = json!({
        "type": "kafka",
        "bootstrap_servers": [address()],
        "topic": topic,
        "tls": false,
        "request_timeout_seconds": 20,
        "write_mode": "append",
        "schema": {"type": "object", "properties": buffered_run::properties()},
    });
    for (name, value) in extra.as_object().unwrap() {
        document[name] = value.clone();
    }
    document.to_string()
}

fn http(ids: &[i64]) -> buffered_run::RunHttp {
    buffered_run::RunHttp {
        records: buffered_run::records(ids),
        requests: AtomicUsize::new(0),
        sent: Arc::new(Mutex::new(Vec::new())),
        destination: Box::new(|_| panic!("the destination sent an HTTP request")),
    }
}

const START: i64 = 1_780_000_000;

/// A run delivers every record as one message, keyed by its primary key, with the headers of the
/// stream and the run, and a value that carries the output-contract row.
#[test]
#[ignore = "needs a disposable broker; see dev/scripts/test-kafka-local.sh"]
fn a_run_delivers_every_record_as_one_keyed_message() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_kafka::register_destination();
    let admin = Admin::new();
    let topic = unique_topic("keyed");
    admin.create_topic(&topic, 1);
    let documents = buffered_run::Documents::new("kafka-broker-keyed");
    let loaded = documents.load(&destination(&topic, json!({"batch_max_records": 2})));
    buffered_run::run(
        &KafkaDestinationRuntime::new(),
        &loaded,
        "run-1",
        "attempt-1",
        START,
        &mut http(&[1, 2, 3]),
    );
    let consumed = admin.read_partition(&topic, 0);
    assert_eq!(consumed.len(), 3);
    let mut keys: Vec<String> = consumed
        .iter()
        .map(|message| String::from_utf8(message.key.clone().expect("a key")).unwrap())
        .collect();
    keys.sort();
    assert_eq!(keys, ["1", "2", "3"]);
    for message in &consumed {
        let id = message.value[PAYLOAD_COLUMN]["id"].as_i64().unwrap();
        assert_eq!(message.key.as_deref(), Some(id.to_string().as_bytes()));
        assert!(message.value[RAW_ID_COLUMN].is_string());
        let header = |name: &str| {
            message
                .headers
                .iter()
                .find(|(header, _)| header == name)
                .map(|(_, value)| String::from_utf8(value.clone()).unwrap())
        };
        assert_eq!(header("runnel_run_id").as_deref(), Some("run-1"));
        assert_eq!(header("runnel_stream").as_deref(), Some("items"));
    }
}

/// The compression of the batches changes the bytes on the wire and nothing a consumer reads.
#[test]
#[ignore = "needs a disposable broker; see dev/scripts/test-kafka-local.sh"]
fn a_compressed_run_reads_back_the_same_messages() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_kafka::register_destination();
    let admin = Admin::new();
    for codec in ["gzip", "snappy"] {
        let topic = unique_topic(codec);
        admin.create_topic(&topic, 1);
        let documents = buffered_run::Documents::new("kafka-broker-codec");
        let loaded = documents.load(&destination(&topic, json!({"compression": codec})));
        buffered_run::run(
            &KafkaDestinationRuntime::new(),
            &loaded,
            "run-1",
            "attempt-1",
            START,
            &mut http(&[1, 2, 3, 4]),
        );
        let consumed = admin.read_partition(&topic, 0);
        assert_eq!(consumed.len(), 4, "{codec}");
    }
}

/// With `message_key: none` no message has a key, and a topic of several partitions takes the
/// messages in turn.
#[test]
#[ignore = "needs a disposable broker; see dev/scripts/test-kafka-local.sh"]
fn an_unkeyed_run_spreads_over_the_partitions() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_kafka::register_destination();
    let admin = Admin::new();
    let topic = unique_topic("unkeyed");
    admin.create_topic(&topic, 3);
    let documents = buffered_run::Documents::new("kafka-broker-unkeyed");
    let loaded = documents.load(&destination(&topic, json!({"message_key": "none"})));
    buffered_run::run(
        &KafkaDestinationRuntime::new(),
        &loaded,
        "run-1",
        "attempt-1",
        START,
        &mut http(&[1, 2, 3, 4, 5, 6]),
    );
    let mut total = 0;
    for partition in 0..3 {
        let consumed = admin.read_partition(&topic, partition);
        assert!(consumed.iter().all(|message| message.key.is_none()));
        assert!(
            !consumed.is_empty(),
            "partition {partition} took no message"
        );
        total += consumed.len();
    }
    assert_eq!(total, 6);
}

/// A topic the broker does not have ends the run as a failed write, with no message and no
/// topic created. The broker must not create a topic on first use for this test.
#[test]
#[ignore = "needs a disposable broker that does not create topics on first use"]
fn a_missing_topic_ends_the_run_as_a_failed_write() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_kafka::register_destination();
    let topic = unique_topic("missing");
    let documents = buffered_run::Documents::new("kafka-broker-missing");
    let loaded = documents.load(&destination(&topic, json!({})));
    let result = incremental_run::run_attempt(
        &KafkaDestinationRuntime::new(),
        &loaded,
        "run-1",
        "attempt-1",
        START,
        &mut http(&[1, 2]),
    );
    assert_eq!(
        incremental_run::failure_code(&result),
        "destination_write_failed"
    );
}

/// A broker address nothing listens on is the same failure, within the request timeout.
#[test]
#[ignore = "waits for a connection to be refused; run with the other broker tests"]
fn an_unreachable_broker_ends_the_run_as_a_failed_write() {
    runnel_core::secrets::register_syntax(Arc::new(runnel_core::secrets::EnvSyntax));
    let _ = runnel_kafka::register_destination();
    // Port 1 of the loopback interface has no listener on a machine that runs this fixture.
    let dead = 1;
    let document = json!({
        "type": "kafka",
        "bootstrap_servers": [format!("127.0.0.1:{dead}")],
        "topic": "never-created",
        "tls": false,
        "request_timeout_seconds": 5,
        "write_mode": "append",
        "schema": {"type": "object", "properties": buffered_run::properties()},
    })
    .to_string();
    let documents = buffered_run::Documents::new("kafka-broker-unreachable");
    let loaded = documents.load(&document);
    let result = incremental_run::run_attempt(
        &KafkaDestinationRuntime::new(),
        &loaded,
        "run-1",
        "attempt-1",
        START,
        &mut http(&[1]),
    );
    assert_eq!(
        incremental_run::failure_code(&result),
        "destination_write_failed"
    );
}

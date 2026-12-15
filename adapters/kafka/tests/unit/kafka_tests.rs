use super::*;
use crate::config::{Compression, MessageKey, SaslMechanism};
use crate::message::{BatchLimits, RUN_HEADER, STREAM_HEADER, partition_for_key};
use chrono::TimeZone;
use runnel_core::commit::WriteMode;
use runnel_core::destinations::StreamSelection;
use runnel_core::execution::ExecutionError;
use runnel_core::mapping::RecordContext;
use runnel_core::output_contract::{
    CONTROL_COLUMNS, ControlValues, GENERATION_ID_COLUMN, META_COLUMN, PAYLOAD_COLUMN,
    RAW_ID_COLUMN, RowInput,
};
use serde_json::{Value, json};

fn document(extra: Value) -> Value {
    // A secret reference is read through the syntaxes a binary registers; the tests register the
    // environment one.
    runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
    let mut base = json!({
        "type": "kafka",
        "bootstrap_servers": ["broker-1.example:9092"],
        "topic": "raw-events",
    });
    for (name, value) in extra.as_object().expect("an object") {
        base[name] = value.clone();
    }
    base
}

fn context() -> RecordContext {
    RecordContext {
        pipeline_id: "items-pipeline".to_owned(),
        stream_key: "[null,\"items\"]".to_owned(),
        record_offset: 0,
        generation_id: 7,
        extracted_at: chrono::Utc.timestamp_opt(1_780_000_000, 0).unwrap(),
        loaded_at: chrono::Utc.timestamp_opt(1_780_000_005, 0).unwrap(),
        run_id: "run-1".to_owned(),
        attempt_id: "attempt-1".to_owned(),
    }
}

fn key_of_id() -> Vec<Vec<String>> {
    vec![vec!["id".to_owned()]]
}

fn encoded(record: &Value, index: usize) -> OutgoingMessage {
    encode_message(record, &context(), 0, index, &key_of_id(), 1_000_000).expect("encodes")
}

fn row_of(message: &OutgoingMessage) -> Value {
    serde_json::from_slice(&message.value).expect("the value is JSON")
}

fn header<'a>(message: &'a OutgoingMessage, name: &str) -> &'a [u8] {
    message
        .headers
        .iter()
        .find(|(candidate, _)| candidate == name)
        .map(|(_, value)| value.as_slice())
        .expect("the header is on the message")
}

// ---- the document -------------------------------------------------------------------------------

#[test]
fn a_minimal_document_takes_the_defaults() {
    let cfg = KafkaDestinationConfig::parse(&document(json!({}))).expect("parses");
    assert_eq!(cfg.bootstrap_servers, vec!["broker-1.example:9092"]);
    assert_eq!(cfg.topic, "raw-events");
    assert!(cfg.tls, "TLS is on unless the document turns it off");
    assert!(cfg.sasl.is_none());
    assert_eq!(cfg.message_key, MessageKey::PrimaryKey);
    assert_eq!(cfg.compression, Compression::None);
    assert_eq!(cfg.max_message_bytes, 1_000_000);
    assert_eq!(cfg.batch_max_bytes, 1_000_000);
    assert_eq!(cfg.batch_max_records, 500);
    assert_eq!(cfg.request_timeout.as_secs(), 30);
    assert_eq!(cfg.mode, WriteMode::Append);
    assert!(cfg.control.is_none());
}

#[test]
fn a_document_is_refused_by_the_path_of_its_first_unusable_value() {
    let cases = [
        (json!({"unknown": 1}), "/"),
        (json!({"bootstrap_servers": []}), "/bootstrap_servers"),
        (
            json!({"bootstrap_servers": ["no-port"]}),
            "/bootstrap_servers",
        ),
        (
            json!({"bootstrap_servers": ["host:0"]}),
            "/bootstrap_servers",
        ),
        (
            json!({"bootstrap_servers": ["host:70000"]}),
            "/bootstrap_servers",
        ),
        (
            json!({"bootstrap_servers": ["::1:9092"]}),
            "/bootstrap_servers",
        ),
        (
            json!({"bootstrap_servers": ["a:9092", "a:9092"]}),
            "/bootstrap_servers",
        ),
        (json!({"bootstrap_servers": [7]}), "/bootstrap_servers"),
        (json!({"topic": ""}), "/topic"),
        (json!({"topic": "has space"}), "/topic"),
        (json!({"topic": ".."}), "/topic"),
        (json!({"topic": "a".repeat(250)}), "/topic"),
        (json!({"tls": "yes"}), "/tls"),
        (json!({"message_key": "hash"}), "/message_key"),
        (json!({"compression": "lz4"}), "/compression"),
        (json!({"compression": "zstd"}), "/compression"),
        (json!({"max_message_bytes": 10}), "/max_message_bytes"),
        (json!({"batch_max_records": 0}), "/batch_max_records"),
        (json!({"batch_max_records": 10_001}), "/batch_max_records"),
        (
            json!({"request_timeout_seconds": 0}),
            "/request_timeout_seconds",
        ),
        (
            json!({"max_message_bytes": 2_000_000, "batch_max_bytes": 1_000_000}),
            "/batch_max_bytes",
        ),
        (json!({"write_mode": "overwrite"}), "/write_mode"),
        (json!({"schema": {"type": "array"}}), "/schema"),
        (json!({"control_secret": "env:CONTROL"}), "/control_secret"),
        (json!({"control": "somewhere"}), "/control"),
    ];
    for (patch, path) in cases {
        let refused = KafkaDestinationConfig::parse(&document(patch.clone()));
        assert_eq!(refused.err(), Some(path), "{patch}");
    }
    assert_eq!(
        KafkaDestinationConfig::parse(&json!({"type": "kafka", "topic": "raw-events"})).err(),
        Some("/bootstrap_servers")
    );
    assert_eq!(
        KafkaDestinationConfig::parse(&json!({"type": "kafka", "bootstrap_servers": ["a:1"]}))
            .err(),
        Some("/topic")
    );
    assert_eq!(KafkaDestinationConfig::parse(&json!([])).err(), Some("/"));
}

#[test]
fn a_login_needs_all_three_settings_and_names_the_one_that_is_missing() {
    let login = |patch: Value| KafkaDestinationConfig::parse(&document(patch));
    assert_eq!(
        login(json!({"sasl_username": "ingest"})).err(),
        Some("/sasl_mechanism")
    );
    assert_eq!(
        login(json!({"sasl_password_secret": "env:KAFKA_PASSWORD"})).err(),
        Some("/sasl_mechanism")
    );
    assert_eq!(
        login(json!({"sasl_mechanism": "plain"})).err(),
        Some("/sasl_username")
    );
    assert_eq!(
        login(json!({"sasl_mechanism": "plain", "sasl_username": "ingest"})).err(),
        Some("/sasl_password_secret")
    );
    assert_eq!(
        login(json!({
            "sasl_mechanism": "gssapi",
            "sasl_username": "u",
            "sasl_password_secret": "env:P"
        }))
        .err(),
        Some("/sasl_mechanism")
    );
    assert_eq!(
        login(json!({
            "sasl_mechanism": "plain",
            "sasl_username": "ingest",
            "sasl_password_secret": "a password"
        }))
        .err(),
        Some("/sasl_password_secret"),
        "a secret is a reference, never the value"
    );
}

#[test]
fn every_mechanism_parses_with_its_login() {
    for (name, mechanism) in [
        ("plain", SaslMechanism::Plain),
        ("scram-sha-256", SaslMechanism::ScramSha256),
        ("scram-sha-512", SaslMechanism::ScramSha512),
    ] {
        let cfg = KafkaDestinationConfig::parse(&document(json!({
            "sasl_mechanism": name,
            "sasl_username": "ingest",
            "sasl_password_secret": "env:KAFKA_PASSWORD",
        })))
        .expect("parses");
        let sasl = cfg.sasl.expect("a login");
        assert_eq!(sasl.mechanism, mechanism);
        assert_eq!(sasl.username, "ingest");
        assert_eq!(sasl.password_secret, "env:KAFKA_PASSWORD");
    }
}

#[test]
fn a_login_in_clear_text_goes_only_to_a_broker_on_this_machine() {
    let login = json!({
        "sasl_mechanism": "plain",
        "sasl_username": "ingest",
        "sasl_password_secret": "env:KAFKA_PASSWORD",
        "tls": false,
    });
    assert_eq!(
        KafkaDestinationConfig::parse(&document(login.clone())).err(),
        Some("/tls")
    );
    let mut local = login.clone();
    local["bootstrap_servers"] = json!(["localhost:9092", "127.0.0.1:9093", "[::1]:9094"]);
    assert!(KafkaDestinationConfig::parse(&document(local)).is_ok());
    let mut mixed = login;
    mixed["bootstrap_servers"] = json!(["localhost:9092", "broker-1.example:9092"]);
    assert_eq!(
        KafkaDestinationConfig::parse(&document(mixed)).err(),
        Some("/tls")
    );
    // Without a login, plain text to another host is the operator's choice.
    assert!(KafkaDestinationConfig::parse(&document(json!({"tls": false}))).is_ok());
}

#[test]
fn the_bounds_and_the_choices_of_the_document_are_read() {
    let cfg = KafkaDestinationConfig::parse(&document(json!({
        "message_key": "none",
        "compression": "snappy",
        "max_message_bytes": 4096,
        "batch_max_records": 10,
        "batch_max_bytes": 8192,
        "request_timeout_seconds": 5,
    })))
    .expect("parses");
    assert_eq!(cfg.message_key, MessageKey::None);
    assert_eq!(cfg.compression, Compression::Snappy);
    assert_eq!(cfg.max_message_bytes, 4096);
    assert_eq!(cfg.batch_max_records, 10);
    assert_eq!(cfg.batch_max_bytes, 8192);
    assert_eq!(cfg.request_timeout.as_secs(), 5);
    // A larger message bound lifts the default of the batch bound with it.
    let large = KafkaDestinationConfig::parse(&document(json!({"max_message_bytes": 4_000_000})))
        .expect("parses");
    assert_eq!(large.batch_max_bytes, 4_000_000);
}

// ---- the contract -------------------------------------------------------------------------------

fn contract() -> std::sync::Arc<dyn runnel_core::destinations::DestinationContract> {
    let _ = register_destination();
    runnel_core::destinations::registered("kafka")
        .expect("the destination is registered")
        .contract
        .clone()
}

fn selection(sync_mode: &str) -> StreamSelection {
    StreamSelection {
        index: 0,
        name: Some("items".to_owned()),
        sync_mode: Some(sync_mode.to_owned()),
        primary_key: Ok(None),
        cursor: None,
    }
}

#[test]
fn a_refusal_carries_a_registered_diagnostic_and_the_path_of_the_value() {
    let contract = contract();
    let refused = contract.validate(&document(json!({"compression": "lz4"})), &[]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].code, "RNL-KAFKA-DESTINATION-INVALID");
    assert_eq!(refused[0].path, "/compression");
    assert!(runnel_core::diagnostic_registry::lookup(refused[0].code).is_some());
    assert!(contract.load(&document(json!({"topic": ""}))).is_err());
    assert!(contract.load(&document(json!({}))).is_ok());
}

#[test]
fn an_incremental_stream_without_a_control_location_names_the_setting_that_is_missing() {
    let refused = contract().validate(&document(json!({})), &[selection("incremental")]);
    assert_eq!(refused.len(), 1);
    assert_eq!(refused[0].code, "RNL-SYNC-DESTINATION-INCOMPATIBLE");
    assert_eq!(refused[0].path, "/control");
    assert!(runnel_core::diagnostic_registry::lookup(refused[0].code).is_some());
    let full = contract().validate(&document(json!({})), &[selection("full_refresh")]);
    assert!(full.is_empty(), "{full:?}");
}

#[test]
fn the_fields_the_adapter_allows_are_the_fields_its_specification_lists() {
    let contract = contract();
    let specification = contract.specification().expect("a specification");
    let mut listed: Vec<&str> = specification["connection_specification"]["properties"]
        .as_object()
        .expect("properties")
        .keys()
        .map(String::as_str)
        .collect();
    listed.sort_unstable();
    let mut allowed: Vec<&str> = contract.allowed_fields().to_vec();
    allowed.sort_unstable();
    assert_eq!(listed, allowed);
    assert_eq!(
        specification["connection_specification"]["properties"]["sasl_password_secret"]["secret"],
        json!(true)
    );
}

// ---- the message ---------------------------------------------------------------------------------

#[test]
fn a_row_carries_every_control_column_and_the_whole_record() {
    let record = json!({"id": 41, "name": "forty-one", "extra": {"nested": [1, 2]}});
    let message = encoded(&record, 3);
    let row = row_of(&message);
    for column in CONTROL_COLUMNS {
        assert!(
            row.get(column.name).is_some(),
            "{} is in the row",
            column.name
        );
    }
    assert_eq!(row[PAYLOAD_COLUMN], record);
    assert_eq!(row[GENERATION_ID_COLUMN], json!(7));
    assert_eq!(row[META_COLUMN]["run_id"], json!("run-1"));
    // The record ID is the one the shared derivation gives the row at that position.
    let canonical = runnel_core::output_contract::canonical_json(&record).unwrap();
    let expected = ControlValues::derive(&RowInput {
        stream_index: 0,
        record_index: 3,
        canonical: &canonical,
        extracted_at: context().extracted_at,
        context: Some(&context()),
        content_identity: false,
        changes: &[],
    })
    .unwrap();
    assert_eq!(row[RAW_ID_COLUMN], json!(expected.raw_id.to_string()));
    // The columns are the contract's and one more, the payload: none is invented.
    assert_eq!(
        row.as_object().unwrap().len(),
        CONTROL_COLUMNS.len() + 1,
        "{row}"
    );
}

#[test]
fn the_instants_are_millisecond_texts_in_utc() {
    let row = row_of(&encoded(&json!({"id": 1}), 0));
    let extracted = row[runnel_core::output_contract::EXTRACTED_AT_COLUMN]
        .as_str()
        .unwrap();
    let loaded = row[runnel_core::output_contract::LOADED_AT_COLUMN]
        .as_str()
        .unwrap();
    assert_eq!(extracted, "2026-05-28T20:26:40.000Z");
    assert_eq!(loaded, "2026-05-28T20:26:45.000Z");
}

#[test]
fn a_number_keeps_the_token_the_source_sent() {
    let record: Value =
        serde_json::from_str(r#"{"id": 1, "amount": 1.10, "big": 12345678901234567890123}"#)
            .unwrap();
    let text = String::from_utf8(encoded(&record, 0).value).unwrap();
    assert!(text.contains("1.10"), "{text}");
    assert!(text.contains("12345678901234567890123"), "{text}");
}

#[test]
fn the_headers_name_the_stream_and_the_run() {
    let message = encoded(&json!({"id": 1}), 0);
    assert_eq!(header(&message, STREAM_HEADER), b"[null,\"items\"]");
    assert_eq!(header(&message, RUN_HEADER), b"run-1");
    assert_eq!(message.headers.len(), 2);
    assert_eq!(message.timestamp, context().extracted_at);
}

#[test]
fn a_retry_of_a_run_encodes_the_same_message_for_the_same_row() {
    let record = json!({"id": 5, "name": "five"});
    assert_eq!(encoded(&record, 2), encoded(&record, 2));
    assert_ne!(
        row_of(&encoded(&record, 2))[RAW_ID_COLUMN],
        row_of(&encoded(&record, 3))[RAW_ID_COLUMN]
    );
}

#[test]
fn a_message_over_the_bound_is_refused_before_anything_is_sent() {
    let record = json!({"id": 1, "text": "x".repeat(2_000)});
    let refused = encode_message(&record, &context(), 0, 0, &key_of_id(), 1_024);
    assert!(matches!(refused, Err(ExecutionError::Sink)));
}

#[test]
fn the_key_is_the_primary_key_of_the_record() {
    let record = json!({"id": 41, "code": "A-7", "ids": {"inner": 9}, "none": null, "empty": ""});
    let path = |parts: &[&str]| {
        parts
            .iter()
            .map(|part| (*part).to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        message_key(&record, &[path(&["code"])]),
        Some(b"A-7".to_vec())
    );
    assert_eq!(message_key(&record, &[path(&["id"])]), Some(b"41".to_vec()));
    assert_eq!(
        message_key(&record, &[path(&["ids", "inner"])]),
        Some(b"9".to_vec())
    );
    assert_eq!(
        message_key(&record, &[path(&["id"]), path(&["code"])]),
        Some(b"[41,\"A-7\"]".to_vec())
    );
    assert_eq!(message_key(&record, &[]), None, "a stream with no key");
    assert_eq!(message_key(&record, &[path(&["missing"])]), None);
    assert_eq!(message_key(&record, &[path(&["none"])]), None);
    assert_eq!(message_key(&record, &[path(&["empty"])]), None);
    assert_eq!(
        message_key(&record, &[path(&["id"]), path(&["missing"])]),
        None,
        "one missing part leaves the whole key out"
    );
}

#[test]
fn a_stream_without_a_primary_key_sends_messages_without_a_key() {
    let message = encode_message(&json!({"id": 1}), &context(), 0, 0, &[], 1_000_000).unwrap();
    assert_eq!(message.key, None);
}

// ---- the partition and the batches ---------------------------------------------------------------

#[test]
fn murmur2_is_the_hash_of_the_java_producer() {
    // The vectors of Kafka's own `UtilsTest`, as signed 32-bit integers.
    assert_eq!(murmur2(b"21") as i32, -973_932_308);
    assert_eq!(murmur2(b"foobar") as i32, -790_332_482);
    assert_eq!(murmur2(b"abc") as i32, 479_470_107);
}

#[test]
fn a_key_goes_to_the_partition_the_java_producer_would_choose() {
    // `toPositive(murmur2("21")) % 3` is 0, and the result is the partition at that index.
    assert_eq!(partition_for_key(b"21", &[0, 1, 2]), 0);
    assert_eq!(partition_for_key(b"21", &[10, 20, 30]), 10);
    assert_eq!(partition_for_key(b"anything", &[4]), 4);
}

fn message(key: Option<&str>, value: &str) -> OutgoingMessage {
    OutgoingMessage {
        key: key.map(|key| key.as_bytes().to_vec()),
        value: value.as_bytes().to_vec(),
        headers: Vec::new(),
        timestamp: context().extracted_at,
    }
}

fn unkeyed(count: usize) -> Vec<OutgoingMessage> {
    (0..count)
        .map(|index| message(None, &format!("m{index}")))
        .collect()
}

const WIDE: BatchLimits = BatchLimits {
    max_records: 1_000,
    max_bytes: 1_000_000,
};

#[test]
fn the_messages_of_one_key_share_a_partition_and_keep_their_order() {
    let messages: Vec<OutgoingMessage> = (0..12)
        .map(|index| message(Some(["a", "b", "c"][index % 3]), &format!("m{index}")))
        .collect();
    let batches = plan_batches(&messages, &[0, 1, 2, 3], WIDE);
    let mut seen = std::collections::BTreeMap::new();
    for batch in &batches {
        for position in &batch.positions {
            let key = messages[*position].key.clone().unwrap();
            assert_eq!(*seen.entry(key).or_insert(batch.partition), batch.partition);
        }
        assert!(batch.positions.windows(2).all(|pair| pair[0] < pair[1]));
    }
    let total: usize = batches.iter().map(|batch| batch.positions.len()).sum();
    assert_eq!(total, 12, "every message is in exactly one batch");
}

#[test]
fn messages_without_a_key_spread_over_the_partitions_in_turn() {
    let messages = unkeyed(6);
    let batches = plan_batches(&messages, &[0, 1, 2], WIDE);
    let shape: Vec<(i32, Vec<usize>)> = batches
        .into_iter()
        .map(|batch| (batch.partition, batch.positions))
        .collect();
    assert_eq!(
        shape,
        vec![(0, vec![0, 3]), (1, vec![1, 4]), (2, vec![2, 5])]
    );
}

#[test]
fn a_batch_ends_at_the_record_bound_and_before_the_byte_bound() {
    let messages: Vec<OutgoingMessage> = (0..5).map(|_| message(None, "0123456789")).collect();
    let by_records = plan_batches(
        &messages,
        &[0],
        BatchLimits {
            max_records: 2,
            max_bytes: 1_000_000,
        },
    );
    let sizes: Vec<usize> = by_records
        .iter()
        .map(|batch| batch.positions.len())
        .collect();
    assert_eq!(sizes, vec![2, 2, 1]);
    // Each message is 10 bytes: three fit in 30, a fourth would take the batch past it.
    let by_bytes = plan_batches(
        &messages,
        &[0],
        BatchLimits {
            max_records: 1_000,
            max_bytes: 30,
        },
    );
    let sizes: Vec<usize> = by_bytes.iter().map(|batch| batch.positions.len()).collect();
    assert_eq!(sizes, vec![3, 2]);
}

#[test]
fn a_message_larger_than_the_byte_bound_still_goes_alone() {
    let messages = vec![message(None, "01234567890123456789"), message(None, "x")];
    let batches = plan_batches(
        &messages,
        &[0],
        BatchLimits {
            max_records: 10,
            max_bytes: 5,
        },
    );
    let sizes: Vec<usize> = batches.iter().map(|batch| batch.positions.len()).collect();
    assert_eq!(sizes, vec![1, 1]);
}

#[test]
fn a_topic_with_no_partition_gets_no_batch() {
    assert!(plan_batches(&[message(None, "x")], &[], WIDE).is_empty());
    assert!(plan_batches(&[], &[0], WIDE).is_empty());
}

// ---- the sending ---------------------------------------------------------------------------------

#[derive(Default)]
struct FakeProducer {
    partitions: Vec<i32>,
    /// The attempt (counted from 0) that fails, when one does.
    fail_attempt: Option<usize>,
    attempts: usize,
    sent: Vec<(i32, Vec<OutgoingMessage>)>,
}

impl FakeProducer {
    fn with_partitions(partitions: &[i32]) -> Self {
        Self {
            partitions: partitions.to_vec(),
            ..Self::default()
        }
    }
}

impl TopicProducer for FakeProducer {
    fn partitions(&mut self, _: &str) -> Result<Vec<i32>, ProduceFailure> {
        if self.partitions.is_empty() {
            Err(ProduceFailure::UnknownTopic)
        } else {
            Ok(self.partitions.clone())
        }
    }

    fn send(
        &mut self,
        _: &str,
        partition: i32,
        batch: &[&OutgoingMessage],
    ) -> Result<(), ProduceFailure> {
        let attempt = self.attempts;
        self.attempts += 1;
        if self.fail_attempt == Some(attempt) {
            return Err(ProduceFailure::TimedOut);
        }
        let members = batch.iter().map(|message| (*message).clone()).collect();
        self.sent.push((partition, members));
        Ok(())
    }
}

fn small_batches() -> KafkaDestinationConfig {
    KafkaDestinationConfig::parse(&document(json!({"batch_max_records": 2}))).unwrap()
}

fn never_stopped() -> impl FnMut() -> Result<(), Stop> {
    || Ok(())
}

#[test]
fn every_batch_is_acknowledged_before_the_count_is_reported() {
    let messages = unkeyed(5);
    let mut producer = FakeProducer::with_partitions(&[0]);
    let count = publish_stream(
        &mut producer,
        &small_batches(),
        &messages,
        &mut never_stopped(),
    );
    assert_eq!(count, Ok(5));
    let sizes: Vec<usize> = producer.sent.iter().map(|(_, batch)| batch.len()).collect();
    assert_eq!(sizes, vec![2, 2, 1]);
}

#[test]
fn a_failed_batch_stops_the_run_and_the_earlier_batches_stay_sent() {
    let messages = unkeyed(5);
    let mut producer = FakeProducer::with_partitions(&[0]);
    producer.fail_attempt = Some(1);
    let count = publish_stream(
        &mut producer,
        &small_batches(),
        &messages,
        &mut never_stopped(),
    );
    assert_eq!(count, Err(Stop::Failed));
    assert_eq!(
        producer.attempts, 2,
        "no batch is sent after the failed one"
    );
    assert_eq!(
        producer.sent.len(),
        1,
        "the first batch was acknowledged and stays"
    );
}

#[test]
fn a_cancelled_run_sends_no_further_batch() {
    let messages = unkeyed(5);
    let mut producer = FakeProducer::with_partitions(&[0]);
    let mut calls = 0;
    let mut check = || {
        calls += 1;
        if calls > 1 {
            Err(Stop::Cancelled)
        } else {
            Ok(())
        }
    };
    let count = publish_stream(&mut producer, &small_batches(), &messages, &mut check);
    assert_eq!(count, Err(Stop::Cancelled));
    assert_eq!(producer.sent.len(), 1);
}

#[test]
fn a_topic_that_does_not_exist_fails_before_any_message_is_sent() {
    let messages = vec![message(None, "m0")];
    let mut producer = FakeProducer::default();
    let count = publish_stream(
        &mut producer,
        &small_batches(),
        &messages,
        &mut never_stopped(),
    );
    assert_eq!(count, Err(Stop::Failed));
    assert_eq!(producer.attempts, 0);
    // Even a run with nothing to send finds out that the topic is not there.
    let empty = publish_stream(&mut producer, &small_batches(), &[], &mut never_stopped());
    assert_eq!(empty, Err(Stop::Failed));
}

#[test]
fn a_run_with_no_message_sends_nothing_and_counts_none() {
    let mut producer = FakeProducer::with_partitions(&[0, 1]);
    let count = publish_stream(&mut producer, &small_batches(), &[], &mut never_stopped());
    assert_eq!(count, Ok(0));
    assert_eq!(producer.attempts, 0);
}

// ---- the failure a run notes ----------------------------------------------------------------------

/// What the thread noted for the run that just failed, taken so the next test starts clean.
fn noted_failure() -> runnel_core::sources::failure::StepFailure {
    runnel_core::sources::failure::take_failure().expect("the failure is noted")
}

/// A note holds a component, a step, a code and a closed reason, and nothing of the document or the
/// brokers: not the topic, not an address.
fn assert_no_value_in(noted: &runnel_core::sources::failure::StepFailure) {
    let text = format!("{noted:?}");
    for value in ["raw-events", "broker-1", "example", "9092", "m0"] {
        assert!(!text.contains(value), "the note holds {value}: {text}");
    }
    assert!(runnel_core::sources::failure::is_safe_token(noted.step));
    assert!(runnel_core::sources::failure::is_safe_token(
        noted.component
    ));
}

#[test]
fn a_batch_the_brokers_did_not_acknowledge_notes_its_step_and_reason_class_and_no_text() {
    let _ = runnel_core::sources::failure::take_failure();
    let messages = unkeyed(5);
    let mut producer = FakeProducer::with_partitions(&[0]);
    producer.fail_attempt = Some(1);
    let count = publish_stream(
        &mut producer,
        &small_batches(),
        &messages,
        &mut never_stopped(),
    );
    assert_eq!(count, Err(Stop::Failed));
    let noted = noted_failure();
    assert_eq!(noted.component, "kafka");
    assert_eq!(noted.step, "batch_send");
    assert_eq!(noted.reason, Some("timeout"));
    assert_eq!(noted.code, "RNL-EXECUTION-SINK");
    assert_no_value_in(&noted);
}

#[test]
fn a_topic_that_is_not_there_notes_the_partition_step_with_the_not_found_class() {
    let _ = runnel_core::sources::failure::take_failure();
    let mut producer = FakeProducer::default();
    let count = publish_stream(
        &mut producer,
        &small_batches(),
        &[message(None, "m0")],
        &mut never_stopped(),
    );
    assert_eq!(count, Err(Stop::Failed));
    let noted = noted_failure();
    assert_eq!(noted.step, "topic_partitions");
    assert_eq!(noted.reason, Some("not_found"));
    assert_no_value_in(&noted);
}

#[test]
fn a_cancelled_run_notes_nothing() {
    let _ = runnel_core::sources::failure::take_failure();
    let mut producer = FakeProducer::with_partitions(&[0]);
    let mut check = || -> Result<(), Stop> { Err(Stop::Cancelled) };
    let count = publish_stream(&mut producer, &small_batches(), &unkeyed(2), &mut check);
    assert_eq!(count, Err(Stop::Cancelled));
    assert_eq!(runnel_core::sources::failure::take_failure(), None);
}

#[test]
fn every_broker_failure_has_a_class_in_the_closed_set() {
    for failure in [
        ProduceFailure::Unreachable,
        ProduceFailure::TimedOut,
        ProduceFailure::UnknownTopic,
        ProduceFailure::Unconfirmed,
    ] {
        assert!(
            runnel_core::destinations::signals::Reason::of_label(failure.reason()).is_some(),
            "{failure:?}"
        );
    }
    for step in crate::steps::STEPS {
        assert!(runnel_core::sources::failure::is_safe_token(step), "{step}");
    }
}

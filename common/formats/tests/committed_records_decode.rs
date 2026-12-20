//! Host-only coverage for the verified committed-object decoder.
use runnel_core::{
    commit::*,
    date_partitioning,
    execution::{DestinationFormat, ExecutionError, NeverCancelled, ObjectPort},
};
use runnel_formats::{BatchLimits, ConfiguredRecordSink, decode_committed_records};
use serde_json::{Value, json};

#[allow(dead_code)]
#[path = "date_partitioning/support.rs"]
mod support;
use support::*;
#[allow(dead_code)]
#[path = "date_partitioning/execution.rs"]
mod execution;
use execution::*;

#[test]
fn verifies_committed_schema_and_bounds_both_formats() {
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut project = Project::new("bounded-decode", name, "append", false, true);
        project.destination["schema"] =
            json!({"type":"object","additionalProperties":true,"properties":{}});
        project.destination["date_partitioning"] =
            json!({"source_path":["updated_at"],"source_type":"date-time","fallback_invalid":true});
        let mut store = Store::new(&format!("bounded-decode-{name}"));
        let loaded = project.load().unwrap();
        let (manifest, _) = run_parts(
            &loaded,
            &mut store,
            ("run", "attempt"),
            &mut Http::rows(vec![
                json!({"id":1,"updated_at":null}),
                json!({"id":2,"updated_at":"bad"}),
            ]),
            &mut Time::new("2026-11-02T00:00:00Z"),
            &NeverCancelled,
            10,
        )
        .unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
        let view = store.visible();
        assert_eq!(view.objects.len(), 1);
        let document = read_schema_document(&mut store, "conn", &view.identity.schema, TIMEOUT)
            .unwrap()
            .unwrap();
        let bytes = store.output_bytes(&view.objects[0]);
        let decode = |bytes: &[u8], doc: &Value, max_bytes, rows, memory| {
            decode_committed_records(format, bytes, doc, &view.identity, max_bytes, rows, memory)
        };
        let records = decode(&bytes, &document, bytes.len(), 2, MAX_BYTES).unwrap();
        assert_eq!(records.len(), 2);
        let payloads: Vec<Value> = records
            .iter()
            .map(|row| serde_json::from_str(row["_runnel_record_json"].as_str().unwrap()).unwrap())
            .collect();
        assert_eq!(payloads[0]["updated_at"], Value::Null);
        assert_eq!(payloads[1]["updated_at"], "bad");
        for (cap, rows, memory) in [
            (bytes.len() - 1, 2, MAX_BYTES),
            (bytes.len(), 1, MAX_BYTES),
            (bytes.len(), 2, 1),
        ] {
            assert_eq!(
                decode(&bytes, &document, cap, rows, memory),
                Err(ExecutionError::Budget)
            );
        }
        let mut wrong_document = document.clone();
        wrong_document["unexpected"] = json!(true);
        assert_eq!(
            decode(&bytes, &wrong_document, bytes.len(), 2, MAX_BYTES),
            Err(ExecutionError::Unsupported)
        );
        let mut wrong_identity = view.identity.clone();
        wrong_identity.format = "wrong".into();
        assert_eq!(
            decode_committed_records(
                format,
                &bytes,
                &document,
                &wrong_identity,
                bytes.len(),
                2,
                MAX_BYTES
            ),
            Err(ExecutionError::Unsupported)
        );
        // A header alone cannot contain an Avro schema or a Parquet footer.
        // Digest and generation verification remain the store's responsibility.
        let truncated = &bytes[..4];
        assert!(decode(truncated, &document, truncated.len(), 2, MAX_BYTES).is_err());

        // Batched decode emits rows in multiple chunks matching decode_committed_records.
        let mut batches = Vec::new();
        runnel_formats::decode_committed_records_batched(
            format,
            &bytes,
            &document,
            &view.identity,
            bytes.len(),
            2,
            MAX_BYTES,
            1,
            |batch| {
                batches.push(batch.to_vec());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(batches.len(), 2);
        let flattened: Vec<_> = batches.into_iter().flatten().collect();
        assert_eq!(
            flattened,
            decode(&bytes, &document, bytes.len(), 2, MAX_BYTES).unwrap()
        );
    }
}

#[test]
fn arrow_batches_of_a_committed_object_are_the_typed_rows_of_its_json_decode() {
    // Room for the object, the bounds of its column pages, one decoded batch and the schema
    // workspace of a typed table.
    const MEMORY: usize = 64 << 20;
    for (format, name) in [
        (DestinationFormat::Avro, "avro"),
        (DestinationFormat::Parquet, "parquet"),
    ] {
        let mut project = Project::new("batch-decode", name, "append", false, true);
        project.destination["schema"] = json!({
            "type": "object",
            "additionalProperties": true,
            "properties": {
                "id": {"type": "integer"},
                "name": {"type": "string"},
                "amount": {"type": "number"},
                "active": {"type": "boolean"}
            }
        });
        project.destination["date_partitioning"] =
            json!({"source_path":["updated_at"],"source_type":"date-time","fallback_invalid":true});
        let mut store = Store::new(&format!("batch-decode-{name}"));
        let loaded = project.load().unwrap();
        let (manifest, _) = run_parts(
            &loaded,
            &mut store,
            ("run", "attempt"),
            &mut Http::rows(vec![
                json!({"id":1,"name":"a","amount":1.5,"active":true,"updated_at":null,"extra":{"k":1}}),
                json!({"id":2,"name":null,"amount":null,"active":false,"updated_at":"bad"}),
                json!({"id":3,"updated_at":null}),
            ]),
            &mut Time::new("2026-11-02T00:00:00Z"),
            &NeverCancelled,
            10,
        )
        .unwrap();
        assert_eq!(manifest.status, TerminalStatus::Succeeded);
        let view = store.visible();
        assert_eq!(view.objects.len(), 1);
        let document = read_schema_document(&mut store, "conn", &view.identity.schema, TIMEOUT)
            .unwrap()
            .unwrap();
        let bytes = store.output_bytes(&view.objects[0]);
        let rows = decode_committed_records(
            format,
            &bytes,
            &document,
            &view.identity,
            bytes.len(),
            3,
            MEMORY,
        )
        .unwrap();
        assert_eq!(rows.len(), 3);
        let typed = |rows: &[Value]| {
            runnel_formats::committed_records_batch(format, &document, &view.identity, rows)
                .unwrap()
        };
        let batches_of = |batch_rows: usize, max_records: usize, memory: usize| {
            let mut batches = Vec::new();
            runnel_formats::decode_committed_batches(
                format,
                bytes.clone(),
                &document,
                &view.identity,
                bytes.len(),
                max_records,
                memory,
                batch_rows,
                |batch| {
                    batches.push(batch.clone());
                    Ok(())
                },
            )
            .map(|count| (count, batches))
        };

        // One batch for the whole object: the batch of every decoded row, schema included.
        let (count, whole) = batches_of(1_000, 3, MEMORY).unwrap();
        assert_eq!(count, 3);
        assert_eq!(whole, [typed(&rows)], "{name}");
        // One row a batch: each batch is the typed batch of its row, in object order.
        let (count, single) = batches_of(1, 3, MEMORY).unwrap();
        assert_eq!(count, 3);
        assert_eq!(single.len(), 3);
        for (batch, row) in single.iter().zip(&rows) {
            assert_eq!(batch, &typed(std::slice::from_ref(row)), "{name}");
        }
        // The bounds of the JSON decode hold.
        assert_eq!(
            batches_of(1_000, 2, MEMORY).map(|(count, _)| count),
            Err(ExecutionError::Budget)
        );
        assert_eq!(
            batches_of(1_000, 3, 1).map(|(count, _)| count),
            Err(ExecutionError::Budget)
        );
        // An error of the caller's stops the decode and is returned as it is.
        let stopped = runnel_formats::decode_committed_batches(
            format,
            bytes.clone(),
            &document,
            &view.identity,
            bytes.len(),
            3,
            MEMORY,
            1,
            |_| Err(ExecutionError::Cancelled),
        );
        assert_eq!(stopped, Err(ExecutionError::Cancelled));
    }
}

use super::*;

#[test]
fn supported_text_decoders_match_the_offline_conformance_corpus() {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/response-decoder-cases.json"
    ))
    .unwrap();
    for case in cases.as_array().unwrap() {
        let manifest = serde_json::json!({"decoder": case["decoder"]});
        let decoder = json_decoder(&manifest).unwrap();
        let mut expanded = 0;
        let decoded = decoder
            .decode(
                case["body"].as_str().unwrap().as_bytes(),
                10,
                1024,
                &mut expanded,
            )
            .unwrap_or_else(|error| panic!("{}: {error}", case["name"]));
        assert_eq!(decoded, case["decoded"], "{}", case["name"]);
    }
}

#[test]
fn a_tab_delimiter_written_as_backslash_t_is_one_tab() {
    for written in ["\\t", "\t"] {
        let decoder = json_decoder(&serde_json::json!({"decoder": {
            "type":"CsvDecoder","delimiter":written
        }}))
        .unwrap();
        let mut expanded = 0;
        assert_eq!(
            decoder
                .decode(b"id\tname\n7\tBea\n", 10, 100, &mut expanded)
                .unwrap(),
            serde_json::json!([{"id":"7","name":"Bea"}])
        );
    }
}

#[test]
fn gzip_and_zip_decoders_enforce_the_expanded_byte_budget() {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;

    let plain = b"{\"id\":1}\n{\"id\":2}\n";
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(plain).unwrap();
    let gzip = gzip.finish().unwrap();
    let gzip_decoder = json_decoder(&serde_json::json!({"decoder": {
        "type":"GzipDecoder",
        "decoder":{"type":"JsonlDecoder"}
    }}))
    .unwrap();
    let expected = serde_json::json!([{"id":1},{"id":2}]);
    let mut expanded = 0;
    assert_eq!(
        gzip_decoder
            .decode(&gzip, 10, plain.len(), &mut expanded)
            .unwrap(),
        expected
    );
    let mut expanded = 0;
    assert_eq!(
        gzip_decoder.decode(&gzip, 10, plain.len() - 1, &mut expanded),
        Err(ExecutionError::Budget)
    );

    let cursor = std::io::Cursor::new(Vec::new());
    let mut archive = zip::ZipWriter::new(cursor);
    let options = zip::write::SimpleFileOptions::default();
    archive.start_file("first.jsonl", options).unwrap();
    archive.write_all(b"{\"id\":1}\n").unwrap();
    archive.start_file("second.jsonl", options).unwrap();
    archive.write_all(b"{\"id\":2}\n").unwrap();
    let archive = archive.finish().unwrap().into_inner();
    let zip_decoder = json_decoder(&serde_json::json!({"decoder": {
        "type":"ZipfileDecoder",
        "decoder":{"type":"JsonlDecoder"}
    }}))
    .unwrap();
    let uncompressed_len = b"{\"id\":1}\n{\"id\":2}\n".len();
    let mut expanded = 0;
    assert_eq!(
        zip_decoder
            .decode(&archive, 10, uncompressed_len, &mut expanded)
            .unwrap(),
        expected
    );
    let mut expanded = 0;
    assert_eq!(
        zip_decoder.decode(&archive, 10, uncompressed_len - 1, &mut expanded),
        Err(ExecutionError::Budget)
    );
}

/// Hands out one byte per read, the worst case for look-ahead across buffer edges.
struct Trickle<'a>(&'a [u8]);
impl Read for Trickle<'_> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let Some((first, rest)) = self.0.split_first() else {
            return Ok(0);
        };
        if out.is_empty() {
            return Ok(0);
        }
        out[0] = *first;
        self.0 = rest;
        Ok(1)
    }
}

fn each(
    decoder: &Decoder,
    body: &[u8],
    max_records: usize,
    max_bytes: usize,
    record_bytes: usize,
) -> Result<Vec<Value>> {
    let mut reader = Buffered::new(Trickle(body), 16);
    let mut records = Vec::new();
    decoder.decode_each(
        &mut reader,
        &StreamLimits {
            max_records,
            max_bytes,
            record_bytes,
            path: &[],
            memory: None,
            probes: None,
        },
        &Cell::new(0),
        &mut |record| {
            records.push(record);
            Ok(())
        },
    )?;
    Ok(records)
}

#[test]
fn incremental_decoding_yields_the_buffered_records_for_the_corpus() {
    let cases: Value = serde_json::from_str(include_str!(
        "../../../../tests/fixtures/response-decoder-cases.json"
    ))
    .unwrap();
    let mut compared = 0;
    for case in cases.as_array().unwrap() {
        let decoder = json_decoder(&serde_json::json!({"decoder": case["decoder"]})).unwrap();
        if !decoder.incremental() {
            continue;
        }
        let body = case["body"].as_str().unwrap().as_bytes();
        assert_eq!(
            Value::Array(each(&decoder, body, 10, 1024, 1024).unwrap()),
            case["decoded"],
            "{}",
            case["name"]
        );
        compared += 1;
    }
    assert!(compared >= 4, "{compared}");
}

#[test]
fn incremental_csv_keeps_the_strict_grammar_across_read_boundaries() {
    let decoder = json_decoder(&serde_json::json!({"decoder": {"type":"CsvDecoder"}})).unwrap();
    let good = b"id,name\r\n1,\"a \"\"quoted\"\", \r\n line\"\r\n2,plain";
    assert_eq!(
        each(&decoder, good, 10, 1024, 1024).unwrap(),
        vec![
            serde_json::json!({"id":"1","name":"a \"quoted\", \r\n line"}),
            serde_json::json!({"id":"2","name":"plain"})
        ]
    );
    for bad in [
        &b"id,name\n1,\"open"[..],
        &b"id,name\n1,x\"y\n"[..],
        &b"id,name\n1,\"x\"y\n"[..],
        &b"id,id\n1,2\n"[..],
        &b"id,name\n1\n"[..],
        &b"id,name\n1,\xff\n"[..],
    ] {
        assert_eq!(
            each(&decoder, bad, 10, 1024, 1024),
            Err(ExecutionError::Response),
            "{:?}",
            String::from_utf8_lossy(bad)
        );
    }
    assert_eq!(
        each(&decoder, b"id\n1\n2\n3\n", 2, 1024, 1024),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        each(&decoder, b"", 2, 1024, 1024).unwrap(),
        Vec::<Value>::new()
    );
}

#[test]
fn an_indivisible_oversized_record_is_refused_by_every_incremental_decoder() {
    let wide = "x".repeat(4096);
    for (decoder, body) in [
        (
            serde_json::json!({"type":"JsonlDecoder"}),
            format!("{{\"id\":1}}\n{{\"blob\":\"{wide}\"}}\n"),
        ),
        (
            serde_json::json!({"type":"CsvDecoder"}),
            format!("id\n1\n{wide}\n"),
        ),
        (
            serde_json::json!({"type":"JsonItemsDecoder","items_path":"items"}),
            format!("{{\"items\":[{{\"id\":1}},{{\"blob\":\"{wide}\"}}]}}"),
        ),
        (
            serde_json::json!({"type":"IterableDecoder"}),
            format!("short\n{wide}\n"),
        ),
    ] {
        let decoder = json_decoder(&serde_json::json!({ "decoder": decoder })).unwrap();
        let mut delivered = 0;
        let mut reader = Buffered::new(Trickle(body.as_bytes()), 16);
        let result = decoder.decode_each(
            &mut reader,
            &StreamLimits {
                max_records: 10,
                max_bytes: 1 << 20,
                record_bytes: 1024,
                path: &[],
                memory: None,
                probes: None,
            },
            &Cell::new(0),
            &mut |_| {
                delivered += 1;
                Ok(())
            },
        );
        assert_eq!(result, Err(ExecutionError::Budget));
        assert_eq!(
            delivered, 1,
            "records before the oversized one were delivered"
        );
    }
}

#[test]
fn incremental_gzip_enforces_the_expanded_budget_and_passes_plain_bodies_through() {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;
    let plain = b"{\"id\":1}\n{\"id\":2}\n";
    let mut gzip = GzEncoder::new(Vec::new(), Compression::default());
    gzip.write_all(plain).unwrap();
    let first = gzip.finish().unwrap();
    let mut second = GzEncoder::new(Vec::new(), Compression::default());
    second.write_all(b"{\"id\":3}\n").unwrap();
    let mut members = first.clone();
    members.extend(second.finish().unwrap());
    let decoder = json_decoder(&serde_json::json!({"decoder": {
        "type":"GzipDecoder", "decoder":{"type":"JsonlDecoder"}
    }}))
    .unwrap();
    assert_eq!(
        each(&decoder, &first, 10, plain.len(), 1024).unwrap(),
        vec![serde_json::json!({"id":1}), serde_json::json!({"id":2})]
    );
    assert_eq!(
        each(&decoder, &members, 10, 1 << 20, 1024).unwrap().len(),
        3,
        "concatenated members are all read"
    );
    assert_eq!(
        each(&decoder, &first, 10, plain.len() - 1, 1024),
        Err(ExecutionError::Budget)
    );
    assert_eq!(
        each(&decoder, plain, 10, 8, 1024).unwrap().len(),
        2,
        "a body without the magic bytes goes to the inner decoder as is"
    );
    assert_eq!(
        each(&decoder, &first[..first.len() - 6], 10, 1 << 20, 1024).map(|r| r.len()),
        Err(ExecutionError::Response),
        "a truncated member is a failed page, never a short one"
    );
}

#[test]
fn a_budgeted_buffered_decode_refuses_before_the_tree_is_whole() {
    let decoder = Decoder::Json;
    let body = format!(
        "[{}]",
        vec!["{\"id\":1,\"name\":\"abcdefgh\"}"; 20_000].join(",")
    );
    let small = MemoryBudget::new(256 * 1024);
    assert_eq!(
        decoder
            .decode_budgeted(body.as_bytes(), 1, body.len(), &mut 0, &small)
            .err(),
        Some(ExecutionError::Budget)
    );
    assert_eq!(small.used(), 0, "a refused document holds nothing");
    let roomy = MemoryBudget::new(64 * 1024 * 1024);
    let (value, permit) = decoder
        .decode_budgeted(body.as_bytes(), 1, body.len(), &mut 0, &roomy)
        .unwrap();
    assert_eq!(value.as_array().unwrap().len(), 20_000);
    assert!(
        permit.bytes() > body.len(),
        "the tree costs more than the text"
    );
    drop(permit);
    assert_eq!(roomy.used(), 0);
}

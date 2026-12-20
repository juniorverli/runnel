use super::*;
use crate::destinations::StreamSelection;
use serde_json::json;

/// A valid object destination with `options` added to it.
fn document(format: &str, options: Value) -> Value {
    let mut document = json!({
        "type": "gcs",
        "bucket": "example",
        "format": format,
        "write_mode": "append",
        "schema": {"type": "object"}
    });
    if let Value::Object(entries) = options {
        document.as_object_mut().unwrap().extend(entries);
    }
    document
}

fn streams() -> Vec<StreamSelection> {
    vec![StreamSelection {
        index: 0,
        name: Some("items".into()),
        sync_mode: Some("full_refresh".into()),
        primary_key: Ok(None),
        cursor: None,
    }]
}

/// The compression refusals of `options`, as the path of each.
fn refused_paths(format: &str, options: Value) -> Vec<String> {
    let document = document(format, options);
    ObjectDestinationContract::new("gcs")
        .validate(&document, &streams())
        .into_iter()
        .inspect(|diagnostic| assert_eq!(diagnostic.code, COMPRESSION_CODE))
        .map(|diagnostic| diagnostic.path)
        .collect()
}

#[test]
fn compression_validation() {
    let cases: [(&str, Value, Option<&str>); 63] = [
        ("avro", json!({}), None),
        ("avro", json!({"compression": "snappy"}), None),
        ("avro", json!({"compression": "none"}), None),
        (
            "avro",
            json!({"compression": "deflate", "compression_level": 6}),
            None,
        ),
        (
            "avro",
            json!({"compression": "deflate", "compression_level": 0}),
            None,
        ),
        (
            "avro",
            json!({"compression": "deflate", "compression_level": 9}),
            None,
        ),
        (
            "avro",
            json!({"compression": "deflate", "compression_level": 5}),
            Some("/compression_level"),
        ),
        (
            "avro",
            json!({"compression": "deflate", "compression_level": 10}),
            Some("/compression_level"),
        ),
        (
            "avro",
            json!({"compression": "zstd", "compression_level": 1}),
            None,
        ),
        (
            "avro",
            json!({"compression": "zstd", "compression_level": 22}),
            None,
        ),
        (
            "avro",
            json!({"compression": "zstd", "compression_level": 0}),
            Some("/compression_level"),
        ),
        (
            "avro",
            json!({"compression": "zstd", "compression_level": 23}),
            Some("/compression_level"),
        ),
        (
            "avro",
            json!({"compression": "zstd", "compression_level": 6.5}),
            Some("/compression_level"),
        ),
        (
            "avro",
            json!({"compression": "zstd", "compression_level": "6"}),
            Some("/compression_level"),
        ),
        ("avro", json!({"compression": "gzip"}), Some("/compression")),
        ("avro", json!({"compression": "lz4"}), Some("/compression")),
        (
            "avro",
            json!({"compression": "brotli"}),
            Some("/compression"),
        ),
        ("avro", json!({"compression": 5}), Some("/compression")),
        (
            "avro",
            json!({"compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "avro",
            json!({"compression": "snappy", "compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "avro",
            json!({"compression": "none", "compression_level": 3}),
            Some("/compression_level"),
        ),
        ("parquet", json!({"compression": "snappy"}), None),
        (
            "parquet",
            json!({"compression": "zstd", "compression_level": 22}),
            None,
        ),
        (
            "parquet",
            json!({"compression": "gzip", "compression_level": 1}),
            None,
        ),
        (
            "parquet",
            json!({"compression": "gzip", "compression_level": 9}),
            None,
        ),
        (
            "parquet",
            json!({"compression": "gzip", "compression_level": 0}),
            Some("/compression_level"),
        ),
        (
            "parquet",
            json!({"compression": "gzip", "compression_level": 10}),
            Some("/compression_level"),
        ),
        ("parquet", json!({"compression": "lz4"}), None),
        ("parquet", json!({"compression": "none"}), None),
        (
            "parquet",
            json!({"compression": "deflate"}),
            Some("/compression"),
        ),
        (
            "parquet",
            json!({"compression": "deflate", "compression_level": 6}),
            Some("/compression"),
        ),
        (
            "parquet",
            json!({"compression": "snappy", "compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "parquet",
            json!({"compression": "lz4", "compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "parquet",
            json!({"compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "parquet",
            json!({"compression": "brotli"}),
            Some("/compression"),
        ),
        (
            "parquet",
            json!({"compression": ["zstd"]}),
            Some("/compression"),
        ),
        ("csv", json!({}), None),
        ("csv", json!({"compression": "none"}), None),
        (
            "csv",
            json!({"compression": "snappy"}),
            Some("/compression"),
        ),
        ("csv", json!({"compression": "zstd"}), Some("/compression")),
        ("csv", json!({"compression": "gzip"}), Some("/compression")),
        ("csv", json!({"compression": "lz4"}), Some("/compression")),
        (
            "csv",
            json!({"compression": "deflate"}),
            Some("/compression"),
        ),
        (
            "csv",
            json!({"compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "csv",
            json!({"compression": "none", "compression_level": 3}),
            Some("/compression_level"),
        ),
        ("jsonl", json!({}), None),
        ("jsonl", json!({"compression": "none"}), None),
        (
            "jsonl",
            json!({"compression": "snappy"}),
            Some("/compression"),
        ),
        (
            "jsonl",
            json!({"compression": "zstd"}),
            Some("/compression"),
        ),
        (
            "jsonl",
            json!({"compression": "gzip"}),
            Some("/compression"),
        ),
        ("jsonl", json!({"compression": "lz4"}), Some("/compression")),
        (
            "jsonl",
            json!({"compression": "deflate"}),
            Some("/compression"),
        ),
        (
            "jsonl",
            json!({"compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "jsonl",
            json!({"compression": "none", "compression_level": 3}),
            Some("/compression_level"),
        ),
        ("orc", json!({}), None),
        ("orc", json!({"compression": "snappy"}), None),
        ("orc", json!({"compression": "zstd"}), None),
        ("orc", json!({"compression": "lz4"}), None),
        ("orc", json!({"compression": "none"}), None),
        ("orc", json!({"compression": "gzip"}), Some("/compression")),
        (
            "orc",
            json!({"compression": "deflate"}),
            Some("/compression"),
        ),
        (
            "orc",
            json!({"compression": "zstd", "compression_level": 3}),
            Some("/compression_level"),
        ),
        (
            "orc",
            json!({"compression_level": 3}),
            Some("/compression_level"),
        ),
    ];
    for (format, options, expected) in cases {
        let paths = refused_paths(format, options.clone());
        match expected {
            None => assert!(paths.is_empty(), "{format} {options}: {paths:?}"),
            Some(path) => assert_eq!(paths, [path], "{format} {options}"),
        }
    }
    // Each absent option keeps the format's default; each named codec takes its default level.
    let mapped =
        |format: &str, options: Value| object_compression(&document(format, options)).unwrap();
    assert_eq!(mapped("avro", json!({})), execution::Compression::Default);
    assert_eq!(
        mapped("avro", json!({"compression": "snappy"})),
        execution::Compression::Snappy
    );
    assert_eq!(
        mapped("avro", json!({"compression": "deflate"})),
        execution::Compression::Deflate(6)
    );
    assert_eq!(
        mapped("avro", json!({"compression": "zstd"})),
        execution::Compression::Zstd(3)
    );
    assert_eq!(
        mapped("parquet", json!({"compression": "gzip"})),
        execution::Compression::Gzip(6)
    );
    assert_eq!(
        mapped(
            "parquet",
            json!({"compression": "zstd", "compression_level": 22})
        ),
        execution::Compression::Zstd(22)
    );
    assert_eq!(
        mapped("parquet", json!({"compression": "lz4"})),
        execution::Compression::Lz4
    );
    assert_eq!(
        mapped("avro", json!({"compression": "none"})),
        execution::Compression::None
    );
    assert_eq!(mapped("csv", json!({})), execution::Compression::Default);
    assert_eq!(mapped("jsonl", json!({})), execution::Compression::Default);
    assert_eq!(
        mapped("jsonl", json!({"compression": "none"})),
        execution::Compression::None
    );
    assert_eq!(mapped("orc", json!({})), execution::Compression::Default);
    assert_eq!(
        mapped("orc", json!({"compression": "snappy"})),
        execution::Compression::Snappy
    );
    assert_eq!(
        mapped("orc", json!({"compression": "zstd"})),
        execution::Compression::Zstd(3)
    );
    assert_eq!(
        mapped("orc", json!({"compression": "lz4"})),
        execution::Compression::Lz4
    );
    assert_eq!(
        mapped("orc", json!({"compression": "none"})),
        execution::Compression::None
    );
    assert_eq!(
        mapped("csv", json!({"compression": "none"})),
        execution::Compression::None
    );
}

#[test]
fn specification_lists_the_codec_enums_per_format() {
    let specification = object_specification("gcs");
    let schema = &specification["connection_specification"];
    assert_eq!(
        schema["properties"]["compression"]["enum"],
        json!(["snappy", "deflate", "zstd", "none", "gzip", "lz4"])
    );
    assert_eq!(schema["properties"]["compression_level"]["maximum"], 22);
    let validator = jsonschema::validator_for(schema).unwrap();
    assert!(validator.is_valid(&document("avro", json!({"compression": "deflate"}))));
    assert!(!validator.is_valid(&document("avro", json!({"compression": "gzip"}))));
    assert!(validator.is_valid(&document("parquet", json!({"compression": "gzip"}))));
    assert!(!validator.is_valid(&document("parquet", json!({"compression": "deflate"}))));
    assert!(validator.is_valid(&document("csv", json!({"compression": "none"}))));
    assert!(!validator.is_valid(&document("csv", json!({"compression": "snappy"}))));
    assert!(!validator.is_valid(&document("csv", json!({"compression": "gzip"}))));
    assert!(validator.is_valid(&document("jsonl", json!({"compression": "none"}))));
    assert!(!validator.is_valid(&document("jsonl", json!({"compression": "snappy"}))));
    assert!(!validator.is_valid(&document("jsonl", json!({"compression": "gzip"}))));
    assert!(validator.is_valid(&document("orc", json!({"compression": "zstd"}))));
    assert!(validator.is_valid(&document("orc", json!({"compression": "lz4"}))));
    assert!(!validator.is_valid(&document("orc", json!({"compression": "gzip"}))));
    assert!(!validator.is_valid(&document("orc", json!({"compression": "deflate"}))));
}

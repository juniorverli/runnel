use super::*;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use chrono::NaiveDate;
use parquet::arrow::ArrowWriter;
use std::{fs, path::Path, sync::Arc};

fn schema() -> Value {
    json!({
        "type": "object",
        "properties": {
            "id": {"type": "integer"},
            "name": {"type": "string"},
        },
        "required": ["id"],
    })
}

/// Writes one Parquet data file with Runnel's own column schema, then the Iceberg metadata
/// that lists it, under `root`. `location` is the absolute URI the metadata will name.
fn write_table(root: &Path, location: &str) -> Vec<IcebergDataFile> {
    let data = root.join("data");
    fs::create_dir_all(&data).unwrap();
    let columns = super::super::parquet_encoding::iceberg_parquet_columns(&schema()).unwrap();
    let batch = RecordBatch::try_new(
        columns.schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec![Some("a"), None])),
            Arc::new(StringArray::from(vec!["{}", "{}"])),
        ],
    )
    .unwrap();
    let path = data.join("part-00000.parquet");
    let mut writer =
        ArrowWriter::try_new(fs::File::create(&path).unwrap(), columns.schema, None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    vec![IcebergDataFile {
        path: format!("{location}/data/part-00000.parquet"),
        record_count: 2,
        file_size_in_bytes: fs::metadata(&path).unwrap().len() as i64,
        partition_day: None,
    }]
}

/// The Iceberg field types of `json_schema`, by column name.
fn types(json_schema: &Value) -> Vec<(String, String)> {
    let schema = iceberg_schema(json_schema).unwrap();
    schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| {
            (
                field["name"].as_str().unwrap().to_owned(),
                field["type"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// FNV-1a over bytes: a fixed digest with no dependency, for the golden pins.
fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325_u64, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

/// The snapshot's objects with the per-process values removed. Avro sync markers are random and
/// the header map is a hash map, so the canonical form pins the decoded header and records.
fn canonical_snapshot(encoded: &EncodedSnapshot) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&encoded.metadata_json);
    out.extend_from_slice(encoded.snapshot.to_string().as_bytes());
    out.extend_from_slice(encoded.manifest_path.as_bytes());
    out.extend_from_slice(encoded.manifest_list_path.as_bytes());
    for avro in [&encoded.manifest[..], &encoded.manifest_list[..]] {
        let reader = apache_avro::Reader::new(avro).unwrap();
        let mut metadata: Vec<(String, Vec<u8>)> = reader
            .user_metadata()
            .iter()
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        metadata.sort();
        out.extend_from_slice(format!("{metadata:?}").as_bytes());
        out.extend_from_slice(reader.writer_schema().canonical_form().as_bytes());
        for value in reader {
            out.extend_from_slice(format!("{:?}", value.unwrap()).as_bytes());
        }
    }
    out
}

/// The unpartitioned encoding, pinned before the partition spec existed: two files, fixed inputs.
#[test]
fn unpartitioned_encoding_matches_the_pinned_golden() {
    let files = [
        IcebergDataFile {
            path: "gs://warehouse-bucket/warehouse/example_records/data/a.parquet".into(),
            record_count: 2,
            file_size_in_bytes: 1024,
            partition_day: None,
        },
        IcebergDataFile {
            path: "gs://warehouse-bucket/warehouse/example_records/data/b.parquet".into(),
            record_count: 3,
            file_size_in_bytes: 2048,
            partition_day: None,
        },
    ];
    let encoded = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: "gs://warehouse-bucket/warehouse/example_records",
        json_schema: &schema(),
        operation: "append",
        snapshot_id: 7,
        parent_snapshot_id: None,
        sequence_number: 7,
        timestamp_ms: 1_800_000_000_000,
        files: &files,
        carried: &[],
        summary: Vec::new(),
        attempt: "g1",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    // Refresh after fixture changes with:
    // cargo test --locked --offline -p runnel-formats --lib unpartitioned_encoding_matches_the_pinned_golden
    // Pin the computed canonical FNV-1a value reported by the assertion.
    // Deflate changes the manifest length recorded in the manifest list.
    // Re-pinned for output contract version 3: the table schema in the metadata names
    // `_runnel_record_json` where version 2 named `_runnel_data_json`. Nothing else changed.
    let golden: u64 = 11_840_762_185_185_864_548;
    assert_eq!(fnv1a(&canonical_snapshot(&encoded)), golden);
}

#[test]
fn iceberg_avro_files_declare_their_codec_in_the_header() {
    let location = "file:///warehouse/example_records";
    let file = IcebergDataFile {
        path: format!("{location}/data/a.parquet"),
        record_count: 2,
        file_size_in_bytes: 1024,
        partition_day: None,
    };
    let encoded = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location,
        json_schema: &schema(),
        operation: "append",
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_800_000_000_000,
        files: std::slice::from_ref(&file),
        carried: &[],
        summary: Vec::new(),
        attempt: "t1",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    let (_, _, rewritten) = encode_existing_manifest(
        0,
        2,
        2,
        "t2",
        0,
        location,
        &[DataManifestEntry {
            file,
            snapshot_id: 1,
            sequence_number: 1,
            file_sequence_number: 1,
        }],
    )
    .unwrap();

    // Read the serialized header map so a reader's default codec cannot mask a missing key.
    let metadata_schema = Schema::map(Schema::Bytes).build();
    let reader = apache_avro::reader::datum::GenericDatumReader::builder(&metadata_schema)
        .build()
        .unwrap();
    let codecs = [&encoded.manifest, &encoded.manifest_list, &rewritten].map(|bytes| {
        let mut header = bytes.strip_prefix(b"Obj\x01").unwrap();
        let AvroValue::Map(mut metadata) = reader.read_value(&mut header).unwrap() else {
            panic!("expected an Avro header metadata map");
        };
        metadata.remove("avro.codec")
    });
    assert_eq!(
        codecs,
        ["deflate"; 3].map(|codec| Some(AvroValue::Bytes(codec.as_bytes().to_vec()))),
        "expected a codec in the manifest, manifest list, and rewritten manifest"
    );
}

/// The partition day of one manifest entry, read back from its `partition` record.
fn entry_day(entry: &AvroValue) -> Option<i32> {
    let AvroValue::Record(fields) = entry else {
        return None;
    };
    let (_, AvroValue::Record(data)) = fields.iter().find(|(name, _)| name == "data_file")? else {
        return None;
    };
    let (_, AvroValue::Record(partition)) = data.iter().find(|(name, _)| name == "partition")?
    else {
        return None;
    };
    match partition.first()? {
        (_, AvroValue::Union(_, day)) => match day.as_ref() {
            AvroValue::Date(day) => Some(*day),
            _ => None,
        },
        _ => None,
    }
}

/// An identity partition on `_runnel_partition_date`: the metadata names spec 0 with field 1000,
/// the manifest header lists the field, each entry carries its file's day, and a file that
/// disagrees with the spec is refused.
#[test]
fn iceberg_manifest_carries_the_partition_spec_and_days() {
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    let day = |date: NaiveDate| (date - epoch).num_days() as i32;
    let first = day(NaiveDate::from_ymd_opt(2026, 11, 11).unwrap());
    let second = day(NaiveDate::from_ymd_opt(2026, 11, 12).unwrap());
    assert_eq!((first, second), (20768, 20769));
    let file = |path: &str, records: i64, partition_day: Option<i32>| IcebergDataFile {
        path: format!("gs://warehouse-bucket/warehouse/example_records/data/{path}"),
        record_count: records,
        file_size_in_bytes: 1024,
        partition_day,
    };
    let files = [
        file("a.parquet", 2, Some(first)),
        file("b.parquet", 3, Some(second)),
    ];
    let json_schema = schema();
    let encode = |files: &[IcebergDataFile], partition: PartitionSpec<'_>| {
        encode_snapshot(&SnapshotSpec {
            table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
            location: "gs://warehouse-bucket/warehouse/example_records",
            json_schema: &json_schema,
            operation: "append",
            snapshot_id: 8,
            parent_snapshot_id: None,
            sequence_number: 8,
            timestamp_ms: 1_800_000_000_000,
            files,
            carried: &[],
            summary: Vec::new(),
            attempt: "p1",
            schema_id: 0,
            partition,
        })
    };
    let identity = PartitionSpec::Identity {
        name: "_runnel_partition_date",
        source_id: 2,
    };
    let encoded = encode(&files, identity).unwrap();

    let fields = json!([{
        "name": "_runnel_partition_date",
        "transform": "identity",
        "source-id": 2,
        "field-id": 1000,
    }]);
    let metadata: Value = serde_json::from_slice(&encoded.metadata_json).unwrap();
    assert_eq!(
        metadata["partition-specs"],
        json!([{"spec-id": 0, "fields": fields}])
    );
    assert_eq!(metadata["default-spec-id"], json!(0));
    assert_eq!(metadata["last-partition-id"], json!(1000));

    let reader = apache_avro::Reader::new(&encoded.manifest[..]).unwrap();
    let user = reader.user_metadata();
    assert_eq!(user["partition-spec"], fields.to_string().into_bytes());
    assert_eq!(user["partition-spec-id"], b"0".to_vec());
    let header: Value = serde_json::from_slice(&user["schema"]).unwrap();
    let data_file = header["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["name"] == "data_file")
        .unwrap();
    let partition = data_file["type"]["fields"]
        .as_array()
        .unwrap()
        .iter()
        .find(|field| field["name"] == "partition")
        .unwrap();
    assert_eq!(
        partition["type"]["fields"],
        json!([{"id": 1000, "name": "_runnel_partition_date", "required": false, "type": "date"}])
    );
    let days: Vec<Option<i32>> = apache_avro::Reader::new(&encoded.manifest[..])
        .unwrap()
        .map(|entry| entry_day(&entry.unwrap()))
        .collect();
    assert_eq!(days, [Some(20768), Some(20769)]);

    // An unpartitioned spec refuses a file with a day, and an identity spec refuses a file without one.
    let unpartitioned_day = [file("c.parquet", 1, Some(first))];
    assert!(encode(&unpartitioned_day, PartitionSpec::Unpartitioned).is_err());
    let missing_day = [file("d.parquet", 1, None)];
    assert!(encode(&missing_day, identity).is_err());
}

#[test]
fn iceberg_decimal_type_and_double_refusal() {
    // The format schema a decimal destination compiles: `price` and nullable `discount`.
    let decimal_property = |nullable: bool| {
        let mut property = json!({"type": "number", "format": "decimal", "x-runnel-precision": 38, "x-runnel-scale": 9});
        if nullable {
            property["nullable"] = json!(true);
        }
        property
    };
    let decimal = json!({
        "type": "object",
        "required": ["id", "price"],
        "properties": {
            "id": {"type": "integer"},
            "price": decimal_property(false),
            "discount": decimal_property(true)
        }
    });
    // Columns follow the schema's property order, which is by name.
    assert_eq!(
        types(&decimal),
        [
            ("discount".into(), "decimal(38,9)".into()),
            ("id".into(), "long".into()),
            ("price".into(), "decimal(38,9)".into()),
            ("_runnel_record_json".into(), "string".into()),
        ]
    );
    // A table that holds `double` for `price` has a different type string for the same column:
    // the publication compares types by string and refuses the change as a schema change.
    let double = json!({
        "type": "object",
        "required": ["id", "price"],
        "properties": {"id": {"type": "integer"}, "price": {"type": "number"}}
    });
    assert_ne!(types(&double)[1], types(&decimal)[1]);
    // Field IDs follow column order, as for any other type: id 2 and price 3.
    let mut ids = IcebergFieldIds::default();
    let with_ids = iceberg_schema_with_ids(&decimal, &mut ids).unwrap();
    assert_eq!(with_ids["fields"][1]["name"], json!("id"));
    assert_eq!(with_ids["fields"][1]["id"], json!(2));
    assert_eq!(with_ids["fields"][2]["id"], json!(3));
}

#[test]
fn field_ids_are_added_to_an_existing_column_layout_by_position() {
    let mut columns = super::super::parquet_encoding::parquet_columns(&schema()).unwrap();
    let mut ids = IcebergFieldIds::default();
    super::super::parquet_encoding::add_field_ids(&mut columns, &mut ids);
    let ids: Vec<String> = columns
        .schema
        .fields()
        .iter()
        .map(|field| field.metadata()["PARQUET:field_id"].clone())
        .collect();
    assert_eq!(ids, ["1", "2", "1000000005"]);
    let names: Vec<&str> = columns
        .schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    assert_eq!(names, ["id", "name", "_runnel_record_json"]);
}

#[test]
fn snapshot_objects_decode_with_their_field_ids_and_paths() {
    let root = std::env::temp_dir().join(format!("runnel-iceberg-unit-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let location = format!("file://{}", root.display());
    let files = write_table(&root, &location);
    let encoded = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: &location,
        json_schema: &schema(),
        operation: "append",
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_800_000_000_000,
        files: &files,
        carried: &[],
        summary: Vec::new(),
        attempt: "t1",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    let metadata: Value = serde_json::from_slice(&encoded.metadata_json).unwrap();
    assert_eq!(metadata["format-version"], 2);
    assert_eq!(metadata["schemas"][0]["fields"][0]["type"], "long");
    assert_eq!(
        metadata["schemas"][0]["fields"][2]["name"],
        "_runnel_record_json"
    );
    let reader = apache_avro::Reader::new(&encoded.manifest[..]).unwrap();
    let entries: Vec<_> = reader.map(|value| value.unwrap()).collect();
    assert_eq!(entries.len(), 1);
    let list = apache_avro::Reader::new(&encoded.manifest_list[..]).unwrap();
    assert_eq!(list.count(), 1);
    assert!(encoded.manifest_path.starts_with("metadata/"));
    assert!(encoded.manifest_list_path.starts_with("metadata/snap-"));
    let _ = fs::remove_dir_all(&root);
}

/// The `_runnel_*` control columns take their reserved IDs whatever order they arrive in, user
/// columns count up from 1 and never reach the reserved block, and a counter that would enter the
/// block skips it.
#[test]
fn runnel_control_columns_take_reserved_field_ids_and_user_columns_skip_the_block() {
    let mut ids = IcebergFieldIds::default();
    assert_eq!(ids.assign("id"), 1);
    assert_eq!(ids.assign("_runnel_raw_id"), RUNNEL_FIELD_ID_BASE);
    assert_eq!(ids.assign("name"), 2);
    assert_eq!(
        ids.assign("_runnel_metadata_json"),
        RUNNEL_FIELD_ID_BASE + 4
    );
    assert_eq!(ids.last(), RUNNEL_FIELD_ID_BASE + 4);
    assert_eq!(
        ids.assign("later"),
        3,
        "a user counter ignores reserved IDs"
    );

    let mut near = IcebergFieldIds {
        last: RUNNEL_FIELD_ID_BASE - 1,
        ..IcebergFieldIds::default()
    };
    assert_eq!(near.assign("first_after"), RUNNEL_FIELD_ID_END + 1);

    assert_eq!(
        reserved_field_id("_runnel_extracted_at"),
        Some(RUNNEL_FIELD_ID_BASE + 2)
    );
    assert_eq!(reserved_field_id("_runnel_partition_date"), None);
    assert_eq!(
        reserved_field_id("_runnel_record_json"),
        Some(RUNNEL_FIELD_ID_BASE + 5)
    );
}

/// The `runnel` profile's table schema: the reserved IDs appear in the table's own schema, and
/// `last-column-id` names the highest of them.
#[test]
fn runnel_profile_schema_names_the_reserved_ids() {
    let mut json_schema = schema();
    let properties = json_schema["properties"].as_object_mut().unwrap();
    properties.insert("_runnel_raw_id".into(), json!({"type": "string"}));
    let schema = iceberg_schema(&json_schema).unwrap();
    let fields = schema["fields"].as_array().unwrap();
    let id_of = |name: &str| {
        fields
            .iter()
            .find(|field| field["name"] == name)
            .map(|field| field["id"].as_i64().unwrap())
            .unwrap()
    };
    // The names sort by property name, so the reserved column comes first and the user columns still
    // count up from 1.
    assert_eq!(id_of("_runnel_raw_id"), RUNNEL_FIELD_ID_BASE);
    assert_eq!(id_of("id"), 1);
    assert_eq!(id_of("name"), 2);
    assert_eq!(id_of("_runnel_record_json"), RUNNEL_FIELD_ID_BASE + 5);
    assert_eq!(highest_field_id(&schema), RUNNEL_FIELD_ID_BASE + 5);

    // A table that holds that schema recovers its user counter from its schemas, so the next user
    // column is 3, not a value in the reserved block.
    let metadata = json!({
        "current-schema-id": 0,
        "last-column-id": RUNNEL_FIELD_ID_BASE + 5,
        "schemas": [schema],
    });
    let mut ids = IcebergFieldIds::from_metadata(&metadata);
    assert_eq!(ids.assign("added"), 3);
    assert_eq!(ids.assign("_runnel_raw_id"), RUNNEL_FIELD_ID_BASE);
}

/// Two appends: the second writes one manifest for its new file and a list that carries the
/// first manifest by reference, with the first file counted as existing.
#[test]
fn an_append_carries_the_previous_manifest_and_lists_only_its_new_file() {
    let root = std::env::temp_dir().join(format!("runnel-carry-unit-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    let location = format!("file://{}", root.display());
    let file = |name: &str, records: i64| IcebergDataFile {
        path: format!("{location}/data/{name}"),
        record_count: records,
        file_size_in_bytes: 512,
        partition_day: None,
    };
    let json_schema = schema();
    let first_files = [file("a.parquet", 2)];
    let first = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: &location,
        json_schema: &json_schema,
        operation: "append",
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_800_000_000_000,
        files: &first_files,
        carried: &[],
        summary: Vec::new(),
        attempt: "x1",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    let entries = decode_data_manifest(&first.manifest).unwrap();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].file, first_files[0]);
    assert_eq!(entries[0].snapshot_id, 1);
    assert_eq!(entries[0].sequence_number, 1);
    assert_eq!(entries[0].file_sequence_number, 1);
    // A DELETED entry cannot be treated as a live file in a future snapshot.
    let reader = apache_avro::Reader::new(first.manifest.as_slice()).unwrap();
    let avro_schema = reader.writer_schema().clone();
    let mut entry = reader.into_iter().next().unwrap().unwrap();
    let AvroValue::Record(fields) = &mut entry else {
        panic!("entry record")
    };
    fields
        .iter_mut()
        .find(|(name, _)| name == "status")
        .unwrap()
        .1 = AvroValue::Int(2);
    let mut writer = Writer::new(&avro_schema, Vec::new()).unwrap();
    writer.append_value(entry).unwrap();
    assert!(decode_data_manifest(&writer.into_inner().unwrap()).is_err());
    let first_list = decode_manifest_list(&first.manifest_list).unwrap();
    assert_eq!(first_list.len(), 1);
    assert_eq!(first_list[0].added_files_count, 1);

    let second_files = [file("b.parquet", 3)];
    let second = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: &location,
        json_schema: &json_schema,
        operation: "append",
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 1_800_000_000_000,
        files: &second_files,
        carried: &first_list,
        summary: vec![("runnel.run-id".into(), "run-2".into())],
        attempt: "x2",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    let second_list = decode_manifest_list(&second.manifest_list).unwrap();
    assert_eq!(second_list.len(), 2);
    let carried = &second_list[0];
    assert_eq!(carried.manifest_path, first_list[0].manifest_path);
    assert_eq!(carried.manifest_length, first_list[0].manifest_length);
    assert_eq!(carried.added_snapshot_id, 1);
    // The manifest file is unchanged, so its entries keep the status they were written with:
    // ADDED, for the snapshot that wrote the manifest. The counts stay true to the manifest.
    assert_eq!(
        (carried.added_files_count, carried.existing_files_count),
        (1, 0)
    );
    assert_eq!(
        (carried.added_rows_count, carried.existing_rows_count),
        (2, 0)
    );
    assert_eq!(carried.live_files(), 1);
    let added = &second_list[1];
    assert_eq!(added.added_snapshot_id, 2);
    assert_eq!(
        (added.added_files_count, added.existing_files_count),
        (1, 0)
    );
    assert_eq!(added.added_rows_count, 3);
    assert_ne!(added.manifest_path, carried.manifest_path);
    assert_eq!(second.snapshot["summary"]["added-data-files"], json!("1"));
    assert_eq!(second.snapshot["summary"]["total-data-files"], json!("2"));
    assert_eq!(second.snapshot["summary"]["total-records"], json!("5"));
    assert_eq!(second.snapshot["summary"]["runnel.run-id"], json!("run-2"));
    // The second snapshot names the first as its parent, in the snapshot and in the list's metadata;
    // the first has none.
    assert_eq!(second.snapshot["parent-snapshot-id"], json!(1));
    assert!(first.snapshot.get("parent-snapshot-id").is_none());
    let list_metadata = apache_avro::Reader::new(second.manifest_list.as_slice())
        .unwrap()
        .user_metadata()
        .clone();
    assert_eq!(
        list_metadata.get("parent-snapshot-id").map(Vec::as_slice),
        Some(b"1".as_slice())
    );
    let _ = fs::remove_dir_all(&root);
}

/// A carried manifest entry whose counts overflow or go negative is refused as an unreadable list, and
/// the totals of carried entries are summed with checked arithmetic.
#[test]
fn a_manifest_list_with_overflowing_or_negative_counts_is_refused() {
    let json_schema = schema();
    let base = ManifestListEntry {
        manifest_path: "gs://bucket/table/metadata/old-m0.avro".into(),
        manifest_length: 10,
        partition_spec_id: 0,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: 1,
        existing_files_count: 0,
        deleted_files_count: 0,
        added_rows_count: 1,
        existing_rows_count: 0,
        deleted_rows_count: 0,
    };
    let list_of = |carried: &[ManifestListEntry]| {
        let spec = SnapshotSpec {
            table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
            location: "gs://bucket/table",
            json_schema: &json_schema,
            operation: "append",
            snapshot_id: 2,
            parent_snapshot_id: None,
            sequence_number: 2,
            timestamp_ms: 1_800_000_000_000,
            files: &[],
            carried,
            summary: vec![],
            attempt: "x1",
            schema_id: 0,
            partition: PartitionSpec::Unpartitioned,
        };
        manifest_list_bytes(&spec, "gs://bucket/table/metadata/new-m0.avro", 10).unwrap()
    };
    let overflowing = ManifestListEntry {
        added_rows_count: i64::MAX,
        existing_rows_count: 1,
        ..base.clone()
    };
    let negative_files = ManifestListEntry {
        added_files_count: -1,
        existing_files_count: 2,
        ..base.clone()
    };
    let negative_rows = ManifestListEntry {
        existing_rows_count: -1,
        ..base.clone()
    };
    for entry in [overflowing, negative_files, negative_rows] {
        assert!(
            decode_manifest_list(&list_of(std::slice::from_ref(&entry))).is_err(),
            "{entry:?} is refused"
        );
    }
    let huge = ManifestListEntry {
        added_rows_count: i64::MAX,
        ..base.clone()
    };
    let spec = SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: "gs://bucket/table",
        json_schema: &json_schema,
        operation: "append",
        snapshot_id: 3,
        parent_snapshot_id: None,
        sequence_number: 3,
        timestamp_ms: 1_800_000_000_000,
        files: &[],
        carried: &[huge.clone(), huge],
        summary: vec![],
        attempt: "x2",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    };
    assert!(
        encode_snapshot(&spec).is_err(),
        "two carried entries whose rows overflow the total are refused, not summed"
    );
}

#[test]
fn diff_snapshot_rewrites_affected_manifests_as_existing_and_drops_empty_manifests() {
    let json_schema = schema();
    let root =
        std::env::temp_dir().join(format!("runnel-iceberg-diff-unit-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(root.join("metadata")).unwrap();
    let location = format!("file://{}", root.display());

    // Initial two manifests written by snapshots 1 and 2:
    // m1 holds f1 (2 rows), m2 holds f2 (3 rows) and f3 (4 rows).
    let f1 = IcebergDataFile {
        path: format!("{location}/data/part-1.parquet"),
        record_count: 2,
        file_size_in_bytes: 100,
        partition_day: None,
    };
    let f2 = IcebergDataFile {
        path: format!("{location}/data/part-2.parquet"),
        record_count: 3,
        file_size_in_bytes: 120,
        partition_day: None,
    };
    let f3 = IcebergDataFile {
        path: format!("{location}/data/part-3.parquet"),
        record_count: 4,
        file_size_in_bytes: 140,
        partition_day: None,
    };
    let f4 = IcebergDataFile {
        path: format!("{location}/data/part-4.parquet"),
        record_count: 5,
        file_size_in_bytes: 160,
        partition_day: None,
    };
    let s1 = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: &location,
        json_schema: &json_schema,
        operation: "append",
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_800_000_000_000,
        files: std::slice::from_ref(&f1),
        carried: &[],
        summary: Vec::new(),
        attempt: "s1",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    let l1 = decode_manifest_list(&s1.manifest_list).unwrap();
    let s2 = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: &location,
        json_schema: &json_schema,
        operation: "append",
        snapshot_id: 2,
        parent_snapshot_id: Some(1),
        sequence_number: 2,
        timestamp_ms: 1_800_000_000_100,
        files: &[f2.clone(), f3.clone()],
        carried: &l1,
        summary: Vec::new(),
        attempt: "s2",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    let l2 = decode_manifest_list(&s2.manifest_list).unwrap();

    // Rewrite m2 keeping f3 as EXISTING (snapshot 2, seq 2), dropping f2, carrying m1, adding f4.
    let kept_f3 = DataManifestEntry {
        file: f3.clone(),
        snapshot_id: 2,
        sequence_number: 2,
        file_sequence_number: 2,
    };
    let (rewritten_m2_entry, rewritten_m2_path, rewritten_m2_bytes) =
        encode_existing_manifest(0, 3, 3, "s3", 0, &location, std::slice::from_ref(&kept_f3))
            .unwrap();
    assert_eq!(rewritten_m2_entry.added_files_count, 0);
    assert_eq!(rewritten_m2_entry.existing_files_count, 1);
    assert_eq!(rewritten_m2_entry.deleted_files_count, 0);
    assert_eq!(rewritten_m2_entry.existing_rows_count, 4);
    let decoded_rewritten = decode_data_manifest(&rewritten_m2_bytes).unwrap();
    assert_eq!(decoded_rewritten.len(), 1);
    assert_eq!(decoded_rewritten[0].snapshot_id, 2);
    assert_eq!(decoded_rewritten[0].sequence_number, 2);
    assert_eq!(decoded_rewritten[0].file.path, f3.path);
    assert!(rewritten_m2_path.ends_with(".avro"));
    // Verify the raw Avro entry has status == 0 (EXISTING).
    let raw_entries: Vec<_> = apache_avro::Reader::new(rewritten_m2_bytes.as_slice())
        .unwrap()
        .map(|v| v.unwrap())
        .collect();
    assert_eq!(raw_entries.len(), 1);
    if let apache_avro::types::Value::Record(fields) = &raw_entries[0] {
        let status = fields
            .iter()
            .find(|(k, _)| k == "status")
            .unwrap()
            .1
            .clone();
        assert_eq!(status, apache_avro::types::Value::Int(0));
    } else {
        panic!("expected Avro record");
    }

    let carried = vec![l2[0].clone(), rewritten_m2_entry];
    let diff = encode_diff_snapshot(
        &SnapshotSpec {
            table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
            location: &location,
            json_schema: &json_schema,
            operation: "overwrite",
            snapshot_id: 3,
            parent_snapshot_id: Some(2),
            sequence_number: 3,
            timestamp_ms: 1_800_000_000_200,
            files: std::slice::from_ref(&f4),
            carried: &carried,
            summary: vec![("runnel.run-id".into(), "run-3".into())],
            attempt: "s3",
            schema_id: 0,
            partition: PartitionSpec::Unpartitioned,
        },
        Some((1, 3)),
    )
    .unwrap();
    assert_eq!(diff.snapshot["summary"]["operation"], json!("overwrite"));
    assert_eq!(diff.snapshot["summary"]["added-data-files"], json!("1"));
    assert_eq!(diff.snapshot["summary"]["added-records"], json!("5"));
    assert_eq!(diff.snapshot["summary"]["deleted-data-files"], json!("1"));
    assert_eq!(diff.snapshot["summary"]["deleted-records"], json!("3"));
    assert_eq!(diff.snapshot["summary"]["total-data-files"], json!("3"));
    assert_eq!(diff.snapshot["summary"]["total-records"], json!("11"));

    // Deletion-only diff (files is empty) omits m0 and still writes manifest list and summary.
    let delete_only = encode_diff_snapshot(
        &SnapshotSpec {
            table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
            location: &location,
            json_schema: &json_schema,
            operation: "overwrite",
            snapshot_id: 4,
            parent_snapshot_id: Some(3),
            sequence_number: 4,
            timestamp_ms: 1_800_000_000_300,
            files: &[],
            carried: &carried,
            summary: Vec::new(),
            attempt: "s4",
            schema_id: 0,
            partition: PartitionSpec::Unpartitioned,
        },
        Some((1, 5)),
    )
    .unwrap();
    assert!(delete_only.manifest.is_empty());
    assert_eq!(
        decode_manifest_list(&delete_only.manifest_list)
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        delete_only.snapshot["summary"]["added-data-files"],
        json!("0")
    );
    assert_eq!(delete_only.snapshot["summary"]["added-records"], json!("0"));
    assert_eq!(
        delete_only.snapshot["summary"]["deleted-data-files"],
        json!("1")
    );
    assert_eq!(
        delete_only.snapshot["summary"]["deleted-records"],
        json!("5")
    );
    assert_eq!(
        delete_only.snapshot["summary"]["total-data-files"],
        json!("2")
    );
    assert_eq!(delete_only.snapshot["summary"]["total-records"], json!("6"));

    let _ = fs::remove_dir_all(&root);
}

/// Writes a table that `pyiceberg` can load from its metadata file. Run it explicitly with
/// `RUNNEL_ICEBERG_FIXTURE_DIR` set to an empty directory, then read the table with an
/// external Iceberg reader.
#[test]
#[ignore = "writes a fixture for an external Iceberg reader; set RUNNEL_ICEBERG_FIXTURE_DIR"]
fn writes_fixture_for_external_reader() {
    let root = std::path::PathBuf::from(
        std::env::var("RUNNEL_ICEBERG_FIXTURE_DIR").expect("RUNNEL_ICEBERG_FIXTURE_DIR"),
    );
    fs::create_dir_all(root.join("metadata")).unwrap();
    let location = format!("file://{}", root.display());
    let files = write_table(&root, &location);
    let encoded = encode_snapshot(&SnapshotSpec {
        table_uuid: "7a0c5bd8-3c4e-4f0b-9a52-2f5f6d0b9c11",
        location: &location,
        json_schema: &schema(),
        operation: "append",
        snapshot_id: 1,
        parent_snapshot_id: None,
        sequence_number: 1,
        timestamp_ms: 1_800_000_000_000,
        files: &files,
        carried: &[],
        summary: Vec::new(),
        attempt: "t1",
        schema_id: 0,
        partition: PartitionSpec::Unpartitioned,
    })
    .unwrap();
    fs::write(root.join(&encoded.manifest_path), &encoded.manifest).unwrap();
    fs::write(
        root.join(&encoded.manifest_list_path),
        &encoded.manifest_list,
    )
    .unwrap();
    fs::write(
        root.join("metadata/v1.metadata.json"),
        &encoded.metadata_json,
    )
    .unwrap();
}

use super::*;
use runnel_core::commit::SourceSyncMode::{FullRefresh, Incremental};
use runnel_core::mapping::Mapper;
use support::*;

#[test]
#[ignore = "requires disposable local PostgreSQL 17"]
fn local_postgres_json_values_and_rejections() {
    let mut db = database();
    db.batch_execute("DROP TABLE IF EXISTS runnel_json_values; CREATE TABLE runnel_json_values (id bigint PRIMARY KEY, doc json, binary_doc jsonb);
        INSERT INTO runnel_json_values VALUES
        (1, '{\"huge\":18446744073709551616001,\"decimal\":0.1234567890123456789012345678900,\"exponent\":1e10000,\"nested\":[true,null,{\"雪\":\"😀\"}],\"$serde_json::private::Number\":\"42\"}', '{\"decimal\":1.2300,\"huge\":18446744073709551616001}'),
        (2, 'null', NULL), (3, NULL, 'null'), (4, '[1,\"x\",false]', 'true'),
        (5, '\"a string\"', '42'), (6, 'false', '\"a string\"'),
        (7, '{\"$serde_json::private::Number\":\"123\"}', '{}');").unwrap();
    let (records, _) = read("runnel_json_values", FullRefresh, BTreeMap::new()).unwrap();
    assert_eq!(records.len(), 7);
    let first = records.iter().find(|record| record["id"] == 1).unwrap();
    assert_eq!(first["doc"]["huge"].to_string(), "18446744073709551616001");
    assert_eq!(
        first["doc"]["decimal"].to_string(),
        "0.1234567890123456789012345678900"
    );
    assert_eq!(first["doc"]["exponent"].to_string(), "1e+10000");
    assert_eq!(first["binary_doc"]["decimal"].to_string(), "1.2300");
    assert_eq!(
        records.iter().find(|r| r["id"] == 7).unwrap()["doc"]["$serde_json::private::Number"],
        "123"
    );
    for record in &records {
        let mapper = Mapper::compile(&json!({"type":"object"}), "avro").unwrap();
        let mapped = mapper.map_record(0, 0, record).unwrap();
        let recovered =
            crate::json::parse_record(mapped["_runnel_data_json"].as_str().unwrap()).unwrap();
        assert_eq!(&recovered, record);
    }
    assert!(
        records
            .iter()
            .filter(|r| r["id"] == 2 || r["id"] == 3)
            .all(|r| r["doc"].is_null() && r["binary_doc"].is_null())
    );
    assert_eq!(
        records.iter().find(|r| r["id"] == 5).unwrap()["doc"],
        "a string"
    );

    // JSONB has already applied PostgreSQL's last-key-wins normalization.
    db.batch_execute("INSERT INTO runnel_json_values VALUES (8, '{}', '{\"a\":1,\"a\":2}');")
        .unwrap();
    let (normalized, _) = read(
        "runnel_json_values",
        Incremental,
        BTreeMap::from([(0, json!(7))]),
    )
    .unwrap();
    assert_eq!(normalized[0]["binary_doc"], json!({"a":2}));

    for bad in [r#"{"a":1,"a":2}"#, r#"[{"a":1,"\u0061":2}]"#, r#""\uD800""#] {
        db.execute(
            "INSERT INTO runnel_json_values VALUES (9, $1::text::json, NULL)",
            &[&bad],
        )
        .unwrap();
        assert_eq!(
            read(
                "runnel_json_values",
                Incremental,
                BTreeMap::from([(0, json!(8))])
            )
            .err(),
            Some(ExecutionError::Response)
        );
        db.execute("DELETE FROM runnel_json_values WHERE id=9", &[])
            .unwrap();
    }
    // Server validation rejects malformed JSON before it can become a row.
    assert!(
        db.execute(
            "INSERT INTO runnel_json_values VALUES (9, '{broken}'::json, NULL)",
            &[]
        )
        .is_err()
    );
    for type_ in ["numeric", "integer[]", "bytea", "interval"] {
        db.batch_execute(&format!(
            "ALTER TABLE runnel_json_values ADD COLUMN added_type {type_}"
        ))
        .unwrap();
        let (rows, _) = read("runnel_json_values", FullRefresh, BTreeMap::new()).unwrap();
        assert!(rows.iter().all(|row| row["added_type"].is_null()));
        db.batch_execute("ALTER TABLE runnel_json_values DROP COLUMN added_type")
            .unwrap();
    }
    // A newly added supported column is read on the next run, without stale schema caching.
    db.batch_execute("ALTER TABLE runnel_json_values ADD COLUMN added jsonb DEFAULT '[1,2]'")
        .unwrap();
    let (changed, _) = read(
        "runnel_json_values",
        Incremental,
        BTreeMap::from([(0, json!(7))]),
    )
    .unwrap();
    assert_eq!(changed[0]["added"], json!([1, 2]));
    db.batch_execute("ALTER TABLE runnel_json_values ADD COLUMN local_time timestamp DEFAULT TIMESTAMP '2026-10-31 01:02:03.123456'; ALTER TABLE runnel_json_values ADD COLUMN instant timestamptz DEFAULT TIMESTAMPTZ '2026-10-31 01:02:03.123456+05:30'").unwrap();
    let (timed, _) = read(
        "runnel_json_values",
        Incremental,
        BTreeMap::from([(0, json!(7))]),
    )
    .unwrap();
    assert_eq!(timed[0]["local_time"], "2026-10-31T01:02:03.123456");
    assert_eq!(timed[0]["instant"], "2026-10-30T19:32:03.123456+00:00");
}

#[test]
#[ignore = "requires disposable local PostgreSQL 17"]
fn local_postgres_datetime_cursor_resumes_with_typed_bounds() {
    let mut db = database();
    for (suffix, type_) in [("local", "timestamp"), ("zoned", "timestamptz")] {
        let table = format!("runnel_datetime_cursor_{suffix}");
        db.batch_execute(&format!("DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id bigint PRIMARY KEY, updated_at {type_} NOT NULL); INSERT INTO {table} VALUES (1, '2026-01-02 03:04:05'), (2, '2026-01-02 03:04:06')")).unwrap();
        let mut document = source(&table);
        document["streams"][0]["cursor_field"] = json!("updated_at");
        document["streams"][0]["cursor_kind"] = json!("datetime");
        register().unwrap();
        let plan = compile_document(&document, &connection()).unwrap();
        let mut sink = Collect(Vec::new());
        let outcome = execute_with(
            &plan,
            Incremental,
            BTreeMap::new(),
            &Limits::default(),
            &mut sink,
        )
        .unwrap();
        assert_eq!(sink.0.len(), 2);
        sink.0.clear();
        db.batch_execute(&format!(
            "INSERT INTO {table} VALUES (3, '2026-01-02 03:04:07')"
        ))
        .unwrap();
        execute_with(
            &plan,
            Incremental,
            outcome.next_cursor_states,
            &Limits::default(),
            &mut sink,
        )
        .unwrap();
        assert_eq!(sink.0.len(), 1);
        assert_eq!(sink.0[0]["id"], 3);
    }
}

#[test]
#[ignore = "requires disposable local PostgreSQL 17"]
fn local_postgres_integer_cursor_boundaries() {
    let mut db = database();
    for (suffix, type_, min, max) in [
        ("small", "smallint", i16::MIN as i64, i16::MAX as i64),
        ("int", "integer", i32::MIN as i64, i32::MAX as i64),
        ("big", "bigint", i64::MIN, i64::MAX),
    ] {
        let table = format!("runnel_json_cursor_{suffix}");
        db.batch_execute(&format!("DROP TABLE IF EXISTS {table}; CREATE TABLE {table} (id {type_} PRIMARY KEY, doc jsonb); INSERT INTO {table} VALUES ({min}, '{{}}'), ({}, '[1]'), ({max}, 'null')", max - 1)).unwrap();
        let (initial, first) = read(&table, Incremental, BTreeMap::new()).unwrap();
        assert_eq!(initial.len(), 3);
        assert_eq!(first.next_cursor_states[&0], json!(max));
        let persisted: BTreeMap<usize, Value> =
            serde_json::from_slice(&serde_json::to_vec(&first.next_cursor_states).unwrap())
                .unwrap();
        let (empty, second) = read(&table, Incremental, persisted).unwrap();
        assert!(empty.is_empty());
        assert_eq!(second.next_cursor_states[&0], json!(max));
        let (last, _) = read(
            &table,
            Incremental,
            BTreeMap::from([(0, json!((max - 1).to_string()))]),
        )
        .unwrap();
        assert_eq!(last.len(), 1);
        assert_eq!(last[0]["id"], json!(max));
        // A boundary outside a smaller column's range remains a valid int64 comparison.
        let (all, _) = read(&table, Incremental, BTreeMap::from([(0, json!(i64::MIN))])).unwrap();
        assert_eq!(all.len(), if suffix == "big" { 2 } else { 3 });
    }
    for invalid in [
        json!("9223372036854775808"),
        json!("-9223372036854775809"),
        json!(1.5),
        Value::Null,
    ] {
        assert_eq!(
            read(
                "runnel_json_cursor_big",
                Incremental,
                BTreeMap::from([(0, invalid)])
            )
            .err(),
            Some(ExecutionError::Configuration)
        );
    }
    db.batch_execute("DROP TABLE IF EXISTS runnel_json_cursor_wrong, runnel_json_cursor_null; CREATE TABLE runnel_json_cursor_wrong (id timestamp, doc json); CREATE TABLE runnel_json_cursor_null (id bigint, doc json); INSERT INTO runnel_json_cursor_null VALUES (NULL, '{}')").unwrap();
    assert_eq!(
        read("runnel_json_cursor_wrong", Incremental, BTreeMap::new()).err(),
        Some(ExecutionError::Unsupported)
    );
    assert_eq!(
        read("runnel_json_cursor_null", Incremental, BTreeMap::new()).err(),
        Some(ExecutionError::Response)
    );
    db.batch_execute("DROP TABLE IF EXISTS runnel_json_ties; CREATE TABLE runnel_json_ties (id bigint PRIMARY KEY, seq bigint NOT NULL, doc jsonb); INSERT INTO runnel_json_ties VALUES (1,10,'{}'),(2,10,'{}')").unwrap();
    let mut tied_source = source("runnel_json_ties");
    tied_source["streams"][0]["cursor_field"] = json!("seq");
    let tied_plan = compile_document(&tied_source, &connection()).unwrap();
    let mut sink = Collect(Vec::new());
    let first = execute_with(
        &tied_plan,
        Incremental,
        BTreeMap::new(),
        &Limits::default(),
        &mut sink,
    )
    .unwrap();
    assert_eq!(sink.0.len(), 2);
    assert_eq!(first.next_cursor_states[&0], json!(10));
    db.batch_execute("INSERT INTO runnel_json_ties VALUES (3,10,'{}'),(4,9,'{}'),(5,11,'{}')")
        .unwrap();
    sink.0.clear();
    execute_with(
        &tied_plan,
        Incremental,
        first.next_cursor_states,
        &Limits::default(),
        &mut sink,
    )
    .unwrap();
    assert_eq!(sink.0.len(), 1);
    assert_eq!(sink.0[0]["id"], 5);
}

#[test]
#[ignore = "requires disposable local PostgreSQL 17"]
fn local_postgres_json_row_batch_and_run_budgets() {
    use runnel_core::execution::RecordSink;
    struct Bounded {
        rows: usize,
        max_rows: usize,
        max_bytes: usize,
    }
    impl RecordSink for Bounded {
        fn page(&mut self, _: usize, records: &[Value]) -> Result<(), ExecutionError> {
            self.rows += records.len();
            self.max_rows = self.max_rows.max(records.len());
            self.max_bytes = self.max_bytes.max(
                records
                    .iter()
                    .map(|v| serde_json::to_vec(v).unwrap().len())
                    .sum(),
            );
            Ok(())
        }
    }
    let mut db = database();
    db.batch_execute("DROP TABLE IF EXISTS runnel_json_budget; CREATE TABLE runnel_json_budget (id bigint PRIMARY KEY, doc jsonb); INSERT INTO runnel_json_budget SELECT i, to_jsonb(repeat('x', 300)) FROM generate_series(1,1200) i").unwrap();
    let limits = Limits {
        response_bytes: 1024,
        total_bytes: 1024 * 1024,
        pages: 2000,
        ..Limits::default()
    };
    let mut sink = Bounded {
        rows: 0,
        max_rows: 0,
        max_bytes: 0,
    };
    let outcome = execute_with(
        &plan("runnel_json_budget"),
        Incremental,
        BTreeMap::new(),
        &limits,
        &mut sink,
    )
    .unwrap();
    assert_eq!(outcome.report.records, 1200);
    assert!(sink.max_rows <= PAGE_ROWS);
    assert!(sink.max_bytes <= limits.response_bytes);
    let mut multi = source("runnel_json_budget");
    let mut second = multi["streams"][0].clone();
    second["name"] = json!("second");
    multi["streams"].as_array_mut().unwrap().push(second);
    let mut connection = connection();
    connection["streams"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"second","sync_mode":"incremental"}));
    let multi = compile_document(&multi, &connection).unwrap();
    let limits = Limits {
        total_bytes: 600_000,
        ..limits
    };
    assert_eq!(
        execute_with(&multi, Incremental, BTreeMap::new(), &limits, &mut sink).err(),
        Some(ExecutionError::Budget)
    );

    db.batch_execute(
        "UPDATE runnel_json_budget SET doc = to_jsonb(repeat('x', 1000000)) WHERE id=1200",
    )
    .unwrap();
    assert_eq!(
        execute_with(
            &plan("runnel_json_budget"),
            Incremental,
            BTreeMap::from([(0, json!(1199))]),
            &limits,
            &mut sink
        )
        .err(),
        Some(ExecutionError::Budget)
    );
    // The same SQL expression used by the adapter withholds the payload.
    let row = db.query_one("SELECT CASE WHEN octet_length(encoded_row)<=1024 THEN encoded_row ELSE NULL END, octet_length(encoded_row)::bigint FROM (SELECT row_to_json(t)::text encoded_row FROM runnel_json_budget t WHERE id=1200) q", &[]).unwrap();
    assert!(row.get::<_, Option<String>>(0).is_none());
    assert!(row.get::<_, i64>(1) > 1_000_000);
}

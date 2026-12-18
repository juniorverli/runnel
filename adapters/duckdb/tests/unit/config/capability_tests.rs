use super::*;
use destinations::DestinationOperation::NativeRun;

#[test]
fn native_contract_matches_resolution_and_rejects_metadata() {
    let declared = DuckDbDestinationContract.capabilities(NativeRun).unwrap();
    let base = serde_json::json!({"type":"duckdb", "path":"capability-test.duckdb", "schema":{"type":"object"}});
    let config = DestinationConfig::parse(&base).unwrap();
    assert_eq!(
        config.mode_for_source(SourceSyncMode::FullRefresh).unwrap(),
        declared.default_write_mode.unwrap()
    );
    for (text, mode) in [
        ("append", WriteMode::Append),
        ("overwrite", WriteMode::Overwrite),
        ("append_deduped", WriteMode::AppendDeduped),
        ("overwrite_deduped", WriteMode::OverwriteDeduped),
    ] {
        let mut document = base.clone();
        document["write_mode"] = serde_json::json!(text);
        let config = DestinationConfig::parse(&document).unwrap();
        for source in [SourceSyncMode::FullRefresh, SourceSyncMode::Incremental] {
            assert_eq!(
                config.mode_for_source(source).is_ok(),
                declared.supports_pair(source, mode)
            );
        }
    }
    for (field, value) in [
        ("column_profile", "runnel"),
        ("column_profile", "legacy"),
        ("record_layout", "legacy_raw"),
    ] {
        let mut document = base.clone();
        document[field] = serde_json::json!(value);
        assert!(
            !DuckDbDestinationContract
                .validate(&document, &[])
                .is_empty()
        );
        assert!(DestinationConfig::parse(&document).is_err());
    }
    assert!(declared.control_columns);
    assert_eq!(
        declared.checkpoint,
        destinations::CheckpointBehavior::Independent
    );
}

#[test]
fn empty_overwrite_default_preserves_the_legacy_commit_identity() {
    let mut document = serde_json::json!({
        "type": "duckdb",
        "path": "capability-test.duckdb",
        "schema": {"type": "object"}
    });
    let default = DestinationConfig::parse(&document).unwrap();
    assert!(default.reject_empty_overwrite.unwrap_or(true));
    document["reject_empty_overwrite"] = Value::Bool(false);
    let explicit_false = DestinationConfig::parse(&document).unwrap();
    assert!(!explicit_false.reject_empty_overwrite.unwrap_or(true));
    assert_eq!(default.commit_identity(), explicit_false.commit_identity());
    document["reject_empty_overwrite"] = Value::Bool(true);
    let explicit_true = DestinationConfig::parse(&document).unwrap();
    assert_ne!(default.commit_identity(), explicit_true.commit_identity());
}

#[test]
fn a_repair_needs_an_append_write_mode() {
    let base = serde_json::json!({"type":"duckdb", "path":"repair-test.duckdb", "schema":{"type":"object"}});
    for mode in ["overwrite", "overwrite_deduped"] {
        let mut document = base.clone();
        document["write_mode"] = serde_json::json!(mode);
        let config = DestinationConfig::parse(&document).unwrap();
        assert_eq!(
            config.repair_write_mode_supported(),
            Err("RNL-REPAIR-WRITE-MODE-UNSUPPORTED"),
            "{mode}"
        );
    }
    for mode in ["append", "append_deduped"] {
        let mut document = base.clone();
        document["write_mode"] = serde_json::json!(mode);
        let config = DestinationConfig::parse(&document).unwrap();
        assert_eq!(config.repair_write_mode_supported(), Ok(()), "{mode}");
    }
}

#[test]
fn a_repair_checks_the_cursor_and_key_columns_of_the_table() {
    use runnel_core::commit::RepairDedup;
    let schema = serde_json::json!({"type":"object","properties":{
        "id":{"type":"integer"},
        "day":{"type":"string","format":"date"},
        "seen_at":{"type":"string","format":"date-time"},
        "note":{"type":"string"},
        "detail":{"type":"object"}
    }});
    let key = |path: &[&str]| {
        vec![
            path.iter()
                .map(|part| (*part).to_owned())
                .collect::<Vec<_>>(),
        ]
    };
    for cursor in ["day", "seen_at"] {
        assert_eq!(
            crate::apply::repair_columns_supported(&schema, RepairDedup::Replace, cursor, &[]),
            Ok(()),
            "{cursor}"
        );
    }
    for cursor in ["id", "note", "absent"] {
        assert_eq!(
            crate::apply::repair_columns_supported(&schema, RepairDedup::Replace, cursor, &[]),
            Err("RNL-REPAIR-CURSOR-COLUMN-TYPE"),
            "{cursor}"
        );
    }
    for dedup in [RepairDedup::SkipExisting, RepairDedup::WhenChanged] {
        assert_eq!(
            crate::apply::repair_columns_supported(&schema, dedup, "day", &key(&["id"])),
            Ok(())
        );
        for refused in [key(&["id", "inner"]), key(&["absent"])] {
            assert_eq!(
                crate::apply::repair_columns_supported(&schema, dedup, "day", &refused),
                Err("RNL-REPAIR-KEY-COLUMN"),
                "{refused:?}"
            );
        }
    }
}

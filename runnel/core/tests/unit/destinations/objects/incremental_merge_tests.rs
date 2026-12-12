use super::*;
use crate::destinations::StreamSelection;
use serde_json::json;

fn document(extra: Value) -> Value {
    let mut doc = json!({
        "type": "gcs",
        "bucket": "example",
        "format": "parquet",
        "write_mode": "append_deduped",
        "incremental_merge": true,
        "schema": {"type": "object", "properties": {"id": {"type": "integer"}}}
    });
    if let Value::Object(entries) = extra {
        doc.as_object_mut().unwrap().extend(entries);
    }
    doc
}

fn incremental_streams() -> Vec<StreamSelection> {
    vec![StreamSelection {
        index: 0,
        name: Some("items".into()),
        sync_mode: Some("incremental".into()),
        primary_key: Ok(Some(vec![vec!["id".into()]])),
        cursor: None,
    }]
}

#[test]
fn incremental_merge_validates_shape_and_incompatible_options() {
    let contract = ObjectDestinationContract::new("gcs");
    assert!(
        contract
            .validate(&document(json!({})), &incremental_streams())
            .is_empty(),
        "valid unpartitioned incremental append_deduped with compact_every_runs=1"
    );
    assert!(
        contract
            .validate(
                &document(json!({"compact_every_runs": 1})),
                &incremental_streams(),
            )
            .is_empty()
    );

    let loaded = contract.load(&document(json!({}))).unwrap();
    assert!(
        loaded
            .object_configuration()
            .unwrap()
            .config
            .incremental_merge
    );

    for (extra, streams) in [
        (json!({"incremental_merge": "yes"}), incremental_streams()),
        (json!({"incremental_merge": 1}), incremental_streams()),
        (json!({"write_mode": "append"}), incremental_streams()),
        (
            json!({"write_mode": "overwrite_deduped"}),
            vec![StreamSelection {
                index: 0,
                name: Some("items".into()),
                sync_mode: Some("full_refresh".into()),
                primary_key: Ok(Some(vec![vec!["id".into()]])),
                cursor: None,
            }],
        ),
        (json!({"compact_every_runs": 2}), incremental_streams()),
        (
            json!({"date_partitioning": {"field": "updated_at", "granularity": "day"}}),
            incremental_streams(),
        ),
        (
            json!({}),
            vec![StreamSelection {
                index: 0,
                name: Some("items".into()),
                sync_mode: Some("full_refresh".into()),
                primary_key: Ok(Some(vec![vec!["id".into()]])),
                cursor: None,
            }],
        ),
    ] {
        let diagnostics = contract.validate(&document(extra), &streams);
        assert!(
            diagnostics.iter().any(|d| {
                d.code == "RNL-DESTINATION-INCREMENTAL-MERGE-INVALID"
                    && d.path == "/incremental_merge"
            }),
            "expected incremental_merge diagnostic, got {diagnostics:?}"
        );
    }

    // Default off when omitted.
    let mut default_doc = document(json!({}));
    default_doc
        .as_object_mut()
        .unwrap()
        .remove("incremental_merge");
    assert!(
        !contract
            .load(&default_doc)
            .unwrap()
            .object_configuration()
            .unwrap()
            .config
            .incremental_merge
    );
}

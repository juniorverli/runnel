//! The `ouzel` block of a Connection document: the example validates, and each refusal is a
//! registered `OUZ-*` code at a JSON pointer.

mod common;

use std::collections::BTreeSet;

use common::{connection, edited, enrich_of, found};
use ouzel::{EnrichBlock, OperationKind, Source, check_stream_schemas, parse_enrich};
use serde_json::{Value, json};

fn parse(connection: &Value) -> Result<EnrichBlock, Vec<ouzel::Diagnostic>> {
    parse_enrich(enrich_of(connection), connection, None)
}

fn parse_with_inputs(
    connection: &Value,
    inputs: &[&str],
) -> Result<EnrichBlock, Vec<ouzel::Diagnostic>> {
    let columns: BTreeSet<String> = inputs.iter().map(|c| (*c).to_owned()).collect();
    parse_enrich(enrich_of(connection), connection, Some(&columns))
}

fn refused(connection: &Value) -> Vec<(&'static str, String)> {
    found(&parse(connection).expect_err("the block must be refused"))
}

const OPS: &str = "/ouzel/outputs/memo_enrichment/operations";

#[test]
fn the_example_validates() {
    let connection = connection();
    let block = parse(&connection).expect("the example is valid");
    assert_eq!(block.stream, "survey_memos");
    assert_eq!(block.audio.path, "_runnel_file_path");
    assert_eq!(block.audio.status_in, ["stored", "reused"]);
    assert_eq!(block.model.name, "gemini-2.5-flash");
    assert_eq!(block.rate.max_concurrency, 8);
    assert_eq!(block.outputs.len(), 1);
    let output = &block.outputs[0];
    assert_eq!(output.table, "memo_enrichment");
    assert_eq!(output.primary_key, ["survey_id", "memo_id"]);
    assert_eq!(output.operations.len(), 5);
    assert!(check_stream_schemas(&block, &connection, None).is_empty());
}

#[test]
fn defaults_fill_what_the_example_leaves_out() {
    let connection = edited(|c| {
        c["ouzel"].as_object_mut().unwrap().remove("audio");
        c["ouzel"].as_object_mut().unwrap().remove("rate");
        c["ouzel"].as_object_mut().unwrap().remove("budget");
    });
    let block = parse(&connection).expect("valid");
    assert_eq!(block.audio.sha256, "_runnel_file_sha256");
    assert_eq!(block.audio.content_type, "_runnel_file_content_type");
    assert_eq!(block.audio.size, "_runnel_file_bytes");
    assert_eq!(block.audio.status, "_runnel_file_status");
    assert_eq!(block.audio.max_bytes, 104_857_600);
    assert_eq!(block.audio.max_seconds, 3600);
    assert!(block.budget.is_none());
    assert!(block.rate.max_concurrency >= 1);
}

#[test]
fn operations_are_ordered_by_their_data_dependencies() {
    let block = parse(&connection()).unwrap();
    let order = &block.outputs[0].order;
    let at = |name: &str| order.iter().position(|n| n == name).unwrap();
    assert!(at("transcript") < at("summary"));
    assert!(at("transcript") < at("sentiment"));
    assert!(at("transcript") < at("visit_reason"));
    assert!(at("summary") < at("growth_topic"));
    assert_eq!(order.len(), 5);
}

#[test]
fn sources_resolve_to_audio_an_operation_or_an_input_column() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["sentiment"]["from"] =
            json!("audio");
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("input.notes");
    });
    let block = parse_with_inputs(&connection, &["notes"]).expect("valid");
    let op = |name: &str| {
        block.outputs[0]
            .operations
            .iter()
            .find(|o| o.name == name)
            .unwrap()
    };
    assert_eq!(op("sentiment").from, Source::Audio);
    assert_eq!(op("summary").from, Source::Input("notes".to_owned()));
    assert_eq!(
        op("visit_reason").from,
        Source::Operation("transcript".to_owned())
    );
    assert!(matches!(
        op("transcript").kind,
        OperationKind::Transcription { .. }
    ));
}

#[test]
fn a_missing_from_defaults_to_the_one_transcription() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["sentiment"]
            .as_object_mut()
            .unwrap()
            .remove("from");
    });
    let block = parse(&connection).expect("valid");
    let sentiment = block.outputs[0]
        .operations
        .iter()
        .find(|o| o.name == "sentiment")
        .unwrap();
    assert_eq!(sentiment.from, Source::Operation("transcript".to_owned()));
}

#[test]
fn an_unknown_key_is_refused_at_its_pointer() {
    for (pointer, expected) in [
        ("/ouzel/zzz", "/ouzel/zzz"),
        ("/ouzel/model/zzz", "/ouzel/model/zzz"),
        ("/ouzel/audio/zzz", "/ouzel/audio/zzz"),
        ("/ouzel/rate/zzz", "/ouzel/rate/zzz"),
        ("/ouzel/budget/zzz", "/ouzel/budget/zzz"),
        ("/ouzel/model/pricing/zzz", "/ouzel/model/pricing/zzz"),
        (
            "/ouzel/outputs/memo_enrichment/zzz",
            "/ouzel/outputs/memo_enrichment/zzz",
        ),
        (
            "/ouzel/outputs/memo_enrichment/operations/transcript/zzz",
            "/ouzel/outputs/memo_enrichment/operations/transcript/zzz",
        ),
    ] {
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        let connection = edited(|c| {
            c.pointer_mut(parent).unwrap()[key] = json!(1);
        });
        assert_eq!(
            refused(&connection),
            [("OUZ-UNKNOWN-KEY", expected.to_owned())],
            "{pointer}"
        );
    }
}

#[test]
fn a_taxonomy_block_with_an_unknown_key_is_refused() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["taxonomy"]["zzz"] =
            json!(1);
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-UNKNOWN-KEY",
            format!("{OPS}/visit_reason/taxonomy/zzz")
        )]
    );
}

#[test]
fn an_operation_name_that_is_an_input_column_is_refused() {
    let connection = connection();
    let diagnostics = parse_with_inputs(&connection, &["survey_id", "memo_id", "sentiment"])
        .expect_err("collides");
    assert_eq!(
        found(&diagnostics),
        [("OUZ-OPERATION-NAME-COLLIDES", format!("{OPS}/sentiment"))]
    );
}

/// An operation name starts with a lower-case letter, so no operation can take the name of a row
/// column, which starts with `_ouzel_`: a name like `enrich_score` is an ordinary operation name, and
/// a name that starts with the row-column prefix is not an identifier at all.
#[test]
fn an_operation_name_cannot_collide_with_a_row_column() {
    let accepted = edited(|c| {
        let operations = c["ouzel"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        let summary = operations.remove("summary").unwrap();
        operations.insert("enrich_score".to_owned(), summary);
        operations["growth_topic"]["from"] = json!("enrich_score");
    });
    assert!(parse(&accepted).is_ok(), "{:?}", parse(&accepted).err());
    let refused_name = edited(|c| {
        let operations = c["ouzel"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        let summary = operations.remove("summary").unwrap();
        operations.insert("_ouzel_x".to_owned(), summary);
        operations["growth_topic"]["from"] = json!("_ouzel_x");
    });
    assert_eq!(
        refused(&refused_name),
        [("OUZ-OPERATION-NAME-INVALID", format!("{OPS}/_ouzel_x"))]
    );
}

#[test]
fn an_operation_name_must_be_a_lower_case_identifier() {
    let connection = edited(|c| {
        let operations = c["ouzel"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        let sentiment = operations.remove("sentiment").unwrap();
        operations.insert("Sentiment".to_owned(), sentiment);
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-OPERATION-NAME-INVALID", format!("{OPS}/Sentiment"))]
    );
}

#[test]
fn two_operations_may_not_produce_the_same_column() {
    // `transcript` produces `transcript_language`, so a summary of that name collides.
    let connection = edited(|c| {
        let operations = c["ouzel"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        operations.insert(
            "transcript_language".to_owned(),
            json!({"kind": "summary", "from": "transcript"}),
        );
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-OPERATION-COLUMN-COLLISION",
            format!("{OPS}/transcript_language")
        )]
    );
}

#[test]
fn from_naming_an_unknown_operation_is_refused() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("missing");
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-FROM-UNKNOWN-OPERATION", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn from_naming_an_operation_without_text_is_refused() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("sentiment");
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-FROM-NOT-TEXT", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn from_with_a_cycle_is_refused_at_each_operation_of_the_cycle() {
    let connection = edited(|c| {
        let operations = c["ouzel"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        operations.insert(
            "summary_b".to_owned(),
            json!({"kind": "summary", "from": "summary"}),
        );
        operations["summary"]["from"] = json!("summary_b");
    });
    let diagnostics = refused(&connection);
    assert_eq!(
        diagnostics,
        [
            ("OUZ-FROM-CYCLE", format!("{OPS}/summary/from")),
            ("OUZ-FROM-CYCLE", format!("{OPS}/summary_b/from")),
        ]
    );
}

#[test]
fn an_operation_reading_itself_is_a_cycle() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("summary");
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-FROM-CYCLE", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn from_naming_an_unknown_input_column_is_refused_when_the_columns_are_known() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("input.notes");
    });
    let diagnostics = parse_with_inputs(&connection, &["survey_id", "memo_id"]).unwrap_err();
    assert_eq!(
        found(&diagnostics),
        [("OUZ-FROM-UNKNOWN-INPUT", format!("{OPS}/summary/from"))]
    );
    // Unknown columns are not checked.
    parse(&connection).expect("valid without known input columns");
}

#[test]
fn a_text_operation_may_not_read_the_audio() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] = json!("audio");
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-FROM-INVALID", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn a_missing_from_with_two_transcriptions_is_refused() {
    let connection = edited(|c| {
        let operations = c["ouzel"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        operations.insert("transcript_b".to_owned(), json!({"kind": "transcription"}));
        operations["sentiment"]
            .as_object_mut()
            .unwrap()
            .remove("from");
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-FROM-REQUIRED", format!("{OPS}/sentiment/from"))]
    );
}

#[test]
fn classification_needs_exactly_one_mode() {
    // Manual mode without labels.
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]
            .as_object_mut()
            .unwrap()
            .remove("labels");
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/visit_reason/labels")
        )]
    );
    // Smart mode with labels.
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["growth_topic"]["labels"] =
            json!([{"id": "a", "description": "A"}]);
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/growth_topic/labels")
        )]
    );
    // A taxonomy that is both.
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["taxonomy"] =
            json!({"name": "survey-reason", "version": 2, "file": "../t.yaml"});
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/visit_reason/taxonomy")
        )]
    );
}

#[test]
fn labels_are_checked() {
    let cases = [
        (
            json!({"id": "other", "description": "x"}),
            "OUZ-LABEL-INVALID",
        ),
        (
            json!({"id": "Bad Id", "description": "x"}),
            "OUZ-FIELD-INVALID",
        ),
        (json!({"id": "fine"}), "OUZ-FIELD-REQUIRED"),
    ];
    for (label, code) in cases {
        let connection = edited(|c| {
            c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["labels"] =
                json!([label.clone()]);
        });
        let codes: Vec<&str> = refused(&connection).iter().map(|(c, _)| *c).collect();
        assert_eq!(codes, [code], "{label}");
    }
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["labels"] =
            json!([{"id": "a", "description": "x"}, {"id": "a", "description": "y"}]);
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-LABEL-INVALID",
            format!("{OPS}/visit_reason/labels/1/id")
        )]
    );
}

#[test]
fn proposal_and_drift_belong_to_smart_mode() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["drift"] =
            json!({"other_threshold": 0.1, "window_days": 7, "min_items": 10});
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/visit_reason/drift")
        )]
    );
}

#[test]
fn a_stage_without_prices_is_valid_because_no_limit_is_in_usd() {
    let connection = edited(|c| {
        c["ouzel"]["model"]
            .as_object_mut()
            .unwrap()
            .remove("pricing");
    });
    assert!(parse(&connection).is_ok());
}

#[test]
fn the_stream_must_be_one_of_the_connections() {
    let connection = edited(|c| {
        c["ouzel"]["stream"] = json!("other");
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-STREAM-UNKNOWN", "/ouzel/stream".to_owned())]
    );
}

#[test]
fn transform_may_not_appear_with_enrich() {
    let connection = edited(|c| {
        c["sluice"] = json!({"outputs": {"t": {"sql": "t.sql", "primary_key": ["a"]}}});
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-SLUICE-BLOCK-PRESENT", "/sluice".to_owned())]
    );
}

#[test]
fn bad_values_are_refused_at_their_pointer() {
    for (pointer, value, code) in [
        (
            "/ouzel/model/provider",
            json!("openai"),
            "OUZ-FIELD-INVALID",
        ),
        ("/ouzel/model/location", json!(3), "OUZ-FIELD-INVALID"),
        ("/ouzel/rate/max_concurrency", json!(0), "OUZ-FIELD-INVALID"),
        ("/ouzel/rate/max_attempts", json!("x"), "OUZ-FIELD-INVALID"),
        ("/ouzel/budget/max_tokens", json!(-1), "OUZ-FIELD-INVALID"),
        ("/ouzel/budget/period", json!("week"), "OUZ-FIELD-INVALID"),
        ("/ouzel/audio/max_seconds", json!(0), "OUZ-FIELD-INVALID"),
        ("/ouzel/audio/status_in", json!([]), "OUZ-FIELD-INVALID"),
        (
            "/ouzel/model/pricing/output",
            json!(-0.5),
            "OUZ-FIELD-INVALID",
        ),
    ] {
        let connection = edited(|c| *c.pointer_mut(pointer).unwrap() = value.clone());
        assert_eq!(
            refused(&connection),
            [(code, pointer.to_owned())],
            "{pointer}"
        );
    }
    for (pointer, code) in [
        ("/ouzel/model/name", "OUZ-FIELD-REQUIRED"),
        ("/ouzel/model/project", "OUZ-FIELD-REQUIRED"),
        (
            "/ouzel/outputs/memo_enrichment/primary_key",
            "OUZ-FIELD-REQUIRED",
        ),
        (
            "/ouzel/outputs/memo_enrichment/operations/transcript/kind",
            "OUZ-FIELD-REQUIRED",
        ),
    ] {
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        let connection = edited(|c| {
            c.pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(key);
        });
        assert_eq!(
            refused(&connection),
            [(code, pointer.to_owned())],
            "{pointer}"
        );
    }
}

#[test]
fn an_unknown_kind_is_refused() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["sentiment"]["kind"] =
            json!("translation");
    });
    assert_eq!(
        refused(&connection),
        [(
            "OUZ-OPERATION-KIND-INVALID",
            format!("{OPS}/sentiment/kind")
        )]
    );
}

#[test]
fn on_version_change_takes_the_documented_forms() {
    for (value, ok) in [
        (json!("new_items_only"), true),
        (json!("reclassify"), true),
        (json!({"reclassify": "all"}), true),
        (json!({"reclassify": "since", "since": "2026-11-01"}), true),
        (json!({"reclassify": "since"}), false),
        (json!({"reclassify": "since", "since": "yesterday"}), false),
        (json!("sometimes"), false),
    ] {
        let connection = edited(|c| {
            c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["growth_topic"]["on_version_change"] =
                value.clone();
        });
        assert_eq!(parse(&connection).is_ok(), ok, "{value}");
    }
}

#[test]
fn mode_is_online_by_default_and_may_be_batch() {
    assert_eq!(parse(&connection()).unwrap().mode, ouzel::Mode::Online);
    let batch = edited(|c| c["ouzel"]["mode"] = json!("batch"));
    assert_eq!(parse(&batch).unwrap().mode, ouzel::Mode::Batch);
    assert_eq!(ouzel::Mode::Batch.name(), "batch");
    let bad = edited(|c| c["ouzel"]["mode"] = json!("turbo"));
    assert_eq!(
        refused(&bad),
        [("OUZ-FIELD-INVALID", "/ouzel/mode".to_owned())]
    );
}

#[test]
fn batch_cadence_defaults_apply_with_batch_mode_only() {
    assert!(parse(&connection()).unwrap().batch.is_none());
    let batch = edited(|c| c["ouzel"]["mode"] = json!("batch"));
    let config = parse(&batch)
        .unwrap()
        .batch
        .expect("batch mode has a cadence");
    assert_eq!(config, ouzel::BatchConfig::default());
    assert!(config.submit_interval_seconds >= 60 && config.poll_interval_seconds >= 10);
}

#[test]
fn the_batch_block_sets_the_cadence() {
    let connection = edited(|c| {
        c["ouzel"]["mode"] = json!("batch");
        c["ouzel"]["batch"] = json!({
            "submit_interval_seconds": 900,
            "poll_interval_seconds": 30,
            "min_items": 500,
            "max_wait_seconds": 7200,
            "max_open_jobs": 3
        });
    });
    let config = parse(&connection).unwrap().batch.unwrap();
    assert_eq!(
        (
            config.submit_interval_seconds,
            config.poll_interval_seconds,
            config.min_items,
            config.max_wait_seconds,
            config.max_open_jobs
        ),
        (900, 30, 500, 7200, 3)
    );
}

#[test]
fn a_batch_block_needs_batch_mode() {
    for mode in [None, Some("online")] {
        let connection = edited(|c| {
            if let Some(mode) = mode {
                c["ouzel"]["mode"] = json!(mode);
            }
            c["ouzel"]["batch"] = json!({"poll_interval_seconds": 30});
        });
        assert_eq!(
            refused(&connection),
            [("OUZ-BATCH-REQUIRES-BATCH-MODE", "/ouzel/batch".to_owned())]
        );
    }
}

#[test]
fn the_batch_intervals_have_minimums() {
    for (key, value, ok) in [
        ("poll_interval_seconds", 10, true),
        ("poll_interval_seconds", 9, false),
        ("submit_interval_seconds", 60, true),
        ("submit_interval_seconds", 59, false),
        ("min_items", 0, false),
        ("max_open_jobs", 0, false),
        ("max_wait_seconds", 59, false),
    ] {
        let connection = edited(|c| {
            c["ouzel"]["mode"] = json!("batch");
            c["ouzel"]["batch"] = json!({ key: value });
        });
        match parse(&connection) {
            Ok(_) => assert!(ok, "{key} = {value}"),
            Err(errors) => {
                assert!(!ok, "{key} = {value}");
                assert_eq!(
                    found(&errors),
                    [("OUZ-FIELD-INVALID", format!("/ouzel/batch/{key}"))]
                );
            }
        }
    }
    let unknown = edited(|c| {
        c["ouzel"]["mode"] = json!("batch");
        c["ouzel"]["batch"] = json!({"zzz": 1});
    });
    assert_eq!(
        refused(&unknown),
        [("OUZ-UNKNOWN-KEY", "/ouzel/batch/zzz".to_owned())]
    );
}

#[test]
fn the_three_levels_of_limits_parse() {
    let connection = edited(|c| {
        c["ouzel"]["budget"] = json!({
            "max_input_tokens_per_item": 200000,
            "max_output_tokens_per_item": 8192,
            "max_tokens": 50000000,
            "period": "month"
        });
        c["ouzel"]["limits"] = json!({"max_calls_per_run": 500, "max_items_per_run": 1000});
    });
    let block = parse(&connection).unwrap();
    let budget = block.budget.unwrap();
    assert_eq!(budget.max_input_tokens_per_item, Some(200_000));
    assert_eq!(budget.max_output_tokens_per_item, Some(8192));
    assert_eq!(budget.max_tokens, Some(50_000_000));
    assert_eq!(budget.period, Some(ouzel::Period::Month));
    let limits = block.limits.unwrap();
    assert_eq!(limits.max_calls_per_run, Some(500));
    assert_eq!(limits.max_items_per_run, Some(1000));
}

#[test]
fn a_removed_cap_is_refused_and_names_where_it_went() {
    for (key, value, hint) in [
        ("max_usd_per_run", json!(25), "budget.max_tokens"),
        ("max_usd_per_day", json!(100), "period: day"),
        ("max_tokens_per_run", json!(1000), "budget.max_tokens"),
        ("max_tokens_per_day", json!(1000), "period: day"),
        (
            "max_calls_per_run",
            json!(5),
            "ouzel.limits.max_calls_per_run",
        ),
        (
            "max_items_per_run",
            json!(5),
            "ouzel.limits.max_items_per_run",
        ),
    ] {
        let connection = edited(|c| c["ouzel"]["budget"][key] = value.clone());
        let found = parse_enrich(enrich_of(&connection), &connection, None).unwrap_err();
        let removed: Vec<_> = found
            .iter()
            .filter(|d| d.path == format!("/ouzel/budget/{key}"))
            .collect();
        assert_eq!(removed.len(), 1, "{key}: {found:?}");
        assert_eq!(removed[0].code, "OUZ-UNKNOWN-KEY");
        assert!(
            removed[0].message.contains(hint),
            "{key}: {}",
            removed[0].message
        );
    }
}

#[test]
fn a_period_needs_a_total_to_restart() {
    let connection = edited(|c| {
        c["ouzel"]["budget"] = json!({"max_output_tokens_per_item": 100, "period": "day"});
    });
    assert_eq!(
        refused(&connection),
        [("OUZ-FIELD-INVALID", "/ouzel/budget/period".to_owned())]
    );
}

#[test]
fn a_budget_needs_a_limit_and_a_total_is_a_positive_integer() {
    let empty = edited(|c| c["ouzel"]["budget"] = json!({}));
    assert_eq!(
        refused(&empty),
        [("OUZ-FIELD-INVALID", "/ouzel/budget".to_owned())]
    );
    let zero = edited(|c| c["ouzel"]["budget"]["max_tokens"] = json!(0));
    assert_eq!(
        refused(&zero),
        [("OUZ-FIELD-INVALID", "/ouzel/budget/max_tokens".to_owned())]
    );
}

// check_stream_schemas

const SCHEMA: &str = "/output/stream_schemas/memo_enrichment";

fn schema_diagnostics(connection: &Value, inputs: Option<&[&str]>) -> Vec<(&'static str, String)> {
    let columns: Option<BTreeSet<String>> =
        inputs.map(|i| i.iter().map(|c| (*c).to_owned()).collect());
    let block = parse_enrich(enrich_of(connection), connection, columns.as_ref()).unwrap();
    found(&check_stream_schemas(&block, connection, columns.as_ref()))
}

const INPUTS: &[&str] = &["survey_id", "memo_id", "_runnel_file_path"];

#[test]
fn a_classification_must_require_its_taxonomy_version() {
    let connection = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["required"] = json!([
            "survey_id",
            "memo_id",
            "_ouzel_status",
            "growth_topic_taxonomy_version"
        ]);
    });
    assert_eq!(
        schema_diagnostics(&connection, None),
        [("OUZ-REQUIRED-COLUMN-MISSING", format!("{SCHEMA}/required"))]
    );
}

#[test]
fn the_ouzel_status_column_and_the_primary_key_are_required_too() {
    let connection = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["required"] = json!([
            "survey_id",
            "visit_reason_taxonomy_version",
            "growth_topic_taxonomy_version"
        ]);
    });
    // One diagnostic per missing column, in a fixed order.
    assert_eq!(
        schema_diagnostics(&connection, None),
        [
            ("OUZ-REQUIRED-COLUMN-MISSING", format!("{SCHEMA}/required")),
            ("OUZ-REQUIRED-COLUMN-MISSING", format!("{SCHEMA}/required")),
        ]
    );
}

#[test]
fn a_required_column_must_be_a_declared_property() {
    let connection = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]
            .as_object_mut()
            .unwrap()
            .remove("_ouzel_status");
    });
    assert_eq!(
        schema_diagnostics(&connection, None),
        [(
            "OUZ-REQUIRED-COLUMN-MISSING",
            format!("{SCHEMA}/properties")
        )]
    );
}

#[test]
fn a_property_that_is_neither_an_input_nor_an_operation_column_is_refused() {
    let connection = edited(|c| {
        let properties = &mut c["output"]["stream_schemas"]["memo_enrichment"]["properties"];
        properties["bogus"] = json!({"type": "string"});
        // `visit_reason` is not a multi-label classification.
        properties["visit_reason_labels_json"] = json!({"type": "string"});
        // The sentiment operation has no `_language` column.
        properties["sentiment_language"] = json!({"type": "string"});
        // The diagnostics follow the order of the property names.
    });
    assert_eq!(
        schema_diagnostics(&connection, Some(INPUTS)),
        [
            (
                "OUZ-STREAM-SCHEMA-PROPERTY-UNKNOWN",
                format!("{SCHEMA}/properties/bogus")
            ),
            (
                "OUZ-STREAM-SCHEMA-PROPERTY-UNKNOWN",
                format!("{SCHEMA}/properties/sentiment_language")
            ),
            (
                "OUZ-STREAM-SCHEMA-PROPERTY-UNKNOWN",
                format!("{SCHEMA}/properties/visit_reason_labels_json")
            ),
        ]
    );
}

#[test]
fn an_unknown_property_is_presumed_an_input_when_the_columns_are_not_known() {
    let connection = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]["bogus"] =
            json!({"type": "string"});
    });
    assert!(schema_diagnostics(&connection, None).is_empty());
}

#[test]
fn a_reserved_name_is_never_an_input() {
    let connection = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]["_ouzel_bogus"] =
            json!({"type": "string"});
    });
    assert_eq!(
        schema_diagnostics(&connection, None),
        [(
            "OUZ-STREAM-SCHEMA-PROPERTY-UNKNOWN",
            format!("{SCHEMA}/properties/_ouzel_bogus")
        )]
    );
}

#[test]
fn a_multi_label_classification_has_a_labels_column() {
    let connection = edited(|c| {
        c["ouzel"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["multi_label"] =
            json!(true);
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]["visit_reason_labels_json"] =
            json!({"type": "string"});
    });
    assert!(schema_diagnostics(&connection, Some(INPUTS)).is_empty());
}

#[test]
fn every_output_needs_a_declared_schema_and_no_schema_is_for_an_unknown_table() {
    let connection = edited(|c| {
        let schemas = c["output"]["stream_schemas"].as_object_mut().unwrap();
        let schema = schemas.remove("memo_enrichment").unwrap();
        schemas.insert("elsewhere".to_owned(), schema);
    });
    assert_eq!(
        schema_diagnostics(&connection, None),
        [
            (
                "OUZ-STREAM-SCHEMA-MISSING",
                "/output/stream_schemas".to_owned()
            ),
            (
                "OUZ-STREAM-SCHEMA-UNKNOWN-TABLE",
                "/output/stream_schemas/elsewhere".to_owned()
            ),
        ]
    );
}

#[test]
fn the_primary_key_and_order_by_columns_must_be_declared_properties() {
    let connection = edited(|c| {
        let properties = c["output"]["stream_schemas"]["memo_enrichment"]["properties"]
            .as_object_mut()
            .unwrap();
        properties.remove("memo_id");
        properties.remove("_ouzel_enriched_at");
    });
    let diagnostics = schema_diagnostics(&connection, None);
    assert!(diagnostics.contains(&(
        "OUZ-REQUIRED-COLUMN-MISSING",
        format!("{SCHEMA}/properties")
    )));
    assert!(diagnostics.contains(&(
        "OUZ-ORDER-BY-NOT-DECLARED",
        "/ouzel/outputs/memo_enrichment/order_by".to_owned()
    )));
}

#[test]
fn every_diagnostic_is_registered_and_carries_its_document() {
    let connection = edited(|c| {
        c["ouzel"]["zzz"] = json!(1);
        c["sluice"] = json!({});
    });
    let diagnostics = parse(&connection).unwrap_err();
    assert!(diagnostics.len() >= 2);
    for diagnostic in &diagnostics {
        assert!(
            ouzel::diagnostics::lookup(diagnostic.code).is_some(),
            "{} is not registered",
            diagnostic.code
        );
        assert_eq!(diagnostic.document, "connection");
    }
}

fn with_endpoint(endpoint: Value) -> Value {
    edited(|c| c["ouzel"]["model"]["endpoint"] = endpoint)
}

#[test]
fn a_model_endpoint_is_absent_by_default() {
    let block = parse(&connection()).expect("valid");
    assert_eq!(block.model.endpoint, None);
}

#[test]
fn a_model_endpoint_may_be_loopback_http_or_a_vertex_https_origin() {
    for endpoint in [
        "http://127.0.0.1:8080",
        "http://127.0.0.1:8080/",
        "http://localhost:4443",
        "http://[::1]:9000",
        "https://aiplatform.googleapis.com",
        "https://us-central1-aiplatform.googleapis.com:443/",
    ] {
        let block = parse(&with_endpoint(json!(endpoint))).expect(endpoint);
        assert_eq!(block.model.endpoint.as_deref(), Some(endpoint));
    }
}

#[test]
fn a_plain_http_model_endpoint_must_be_loopback() {
    for endpoint in [
        "http://api.example.com:8080",
        "http://10.0.0.5:8080",
        "http://127.0.0.1",
        "http://127.0.0.1:0",
        "http://127.0.0.1:8080/v1",
        "http://user:secret@127.0.0.1:8080",
        "http://127.0.0.1.example.com:8080",
        "http://localhost.example.com:8080",
        "ftp://127.0.0.1:8080",
        "https://user@vertex.example.com",
        "https://vertex.example.com/path?query",
        "http://127.0.0.1:8080 ",
        "",
    ] {
        assert_eq!(
            refused(&with_endpoint(json!(endpoint))),
            [("OUZ-FIELD-INVALID", "/ouzel/model/endpoint".to_owned())],
            "{endpoint:?}"
        );
    }
    assert_eq!(
        refused(&with_endpoint(json!(5))),
        [("OUZ-FIELD-INVALID", "/ouzel/model/endpoint".to_owned())]
    );
}

#[test]
fn the_model_endpoint_does_not_change_an_operation_digest() {
    let plain = parse(&connection()).unwrap();
    let local = parse(&with_endpoint(json!("http://127.0.0.1:8080"))).unwrap();
    let operation = &plain.outputs[0].operations[0];
    assert_eq!(
        ouzel::operation_digest(&plain.model, operation, None, None),
        ouzel::operation_digest(&local.model, operation, None, None)
    );
}

#[test]
fn legacy_exclusion_list_configuration_is_accepted() {
    let connection = edited(|c| {
        c["ouzel"]["skip"] = json!({
            "path": "legacy.csv",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
    });
    parse(&connection).expect("a legacy exclusion list is supported");
}

#[test]
fn audio_list_and_pick_read_one_file_of_the_list_column() {
    let connection = edited(|c| {
        c["ouzel"]["audio"] = json!({
            "list": "_runnel_files",
            "pick": {"content_type_prefix": "audio/"},
            "max_bytes": 1000,
        });
    });
    let block = parse(&connection).expect("a list and a pick are valid");
    assert_eq!(block.audio.list.as_deref(), Some("_runnel_files"));
    assert_eq!(
        block
            .audio
            .pick
            .as_ref()
            .map(|pick| pick.content_type_prefix.as_str()),
        Some("audio/")
    );
    assert_eq!(block.audio.columns(), ["_runnel_files"]);
    // A stage without a list keeps the single-file columns and no pick.
    let plain = parse(&connection_of_example()).expect("the example is valid");
    assert!(plain.audio.list.is_none() && plain.audio.pick.is_none());
    assert_eq!(plain.audio.columns().len(), 5);
}

fn connection_of_example() -> Value {
    connection()
}

#[test]
fn a_list_excludes_the_single_file_columns_and_goes_with_a_pick() {
    for (edit, at) in [
        (
            json!({"list": "_runnel_files", "pick": {"content_type_prefix": "audio/"}, "path": "p"}),
            "/ouzel/audio/path",
        ),
        (
            json!({"list": "_runnel_files", "pick": {"content_type_prefix": "audio/"}, "status": "s"}),
            "/ouzel/audio/status",
        ),
        (json!({"list": "_runnel_files"}), "/ouzel/audio/pick"),
        (
            json!({"pick": {"content_type_prefix": "audio/"}}),
            "/ouzel/audio/list",
        ),
        (
            json!({"list": "_runnel_files", "pick": {}}),
            "/ouzel/audio/pick/content_type_prefix",
        ),
        (
            json!({"list": "not a column", "pick": {"content_type_prefix": "audio/"}}),
            "/ouzel/audio/list",
        ),
    ] {
        let connection = edited(|c| c["ouzel"]["audio"] = edit.clone());
        let refusals = refused(&connection);
        assert!(
            refusals
                .iter()
                .any(|(code, path)| *code == "OUZ-FIELD-INVALID" && path.as_str() == at),
            "{edit}: {refusals:?}"
        );
    }
}

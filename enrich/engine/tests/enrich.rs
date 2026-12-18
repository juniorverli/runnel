//! The `enrich` block of a Pipeline document: the example validates, and each refusal is a
//! registered `ENR-*` code at a JSON pointer.

mod common;

use std::collections::BTreeSet;

use common::{edited, enrich_of, found, pipeline};
use runnel_enrich::{EnrichBlock, OperationKind, Source, check_stream_schemas, parse_enrich};
use serde_json::{Value, json};

fn parse(pipeline: &Value) -> Result<EnrichBlock, Vec<runnel_enrich::Diagnostic>> {
    parse_enrich(enrich_of(pipeline), pipeline, None)
}

fn parse_with_inputs(
    pipeline: &Value,
    inputs: &[&str],
) -> Result<EnrichBlock, Vec<runnel_enrich::Diagnostic>> {
    let columns: BTreeSet<String> = inputs.iter().map(|c| (*c).to_owned()).collect();
    parse_enrich(enrich_of(pipeline), pipeline, Some(&columns))
}

fn refused(pipeline: &Value) -> Vec<(&'static str, String)> {
    found(&parse(pipeline).expect_err("the block must be refused"))
}

const OPS: &str = "/enrich/outputs/memo_enrichment/operations";

#[test]
fn the_example_validates() {
    let pipeline = pipeline();
    let block = parse(&pipeline).expect("the example is valid");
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
    assert!(check_stream_schemas(&block, &pipeline, None).is_empty());
}

#[test]
fn defaults_fill_what_the_example_leaves_out() {
    let pipeline = edited(|c| {
        c["enrich"].as_object_mut().unwrap().remove("audio");
        c["enrich"].as_object_mut().unwrap().remove("rate");
        c["enrich"].as_object_mut().unwrap().remove("budget");
    });
    let block = parse(&pipeline).expect("valid");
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
    let block = parse(&pipeline()).unwrap();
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
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["sentiment"]["from"] =
            json!("audio");
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("input.notes");
    });
    let block = parse_with_inputs(&pipeline, &["notes"]).expect("valid");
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
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["sentiment"]
            .as_object_mut()
            .unwrap()
            .remove("from");
    });
    let block = parse(&pipeline).expect("valid");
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
        ("/enrich/zzz", "/enrich/zzz"),
        ("/enrich/model/zzz", "/enrich/model/zzz"),
        ("/enrich/audio/zzz", "/enrich/audio/zzz"),
        ("/enrich/rate/zzz", "/enrich/rate/zzz"),
        ("/enrich/budget/zzz", "/enrich/budget/zzz"),
        ("/enrich/model/pricing/zzz", "/enrich/model/pricing/zzz"),
        (
            "/enrich/outputs/memo_enrichment/zzz",
            "/enrich/outputs/memo_enrichment/zzz",
        ),
        (
            "/enrich/outputs/memo_enrichment/operations/transcript/zzz",
            "/enrich/outputs/memo_enrichment/operations/transcript/zzz",
        ),
    ] {
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        let pipeline = edited(|c| {
            c.pointer_mut(parent).unwrap()[key] = json!(1);
        });
        assert_eq!(
            refused(&pipeline),
            [("ENR-UNKNOWN-KEY", expected.to_owned())],
            "{pointer}"
        );
    }
}

#[test]
fn a_taxonomy_block_with_an_unknown_key_is_refused() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["taxonomy"]["zzz"] =
            json!(1);
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-UNKNOWN-KEY",
            format!("{OPS}/visit_reason/taxonomy/zzz")
        )]
    );
}

#[test]
fn an_operation_name_that_is_an_input_column_is_refused() {
    let pipeline = pipeline();
    let diagnostics =
        parse_with_inputs(&pipeline, &["survey_id", "memo_id", "sentiment"]).expect_err("collides");
    assert_eq!(
        found(&diagnostics),
        [("ENR-OPERATION-NAME-COLLIDES", format!("{OPS}/sentiment"))]
    );
}

/// An operation name starts with a lower-case letter, so no operation can take the name of a row
/// column, which starts with `_runnel_enrich_`: a name like `enrich_score` is an ordinary operation name, and
/// a name that starts with the row-column prefix is not an identifier at all.
#[test]
fn an_operation_name_cannot_collide_with_a_row_column() {
    let accepted = edited(|c| {
        let operations = c["enrich"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        let summary = operations.remove("summary").unwrap();
        operations.insert("enrich_score".to_owned(), summary);
        operations["growth_topic"]["from"] = json!("enrich_score");
    });
    assert!(parse(&accepted).is_ok(), "{:?}", parse(&accepted).err());
    let refused_name = edited(|c| {
        let operations = c["enrich"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        let summary = operations.remove("summary").unwrap();
        operations.insert("_runnel_enrich_x".to_owned(), summary);
        operations["growth_topic"]["from"] = json!("_runnel_enrich_x");
    });
    assert_eq!(
        refused(&refused_name),
        [(
            "ENR-OPERATION-NAME-INVALID",
            format!("{OPS}/_runnel_enrich_x")
        )]
    );
}

#[test]
fn an_operation_name_must_be_a_lower_case_identifier() {
    let pipeline = edited(|c| {
        let operations = c["enrich"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        let sentiment = operations.remove("sentiment").unwrap();
        operations.insert("Sentiment".to_owned(), sentiment);
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-OPERATION-NAME-INVALID", format!("{OPS}/Sentiment"))]
    );
}

#[test]
fn two_operations_may_not_produce_the_same_column() {
    // `transcript` produces `transcript_language`, so a summary of that name collides.
    let pipeline = edited(|c| {
        let operations = c["enrich"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        operations.insert(
            "transcript_language".to_owned(),
            json!({"kind": "summary", "from": "transcript"}),
        );
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-OPERATION-COLUMN-COLLISION",
            format!("{OPS}/transcript_language")
        )]
    );
}

#[test]
fn from_naming_an_unknown_operation_is_refused() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("missing");
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-FROM-UNKNOWN-OPERATION", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn from_naming_an_operation_without_text_is_refused() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("sentiment");
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-FROM-NOT-TEXT", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn from_with_a_cycle_is_refused_at_each_operation_of_the_cycle() {
    let pipeline = edited(|c| {
        let operations = c["enrich"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        operations.insert(
            "summary_b".to_owned(),
            json!({"kind": "summary", "from": "summary"}),
        );
        operations["summary"]["from"] = json!("summary_b");
    });
    let diagnostics = refused(&pipeline);
    assert_eq!(
        diagnostics,
        [
            ("ENR-FROM-CYCLE", format!("{OPS}/summary/from")),
            ("ENR-FROM-CYCLE", format!("{OPS}/summary_b/from")),
        ]
    );
}

#[test]
fn an_operation_reading_itself_is_a_cycle() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("summary");
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-FROM-CYCLE", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn from_naming_an_unknown_input_column_is_refused_when_the_columns_are_known() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
            json!("input.notes");
    });
    let diagnostics = parse_with_inputs(&pipeline, &["survey_id", "memo_id"]).unwrap_err();
    assert_eq!(
        found(&diagnostics),
        [("ENR-FROM-UNKNOWN-INPUT", format!("{OPS}/summary/from"))]
    );
    // Unknown columns are not checked.
    parse(&pipeline).expect("valid without known input columns");
}

#[test]
fn allow_input_lists_the_columns_and_paths_the_model_may_see() {
    let listed = edited(|c| {
        c["enrich"]["allow_input"] = json!(["survey_id", "payload.customer.note"]);
    });
    let block = parse(&listed).expect("valid");
    assert_eq!(
        block.allow_input.as_deref(),
        Some(&["survey_id".to_owned(), "payload.customer.note".to_owned()][..])
    );
    assert!(parse(&pipeline()).unwrap().allow_input.is_none());
}

#[test]
fn an_allow_input_entry_that_is_not_an_input_column_is_refused_when_the_columns_are_known() {
    let pipeline = edited(|c| {
        c["enrich"]["allow_input"] = json!(["survey_id", "nope.deep"]);
    });
    let diagnostics = parse_with_inputs(&pipeline, &["survey_id", "memo_id"]).unwrap_err();
    assert_eq!(
        found(&diagnostics),
        [("ENR-ALLOW-PATH-UNKNOWN", "/enrich/allow_input/1".to_owned())]
    );
    // Unknown columns are not checked.
    parse(&pipeline).expect("valid without known input columns");
}

#[test]
fn a_malformed_allow_input_is_refused_at_its_pointer() {
    for value in [
        json!("survey_id"),
        json!([]),
        json!([3]),
        json!(["a..b"]),
        json!(["a", "a"]),
    ] {
        let pipeline = edited(|c| c["enrich"]["allow_input"] = value.clone());
        let diagnostics = refused(&pipeline);
        assert!(
            diagnostics
                .iter()
                .all(|(_, pointer)| pointer.starts_with("/enrich/allow_input")),
            "{value}: {diagnostics:?}"
        );
    }
}

#[test]
fn an_operation_may_read_only_a_whole_column_that_allow_input_names() {
    let reading = |allowed: Value| {
        edited(|c| {
            c["enrich"]["allow_input"] = allowed.clone();
            c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] =
                json!("input.notes");
        })
    };
    parse(&reading(json!(["notes"]))).expect("the column is listed");
    let diagnostics = parse(&reading(json!(["survey_id"]))).unwrap_err();
    assert_eq!(
        found(&diagnostics),
        [("ENR-INPUT-NOT-ALLOWED", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn a_text_operation_may_not_read_the_audio() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["from"] = json!("audio");
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-FROM-INVALID", format!("{OPS}/summary/from"))]
    );
}

#[test]
fn a_missing_from_with_two_transcriptions_is_refused() {
    let pipeline = edited(|c| {
        let operations = c["enrich"]["outputs"]["memo_enrichment"]["operations"]
            .as_object_mut()
            .unwrap();
        operations.insert("transcript_b".to_owned(), json!({"kind": "transcription"}));
        operations["sentiment"]
            .as_object_mut()
            .unwrap()
            .remove("from");
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-FROM-REQUIRED", format!("{OPS}/sentiment/from"))]
    );
}

#[test]
fn classification_needs_exactly_one_mode() {
    // Manual mode without labels.
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]
            .as_object_mut()
            .unwrap()
            .remove("labels");
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/visit_reason/labels")
        )]
    );
    // Smart mode with labels.
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["growth_topic"]["labels"] =
            json!([{"id": "a", "description": "A"}]);
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/growth_topic/labels")
        )]
    );
    // A taxonomy that is both.
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["taxonomy"] =
            json!({"name": "survey-reason", "version": 2, "file": "../t.yaml"});
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/visit_reason/taxonomy")
        )]
    );
}

#[test]
fn labels_are_checked() {
    let cases = [
        (
            json!({"id": "other", "description": "x"}),
            "ENR-LABEL-INVALID",
        ),
        (
            json!({"id": "Bad Id", "description": "x"}),
            "ENR-FIELD-INVALID",
        ),
        (json!({"id": "fine"}), "ENR-FIELD-REQUIRED"),
    ];
    for (label, code) in cases {
        let pipeline = edited(|c| {
            c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["labels"] =
                json!([label.clone()]);
        });
        let codes: Vec<&str> = refused(&pipeline).iter().map(|(c, _)| *c).collect();
        assert_eq!(codes, [code], "{label}");
    }
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["labels"] =
            json!([{"id": "a", "description": "x"}, {"id": "a", "description": "y"}]);
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-LABEL-INVALID",
            format!("{OPS}/visit_reason/labels/1/id")
        )]
    );
}

#[test]
fn proposal_and_drift_belong_to_smart_mode() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["drift"] =
            json!({"other_threshold": 0.1, "window_days": 7, "min_items": 10});
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-CLASSIFICATION-MODE-INVALID",
            format!("{OPS}/visit_reason/drift")
        )]
    );
}

#[test]
fn a_stage_without_prices_is_valid_because_no_limit_is_in_usd() {
    let pipeline = edited(|c| {
        c["enrich"]["model"]
            .as_object_mut()
            .unwrap()
            .remove("pricing");
    });
    assert!(parse(&pipeline).is_ok());
}

#[test]
fn the_stream_must_be_one_of_the_pipelines() {
    let pipeline = edited(|c| {
        c["enrich"]["stream"] = json!("other");
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-STREAM-UNKNOWN", "/enrich/stream".to_owned())]
    );
}

#[test]
fn transform_may_not_appear_with_enrich() {
    let pipeline = edited(|c| {
        c["transform"] = json!({"outputs": {"t": {"sql": "t.sql", "primary_key": ["a"]}}});
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-TRANSFORM-BLOCK-PRESENT", "/transform".to_owned())]
    );
}

#[test]
fn bad_values_are_refused_at_their_pointer() {
    for (pointer, value, code) in [
        (
            "/enrich/model/provider",
            json!("openai"),
            "ENR-FIELD-INVALID",
        ),
        ("/enrich/model/location", json!(3), "ENR-FIELD-INVALID"),
        (
            "/enrich/rate/max_concurrency",
            json!(0),
            "ENR-FIELD-INVALID",
        ),
        ("/enrich/rate/max_attempts", json!("x"), "ENR-FIELD-INVALID"),
        ("/enrich/budget/max_tokens", json!(-1), "ENR-FIELD-INVALID"),
        ("/enrich/budget/period", json!("week"), "ENR-FIELD-INVALID"),
        ("/enrich/audio/max_seconds", json!(0), "ENR-FIELD-INVALID"),
        ("/enrich/audio/status_in", json!([]), "ENR-FIELD-INVALID"),
        (
            "/enrich/model/pricing/output",
            json!(-0.5),
            "ENR-FIELD-INVALID",
        ),
    ] {
        let pipeline = edited(|c| *c.pointer_mut(pointer).unwrap() = value.clone());
        assert_eq!(
            refused(&pipeline),
            [(code, pointer.to_owned())],
            "{pointer}"
        );
    }
    for (pointer, code) in [
        ("/enrich/model/name", "ENR-FIELD-REQUIRED"),
        ("/enrich/model/project", "ENR-FIELD-REQUIRED"),
        (
            "/enrich/outputs/memo_enrichment/primary_key",
            "ENR-FIELD-REQUIRED",
        ),
        (
            "/enrich/outputs/memo_enrichment/operations/transcript/kind",
            "ENR-FIELD-REQUIRED",
        ),
    ] {
        let (parent, key) = pointer.rsplit_once('/').unwrap();
        let pipeline = edited(|c| {
            c.pointer_mut(parent)
                .unwrap()
                .as_object_mut()
                .unwrap()
                .remove(key);
        });
        assert_eq!(
            refused(&pipeline),
            [(code, pointer.to_owned())],
            "{pointer}"
        );
    }
}

#[test]
fn an_unknown_kind_is_refused() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["sentiment"]["kind"] =
            json!("translation");
    });
    assert_eq!(
        refused(&pipeline),
        [(
            "ENR-OPERATION-KIND-INVALID",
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
        let pipeline = edited(|c| {
            c["enrich"]["outputs"]["memo_enrichment"]["operations"]["growth_topic"]["on_version_change"] =
                value.clone();
        });
        assert_eq!(parse(&pipeline).is_ok(), ok, "{value}");
    }
}

#[test]
fn mode_is_online_by_default_and_may_be_batch() {
    assert_eq!(
        parse(&pipeline()).unwrap().mode,
        runnel_enrich::Mode::Online
    );
    let batch = edited(|c| c["enrich"]["mode"] = json!("batch"));
    assert_eq!(parse(&batch).unwrap().mode, runnel_enrich::Mode::Batch);
    assert_eq!(runnel_enrich::Mode::Batch.name(), "batch");
    let bad = edited(|c| c["enrich"]["mode"] = json!("turbo"));
    assert_eq!(
        refused(&bad),
        [("ENR-FIELD-INVALID", "/enrich/mode".to_owned())]
    );
}

#[test]
fn batch_cadence_defaults_apply_with_batch_mode_only() {
    assert!(parse(&pipeline()).unwrap().batch.is_none());
    let batch = edited(|c| c["enrich"]["mode"] = json!("batch"));
    let config = parse(&batch)
        .unwrap()
        .batch
        .expect("batch mode has a cadence");
    assert_eq!(config, runnel_enrich::BatchConfig::default());
    assert!(config.submit_interval_seconds >= 60 && config.poll_interval_seconds >= 10);
}

#[test]
fn the_batch_block_sets_the_cadence() {
    let pipeline = edited(|c| {
        c["enrich"]["mode"] = json!("batch");
        c["enrich"]["batch"] = json!({
            "submit_interval_seconds": 900,
            "poll_interval_seconds": 30,
            "min_items": 500,
            "max_wait_seconds": 7200,
            "max_open_jobs": 3
        });
    });
    let config = parse(&pipeline).unwrap().batch.unwrap();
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
        let pipeline = edited(|c| {
            if let Some(mode) = mode {
                c["enrich"]["mode"] = json!(mode);
            }
            c["enrich"]["batch"] = json!({"poll_interval_seconds": 30});
        });
        assert_eq!(
            refused(&pipeline),
            [("ENR-BATCH-REQUIRES-BATCH-MODE", "/enrich/batch".to_owned())]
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
        let pipeline = edited(|c| {
            c["enrich"]["mode"] = json!("batch");
            c["enrich"]["batch"] = json!({ key: value });
        });
        match parse(&pipeline) {
            Ok(_) => assert!(ok, "{key} = {value}"),
            Err(errors) => {
                assert!(!ok, "{key} = {value}");
                assert_eq!(
                    found(&errors),
                    [("ENR-FIELD-INVALID", format!("/enrich/batch/{key}"))]
                );
            }
        }
    }
    let unknown = edited(|c| {
        c["enrich"]["mode"] = json!("batch");
        c["enrich"]["batch"] = json!({"zzz": 1});
    });
    assert_eq!(
        refused(&unknown),
        [("ENR-UNKNOWN-KEY", "/enrich/batch/zzz".to_owned())]
    );
}

#[test]
fn the_three_levels_of_limits_parse() {
    let pipeline = edited(|c| {
        c["enrich"]["budget"] = json!({
            "max_input_tokens_per_item": 200000,
            "max_output_tokens_per_item": 8192,
            "max_tokens": 50000000,
            "period": "month"
        });
        c["enrich"]["limits"] = json!({"max_calls_per_run": 500, "max_items_per_run": 1000});
    });
    let block = parse(&pipeline).unwrap();
    let budget = block.budget.unwrap();
    assert_eq!(budget.max_input_tokens_per_item, Some(200_000));
    assert_eq!(budget.max_output_tokens_per_item, Some(8192));
    assert_eq!(budget.max_tokens, Some(50_000_000));
    assert_eq!(budget.period, Some(runnel_enrich::Period::Month));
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
            "enrich.<stage>.limits.max_calls_per_run",
        ),
        (
            "max_items_per_run",
            json!(5),
            "enrich.<stage>.limits.max_items_per_run",
        ),
    ] {
        let pipeline = edited(|c| c["enrich"]["budget"][key] = value.clone());
        let found = parse_enrich(enrich_of(&pipeline), &pipeline, None).unwrap_err();
        let removed: Vec<_> = found
            .iter()
            .filter(|d| d.path == format!("/enrich/budget/{key}"))
            .collect();
        assert_eq!(removed.len(), 1, "{key}: {found:?}");
        assert_eq!(removed[0].code, "ENR-UNKNOWN-KEY");
        assert!(
            removed[0].message.contains(hint),
            "{key}: {}",
            removed[0].message
        );
    }
}

#[test]
fn a_period_needs_a_total_to_restart() {
    let pipeline = edited(|c| {
        c["enrich"]["budget"] = json!({"max_output_tokens_per_item": 100, "period": "day"});
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-FIELD-INVALID", "/enrich/budget/period".to_owned())]
    );
}

#[test]
fn a_budget_needs_a_limit_and_a_total_is_a_positive_integer() {
    let empty = edited(|c| c["enrich"]["budget"] = json!({}));
    assert_eq!(
        refused(&empty),
        [("ENR-FIELD-INVALID", "/enrich/budget".to_owned())]
    );
    let zero = edited(|c| c["enrich"]["budget"]["max_tokens"] = json!(0));
    assert_eq!(
        refused(&zero),
        [("ENR-FIELD-INVALID", "/enrich/budget/max_tokens".to_owned())]
    );
}

// check_stream_schemas

const SCHEMA: &str = "/output/stream_schemas/memo_enrichment";

fn schema_diagnostics(pipeline: &Value, inputs: Option<&[&str]>) -> Vec<(&'static str, String)> {
    let columns: Option<BTreeSet<String>> =
        inputs.map(|i| i.iter().map(|c| (*c).to_owned()).collect());
    let block = parse_enrich(enrich_of(pipeline), pipeline, columns.as_ref()).unwrap();
    found(&check_stream_schemas(&block, pipeline, columns.as_ref()))
}

const INPUTS: &[&str] = &["survey_id", "memo_id", "_runnel_file_path"];

#[test]
fn a_classification_must_require_its_taxonomy_version() {
    let pipeline = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["required"] = json!([
            "survey_id",
            "memo_id",
            "_runnel_enrich_status",
            "growth_topic_taxonomy_version"
        ]);
    });
    assert_eq!(
        schema_diagnostics(&pipeline, None),
        [("ENR-REQUIRED-COLUMN-MISSING", format!("{SCHEMA}/required"))]
    );
}

#[test]
fn the_enrich_status_column_and_the_primary_key_are_required_too() {
    let pipeline = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["required"] = json!([
            "survey_id",
            "visit_reason_taxonomy_version",
            "growth_topic_taxonomy_version"
        ]);
    });
    // One diagnostic per missing column, in a fixed order.
    assert_eq!(
        schema_diagnostics(&pipeline, None),
        [
            ("ENR-REQUIRED-COLUMN-MISSING", format!("{SCHEMA}/required")),
            ("ENR-REQUIRED-COLUMN-MISSING", format!("{SCHEMA}/required")),
        ]
    );
}

#[test]
fn a_required_column_must_be_a_declared_property() {
    let pipeline = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]
            .as_object_mut()
            .unwrap()
            .remove("_runnel_enrich_status");
    });
    assert_eq!(
        schema_diagnostics(&pipeline, None),
        [(
            "ENR-REQUIRED-COLUMN-MISSING",
            format!("{SCHEMA}/properties")
        )]
    );
}

#[test]
fn a_property_that_is_neither_an_input_nor_an_operation_column_is_refused() {
    let pipeline = edited(|c| {
        let properties = &mut c["output"]["stream_schemas"]["memo_enrichment"]["properties"];
        properties["bogus"] = json!({"type": "string"});
        // `visit_reason` is not a multi-label classification.
        properties["visit_reason_labels_json"] = json!({"type": "string"});
        // The sentiment operation has no `_language` column.
        properties["sentiment_language"] = json!({"type": "string"});
        // The diagnostics follow the order of the property names.
    });
    assert_eq!(
        schema_diagnostics(&pipeline, Some(INPUTS)),
        [
            (
                "ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN",
                format!("{SCHEMA}/properties/bogus")
            ),
            (
                "ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN",
                format!("{SCHEMA}/properties/sentiment_language")
            ),
            (
                "ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN",
                format!("{SCHEMA}/properties/visit_reason_labels_json")
            ),
        ]
    );
}

#[test]
fn an_unknown_property_is_presumed_an_input_when_the_columns_are_not_known() {
    let pipeline = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]["bogus"] =
            json!({"type": "string"});
    });
    assert!(schema_diagnostics(&pipeline, None).is_empty());
}

#[test]
fn a_reserved_name_is_never_an_input() {
    let pipeline = edited(|c| {
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]["_runnel_enrich_bogus"] =
            json!({"type": "string"});
    });
    assert_eq!(
        schema_diagnostics(&pipeline, None),
        [(
            "ENR-STREAM-SCHEMA-PROPERTY-UNKNOWN",
            format!("{SCHEMA}/properties/_runnel_enrich_bogus")
        )]
    );
}

#[test]
fn a_multi_label_classification_has_a_labels_column() {
    let pipeline = edited(|c| {
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["visit_reason"]["multi_label"] =
            json!(true);
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"]["visit_reason_labels_json"] =
            json!({"type": "string"});
    });
    assert!(schema_diagnostics(&pipeline, Some(INPUTS)).is_empty());
}

#[test]
fn every_output_needs_a_declared_schema_and_no_schema_is_for_an_unknown_table() {
    let pipeline = edited(|c| {
        let schemas = c["output"]["stream_schemas"].as_object_mut().unwrap();
        let schema = schemas.remove("memo_enrichment").unwrap();
        schemas.insert("elsewhere".to_owned(), schema);
    });
    assert_eq!(
        schema_diagnostics(&pipeline, None),
        [
            (
                "ENR-STREAM-SCHEMA-MISSING",
                "/output/stream_schemas".to_owned()
            ),
            (
                "ENR-STREAM-SCHEMA-UNKNOWN-TABLE",
                "/output/stream_schemas/elsewhere".to_owned()
            ),
        ]
    );
}

#[test]
fn the_primary_key_and_order_by_columns_must_be_declared_properties() {
    let pipeline = edited(|c| {
        let properties = c["output"]["stream_schemas"]["memo_enrichment"]["properties"]
            .as_object_mut()
            .unwrap();
        properties.remove("memo_id");
        properties.remove("_runnel_enrich_enriched_at");
    });
    let diagnostics = schema_diagnostics(&pipeline, None);
    assert!(diagnostics.contains(&(
        "ENR-REQUIRED-COLUMN-MISSING",
        format!("{SCHEMA}/properties")
    )));
    assert!(diagnostics.contains(&(
        "ENR-ORDER-BY-NOT-DECLARED",
        "/enrich/outputs/memo_enrichment/order_by".to_owned()
    )));
}

#[test]
fn every_diagnostic_is_registered_and_carries_its_document() {
    let pipeline = edited(|c| {
        c["enrich"]["zzz"] = json!(1);
        c["transform"] = json!({});
    });
    let diagnostics = parse(&pipeline).unwrap_err();
    assert!(diagnostics.len() >= 2);
    for diagnostic in &diagnostics {
        assert!(
            runnel_enrich::diagnostics::lookup(diagnostic.code).is_some(),
            "{} is not registered",
            diagnostic.code
        );
        assert_eq!(diagnostic.document, "pipeline");
    }
}

fn with_endpoint(endpoint: Value) -> Value {
    edited(|c| c["enrich"]["model"]["endpoint"] = endpoint)
}

#[test]
fn a_model_endpoint_is_absent_by_default() {
    let block = parse(&pipeline()).expect("valid");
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
            [("ENR-FIELD-INVALID", "/enrich/model/endpoint".to_owned())],
            "{endpoint:?}"
        );
    }
    assert_eq!(
        refused(&with_endpoint(json!(5))),
        [("ENR-FIELD-INVALID", "/enrich/model/endpoint".to_owned())]
    );
}

#[test]
fn the_model_endpoint_does_not_change_an_operation_digest() {
    let plain = parse(&pipeline()).unwrap();
    let local = parse(&with_endpoint(json!("http://127.0.0.1:8080"))).unwrap();
    let operation = &plain.outputs[0].operations[0];
    assert_eq!(
        runnel_enrich::operation_digest(&plain.model, operation, None, None),
        runnel_enrich::operation_digest(&local.model, operation, None, None)
    );
}

#[test]
fn a_skip_list_given_by_path_is_accepted() {
    let pipeline = edited(|c| {
        c["enrich"]["skip"] = json!({
            "path": "analyzed.csv",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
    });
    parse(&pipeline).expect("a skip list read from a file is supported");
}

#[test]
fn audio_list_and_pick_read_one_file_of_the_list_column() {
    let pipeline = edited(|c| {
        c["enrich"]["audio"] = json!({
            "list": "_runnel_files",
            "pick": {"content_type_prefix": "audio/"},
            "max_bytes": 1000,
        });
    });
    let block = parse(&pipeline).expect("a list and a pick are valid");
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
    let plain = parse(&pipeline_of_example()).expect("the example is valid");
    assert!(plain.audio.list.is_none() && plain.audio.pick.is_none());
    assert_eq!(plain.audio.columns().len(), 5);
}

fn pipeline_of_example() -> Value {
    pipeline()
}

#[test]
fn a_list_excludes_the_single_file_columns_and_goes_with_a_pick() {
    for (edit, at) in [
        (
            json!({"list": "_runnel_files", "pick": {"content_type_prefix": "audio/"}, "path": "p"}),
            "/enrich/audio/path",
        ),
        (
            json!({"list": "_runnel_files", "pick": {"content_type_prefix": "audio/"}, "status": "s"}),
            "/enrich/audio/status",
        ),
        (json!({"list": "_runnel_files"}), "/enrich/audio/pick"),
        (
            json!({"pick": {"content_type_prefix": "audio/"}}),
            "/enrich/audio/list",
        ),
        (
            json!({"list": "_runnel_files", "pick": {}}),
            "/enrich/audio/pick/content_type_prefix",
        ),
        (
            json!({"list": "not a column", "pick": {"content_type_prefix": "audio/"}}),
            "/enrich/audio/list",
        ),
    ] {
        let pipeline = edited(|c| c["enrich"]["audio"] = edit.clone());
        let refusals = refused(&pipeline);
        assert!(
            refusals
                .iter()
                .any(|(code, path)| *code == "ENR-FIELD-INVALID" && path.as_str() == at),
            "{edit}: {refusals:?}"
        );
    }
}

#[test]
fn a_message_that_names_a_key_names_the_stage_once_the_stage_is_known() {
    let found = runnel_enrich::Diagnostic::new(
        "ENR-PRICING-MISSING",
        "pipeline",
        "/enrich/tickets-enrich/model/pricing",
        "Set enrich.<stage>.model.pricing.",
    )
    .with_detail("key `enrich.<stage>.model.pricing`");
    assert_eq!(
        runnel_enrich::diagnostics::stage_of_path(&found.path),
        Some("tickets-enrich")
    );
    let named = found.in_stage("tickets-enrich");
    assert_eq!(named.message, "Set enrich.tickets-enrich.model.pricing.");
    assert_eq!(
        named.detail.as_deref(),
        Some("key `enrich.tickets-enrich.model.pricing`")
    );
    let hint = serde_json::to_value(&named).unwrap()["hint"].clone();
    assert!(
        hint.as_str()
            .unwrap()
            .contains("enrich.tickets-enrich.model.pricing"),
        "{hint}"
    );
    // A pointer into the block, or outside the document's stages, is in no stage.
    for path in ["/enrich/model/pricing", "/enrich", "/output/stream_schemas"] {
        assert_eq!(
            runnel_enrich::diagnostics::stage_of_path(path),
            None,
            "{path}"
        );
    }
}

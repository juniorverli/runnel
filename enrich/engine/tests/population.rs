//! Which rows reach the model: the population list (`enrich.only`), the recency guard
//! (`enrich.recency`), the media floor (`audio.min_bytes`) and the run cap
//! (`limits.max_calls_per_run`). Each refusal is a registered `ENR-*` code at a JSON pointer.

mod common;

use std::collections::BTreeSet;

use common::{edited, enrich_of, found, pipeline};
use runnel_enrich::{EnrichBlock, parse_enrich};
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

/// The example with a second stream, `listed_memos`, that is a full-refresh list of its own.
fn with_list_stream(sync_mode: &str) -> Value {
    edited(|c| {
        c["streams"] = json!([
            {"name": "survey_memos", "sync_mode": "incremental"},
            {"name": "listed_memos", "sync_mode": sync_mode}
        ]);
    })
}

#[test]
fn the_defaults_leave_the_population_unfiltered() {
    let block = parse(&pipeline()).expect("the example is valid");
    assert!(block.only.is_none());
    assert!(block.recency.is_none());
    assert!(block.skip.is_none());
    assert_eq!(block.audio.min_bytes, 0);
    assert!(
        block
            .limits
            .as_ref()
            .is_none_or(|l| l.max_calls_per_run.is_none())
    );
}

#[test]
fn a_population_list_is_read_from_a_stream_beside_the_skip_list() {
    let pipeline = edited(|c| {
        c["streams"] = json!([
            {"name": "survey_memos", "sync_mode": "incremental"},
            {"name": "listed_memos", "sync_mode": "full_refresh"},
            {"name": "memo_skip", "sync_mode": "full_refresh"}
        ]);
        c["enrich"]["only"] = json!({
            "stream": "listed_memos",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
        c["enrich"]["skip"] = json!({
            "stream": "memo_skip",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
    });
    let block = parse(&pipeline).expect("a population list and a skip list may both be set");
    let only = block.only.expect("the population list");
    assert_eq!(only.stream.as_deref(), Some("listed_memos"));
    assert_eq!(only.input_key, "memo_id");
    assert_eq!(only.list_key, "memo_id");
    assert!(block.skip.is_some());
}

#[test]
fn a_population_list_takes_a_local_path_too() {
    let pipeline = edited(|c| {
        c["enrich"]["only"] = json!({
            "path": "listed_memos.csv",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
    });
    let block = parse(&pipeline).expect("a local list is supported");
    assert_eq!(
        block.only.expect("the list").path.as_deref(),
        Some("listed_memos.csv")
    );
}

#[test]
fn a_population_list_names_exactly_one_source() {
    let neither = edited(|c| {
        c["enrich"]["only"] = json!({"input_key": "memo_id", "list_key": "memo_id"});
    });
    assert_eq!(
        refused(&neither),
        [("ENR-ONLY-LIST-INVALID", "/enrich/only".to_owned())]
    );
    let both = edited(|c| {
        c["streams"] = json!([
            {"name": "survey_memos", "sync_mode": "incremental"},
            {"name": "listed_memos", "sync_mode": "full_refresh"}
        ]);
        c["enrich"]["only"] = json!({
            "path": "listed_memos.csv",
            "stream": "listed_memos",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
    });
    assert_eq!(
        refused(&both),
        [("ENR-ONLY-LIST-INVALID", "/enrich/only".to_owned())]
    );
}

#[test]
fn a_population_list_stream_is_a_full_refresh_stream_of_its_own() {
    let incremental = with_list_stream("incremental");
    let mut incremental = incremental;
    incremental["enrich"]["only"] = json!({
        "stream": "listed_memos",
        "input_key": "memo_id",
        "list_key": "memo_id"
    });
    assert_eq!(
        refused(&incremental),
        [("ENR-ONLY-LIST-INVALID", "/enrich/only/stream".to_owned())]
    );

    let same_as_input = edited(|c| {
        c["enrich"]["only"] = json!({
            "stream": "survey_memos",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
    });
    assert_eq!(
        refused(&same_as_input),
        [("ENR-ONLY-LIST-INVALID", "/enrich/only/stream".to_owned())]
    );

    let unknown = edited(|c| {
        c["enrich"]["only"] = json!({
            "stream": "not_selected",
            "input_key": "memo_id",
            "list_key": "memo_id"
        });
    });
    assert_eq!(
        refused(&unknown),
        [("ENR-ONLY-LIST-INVALID", "/enrich/only/stream".to_owned())]
    );
}

#[test]
fn a_population_list_takes_only_its_known_keys() {
    let pipeline = edited(|c| {
        c["enrich"]["only"] = json!({
            "path": "listed_memos.csv",
            "input_key": "memo_id",
            "list_key": "memo_id",
            "unexpected": true
        });
    });
    assert_eq!(
        refused(&pipeline),
        [("ENR-UNKNOWN-KEY", "/enrich/only/unexpected".to_owned())]
    );
}

#[test]
fn recency_takes_a_column_and_a_window_in_days() {
    let pipeline = edited(|c| {
        c["enrich"]["recency"] = json!({"column": "started_at", "max_age_days": 30});
    });
    let block = parse(&pipeline).expect("a recency guard is supported");
    let recency = block.recency.expect("the guard");
    assert_eq!(recency.column, "started_at");
    assert_eq!(recency.max_age_days, 30);
}

#[test]
fn recency_refuses_a_missing_column_a_zero_window_and_an_unknown_key() {
    let no_column = edited(|c| {
        c["enrich"]["recency"] = json!({"max_age_days": 30});
    });
    assert_eq!(
        refused(&no_column),
        [("ENR-FIELD-REQUIRED", "/enrich/recency/column".to_owned())]
    );
    let zero = edited(|c| {
        c["enrich"]["recency"] = json!({"column": "started_at", "max_age_days": 0});
    });
    assert_eq!(
        refused(&zero),
        [(
            "ENR-FIELD-INVALID",
            "/enrich/recency/max_age_days".to_owned()
        )]
    );
    let unknown = edited(|c| {
        c["enrich"]["recency"] =
            json!({"column": "started_at", "max_age_days": 30, "unit": "days"});
    });
    assert_eq!(
        refused(&unknown),
        [("ENR-UNKNOWN-KEY", "/enrich/recency/unit".to_owned())]
    );
}

#[test]
fn recency_column_must_be_an_input_column_when_the_inputs_are_declared() {
    let pipeline = edited(|c| {
        c["enrich"]["recency"] = json!({"column": "started_at", "max_age_days": 30});
    });
    let refused = parse_with_inputs(&pipeline, &["survey_id", "memo_id"])
        .expect_err("the column is not an input");
    assert_eq!(
        found(&refused),
        [("ENR-FIELD-INVALID", "/enrich/recency/column".to_owned())]
    );
    parse_with_inputs(&pipeline, &["survey_id", "memo_id", "started_at"])
        .expect("the column is an input");
}

#[test]
fn the_media_floor_is_a_byte_count_at_most_the_cap() {
    let floor = edited(|c| {
        c["enrich"]["audio"]["min_bytes"] = json!(51200);
    });
    assert_eq!(parse(&floor).unwrap().audio.min_bytes, 51200);

    let above_cap = edited(|c| {
        c["enrich"]["audio"]["min_bytes"] = json!(200_000_000);
    });
    assert_eq!(
        refused(&above_cap),
        [("ENR-FIELD-INVALID", "/enrich/audio/min_bytes".to_owned())]
    );
}

#[test]
fn a_run_cap_is_a_positive_number_of_calls_and_counts_as_a_cap() {
    let capped = edited(|c| {
        c["enrich"]["limits"] = json!({"max_calls_per_run": 500});
    });
    let block = parse(&capped).expect("a run cap alone is a limit");
    assert_eq!(block.limits.as_ref().unwrap().max_calls_per_run, Some(500));

    let zero = edited(|c| {
        c["enrich"]["limits"] = json!({"max_calls_per_run": 0});
    });
    assert_eq!(
        refused(&zero),
        [(
            "ENR-FIELD-INVALID",
            "/enrich/limits/max_calls_per_run".to_owned()
        )]
    );
}

#[test]
fn the_population_examples_parse_and_the_growth_cause_one_reads_its_memo_list() {
    let pollination = common::rebuilt_file("pipelines/pollination-check-analysis.yaml");
    let block = parse_enrich(enrich_of(&pollination), &pollination, None)
        .expect("the pollination-check example is valid");
    assert!(block.only.is_none(), "every memo is in the population");
    assert_eq!(block.recency.as_ref().map(|r| r.max_age_days), Some(30));
    assert_eq!(block.audio.min_bytes, 51200);
    assert_eq!(
        block.limits.as_ref().and_then(|l| l.max_calls_per_run),
        Some(200)
    );

    let growth = common::rebuilt_file("pipelines/growth-cause-analysis.yaml");
    let block =
        parse_enrich(enrich_of(&growth), &growth, None).expect("the growth cause example is valid");
    let only = block.only.expect("the memo list");
    assert_eq!(only.stream.as_deref(), Some("listed_memos"));
    assert_eq!(only.input_key, "memo_id");
    assert_eq!(only.list_key, "memo_id");
    assert_eq!(
        block.recency.as_ref().map(|r| r.column.as_str()),
        Some("started_at")
    );
}

use super::*;
use serde_json::{Value, json};
use std::path::PathBuf;

fn fixture(relative: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../transform/cli/tests/fixtures/pokemon-transform")
        .join(relative);
    let bytes = std::fs::read(&path).expect("the fixture exists");
    crate::document::parse_document(&bytes, "connection", &path).expect("the fixture parses")
}

fn pokemon_schema() -> Value {
    json!({
        "type": "object",
        "required": ["name", "url"],
        "properties": {"name": {"type": "string"}, "url": {"type": "string", "format": "uri"}},
    })
}

/// The Connection `pokemon` with one Runnel Transform stage: what `init --with transform` wrote as a second
/// Connection, `pokemon-transform`, written as a stage of the first.
fn pokemon_with_stage() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "connection",
        "id": "pokemon",
        "streams": [{"name": "pokemon", "sync_mode": "incremental"}],
        "transform": {"pokemon-transform": {
            "inputs": [{"stream": "pokemon"}],
            "outputs": {"pokemon": {
                "sql": "sql/pokemon.sql",
                "primary_key": ["name", "url"],
                "schema": pokemon_schema(),
            }},
        }},
    })
}

fn raw_destination() -> Value {
    json!({"type": "gcs", "bucket": "example-bucket", "format": "parquet", "write_mode": "append"})
}

fn codes(connection: &Value, source_type: Option<&str>) -> Vec<&'static str> {
    let mut errors = Vec::new();
    check(connection, source_type, &mut errors);
    errors.iter().map(|d| d.code).collect()
}

#[test]
fn a_block_with_a_tool_key_is_the_legacy_form_and_any_other_key_is_a_stage_id() {
    let legacy = json!({"transform": {"outputs": {}}, "enrich": {"stream": "s", "outputs": {}}});
    for tool in [Tool::Transform, Tool::Enrich] {
        let found = stages(&legacy, tool);
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].form, Form::Legacy);
        assert_eq!(found[0].id, None);
    }
    let mapped = json!({"transform": {"a-transform": {}, "b-transform": {}}});
    let found = stages(&mapped, Tool::Transform);
    assert_eq!(
        found.iter().map(|stage| stage.id).collect::<Vec<_>>(),
        [Some("a-transform"), Some("b-transform")]
    );
    assert!(found.iter().all(|stage| stage.form == Form::Mapped));
    assert!(stages(&json!({}), Tool::Transform).is_empty());
}

#[test]
fn a_stage_rebuilds_the_companion_documents_init_wrote() {
    let companion = companion(
        &pokemon_with_stage(),
        &raw_destination(),
        Tool::Transform,
        "pokemon-transform",
    )
    .expect("the stage rebuilds");
    // The rebuild produces the internal linked shape alongside the block-form fixture's origin.
    assert_eq!(
        companion.connection,
        json!({
            "api_version": "runnel/v1",
            "kind": "connection",
            "id": "pokemon-transform",
            "source": "source.yaml",
            "destination": "destination.yaml",
            "streams": [{"name": "pokemon", "sync_mode": "incremental"}],
            "output": {
                "schema": {"type": "object"},
                "stream_schemas": {"pokemon": pokemon_schema()},
                "write_mode": "append_deduped",
            },
            "transform": {"outputs": {"pokemon": {"primary_key": ["name", "url"], "sql": "sql/pokemon.sql"}}},
        })
    );
    assert_eq!(
        companion.source,
        json!({
            "api_version": "runnel/v1",
            "kind": "source",
            "id": "pokemon-transform",
            "manifest": "origin.yaml",
            "type": "view",
        })
    );
    assert_eq!(
        companion.origin,
        fixture("manifests/pokemon-view/manifest.yaml")
    );
    assert_eq!(
        companion.destination,
        json!({
            "api_version": "runnel/v1",
            "kind": "destination",
            "id": "gcs",
            "type": "gcs",
            "bucket": "example-bucket",
            "format": "parquet",
        })
    );
}

#[test]
fn the_rebuilt_origin_carries_the_prefix_and_format_of_the_raw_destination() {
    let mut connection = pokemon_with_stage();
    connection["output"] = json!({"prefix": "raw/"});
    let mut destination = raw_destination();
    destination["format"] = json!("avro");
    let companion = companion(
        &connection,
        &destination,
        Tool::Transform,
        "pokemon-transform",
    )
    .expect("the stage rebuilds");
    assert_eq!(
        companion.origin["origin"],
        json!({"connection_id": "pokemon", "bucket": "example-bucket", "prefix": "raw/", "format": "avro"})
    );
    let local = json!({"type": "local", "path": "/data/lake"});
    let companion = companion_of(&pokemon_with_stage(), &local);
    assert_eq!(
        companion.origin["origin"],
        json!({"connection_id": "pokemon", "path": "/data/lake", "format": "parquet"})
    );
}

fn companion_of(connection: &Value, destination: &Value) -> Companion {
    companion(
        connection,
        destination,
        Tool::Transform,
        "pokemon-transform",
    )
    .expect("rebuilds")
}

#[test]
fn a_stage_output_carries_its_own_placement_and_never_the_raw_prefix() {
    let mut connection = pokemon_with_stage();
    connection["output"] = json!({"prefix": "raw/", "write_mode": "append"});
    connection["transform"]["pokemon-transform"]["output"] =
        json!({"prefix": "derived/", "table_prefix": "t_"});
    let companion = companion_of(&connection, &raw_destination());
    let output = &companion.connection["output"];
    assert_eq!(output["prefix"], "derived/");
    assert_eq!(output["table_prefix"], "t_");
    assert_eq!(output["write_mode"], "append_deduped");
    assert_eq!(output["stream_schemas"]["pokemon"], pokemon_schema());
}

#[test]
fn a_stage_limits_become_the_companion_limits() {
    let mut connection = pokemon_with_stage();
    connection["limits"] = json!({"max_requests": 1});
    connection["transform"]["pokemon-transform"]["limits"] = json!({"max_rows": 10});
    let companion = companion_of(&connection, &raw_destination());
    assert_eq!(companion.connection["limits"], json!({"max_rows": 10}));
}

#[test]
fn an_enrich_stage_names_its_stream_in_input() {
    let connection = json!({
        "id": "tickets-raw",
        "streams": [{"name": "tickets", "sync_mode": "incremental"}],
        "enrich": {"tickets-raw-enrich": {
            "input": {"stream": "tickets"},
            "model": {"provider": "vertex"},
            "outputs": {"tickets_enriched": {"primary_key": ["id"], "schema": {"type": "object"}}},
        }},
    });
    let companion = companion(
        &connection,
        &raw_destination(),
        Tool::Enrich,
        "tickets-raw-enrich",
    )
    .expect("the stage rebuilds");
    let block = &companion.connection["enrich"];
    assert_eq!(block["stream"], "tickets");
    assert!(block.get("input").is_none());
    assert!(block["outputs"]["tickets_enriched"].get("schema").is_none());
    assert_eq!(block["model"], json!({"provider": "vertex"}));
    assert_eq!(
        companion.connection["output"]["stream_schemas"]["tickets_enriched"],
        json!({"type": "object"})
    );
    assert_eq!(companion.connection["id"], "tickets-raw-enrich");
}

#[test]
fn a_valid_stage_passes_and_the_legacy_form_is_left_to_its_own_check() {
    assert!(codes(&pokemon_with_stage(), Some("api")).is_empty());
    let legacy = json!({"id": "x", "transform": {"outputs": {}}});
    assert!(codes(&legacy, Some("api")).is_empty());
}

#[test]
fn a_stage_id_is_a_connection_id_and_does_not_collide() {
    let mut connection = pokemon_with_stage();
    connection["transform"]["Bad Id"] = connection["transform"]["pokemon-transform"].clone();
    assert_eq!(codes(&connection, Some("api")), ["RNL-STAGE-ID-INVALID"]);

    // The stage id of a Connection that extracts is not the Connection's own id.
    let mut connection = pokemon_with_stage();
    connection["id"] = json!("pokemon-transform");
    assert_eq!(codes(&connection, Some("api")), ["RNL-STAGE-ID-TAKEN"]);
    // A Connection over files or a view keeps the id it had as a companion.
    assert!(codes(&connection, Some("files")).is_empty());

    // A Runnel Transform stage and a Runnel Enrich stage may not share an id.
    let mut connection = pokemon_with_stage();
    connection["enrich"] = json!({"pokemon-transform": {
        "input": {"stream": "pokemon"},
        "outputs": {"e": {"primary_key": ["name"], "schema": {"type": "object"}}},
    }});
    assert_eq!(codes(&connection, Some("api")), ["RNL-STAGE-ID-TAKEN"]);

    // A block with a key of the tool's own is the old form, whatever else it holds.
    let mut connection = pokemon_with_stage();
    connection["transform"]["outputs"] = json!({});
    assert_eq!(stages(&connection, Tool::Transform)[0].form, Form::Legacy);

    // An output id `<stage>--<table>` is not another stage's id.
    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform--pokemon"] =
        connection["transform"]["pokemon-transform"].clone();
    assert_eq!(codes(&connection, Some("api")), ["RNL-STAGE-ID-TAKEN"]);
}

#[test]
fn the_inputs_are_written_never_filled_from_streams() {
    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform"]
        .as_object_mut()
        .unwrap()
        .remove("inputs");
    assert_eq!(
        codes(&connection, Some("api")),
        ["RNL-STAGE-INPUT-REQUIRED"]
    );

    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform"]["inputs"] = json!([{"stream": "other"}]);
    assert_eq!(codes(&connection, Some("api")), ["RNL-STAGE-INPUT-INVALID"]);

    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform"]["inputs"] = json!("pokemon");
    assert_eq!(codes(&connection, Some("api")), ["RNL-STAGE-INPUT-INVALID"]);
}

#[test]
fn two_inputs_may_not_give_one_relation_name() {
    let mut connection = pokemon_with_stage();
    connection["streams"] = json!([
        {"name": "pokemon", "sync_mode": "incremental"},
        {"name": "moves", "sync_mode": "incremental"},
    ]);
    connection["transform"]["pokemon-transform"]["inputs"] =
        json!([{"stream": "pokemon"}, {"stream": "moves", "as": "pokemon"}]);
    assert_eq!(
        codes(&connection, Some("api")),
        ["RNL-TRANSFORM-INPUT-NAME-TAKEN"]
    );
}

/// `pokemon` with a destination, and a stage that joins its own stream to `moves` of `battles`.
fn joining() -> Value {
    let mut connection = pokemon_with_stage();
    connection["destination"] =
        json!({"manifest": "gcs", "config": {"bucket": "example-bucket", "format": "parquet"}});
    connection["transform"]["pokemon-transform"]["inputs"] = json!([
        {"stream": "pokemon"},
        {"connection": "battles", "stream": "moves", "as": "battle_moves"},
    ]);
    connection
}

fn battles(bucket: &str) -> (String, Value) {
    (
        "connections/battles/connection.yaml".to_owned(),
        json!({
            "id": "battles",
            "destination": {"manifest": "gcs", "config": {"bucket": bucket}},
            "streams": [{"name": "moves", "sync_mode": "incremental"}],
        }),
    )
}

#[test]
fn t45_an_input_of_another_connection_is_read_from_its_own_origin_under_its_relation() {
    let connection = joining();
    assert!(codes(&connection, Some("api")).is_empty());
    assert!(bundle_codes(&connection, None, &[battles("example-bucket")]).is_empty());
    let companion = companion_of(&connection, &raw_destination());
    assert_eq!(
        companion.origin["streams"],
        json!([
            {"name": "pokemon"},
            {"name": "battle_moves", "origin": {"connection_id": "battles", "stream": "moves"}},
        ])
    );
    // The companion reads each input as the relation of its name.
    assert_eq!(
        companion.connection["streams"],
        json!([
            {"name": "pokemon", "sync_mode": "incremental"},
            {"name": "battle_moves", "sync_mode": "incremental"},
        ])
    );
}

#[test]
fn t46_a_stage_over_its_own_streams_keeps_the_view_document_of_one_origin() {
    let companion = companion_of(&pokemon_with_stage(), &raw_destination());
    assert_eq!(companion.origin["streams"], json!([{"name": "pokemon"}]));
    // A stream of the Connection read under another name names only the stream.
    let mut renamed = pokemon_with_stage();
    renamed["transform"]["pokemon-transform"]["inputs"] =
        json!([{"stream": "pokemon", "as": "raw"}]);
    assert!(codes(&renamed, Some("api")).is_empty());
    assert_eq!(
        companion_of(&renamed, &raw_destination()).origin["streams"],
        json!([{"name": "raw", "origin": {"stream": "pokemon"}}])
    );
}

#[test]
fn t47_an_input_outside_the_bundle_or_in_another_store_is_refused() {
    let connection = joining();
    let at = "/transform/pokemon-transform/inputs/1/connection".to_owned();
    let elsewhere = [("RNL-STAGE-INPUT-ELSEWHERE", at.clone())];
    // No such Connection in the bundle.
    assert_eq!(bundle_codes(&connection, None, &[]), elsewhere);
    // The Connection writes to another store.
    assert_eq!(
        bundle_codes(&connection, None, &[battles("another-bucket")]),
        elsewhere
    );
    // The Connection writes under another prefix, where this Connection's view is not read.
    let mut prefixed = battles("example-bucket");
    prefixed.1["output"] = json!({"prefix": "battles/"});
    assert_eq!(bundle_codes(&connection, None, &[prefixed]), elsewhere);
    // The Connection does not select the stream.
    let mut other = battles("example-bucket");
    other.1["streams"] = json!([{"name": "items", "sync_mode": "incremental"}]);
    assert_eq!(bundle_codes(&connection, None, &[other]), elsewhere);
    // A stage over a view or files source reads that source as it is.
    assert_eq!(
        codes(&connection, Some("view")),
        ["RNL-STAGE-INPUT-ELSEWHERE"]
    );
    assert_eq!(
        in_place(&connection, Tool::Transform, "pokemon-transform").unwrap_err()[0].code,
        "RNL-STAGE-INPUT-ELSEWHERE"
    );
}

#[test]
fn an_output_of_a_stage_is_an_input_by_its_output_id() {
    // The table `pokemon` of the stage `pokemon-transform` is committed as `pokemon-transform--pokemon`.
    let mut connection = joining();
    connection["enrich"] = json!({"pokemon-enrich": {
        "input": {"connection": "pokemon-transform--pokemon", "stream": "pokemon"},
    }});
    connection["transform"]["pokemon-transform"]["inputs"] = json!([{"stream": "pokemon"}]);
    assert!(bundle_codes(&connection, None, &[]).is_empty());
    // An output that no stage writes, or a stream that is not the output's table, is refused.
    for input in [
        json!({"connection": "pokemon-transform--berries", "stream": "berries"}),
        json!({"connection": "pokemon-transform--pokemon", "stream": "berries"}),
    ] {
        connection["enrich"]["pokemon-enrich"]["input"] = input.clone();
        assert_eq!(
            bundle_codes(&connection, None, &[]),
            [(
                "RNL-STAGE-INPUT-ELSEWHERE",
                "/enrich/pokemon-enrich/input/connection".to_owned()
            )],
            "{input}"
        );
    }
}

#[test]
fn a_relation_name_is_an_identifier_and_an_enrich_input_has_none() {
    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform"]["inputs"] =
        json!([{"stream": "pokemon", "as": "Raw Rows"}]);
    assert_eq!(
        codes(&connection, Some("api")),
        ["RNL-TRANSFORM-INPUT-NAME-INVALID"]
    );
    let mut enrich = pokemon_with_stage();
    enrich["enrich"] = json!({"pokemon-enrich": {"input": {"stream": "pokemon", "as": "raw"}}});
    assert_eq!(codes(&enrich, Some("api")), ["RNL-STAGE-INPUT-INVALID"]);
}

#[test]
fn the_output_block_of_a_stage_holds_placement_only() {
    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform"]["output"] = json!({"write_mode": "append"});
    assert_eq!(
        codes(&connection, Some("api")),
        ["RNL-STAGE-OUTPUT-INVALID"]
    );
}

#[test]
fn every_output_names_its_schema() {
    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform"]["outputs"]["pokemon"]
        .as_object_mut()
        .unwrap()
        .remove("schema");
    assert_eq!(
        codes(&connection, Some("api")),
        ["RNL-STAGE-OUTPUT-INVALID"]
    );
}

#[test]
fn a_transform_diagnostic_names_the_stage_pointer() {
    let mut connection = pokemon_with_stage();
    connection["transform"]["pokemon-transform"]["outputs"]["pokemon"]["primary_key"] =
        json!(["missing"]);
    let mut errors = Vec::new();
    check(&connection, Some("api"), &mut errors);
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code, "RNL-TRANSFORM-PRIMARY-KEY-INVALID");
    assert_eq!(
        errors[0].path,
        "/transform/pokemon-transform/outputs/pokemon/primary_key/0"
    );
}

#[test]
fn a_destination_that_companions_cannot_write_is_refused() {
    let postgres = json!({"type": "postgres", "host": "h"});
    let Err(error) = companion(
        &pokemon_with_stage(),
        &postgres,
        Tool::Transform,
        "pokemon-transform",
    ) else {
        panic!("refused");
    };
    assert_eq!(error[0].code, "RNL-STAGE-DESTINATION-UNSUPPORTED");
}

#[test]
fn the_raw_connection_keeps_no_stage_map() {
    let mut connection = pokemon_with_stage();
    connection["enrich"] = json!({"x": {}});
    strip_mapped(&mut connection);
    assert!(connection.get("transform").is_none() && connection.get("enrich").is_none());
    let mut legacy = json!({"transform": {"outputs": {}}});
    strip_mapped(&mut legacy);
    assert!(legacy.get("transform").is_some());
}

#[test]
fn a_missing_or_unknown_stage_is_named() {
    let connection = pokemon_with_stage();
    assert_eq!(
        select(&connection, Tool::Transform, None).map(|stage| stage.id),
        Ok(Some("pokemon-transform"))
    );
    assert_eq!(
        select(&connection, Tool::Transform, Some("nope")).map(|stage| stage.id),
        Err("RNL-STAGE-NOT-FOUND")
    );
    let mut two = connection;
    two["transform"]["second"] = two["transform"]["pokemon-transform"].clone();
    assert_eq!(
        select(&two, Tool::Transform, None).map(|stage| stage.id),
        Err("RNL-STAGE-REQUIRED")
    );
    assert_eq!(
        select(&json!({}), Tool::Enrich, None).map(|stage| stage.id),
        Err("RNL-STAGE-NOT-FOUND")
    );
}

fn bundle_codes(
    connection: &Value,
    origin: Option<&Value>,
    siblings: &[(String, Value)],
) -> Vec<(&'static str, String)> {
    let mut errors = Vec::new();
    check_bundle(connection, origin, siblings, &mut errors);
    errors
        .into_iter()
        .map(|error| (error.code, error.path))
        .collect()
}

#[test]
fn t40_a_stage_id_another_file_of_the_bundle_takes_is_refused() {
    let connection = pokemon_with_stage();
    let stage = "/transform/pokemon-transform".to_owned();
    let free = [("other.yaml".to_owned(), json!({"id": "berries"}))];
    assert!(bundle_codes(&connection, None, &free).is_empty());
    for sibling in [
        // Another Connection has the stage's id.
        json!({"id": "pokemon-transform"}),
        // Another Connection holds a stage of that id, under either tool.
        json!({"id": "berries", "enrich": {"pokemon-transform": {"input": {"stream": "berry"}}}}),
        // Another Connection has the id of one of the stage's outputs.
        json!({"id": "pokemon-transform--pokemon"}),
    ] {
        assert_eq!(
            bundle_codes(
                &connection,
                None,
                &[("other.yaml".to_owned(), sibling.clone())]
            ),
            [("RNL-STAGE-ID-TAKEN", stage.clone())],
            "{sibling}"
        );
    }
    // A Connection without a map of stages has nothing to collide.
    let mut plain = connection.clone();
    plain.as_object_mut().unwrap().remove("transform");
    assert!(
        bundle_codes(
            &plain,
            None,
            &[("other.yaml".to_owned(), json!({"id": "pokemon-transform"}))]
        )
        .is_empty()
    );
}

#[test]
fn t40_a_view_connection_whose_origin_is_in_the_bundle_belongs_in_the_origin() {
    let mut view = pokemon_with_stage();
    view["id"] = json!("pokemon-clean");
    let origin =
        json!({"connection_id": "pokemon", "bucket": "example-raw-bucket", "format": "parquet"});
    let raw = |bucket: &str| {
        (
            "connections/pokemon/connection.yaml".to_owned(),
            json!({"id": "pokemon", "destination": {"manifest": "gcs", "config": {"bucket": bucket}}}),
        )
    };
    assert_eq!(
        bundle_codes(&view, Some(&origin), &[raw("example-raw-bucket")]),
        [(
            "RNL-STAGE-BELONGS-IN-ORIGIN",
            "/transform/pokemon-transform".to_owned()
        )]
    );
    // The same id in another store is another bundle's data: the view Connection keeps its form.
    assert!(bundle_codes(&view, Some(&origin), &[raw("another-bucket")]).is_empty());
    // An origin that no file of the bundle writes keeps its form too.
    assert!(bundle_codes(&view, Some(&origin), &[]).is_empty());
}

//! The output schema of a tool: the shape of its `structuredContent`.
//!
//! Every tool answers with the envelope `report` builds (`exit_code`, the command's own output,
//! diagnostics, events, messages and the two flags `truncated` and `timed_out`), and a call the guard
//! refuses answers with `diagnostics` alone, so no key of the envelope is required and the schema
//! stays open for the keys a tool adds (`manifest`, `records`, `state`).
//!
//! Every tool also has the shape of what its command prints when it succeeds. That shape is
//! conditional: it holds when `exit_code` is `0` and the output was neither cut (`truncated`) nor
//! stopped (`timed_out`). A command that fails prints an error object of its own, and a call the
//! server refuses has `diagnostics` alone, so neither is held to the shape of a success. The
//! shapes are written from the serializers of the commands (the `--json` structs and documents),
//! one module for each group of tools:
//!
//! - [`runtime`]: the commands that read, validate and run a Pipeline, and the state commands;
//! - [`authoring`]: the manifest, source, destination and Pipeline commands;
//! - [`repair`]: `repair plan`, `run`, `list` and `abandon`;
//! - [`transform`], [`enrich`], [`ops`]: the companions;
//! - [`help`]: the command tree that all four binaries print.
//!
//! Every shape keeps `additionalProperties` open and requires only what the command always prints,
//! so a field a later release adds does not break a client that validates. The shapes name no
//! format list of their own: a format is a plain string, because the product's list is the
//! command's (`runnel-mcp` does not copy it).
//!
//! The schema is offered only to a client that negotiated revision `2025-06-18` or a later one, the
//! first that defines `outputSchema` and structured results; a client on an earlier revision gets the
//! tool list it always got. The text copy of the result is the same document, as before.
use serde_json::{Map, Value, json};

mod authoring;
mod enrich;
mod help;
mod ops;
mod repair;
mod runtime;
mod transform;

/// The first protocol revision that defines `outputSchema`.
const FIRST_REVISION: &str = "2025-06-18";

/// Whether a session on `revision` is offered output schemas. Revisions are dates in ISO form, so
/// the text order is the date order.
pub(crate) fn offered(revision: &str) -> bool {
    revision >= FIRST_REVISION
}

/// A non-negative whole number.
pub(super) fn counter() -> Value {
    json!({"type": "integer", "minimum": 0})
}

/// An object with these `properties` (a JSON object of schemas) and the keys the command always
/// prints. Other keys are allowed.
pub(super) fn object(properties: Value, required: &[&str]) -> Value {
    let mut schema = json!({"type": "object", "properties": properties});
    if !required.is_empty() {
        schema["required"] = json!(required);
    }
    schema
}

/// What the result of a tool holds when its command succeeded.
pub(super) struct Success {
    /// The keys the tool adds to the envelope, each with its schema. `output` is the document the
    /// command printed; a tool that prints text adds `manifest` or `output` as a string, and
    /// `read` adds `records`, `records_read` and `state`.
    properties: Vec<(&'static str, Value)>,
    /// The keys a success always carries.
    required: Vec<&'static str>,
    /// The result is made by the server itself, with no `exit_code` (`explain`): the shape holds
    /// for every result that is not a refusal.
    local: bool,
}

/// A command that prints one JSON document: it is `output`, and it is always there.
pub(super) fn document(output: Value) -> Success {
    Success {
        properties: vec![("output", output)],
        required: vec!["output"],
        local: false,
    }
}

/// A command whose result carries other keys than one `output` document. `required` names the
/// keys of `properties` that a success always has.
pub(super) fn keys(properties: Vec<(&'static str, Value)>, required: &[&'static str]) -> Success {
    Success {
        properties,
        required: required.to_vec(),
        local: false,
    }
}

impl Success {
    /// The result is the server's own: `explain` runs no command, so it has no `exit_code`.
    pub(super) fn local(mut self) -> Self {
        self.local = true;
        self
    }
}

/// The keys every result may carry. The keys of a success are listed with a description; their
/// shape is in the `then` of the schema, where it holds only for a success.
fn envelope(success: Option<Success>) -> Value {
    let mut properties = json!({
        "exit_code": {
            "type": ["integer", "null"],
            "description": "The exit code of the command, `null` when it was stopped."
        },
        "diagnostics": {
            "type": "array",
            "description": "What the command or the server refused or warned about. Each has a registered `code`.",
            "items": {
                "type": "object",
                "properties": {
                    "code": {"type": "string"},
                    "path": {"type": "string"},
                    "message": {"type": "string"}
                },
                "required": ["code"],
                "additionalProperties": true
            }
        },
        "events": {
            "type": "array",
            "description": "Structured log events the command wrote to standard error.",
            "items": {"type": "object"}
        },
        "messages": {
            "type": "array",
            "description": "Lines of standard error that are neither diagnostics nor events.",
            "items": {"type": "string"}
        },
        "truncated": {"type": "boolean", "description": "The output was cut at the server's limit."},
        "timed_out": {"type": "boolean", "description": "The command passed its deadline and was stopped."}
    });
    let Some(success) = success else {
        return json!({
            "type": "object",
            "properties": properties,
            "additionalProperties": true
        });
    };
    if success.local {
        // No command ran, so there is no `exit_code` to hold the shape to: it is the shape of the
        // key itself. A refusal has `diagnostics` alone, and nothing here is required.
        for (key, shape) in &success.properties {
            properties[*key] = shape.clone();
        }
        return json!({
            "type": "object",
            "properties": properties,
            "additionalProperties": true
        });
    }
    let mut shaped = Map::new();
    for (key, shape) in &success.properties {
        let description = shape
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("Present when the command succeeded; its shape is in `then`.")
            .to_owned();
        properties[*key] = json!({ "description": description });
        shaped.insert((*key).to_owned(), shape.clone());
    }
    let mut holds = json!({"properties": shaped});
    if !success.required.is_empty() {
        holds["required"] = json!(success.required);
    }
    json!({
        "type": "object",
        "properties": properties,
        "additionalProperties": true,
        "if": {
            "required": ["exit_code"],
            "properties": {"exit_code": {"const": 0}},
            "not": {"anyOf": [{"required": ["truncated"]}, {"required": ["timed_out"]}]}
        },
        "then": holds
    })
}

/// What the result of tool `name` holds when its command succeeded.
fn success(name: &str) -> Option<Success> {
    runtime::success(name)
        .or_else(|| authoring::success(name))
        .or_else(|| repair::success(name))
        .or_else(|| transform::success(name))
        .or_else(|| enrich::success(name))
        .or_else(|| ops::success(name))
        .or_else(|| help::success(name))
}

/// The output schema of tool `name`.
pub(crate) fn schema(name: &str) -> Value {
    envelope(success(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::TOOLS;

    #[test]
    fn schemas_are_offered_from_the_revision_that_defines_them() {
        assert!(offered("2025-06-18"));
        assert!(offered("2025-11-25"));
        assert!(!offered("2025-03-26"));
        assert!(!offered("2024-11-05"));
    }

    #[test]
    fn every_schema_is_an_object_that_requires_no_envelope_key() {
        for tool in TOOLS {
            let schema = schema(tool.name);
            assert_eq!(schema["type"], "object", "{}", tool.name);
            assert!(schema.get("required").is_none(), "{}", tool.name);
            assert!(
                schema["properties"]["diagnostics"]["items"]["required"] == json!(["code"]),
                "{}",
                tool.name
            );
        }
    }

    #[test]
    fn every_tool_describes_what_its_command_prints() {
        for tool in TOOLS {
            assert!(
                success(tool.name).is_some(),
                "`{}` has no result shape: add it to the module of its group",
                tool.name
            );
        }
    }

    #[test]
    fn a_shape_belongs_to_a_tool_of_the_catalog() {
        // A shape for a name that is no tool is a leftover of a removed or renamed tool.
        let names: std::collections::BTreeSet<&str> = TOOLS.iter().map(|tool| tool.name).collect();
        for name in runtime::NAMES
            .iter()
            .chain(authoring::NAMES)
            .chain(repair::NAMES)
            .chain(transform::NAMES)
            .chain(enrich::NAMES)
            .chain(ops::NAMES)
            .chain(help::NAMES)
        {
            assert!(names.contains(name), "`{name}` is no tool");
            assert!(success(name).is_some(), "`{name}` has no shape");
        }
        let described: usize = [
            runtime::NAMES.len(),
            authoring::NAMES.len(),
            repair::NAMES.len(),
            transform::NAMES.len(),
            enrich::NAMES.len(),
            ops::NAMES.len(),
            help::NAMES.len(),
        ]
        .iter()
        .sum();
        assert_eq!(described, TOOLS.len(), "a tool is described twice or never");
    }

    #[test]
    fn the_shape_of_a_success_holds_only_for_a_success() {
        let schema = schema("validate");
        let validator = jsonschema::validator_for(&schema).expect("a valid schema");
        // A command that failed prints an error object, and a call the server refused has
        // diagnostics alone: neither is held to the shape of a success.
        for result in [
            json!({"exit_code": 2, "output": {"code": "RNL-X", "message": "m"}}),
            json!({"diagnostics": [{"code": "RNL-MCP-ARGUMENT-INVALID"}]}),
            json!({"exit_code": null, "timed_out": true}),
            json!({"exit_code": 0, "truncated": true}),
        ] {
            assert!(validator.is_valid(&result), "{result}");
        }
        // A success without the document it always prints is not valid.
        assert!(!validator.is_valid(&json!({"exit_code": 0})));
    }

    #[test]
    fn the_validate_output_is_a_report_and_never_text() {
        // `runnel validate --json` prints the line of a valid stage on standard error, so its
        // standard output is always one document.
        let schema = schema("validate");
        let validator = jsonschema::validator_for(&schema).expect("a valid schema");
        let report = recorded()
            .into_iter()
            .find(|(name, _)| name == "validate")
            .expect("a recorded validate result")
            .1;
        assert!(validator.is_valid(&report), "{report}");
        let mut text = report.clone();
        text["output"] = json!("Stage items-clean (transform): valid.");
        assert!(!validator.is_valid(&text), "text is not a report");
    }

    #[test]
    fn an_explanation_has_no_exit_code_and_a_shape_of_its_own() {
        let schema = schema("explain");
        let validator = jsonschema::validator_for(&schema).expect("a valid schema");
        assert!(validator.is_valid(&json!({
            "output": {"code": "RNL-X", "summary": "s", "action": "a"}
        })));
        assert!(!validator.is_valid(&json!({"output": {"code": "RNL-X"}})));
    }

    /// The recorded results of the tools, one file for each in `tests/fixtures/results/`: the
    /// structured content of a success.
    fn recorded() -> Vec<(String, Value)> {
        let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/results");
        let mut found = Vec::new();
        for entry in std::fs::read_dir(&dir).expect("the folder of recorded results") {
            let path = entry.expect("an entry").path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let name = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .expect("a file name")
                .to_owned();
            let text = std::fs::read_to_string(&path).expect("a recorded result");
            let body = serde_json::from_str(&text)
                .unwrap_or_else(|error| panic!("{name}.json is not JSON: {error}"));
            found.push((name, body));
        }
        found.sort_by(|left, right| left.0.cmp(&right.0));
        found
    }

    /// The tools whose only key of a success is absent when the command printed nothing: the
    /// shape requires no key of them (an export with no record, a maintenance of no table, a
    /// result written to a file).
    const OPTIONAL_OUTPUT: &[&str] = &["ops_export", "iceberg_maintain", "transform_develop"];

    /// Every tool, the ones that real runs cannot reach (a service, a model, a build feature) among
    /// them, has a recorded success that its schema accepts, and the schema is not empty: a key it
    /// requires cannot be left out, and what it requires of a key is more than a JSON value.
    /// `runnel/mcp/tests/result_shapes/` checks the real result of the tools it can run.
    #[test]
    fn a_recorded_success_of_every_tool_matches_its_schema() {
        let recorded = recorded();
        let names: std::collections::BTreeSet<&str> =
            recorded.iter().map(|(name, _)| name.as_str()).collect();
        let tools: std::collections::BTreeSet<&str> = TOOLS.iter().map(|tool| tool.name).collect();
        assert_eq!(
            names, tools,
            "one recorded result for each tool, in tests/fixtures/results/<tool>.json"
        );
        for (name, body) in &recorded {
            let schema = schema(name);
            let validator = jsonschema::validator_for(&schema)
                .unwrap_or_else(|error| panic!("the schema of {name}: {error}"));
            if let Err(error) = validator.validate(body) {
                panic!("the recorded result of {name} does not match its schema: {error}\n{body}");
            }
            if name != "explain" {
                assert_eq!(body["exit_code"], 0, "{name} records a success");
            }
            let required: Vec<&str> = schema["then"]["required"]
                .as_array()
                .map(|keys| keys.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if OPTIONAL_OUTPUT.contains(&name.as_str()) {
                // The one key of these results is absent when the command printed nothing, so a
                // success requires no key. The shape of that key is still checked: it takes the
                // value the command prints and no other kind of value.
                assert!(
                    required.is_empty(),
                    "{name} is listed as printing nothing at times, and requires {required:?}"
                );
                assert!(validator.is_valid(body), "{name}");
                let mut changed = body.clone();
                changed["output"] = json!(7);
                assert!(
                    !validator.is_valid(&changed),
                    "{name}: the schema of `output` accepts any JSON value"
                );
                let mut without = body.clone();
                without.as_object_mut().expect("an object").remove("output");
                assert!(
                    validator.is_valid(&without),
                    "{name}: a result with no `output` is a success"
                );
                continue;
            }
            assert!(
                name == "explain" || !required.is_empty(),
                "{name} requires nothing of a success"
            );
            for key in required {
                let mut without = body.clone();
                without.as_object_mut().expect("an object").remove(key);
                assert!(
                    !validator.is_valid(&without),
                    "{name}: `{key}` is required of a success, and a result without it is valid"
                );
                let accepted = [json!(null), json!(7), json!("text"), json!([]), json!({})]
                    .into_iter()
                    .filter(|other| {
                        let mut changed = body.clone();
                        changed[key] = other.clone();
                        validator.is_valid(&changed)
                    })
                    .count();
                assert!(
                    accepted < 5,
                    "{name}: the schema of `{key}` accepts any JSON value"
                );
            }
        }
    }
}

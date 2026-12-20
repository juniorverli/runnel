//! A real result of a tool against the output schema the server lists for it.
//!
//! This module is part of `stdio.rs` (it uses the `Session` of the stdio tests), and its
//! submodules are one file for each group of tools, `result_shapes/<group>.rs`, as the groups of
//! `runnel/mcp/src/tools/output/`. Each submodule holds `CHECKED`, the tools whose result its
//! tests take from the real command through a session, and its tests call
//! [`Shapes::assert_success`] with that list, so a tool cannot be claimed without being checked.
//! A tool that needs a service this machine does not have is checked from a recorded result
//! instead: `runnel/mcp/tests/fixtures/results/<tool>.json`, which the unit test
//! `a_recorded_success_of_every_tool_matches_its_schema` in `src/tools/output.rs` validates against
//! the schema of the tool, a feature-gated one included. `docs/operations/mcp.md` lists, for each
//! tool, which of the two checks it.

use std::collections::BTreeMap;

use jsonschema::Validator;
use serde_json::{Value, json};

use super::{Session, scenario_dir};

#[path = "authoring.rs"]
mod authoring;
#[path = "enrich.rs"]
mod enrich;
#[path = "help.rs"]
mod help;
#[path = "ops.rs"]
mod ops;
#[path = "repair.rs"]
mod repair;
#[path = "runtime.rs"]
mod runtime;
#[path = "transform.rs"]
mod transform;

/// The output schemas a session lists, compiled.
struct Shapes {
    schemas: BTreeMap<String, (Value, Validator)>,
}

impl Shapes {
    /// The schemas of the tools `session` offers. `Session::start` negotiates the revision that
    /// defines `outputSchema`.
    fn of(session: &mut Session) -> Self {
        let listed = session.request("tools/list", json!({}));
        let schemas = listed["result"]["tools"]
            .as_array()
            .expect("tools")
            .iter()
            .map(|tool| {
                let name = tool["name"].as_str().expect("a tool name").to_owned();
                let schema = tool["outputSchema"].clone();
                assert!(schema.is_object(), "{name} lists no output schema: {tool}");
                let validator = jsonschema::validator_for(&schema)
                    .unwrap_or_else(|error| panic!("the output schema of {name}: {error}"));
                (name, (schema, validator))
            })
            .collect();
        Self { schemas }
    }

    /// `result`, what `Session::call` returned for `tool`, is a success whose structured content
    /// matches the output schema of the tool, and that schema is not empty: taking any key it
    /// requires out of the content makes the content invalid. `checked` is the list of the group
    /// that claims the tool.
    #[track_caller]
    fn assert_success(&self, checked: &[&str], tool: &str, result: &Value) {
        assert!(
            checked.contains(&tool),
            "{tool} is not in the CHECKED list of its group"
        );
        assert_eq!(result["isError"], false, "{tool}: {result}");
        let body = &result["structuredContent"];
        let (schema, validator) = self
            .schemas
            .get(tool)
            .unwrap_or_else(|| panic!("{tool} is not listed by this session"));
        // A tool the server answers itself has no command and no `exit_code`.
        if schema.get("then").is_some() {
            assert_eq!(body["exit_code"], 0, "{tool}: {result}");
        }
        if let Err(error) = validator.validate(body) {
            panic!("the result of {tool} does not match its output schema: {error}\n{body}");
        }
        let required: Vec<&str> = schema["then"]["required"]
            .as_array()
            .map(|keys| keys.iter().filter_map(Value::as_str).collect())
            .unwrap_or_default();
        for key in required {
            let mut without = body.clone();
            without
                .as_object_mut()
                .expect("a result is an object")
                .remove(key);
            assert!(
                !validator.is_valid(&without),
                "{tool}: the schema does not require `{key}`, which its result carries"
            );
        }
    }
}

/// Every group claims real tools of the catalog and no tool twice.
#[test]
fn the_groups_claim_distinct_tools_of_the_catalog() {
    let groups: [(&str, &[&str]); 7] = [
        ("authoring", authoring::CHECKED),
        ("enrich", enrich::CHECKED),
        ("help", help::CHECKED),
        ("ops", ops::CHECKED),
        ("repair", repair::CHECKED),
        ("runtime", runtime::CHECKED),
        ("transform", transform::CHECKED),
    ];
    let mut claimed = BTreeMap::new();
    for (group, tools) in groups {
        for tool in tools {
            if let Some(other) = claimed.insert(*tool, group) {
                panic!("{tool} is claimed by {other} and by {group}");
            }
        }
    }
    let dir = scenario_dir("result-shapes-list");
    let mut session = Session::start(&dir, &["--allow-effects"], &[]);
    let listed = session.request("tools/list", json!({}));
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .filter_map(|tool| tool["name"].as_str())
        .collect();
    for tool in claimed.keys() {
        assert!(names.contains(tool), "{tool} is no tool of this server");
    }
    session.finish();
}

//! The `analysis` kind: fields cached one by one, one call per row for the fields that are missing,
//! groups asked as a unit, backfill of a named field, budget stops, and the checks of its document.

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::AtomicBool;

use common::fake::{Call, Fake, block_with, items, plans, response_for};
use runnel_enrich::{
    EnrichBlock, ExecItem, Executor, MemoryCache, ResultCache, RunContext, RunOptions, RunOutcome,
    StopReason, VirtualClock, parse_enrich,
};
use serde_json::{Map, Value, json};

const OPS: &str = "/enrich/outputs/memo_enrichment/operations";
const ENRICHED_AT: &str = "2026-11-21T00:00:00Z";

/// The analysis of the tests: the built-in summary, two manual fields that a group ties together,
/// and a third that stands alone.
fn analysis() -> Value {
    json!({
        "kind": "analysis",
        "from": "audio",
        "automatic": ["summary"],
        "fields": {
            "mood": {
                "type": "string",
                "enum": ["calm", "upset"],
                "instructions": "Judge the visitor's mood."
            },
            "reason": {"type": ["string", "null"], "description": "Why the visitor got in touch."},
            "tone": {"type": "string", "description": "The tone of the curator."}
        },
        "groups": {"pair": ["mood", "reason"]}
    })
}

/// [`analysis`] with only the named manual fields. Groups stay when all their members stay.
fn with_fields(names: &[&str]) -> Value {
    let all = analysis();
    let mut fields = Map::new();
    for name in names {
        fields.insert((*name).to_owned(), all["fields"][*name].clone());
    }
    let mut groups = Map::new();
    for (group, members) in all["groups"].as_object().unwrap() {
        let members = members.as_array().unwrap();
        if members.iter().all(|m| names.contains(&m.as_str().unwrap())) {
            groups.insert(group.clone(), Value::Array(members.clone()));
        }
    }
    json!({
        "kind": "analysis",
        "from": "audio",
        "automatic": ["summary"],
        "fields": fields,
        "groups": groups,
    })
}

fn try_block(operation: Value) -> Result<EnrichBlock, Vec<runnel_enrich::Diagnostic>> {
    let mut document = common::pipeline();
    *document.pointer_mut(OPS).unwrap() = json!({"analysis": operation});
    parse_enrich(&document["enrich"], &document, None)
}

fn block(operation: Value) -> EnrichBlock {
    try_block(operation).expect("a valid analysis")
}

fn codes(found: &[runnel_enrich::Diagnostic]) -> Vec<&'static str> {
    found.iter().map(|d| d.code).collect()
}

fn names(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_owned()).collect()
}

/// The property names of the schema a call asked for, sorted.
fn asked(call: &Call) -> Vec<String> {
    let mut names: Vec<String> = call.request.response_schema["properties"]
        .as_object()
        .map(|p| p.keys().cloned().collect())
        .unwrap_or_default();
    names.sort();
    names
}

fn run(
    block: &EnrichBlock,
    items: &[ExecItem],
    fake: &Fake,
    cache: &MemoryCache,
    backfill: Option<&[&str]>,
) -> RunOutcome {
    let mut options = RunOptions::new("herbarium-memos-enriched", ENRICHED_AT);
    options.backfill = backfill.map(|fields| fields.iter().map(|f| (*f).to_owned()).collect());
    let executor = Executor::new(block, "memo_enrichment", plans(block), options).expect("a plan");
    let cancel = AtomicBool::new(false);
    let clock = VirtualClock::new();
    let make = || fake.model();
    let ctx = RunContext {
        make_model: &make,
        cache,
        clock: &clock,
        spend: None,
        cancel: &cancel,
    };
    executor.run(items, &ctx, &mut |_| Ok(()))
}

fn requested(fake: &Fake) -> Vec<Vec<String>> {
    fake.calls().iter().map(asked).collect()
}

#[test]
fn one_request_per_row_carries_every_field_on_the_first_run() {
    let block = block(analysis());
    let fake = Fake::new();
    let outcome = run(&block, &items(2), &fake, &MemoryCache::new(), None);
    let every = names(&["mood", "reason", "summary", "tone"]);
    assert_eq!(
        requested(&fake),
        vec![every.clone(), every],
        "one request per row"
    );
    assert_eq!(outcome.rows.len(), 2);
    assert_eq!(outcome.rows[0].status(), "succeeded");
    assert!(outcome.rows[0].columns["analysis_summary"].is_string());
    assert_eq!(outcome.rows[0].columns["analysis_mood"], json!("calm"));
}

#[test]
fn a_rerun_asks_nothing_for_cached_fields() {
    let block = block(analysis());
    let cache = MemoryCache::new();
    run(&block, &items(2), &Fake::new(), &cache, None);
    let again = Fake::new();
    let outcome = run(&block, &items(2), &again, &cache, None);
    assert_eq!(again.call_count(), 0, "every field is cached: no call");
    assert_eq!(outcome.rows[0].status(), "succeeded");
}

#[test]
fn adding_a_field_asks_only_that_field_once_per_row() {
    let cache = MemoryCache::new();
    run(
        &block(with_fields(&["mood", "reason"])),
        &items(2),
        &Fake::new(),
        &cache,
        None,
    );
    let fake = Fake::new();
    run(
        &block(with_fields(&["mood", "reason", "tone"])),
        &items(2),
        &fake,
        &cache,
        None,
    );
    assert_eq!(fake.call_count(), 2, "one request per row");
    assert_eq!(requested(&fake), vec![names(&["tone"]), names(&["tone"])]);
}

#[test]
fn changing_one_field_asks_only_that_field() {
    let cache = MemoryCache::new();
    run(
        &block(with_fields(&["mood", "tone"])),
        &items(2),
        &Fake::new(),
        &cache,
        None,
    );
    let mut edited = with_fields(&["mood", "tone"]);
    edited["fields"]["tone"]["description"] = json!("The tone of the curator, sharper.");
    let fake = Fake::new();
    run(&block(edited), &items(2), &fake, &cache, None);
    assert_eq!(requested(&fake), vec![names(&["tone"]), names(&["tone"])]);
}

#[test]
fn a_group_is_asked_as_a_unit() {
    let cache = MemoryCache::new();
    run(&block(analysis()), &items(1), &Fake::new(), &cache, None);
    let mut edited = analysis();
    edited["fields"]["mood"]["instructions"] = json!("Judge the mood in one word.");
    let fake = Fake::new();
    run(&block(edited), &items(1), &fake, &cache, None);
    assert_eq!(
        requested(&fake),
        vec![names(&["mood", "reason"])],
        "mood changed, so its group goes together; tone and summary stay cached"
    );
}

#[test]
fn removing_a_field_leaves_its_entries_in_the_cache() {
    let cache = MemoryCache::new();
    run(&block(analysis()), &items(2), &Fake::new(), &cache, None);
    let entries = cache.len();
    let fake = Fake::new();
    let outcome = run(
        &block(with_fields(&["mood", "reason"])),
        &items(2),
        &fake,
        &cache,
        None,
    );
    assert_eq!(fake.call_count(), 0, "the remaining fields are cached");
    assert_eq!(cache.len(), entries, "the removed field's entries are kept");
    assert_eq!(outcome.rows[0].status(), "succeeded");
}

#[test]
fn backfill_asks_only_the_named_field_once_per_row() {
    let cache = MemoryCache::new();
    run(
        &block(with_fields(&["mood", "reason"])),
        &items(2),
        &Fake::new(),
        &cache,
        None,
    );
    let fake = Fake::new();
    let outcome = run(
        &block(with_fields(&["mood", "reason", "tone"])),
        &items(2),
        &fake,
        &cache,
        Some(&["tone"]),
    );
    assert_eq!(requested(&fake), vec![names(&["tone"]), names(&["tone"])]);
    assert_eq!(outcome.rows.len(), 2);
    assert!(outcome.rows[0].columns["analysis_tone"].is_string());
    assert_eq!(
        outcome.rows[0].columns["analysis_mood"],
        json!("calm"),
        "the other fields come from the cache"
    );
}

#[test]
fn backfill_makes_no_call_for_a_row_that_is_complete() {
    let cache = MemoryCache::new();
    let full = block(with_fields(&["mood", "reason", "tone"]));
    run(&full, &items(2), &Fake::new(), &cache, None);
    let fake = Fake::new();
    run(&full, &items(2), &fake, &cache, Some(&["tone"]));
    assert_eq!(fake.call_count(), 0);
}

#[test]
fn a_budget_stop_keeps_the_next_run_from_paying_twice() {
    let fields = with_fields(&["mood", "reason", "tone"]);
    let tight = block_with(|c| {
        *c.pointer_mut(OPS).unwrap() = json!({"analysis": fields});
        *c.pointer_mut("/enrich/budget/max_tokens").unwrap() = json!(10);
    });
    let cache = MemoryCache::new();
    let stopped = run(&tight, &items(2), &Fake::new(), &cache, None);
    assert!(matches!(stopped.stop, Some(StopReason::TokenLimit(_))));

    let open = block_with(|c| {
        *c.pointer_mut(OPS).unwrap() =
            json!({"analysis": with_fields(&["mood", "reason", "tone"])});
        c.pointer_mut("/enrich")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("budget");
    });
    let fake = Fake::new();
    let outcome = run(&open, &items(2), &fake, &cache, None);
    assert!(outcome.stop.is_none());
    assert_eq!(outcome.rows.len(), 2);
    assert_eq!(fake.call_count(), 2, "one call per row, asked once");
}

#[test]
fn an_answer_outside_its_enum_is_an_invalid_output() {
    let block = block(with_fields(&["mood"]));
    let fake =
        Fake::scripted(|request, _| Some(Ok(response_for(request, json!({"mood": "ecstatic"})))));
    let cache = MemoryCache::new();
    let outcome = run(&block, &items(1), &fake, &cache, None);
    assert_eq!(outcome.rows[0].status(), "failed");
    assert!(cache.is_empty(), "nothing invalid is kept");
}

#[test]
fn the_document_checks_are_registered_codes() {
    let unknown = json!({"kind": "analysis", "from": "audio", "automatic": ["tone_of_voice"], "fields": {"a": {"type": "string"}}});
    assert!(codes(&try_block(unknown).unwrap_err()).contains(&"ENR-ANALYSIS-AUTOMATIC-UNKNOWN"));

    let twice = json!({"kind": "analysis", "from": "audio", "automatic": ["summary", "summary"], "fields": {"a": {"type": "string"}}});
    assert!(codes(&try_block(twice).unwrap_err()).contains(&"ENR-ANALYSIS-AUTOMATIC-DUPLICATE"));

    let clash = json!({"kind": "analysis", "from": "audio", "automatic": ["summary"], "fields": {"summary": {"type": "string"}}});
    assert!(codes(&try_block(clash).unwrap_err()).contains(&"ENR-ANALYSIS-FIELD-DUPLICATE"));

    let untyped =
        json!({"kind": "analysis", "from": "audio", "fields": {"a": {"description": "no type"}}});
    assert!(codes(&try_block(untyped).unwrap_err()).contains(&"ENR-ANALYSIS-FIELD-INVALID"));

    let empty = json!({"kind": "analysis", "from": "audio"});
    assert!(codes(&try_block(empty).unwrap_err()).contains(&"ENR-ANALYSIS-FIELDS-EMPTY"));

    let stranger = json!({"kind": "analysis", "from": "audio", "fields": {"a": {"type": "string"}}, "groups": {"g": ["a", "missing"]}});
    assert!(codes(&try_block(stranger).unwrap_err()).contains(&"ENR-ANALYSIS-GROUP-INVALID"));

    let twice_grouped = json!({"kind": "analysis", "from": "audio", "fields": {"a": {"type": "string"}, "b": {"type": "string"}}, "groups": {"g": ["a", "b"], "h": ["a"]}});
    assert!(codes(&try_block(twice_grouped).unwrap_err()).contains(&"ENR-ANALYSIS-GROUP-INVALID"));
}

#[test]
fn an_inline_instruction_too_long_is_refused() {
    let long = "x".repeat(5000);
    let op = json!({"kind": "analysis", "from": "audio", "fields": {"a": {"type": "string", "instructions": long}}});
    assert!(try_block(op).is_err());
}

#[test]
fn an_instruction_file_is_a_path_until_it_is_read() {
    let op = json!({"kind": "analysis", "from": "audio", "fields": {"a": {"type": "string", "instructions": {"file": "../prompts/a.md"}}}});
    let parsed = block(op);
    let runnel_enrich::OperationKind::Analysis(analysis) = &parsed.outputs[0].operations[0].kind
    else {
        panic!("not an analysis");
    };
    assert_eq!(
        analysis.units[0].instructions,
        Some(runnel_enrich::Instructions::File(
            "../prompts/a.md".to_owned()
        ))
    );
}

#[test]
fn a_file_instruction_read_into_the_block_digests_as_its_text() {
    let from_file = json!({"kind": "analysis", "from": "audio", "fields": {"a": {"type": "string", "instructions": {"file": "../prompts/a.md"}}}});
    let inline = json!({"kind": "analysis", "from": "audio", "fields": {"a": {"type": "string", "instructions": "Be brief."}}});
    let mut read = block(from_file);
    let inline_block = block(inline);
    runnel_enrich::resolve_instructions(&mut read, &|path| {
        (path == "../prompts/a.md").then(|| "Be brief.".to_owned())
    })
    .expect("the file is read");
    assert_eq!(
        runnel_enrich::operation_digest(&read.model, &read.outputs[0].operations[0], None, None),
        runnel_enrich::operation_digest(
            &inline_block.model,
            &inline_block.outputs[0].operations[0],
            None,
            None
        ),
        "the same text gives the same digest, however it was written"
    );
}

#[test]
fn an_unreadable_instruction_file_is_reported_by_its_path() {
    let op = json!({"kind": "analysis", "from": "audio", "fields": {"a": {"type": "string", "instructions": {"file": "../prompts/gone.md"}}}});
    let mut parsed = block(op);
    let missing = runnel_enrich::resolve_instructions(&mut parsed, &|_| None).unwrap_err();
    assert_eq!(missing, "../prompts/gone.md");
}

#[test]
fn the_prune_plan_counts_entries_no_pipeline_references() {
    let live: BTreeSet<String> = ["d1".to_owned()].into_iter().collect();
    let entries = vec![
        runnel_enrich::PruneEntry {
            key: "k1".into(),
            digest: "d1".into(),
            stored_at: "2026-10-01T00:00:00Z".into(),
            bytes: 100,
        },
        runnel_enrich::PruneEntry {
            key: "k2".into(),
            digest: "d2".into(),
            stored_at: "2026-10-01T00:00:00Z".into(),
            bytes: 50,
        },
        runnel_enrich::PruneEntry {
            key: "k3".into(),
            digest: "d3".into(),
            stored_at: "2026-11-20T00:00:00Z".into(),
            bytes: 25,
        },
    ];
    let now = chrono::DateTime::parse_from_rfc3339("2026-11-21T00:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let plan = runnel_enrich::prune_plan(&entries, &live, now, 30);
    assert_eq!(plan.unreferenced, 2);
    assert_eq!(plan.unreferenced_bytes, 75);
    assert_eq!(
        plan.deletable,
        vec!["k2".to_owned()],
        "only the unreferenced entry older than 30 days goes"
    );
}

#[test]
fn a_group_member_missing_pulls_its_whole_group_into_the_call() {
    let plan = runnel_enrich::analysis_units(
        &block(analysis()).model,
        &block(analysis()).outputs[0].operations[0],
    )
    .expect("units");
    let mood = plan.iter().position(|u| u.name == "mood").unwrap();
    let asked = runnel_enrich::requested_units(&plan, &[mood], None);
    let asked_names: Vec<&str> = asked.iter().map(|&i| plan[i].name.as_str()).collect();
    assert_eq!(asked_names, vec!["mood", "reason"]);
}

#[test]
fn a_batch_call_asks_the_missing_units_and_its_answer_fills_each_entry() {
    let block = block(with_fields(&["mood", "reason", "tone"]));
    let cache = MemoryCache::new();
    let executor = Executor::new(
        &block,
        "memo_enrichment",
        plans(&block),
        RunOptions::new("herbarium-memos-enriched", ENRICHED_AT),
    )
    .unwrap();
    let pending = executor.pending_calls(&items(2), &cache).unwrap();
    assert_eq!(pending.len(), 2, "one call per row");
    for call in &pending {
        assert_eq!(
            call.units.len(),
            4,
            "summary and the three manual fields each have an entry"
        );
        let properties: Vec<&str> = call.request.response_schema["properties"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(
            properties.len(),
            4,
            "summary is a property of the call too: {properties:?}"
        );
        let response = response_for(
            &call.request,
            json!({"summary": "s", "mood": "calm", "reason": null, "tone": "t"}),
        );
        for (key, entry) in
            runnel_enrich::answer_entries(&call.units, &response).expect("the answer fits")
        {
            cache.put(&key, &entry).unwrap();
        }
    }
    // Every unit of every row is now cached, so the run asks nothing and builds the rows from the cache.
    let again = Fake::new();
    let outcome = run(&block, &items(2), &again, &cache, None);
    assert_eq!(again.call_count(), 0);
    assert_eq!(outcome.rows[0].columns["analysis_tone"], json!("t"));
}

#[test]
fn the_estimate_counts_each_unit_cached_or_missing() {
    let block = block(with_fields(&["mood", "reason", "tone"]));
    let cache = MemoryCache::new();
    run(&block, &items(2), &Fake::new(), &cache, None);
    let executor = Executor::new(
        &block,
        "memo_enrichment",
        plans(&block),
        RunOptions::new("herbarium-memos-enriched", ENRICHED_AT),
    )
    .unwrap();
    let estimate = executor.estimate(&items(2), &cache, None).unwrap();
    let analysis = estimate
        .operations
        .iter()
        .find(|o| o.operation == "analysis")
        .unwrap();
    assert_eq!(analysis.calls, 0, "every unit of both rows is cached");
    assert!(
        analysis
            .units
            .iter()
            .all(|u| u.cached == 2 && u.missing == 0),
        "{:?}",
        analysis.units
    );
    let empty = MemoryCache::new();
    let estimate = executor.estimate(&items(2), &empty, None).unwrap();
    let analysis = estimate
        .operations
        .iter()
        .find(|o| o.operation == "analysis")
        .unwrap();
    assert_eq!(analysis.calls, 2, "one call per row");
    assert!(
        analysis
            .units
            .iter()
            .all(|u| u.missing == 2 && u.cached == 0)
    );
}

#[test]
fn the_growth_cause_example_is_an_analysis_of_31_fields_with_six_groups() {
    let pipeline = common::rebuilt_file("pipelines/growth-cause-analysis.yaml");
    let block = parse_enrich(&pipeline["enrich"], &pipeline, None).expect("the example is valid");
    let operation = &block.outputs[0].operations[0];
    let runnel_enrich::OperationKind::Analysis(analysis) = &operation.kind else {
        panic!("the example is not an analysis");
    };
    assert_eq!(
        analysis.units.len(),
        31,
        "one unit per property of the schema"
    );
    assert_eq!(analysis.groups.len(), 6, "the cross-field rules are groups");
    let summary = analysis
        .units
        .iter()
        .find(|u| u.name == "summary")
        .expect("summary");
    assert!(
        summary.builtin.is_none(),
        "summary is a manual field of the example"
    );
    for unit in &analysis.units {
        if let Some(runnel_enrich::Instructions::File(path)) = &unit.instructions {
            // Paths are relative to the Pipeline document, which sits in `pipelines/`.
            let file = common::example_dir().join("pipelines").join(path);
            assert!(file.is_file(), "instruction file {path} is in the example");
        }
    }
    for group in &analysis.groups {
        for member in &group.members {
            assert!(analysis.units.iter().any(|u| &u.name == member));
        }
    }
    // The CLI reads the files into the block before any digest is taken: do the same here.
    let mut read = block.clone();
    runnel_enrich::resolve_instructions(&mut read, &|path| {
        std::fs::read_to_string(common::example_dir().join("pipelines").join(path)).ok()
    })
    .expect("every instruction file is read");
    let units = runnel_enrich::analysis_units(&read.model, &read.outputs[0].operations[0])
        .expect("planned");
    assert_eq!(units.len(), 31);
}

#[test]
fn a_prompt_file_is_refused_on_an_analysis() {
    let op = json!({"kind": "analysis", "from": "audio", "prompt": "../prompts/x.j2", "fields": {"a": {"type": "string"}}});
    let found = try_block(op).unwrap_err();
    assert!(
        found
            .iter()
            .any(|d| d.code == "ENR-UNKNOWN-KEY" && d.path.ends_with("/prompt")),
        "{found:?}"
    );
}

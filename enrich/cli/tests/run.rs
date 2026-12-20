//! `runnel-enrich run` and `runnel-enrich plan` through the binary, offline: the origin is a pipeline committed to
//! a local directory (rows with the landed audio's columns), the destination is a local directory,
//! and the model is a fake Vertex on loopback that answers from the response schema, counts the
//! calls it receives and can fail them or take its time.

#[path = "support/fake_vertex.rs"]
mod fake_vertex;
#[path = "support/fixture.rs"]
mod fixture;
#[path = "support/responder.rs"]
mod responder;

use runnel_core::destinations::DestinationStore;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use fixture::{Memo, Ops, Settings, VersionColumn, World, parsed, view_rows};
use responder::{Script, generate_calls};
use serde_json::Value;

const FULL_CALLS_A_ROW: u64 = 4;

fn survey_memos(count: usize) -> Vec<Memo> {
    (0..count)
        .map(|index| Memo::stored(&format!("r{index:02}")))
        .collect()
}

/// The object file of the control record `path` in a local destination.
fn control_file(destination: &Path, path: &str) -> std::path::PathBuf {
    destination
        .join("objects")
        .join(runnel_core::digest::sha256_hex(path))
}

fn output_pointer(world: &World, pipeline: &str) -> std::path::PathBuf {
    control_file(
        &world.destination(),
        &runnel_core::commit::pointer_path(&format!("{pipeline}--memo_enrichment")),
    )
}

/// The first line of `stderr` that is the structured event `name`. A refusal of the stage is one
/// such line with closed fields (`code`, `reason`, `severity`); it carries no free text.
fn event(stderr: &str, name: &str) -> Value {
    stderr
        .lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .find(|line| line["event"] == name)
        .unwrap_or_else(|| panic!("no {name} event in {stderr}"))
}

/// Asserts that the stage stopped with the registered `code`, for the closed `reason`.
fn assert_stopped(stderr: &str, code: &str, reason: &str) {
    let stopped = event(stderr, "runnel_enrich_stopped");
    assert_eq!(stopped["code"], code, "{stderr}");
    assert_eq!(stopped["reason"], reason, "{stderr}");
    assert_eq!(stopped["component"], "enrich", "{stderr}");
}

fn calls(result: &Value) -> u64 {
    result["provider_calls"].as_u64().expect("provider_calls")
}

#[test]
fn audit_operation_models_route_each_request_and_identify_the_responding_models() {
    let world = World::new("operation-models");
    world.publish_origin("origin-1", &survey_memos(1));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-models", &fake.endpoint);
    settings.ops = Ops::Summaries;
    let pipeline = world.write_pipeline(&settings);
    let text = std::fs::read_to_string(&pipeline)
        .unwrap()
        .replace(
            "kind: summary\n",
            "kind: summary\n            model: summary-model\n",
        )
        .replace(
            "    budget:\n",
            "    budget:\n      max_input_tokens_per_item: 2000\n",
        )
        .replace(
            "_runnel_enrich_status: {type: string}\n",
            "_runnel_enrich_status: {type: string}\n            _runnel_enrich_model: {type: string}\n",
        );
    std::fs::write(&pipeline, text).unwrap();

    let (code, result, stderr) = world.run(&pipeline, "models-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    let paths: Vec<_> = fake
        .seen()
        .into_iter()
        .map(|request| request.path)
        .collect();
    assert_eq!(
        paths,
        [
            "/v1/projects/example-project/locations/us-central1/publishers/google/models/example-model:countTokens",
            "/v1/projects/example-project/locations/us-central1/publishers/google/models/example-model:generateContent",
            "/v1/projects/example-project/locations/us-central1/publishers/google/models/summary-model:countTokens",
            "/v1/projects/example-project/locations/us-central1/publishers/google/models/summary-model:generateContent",
        ]
    );
    let rows = view_rows(
        &world.destination(),
        "surveys-models--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(
        rows[0]["_runnel_enrich_model"],
        "example-model,summary-model"
    );
}

#[test]
fn audit_validation_rejects_untrusted_https_endpoint_before_provider_io() {
    let world = World::new("untrusted-endpoint");
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-endpoint", &fake.endpoint);
    let pipeline = world.write_pipeline(&settings);
    let validate = || {
        parsed(
            world
                .enrich(&["validate", "--json"], &pipeline)
                .output()
                .unwrap(),
        )
    };
    let (code, result, stderr) = validate();
    assert_eq!(code, Some(0), "{result} {stderr}");

    settings.endpoint = "https://model-proxy.invalid".to_owned();
    world.write_pipeline(&settings);
    let (code, result, stderr) = validate();
    assert_eq!(code, Some(2), "{result} {stderr}");
    assert!(
        result
            .to_string()
            .contains("/enrich/surveys-endpoint/model/endpoint")
            || stderr.contains("/enrich/surveys-endpoint/model/endpoint"),
        "{result} {stderr}"
    );

    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "      endpoint:",
        "      allow_custom_endpoint: true\n      endpoint:",
    );
    std::fs::write(&pipeline, text).unwrap();
    let (code, result, stderr) = validate();
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert!(fake.seen().is_empty());
}

#[test]
fn audit_daily_total_counts_paid_calls_from_uncommitted_runs() {
    let world = World::new("daily-attempts");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-daily", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.max_concurrency = 1;
    // Each call reserves its input and the default 8,192 output tokens and bills 1,100 tokens.
    // After two answers (2,200 tokens) a third call would need about 8,300 more: over 10,250.
    settings.max_tokens = Some(10_250);
    let pipeline = world.write_pipeline(&settings);

    let (code, result, stderr) = world.run(&pipeline, "daily-1");
    // Period limit stop: exit 0, status and the `limit` object, nothing published.
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert_eq!(result["published"], false, "{result}");
    assert_eq!(result["limit"]["level"], "pipeline", "{result}");
    assert_eq!(
        result["limit"]["key"], "enrich.surveys-daily.budget.max_tokens",
        "{result}"
    );
    assert_eq!(result["limit"]["limit"], 10_250, "{result}");
    assert_eq!(result["limit"]["reached"], true, "{result}");
    assert_eq!(result["limit"]["items_done"], 2, "{result}");
    assert_eq!(result["limit"]["items_remaining"], 1, "{result}");
    // The stop is a warning with the registered code; the limit event says what is done and cached
    // and what remains, and nothing of the window is published.
    assert_stopped(&stderr, "ENR-TOKEN-LIMIT-REACHED", "token_limit");
    assert_eq!(
        event(&stderr, "runnel_enrich_stopped")["severity"],
        "WARNING",
        "{stderr}"
    );
    let reached = event(&stderr, "enrich.limit_reached");
    assert_eq!(
        reached["limit"]["key"], "enrich.surveys-daily.budget.max_tokens",
        "{stderr}"
    );
    assert_eq!(reached["limit"]["items_done"], 2, "{stderr}");
    assert_eq!(reached["limit"]["items_remaining"], 1, "{stderr}");
    assert_eq!(generate_calls(&fake), 2);
    assert!(!output_pointer(&world, "surveys-daily").exists());

    // The same day, a second run: the 2,200 paid tokens count, the two cached results do not
    // count again, and the third call is refused. No call is made.
    let (code, result, stderr) = world.run(&pipeline, "daily-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert_eq!(result["limit"]["used"], 2 * 1_100, "{result}");
    assert_eq!(result["cache_hits"], 2, "{result}");
    assert_eq!(
        generate_calls(&fake),
        2,
        "a cached result is not paid again"
    );
    assert!(!output_pointer(&world, "surveys-daily").exists());

    // The limit is raised: the cached results cost nothing, the missing call is made, and the
    // window publishes once.
    settings.max_tokens = Some(20_000);
    let pipeline = world.write_pipeline(&settings);
    let (code, result, stderr) = world.run(&pipeline, "daily-3");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    assert_eq!(result["cache_hits"], 2, "{result}");
    assert_eq!(generate_calls(&fake), 3, "only the missing call was paid");
    assert!(output_pointer(&world, "surveys-daily").exists());
    let store = runnel_local::LocalObjectStore::open_existing(world.destination()).unwrap();
    let results = runnel_enrich_cli::store::ResultStore::for_process(
        DestinationStore::new(store).in_directory(world.destination()),
        "",
    );
    let (_, tokens) = runnel_enrich_cli::spend::spent_on(
        &results,
        "surveys-daily",
        chrono::Utc::now().date_naive(),
    )
    .unwrap();
    assert_eq!(
        tokens,
        3 * 1_100,
        "each answer was counted once, when it was paid"
    );
}

#[test]
fn audit_a_billed_retry_uses_a_generation_slot_and_is_recorded() {
    let world = World::new("billed-retry");
    world.publish_origin("origin-1", &survey_memos(1));
    let fake = fake_vertex::FakeVertex::start_with(Box::new(|request, _| {
        let mut body: Value = serde_json::from_str(&responder::answer(request).body).unwrap();
        body["candidates"][0]["finishReason"] = "RECITATION".into();
        fake_vertex::Reply::json(body)
    }));
    let mut settings = Settings::new("surveys-retry", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    outputs:\n",
        "    limits:\n      max_calls_per_run: 1\n    outputs:\n",
    );
    std::fs::write(&pipeline, text).unwrap();

    let (code, result, stderr) = world.run(&pipeline, "retry-1");
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_stopped(&stderr, "ENR-BUDGET-EXHAUSTED", "calls_exhausted");
    assert_eq!(generate_calls(&fake), 1);
    let store = runnel_local::LocalObjectStore::open_existing(world.destination()).unwrap();
    let results = runnel_enrich_cli::store::ResultStore::for_process(
        DestinationStore::new(store).in_directory(world.destination()),
        "",
    );
    let (usd, tokens) = runnel_enrich_cli::spend::spent_on(
        &results,
        "surveys-retry",
        chrono::Utc::now().date_naive(),
    )
    .unwrap();
    assert_eq!(tokens, responder::INPUT_TOKENS + responder::OUTPUT_TOKENS);
    assert!(usd > 0.0);
}

#[test]
fn audit_missing_pricing_warns_without_requiring_it_for_token_limits() {
    let world = World::new("missing-pricing");
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-unpriced", &fake.endpoint);
    settings.max_tokens = Some(10_000);
    let pipeline = world.write_pipeline(&settings);
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "      pricing:\n        input_text: 0.30\n        input_audio: 1.00\n        output: 2.50\n",
        "",
    );
    std::fs::write(&pipeline, text).unwrap();
    let output = world
        .enrich(&["validate", "--json"], &pipeline)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(
        report["warnings"]
            .as_array()
            .unwrap()
            .iter()
            .any(|warning| {
                warning["code"] == "ENR-PRICING-MISSING"
                    && warning["path"] == "/enrich/surveys-unpriced/model/pricing"
            })
    );
    assert!(fake.seen().is_empty());
}

#[test]
fn a_window_is_enriched_a_rerun_is_reused_a_new_key_is_idle_and_a_new_pipeline_pays_nothing() {
    let world = World::new("window");
    world.publish_origin(
        "origin-1",
        &[Memo::stored("r1"), Memo::stored("r2"), Memo::failed("r3")],
    );
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-a", &fake.endpoint));

    let (code, first, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(first["status"], "succeeded", "{first}");
    assert_eq!(first["reused"], false);
    assert_eq!(first["items"], 2, "two enriched rows: {first}");
    assert_eq!(first["skipped"], 1, "one row with status failed: {first}");
    assert_eq!(calls(&first), 2 * FULL_CALLS_A_ROW);
    assert_eq!(first["cache_hits"], 0);
    assert!(first["cost_usd"].as_f64().unwrap() > 0.0);
    assert_eq!(generated.load(Ordering::SeqCst), 8);
    assert!(
        output_pointer(&world, "surveys-a").exists(),
        "the table committed"
    );

    // The same key returns the stored outcome and calls nobody.
    let (code, again, _) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{again}");
    assert_eq!(again["reused"], true, "{again}");
    assert_eq!(generated.load(Ordering::SeqCst), 8);

    // A new key finds the cursor consumed: nothing new, nothing called.
    let (code, idle, _) = world.run(&pipeline, "key-2");
    assert_eq!(code, Some(0), "{idle}");
    assert_eq!(idle["idle"], true, "{idle}");
    assert_eq!(calls(&idle), 0);

    // The output is deleted; a new pipeline reads the input from the start. Every result is in the
    // cache, which is keyed by content and not by pipeline, so nothing is paid.
    std::fs::remove_file(output_pointer(&world, "surveys-a")).expect("delete the output");
    let pipeline_b = world.write_pipeline(&Settings::new("surveys-b", &fake.endpoint));
    let (code, third, stderr) = world.run(&pipeline_b, "key-3");
    assert_eq!(code, Some(0), "{third} {stderr}");
    assert_eq!(third["status"], "succeeded", "{third}");
    assert_eq!(third["items"], 2);
    assert_eq!(calls(&third), 0, "{third}");
    assert_eq!(third["cache_hits"], 2 * FULL_CALLS_A_ROW);
    assert_eq!(generated.load(Ordering::SeqCst), 8);
    assert!(output_pointer(&world, "surveys-b").exists());
}

#[test]
fn a_503_storm_trips_the_breaker_and_commits_nothing() {
    let world = World::new("storm");
    world.publish_origin("origin-1", &survey_memos(24));
    let script = Script::default();
    script.fail_status.store(503, Ordering::SeqCst);
    let (fake, _) = responder::start(script.clone());
    let mut settings = Settings::new("surveys-storm", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);

    let (code, result, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert!(stderr.contains("ENR-CIRCUIT-OPEN"), "{stderr}");
    assert!(
        !output_pointer(&world, "surveys-storm").exists(),
        "nothing committed"
    );

    // The provider is back: the next run reads the same window and completes it.
    script.fail_status.store(0, Ordering::SeqCst);
    let (code, result, stderr) = world.run(&pipeline, "key-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 24);
    assert_eq!(calls(&result), 24);
}

#[test]
fn a_token_total_stops_the_run_and_the_next_run_makes_only_the_missing_calls() {
    let world = World::new("budget");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, generated) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-budget", &fake.endpoint);
    settings.max_concurrency = 1;
    // A call may cost at most about 8,300 tokens (the output limit) and costs about 1,100, so a total
    // of 10,000 stops the run after two calls.
    settings.max_tokens = Some(10_000);
    let pipeline = world.write_pipeline(&settings);

    let (code, result, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert!(stderr.contains("ENR-TOKEN-LIMIT-REACHED"), "{stderr}");
    assert!(
        !output_pointer(&world, "surveys-budget").exists(),
        "nothing committed"
    );
    let paid = generated.load(Ordering::SeqCst) as u64;
    assert!(
        (1..3 * FULL_CALLS_A_ROW).contains(&paid),
        "the cap stopped the run part of the way: {paid} calls"
    );

    // What the plan shows now: the paid results are hits, the rest are calls.
    let output = world
        .enrich(&["plan", "--json"], &pipeline)
        .output()
        .expect("run runnel-enrich plan");
    let (code, plan, stderr) = parsed(output);
    assert_eq!(code, Some(0), "{plan} {stderr}");
    assert_eq!(plan["cache_hits"].as_u64(), Some(paid), "{plan}");
    assert_eq!(
        plan["calls"].as_u64(),
        Some(3 * FULL_CALLS_A_ROW - paid),
        "{plan}"
    );

    // The total is raised: the paid results are reused at no cost and the window publishes once.
    settings.max_tokens = Some(1_000_000);
    let pipeline = world.write_pipeline(&settings);
    let (code, result, stderr) = world.run(&pipeline, "key-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 3);
    assert_eq!(result["cache_hits"].as_u64(), Some(paid), "{result}");
    assert_eq!(calls(&result), 3 * FULL_CALLS_A_ROW - paid, "{result}");
    assert!(output_pointer(&world, "surveys-budget").exists());
}

#[cfg(unix)]
#[test]
fn a_sigterm_cancels_the_run_and_a_retry_pays_only_for_missing_calls() {
    let world = World::new("sigterm");
    world.publish_origin("origin-1", &survey_memos(12));
    let (fake, _) = responder::start(Script {
        delay: Duration::from_millis(150),
        ..Script::default()
    });
    let mut settings = Settings::new("surveys-term", &fake.endpoint);
    settings.max_concurrency = 4;
    let pipeline = world.write_pipeline(&settings);

    let child = world
        .enrich(&["run", "--json", "--idempotency-key", "key-1"], &pipeline)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start runnel-enrich");
    let started = Instant::now();
    while generate_calls(&fake) < 2 {
        assert!(started.elapsed() < Duration::from_secs(30), "no call came");
        std::thread::sleep(Duration::from_millis(20));
    }
    let signalled = std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    assert!(signalled.success());
    let output = child.wait_with_output().expect("wait for runnel-enrich");
    let (code, result, stderr) = parsed(output);
    assert_eq!(code, Some(4), "{result} {stderr}");
    assert_eq!(result["status"], "cancelled", "{result}");
    assert!(
        !output_pointer(&world, "surveys-term").exists(),
        "nothing committed"
    );

    let paid = generate_calls(&fake) as u64;
    assert!((1..12 * FULL_CALLS_A_ROW).contains(&paid));
    let (code, result, stderr) = world.run(&pipeline, "key-2");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["cache_hits"], paid);
    assert_eq!(calls(&result), 12 * FULL_CALLS_A_ROW - paid);
    assert_eq!(generate_calls(&fake) as u64, 12 * FULL_CALLS_A_ROW);
}

#[test]
fn item_limit_defaults_to_instance_memory_and_refuses_the_window_before_calls() {
    let world = World::new("item-limit");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-item-limit", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);
    let plan = || {
        let (code, result, stderr) = parsed(
            world
                .enrich(&["plan", "--json"], &pipeline)
                .env(
                    "RUNNEL_INSTANCE_MEMORY_BYTES",
                    (128 * 1024 * 1024).to_string(),
                )
                .output()
                .unwrap(),
        );
        assert_eq!(code, Some(0), "{result} {stderr}");
        result
    };
    assert_eq!(plan()["max_items_per_run"], 2048);

    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    outputs:\n",
        "    limits:\n      max_items_per_run: 2\n    outputs:\n",
    );
    std::fs::write(&pipeline, &text).unwrap();
    let estimate = plan();
    assert_eq!(estimate["input_items"], 3);
    assert_eq!(estimate["max_items_per_run"], 2);
    assert_eq!(estimate["over_max_items_per_run"], true);
    assert_eq!(estimate["calls"], 0);
    let (code, result, stderr) = world.run(&pipeline, "low-cap");
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert!(stderr.contains("ENR-ITEM-LIMIT"), "{stderr}");
    assert_eq!(generate_calls(&fake), 0);
    assert!(!output_pointer(&world, "surveys-item-limit").exists());

    std::fs::write(
        &pipeline,
        text.replace("max_items_per_run: 2", "max_items_per_run: 3"),
    )
    .unwrap();
    let (code, result, stderr) = world.run(&pipeline, "raised-cap");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 3);
    assert_eq!(generate_calls(&fake), 3);
}

#[test]
fn the_default_item_limit_counts_captured_rows_before_guards() {
    let world = World::new("default-item-limit");
    let rows: Vec<_> = (0..1025)
        .map(|index| Memo::failed(&format!("skipped-{index}")))
        .collect();
    world.publish_origin("origin-1", &rows);
    let (fake, _) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-default-limit", &fake.endpoint));

    let (code, result, stderr) = parsed(
        world
            .enrich(
                &["run", "--json", "--idempotency-key", "too-many"],
                &pipeline,
            )
            .env(
                "RUNNEL_INSTANCE_MEMORY_BYTES",
                (64 * 1024 * 1024).to_string(),
            )
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_stopped(&stderr, "ENR-ITEM-LIMIT", "refused");
    assert_eq!(generate_calls(&fake), 0);
    assert!(!output_pointer(&world, "surveys-default-limit").exists());
}

#[test]
fn a_call_cap_carries_across_item_batches_and_retry_reuses_the_checkpointed_answers() {
    let world = World::new("batch-budget");
    world.publish_origin("origin-1", &survey_memos(130));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-batch-budget", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.max_concurrency = 4;
    let pipeline = world.write_pipeline(&settings);
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    outputs:\n",
        "    limits:\n      max_calls_per_run: 129\n    outputs:\n",
    );
    std::fs::write(&pipeline, text).unwrap();

    let (code, result, stderr) = world.run(&pipeline, "first");
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_stopped(&stderr, "ENR-BUDGET-EXHAUSTED", "calls_exhausted");
    assert_eq!(generate_calls(&fake), 129);
    assert!(!output_pointer(&world, "surveys-batch-budget").exists());

    let (code, result, stderr) = world.run(&pipeline, "second");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 130);
    assert_eq!(result["cache_hits"], 129);
    assert_eq!(generate_calls(&fake), 130);
}

#[test]
fn a_plan_prices_the_window_and_writes_nothing() {
    let world = World::new("plan");
    world.publish_origin(
        "origin-1",
        &[Memo::stored("r1"), Memo::stored("r2"), Memo::failed("r3")],
    );
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-plan", &fake.endpoint));

    let output = world
        .enrich(&["plan", "--json"], &pipeline)
        .output()
        .expect("run runnel-enrich plan");
    let (code, plan, stderr) = parsed(output);
    assert_eq!(code, Some(0), "{plan} {stderr}");
    assert_eq!(plan["items"], 2, "{plan}");
    assert_eq!(plan["skipped"], 1);
    assert_eq!(plan["calls"], 2 * FULL_CALLS_A_ROW);
    assert_eq!(plan["cache_hits"], 0);
    assert_eq!(plan["count_token_calls"], 0);
    assert!(plan["estimated_usd"].as_f64().unwrap() > 0.0, "{plan}");
    assert!(plan["input_tokens"].as_u64().unwrap() > 0);
    assert!(!world.destination().exists(), "a plan creates nothing");
    assert_eq!(fake.seen().len(), 0, "an estimate sends no request");

    // Planning never contacts the provider, even if the old flag is supplied.
    let output = world
        .enrich(&["plan", "--json", "--count-tokens"], &pipeline)
        .output()
        .unwrap();
    assert_ne!(output.status.code(), Some(0));
    assert_eq!(generated.load(Ordering::SeqCst), 0);
    assert!(fake.seen().is_empty());
}

#[test]
fn an_idempotency_key_that_is_not_one_cannot_start_a_run() {
    let world = World::new("bad-key");
    world.publish_origin("origin-1", &survey_memos(1));
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-key", &fake.endpoint));
    let (code, result, stderr) = world.run(&pipeline, "has a space");
    assert_eq!(code, Some(2), "{result} {stderr}");
    assert!(
        stderr.contains("RNL-RUN-IDEMPOTENCY-KEY-INVALID"),
        "{stderr}"
    );
    assert_eq!(generated.load(Ordering::SeqCst), 0);
}

#[test]
fn labels_edited_without_a_version_bump_are_refused_before_anything_runs() {
    let world = World::new("lock");
    world.publish_origin("origin-1", &survey_memos(1));
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-lock", &fake.endpoint));
    let (code, first, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{first} {stderr}");
    let paid = generated.load(Ordering::SeqCst);
    assert!(paid > 0);

    // The same taxonomy version with another label description: its lock refuses it.
    let text = std::fs::read_to_string(&pipeline).unwrap();
    assert!(text.contains("Cabinet or drawer breakdown."));
    std::fs::write(
        &pipeline,
        text.replace(
            "Cabinet or drawer breakdown.",
            "Anything about the cabinets.",
        ),
    )
    .unwrap();
    let (code, second, stderr) = world.run(&pipeline, "key-2");
    assert_eq!(code, Some(2), "{second} {stderr}");
    assert!(
        stderr.contains("ENR-TAXONOMY-EDITED-WITHOUT-VERSION"),
        "{stderr}"
    );
    assert_eq!(generated.load(Ordering::SeqCst), paid, "no call was made");
}

/// A smart classification with no approved taxonomy yet: the run commits the rows with the other
/// operations' columns, the classification columns are null and the result reports the wait.
fn waiting_run(name: &str, column: VersionColumn) {
    let world = World::new(name);
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-wait", &fake.endpoint);
    settings.ops = Ops::SmartWaiting;
    settings.version_column = column;
    let pipeline = world.write_pipeline(&settings);

    let (code, result, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "waiting_for_taxonomy", "{result}");
    assert_eq!(result["items"], 2, "{result}");
    assert!(output_pointer(&world, "surveys-wait").exists(), "committed");

    let rows = view_rows(
        &world.destination(),
        "surveys-wait--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        assert!(row["transcript"].is_string(), "{row}");
        assert!(row["summary"].is_string(), "{row}");
        assert!(row["sentiment"].is_string(), "{row}");
        for column in [
            "growth_topic",
            "growth_topic_confidence",
            "growth_topic_rationale",
            "growth_topic_other_suggestion",
            "growth_topic_taxonomy_version",
        ] {
            assert!(row[column].is_null(), "{column}: {row}");
        }
    }
}

#[test]
fn a_required_version_column_that_is_not_nullable_refuses_the_rows_with_the_output_invalid_code() {
    let world = World::new("wait-plain");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-wait", &fake.endpoint);
    settings.ops = Ops::SmartWaiting;
    settings.version_column = VersionColumn::Plain;
    let pipeline = world.write_pipeline(&settings);

    let (code, result, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert_stopped(&stderr, "ENR-OUTPUT-INVALID", "refused");
    assert!(!output_pointer(&world, "surveys-wait").exists());
}

#[test]
fn a_smart_classification_without_a_taxonomy_waits_with_a_nullable_version_column() {
    waiting_run("wait-nullable", VersionColumn::Nullable);
}

#[test]
fn a_smart_classification_without_a_taxonomy_waits_with_a_union_version_column() {
    waiting_run("wait-union", VersionColumn::Union);
}

#[test]
fn the_schema_describe_prints_is_the_schema_the_run_writes() {
    let world = World::new("wait-printed");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-printed", &fake.endpoint);
    settings.ops = Ops::SmartWaiting;
    let pipeline = world.write_pipeline(&settings);
    let output = world
        .enrich(
            &["describe", "--json", "--table", "memo_enrichment"],
            &pipeline,
        )
        .output()
        .expect("run runnel-enrich validate");
    assert!(output.status.success(), "{output:?}");
    let described: Value = serde_json::from_slice(&output.stdout).expect("the description");
    let printed = described["stages"][0]["outputs"][0]["schema"].clone();
    settings.stream_schema = Some(printed);
    let pipeline = world.write_pipeline(&settings);

    let (code, result, stderr) = world.run(&pipeline, "key-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "waiting_for_taxonomy", "{result}");
    assert!(output_pointer(&world, "surveys-printed").exists());
}

#[test]
fn skip_list_is_read_for_plan_and_each_run_without_model_calls_for_matches() {
    let world = World::new("memo-skip");
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-skip", &fake.endpoint));
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    input: {stream: survey_memos}\n",
        "    input: {stream: survey_memos}\n    skip:\n      path: skip.csv\n      input_key: memo_id\n      list_key: memo_id\n",
    );
    std::fs::write(&pipeline, text).unwrap();
    std::fs::write(world.dir.join("skip.csv"), "memo_id\nr1\n").unwrap();
    let (code, plan, stderr) = parsed(
        world
            .enrich(&["plan", "--json"], &pipeline)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{plan} {stderr}");
    assert_eq!(plan["items"], 1);
    assert_eq!(plan["skipped_reasons"]["skip_list"], 1);
    assert_eq!(generated.load(Ordering::SeqCst), 0);
    std::fs::write(world.dir.join("skip.csv"), "memo_id\nr1\nr2\n").unwrap();
    let (code, result, stderr) = world.run(&pipeline, "skip-run");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["skipped"], 2);
    assert_eq!(result["skipped_reasons"]["skip_list"], 2);
    assert_eq!(generated.load(Ordering::SeqCst), 0);
    if output_pointer(&world, "surveys-skip").exists() {
        assert!(
            view_rows(
                &world.destination(),
                "surveys-skip--memo_enrichment",
                "memo_enrichment"
            )
            .is_empty()
        );
    }
}

#[test]
fn a_malformed_skip_list_is_refused_before_any_model_call() {
    let world = World::new("skip-invalid");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-skip-invalid", &fake.endpoint));
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    input: {stream: survey_memos}\n",
        "    input: {stream: survey_memos}\n    skip:\n      path: skip.csv\n      input_key: memo_id\n      list_key: memo_id\n",
    );
    std::fs::write(&pipeline, text).unwrap();
    std::fs::write(world.dir.join("skip.csv"), "wrong_column\nr1\n").unwrap();
    let (code, result, stderr) = world.run(&pipeline, "invalid-list");
    assert_ne!(code, Some(0), "{result} {stderr}");
    assert_stopped(&stderr, "RNL-ENRICH-SKIP-INVALID", "refused");
    assert_eq!(generated.load(Ordering::SeqCst), 0);
}

fn write_memo_skip_parquet(path: &Path, entries: &[(&str, &str, i32, &str, &str)]) {
    use arrow::array::{Date32Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::Compression;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    let schema = Arc::new(Schema::new(vec![
        Field::new("pipeline", DataType::Utf8, false),
        Field::new("unit_id", DataType::Utf8, false),
        Field::new("survey_date", DataType::Date32, false),
        Field::new("survey_id", DataType::Utf8, false),
        Field::new("memo_id", DataType::Utf8, false),
    ]));
    let pipelines: Vec<&str> = entries.iter().map(|e| e.0).collect();
    let unit_ids: Vec<&str> = entries.iter().map(|e| e.1).collect();
    let survey_dates: Vec<i32> = entries.iter().map(|e| e.2).collect();
    let survey_ids: Vec<&str> = entries.iter().map(|e| e.3).collect();
    let memo_ids: Vec<&str> = entries.iter().map(|e| e.4).collect();
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(pipelines)),
            Arc::new(StringArray::from(unit_ids)),
            Arc::new(Date32Array::from(survey_dates)),
            Arc::new(StringArray::from(survey_ids)),
            Arc::new(StringArray::from(memo_ids)),
        ],
    )
    .expect("build skip batch");
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let file = std::fs::File::create(path).expect("create parquet fixture");
    let mut writer = ArrowWriter::try_new(file, schema, Some(props)).expect("parquet writer");
    writer.write(&batch).expect("write skip batch");
    writer.close().expect("close parquet writer");
}

#[test]
fn parquet_skip_list_with_prod_columns_skips_listed_survey_memos() {
    let rec_both = "11111111-1111-4111-8111-111111111111";
    let rec_pollination_only = "22222222-2222-4222-8222-222222222222";
    let rec_unlisted_same_conv = "33333333-3333-4333-8333-333333333333";

    let world = World::new("skip-parquet");
    world.publish_origin(
        "origin-1",
        &[
            Memo::stored(rec_both),
            Memo::stored(rec_pollination_only),
            Memo::stored(rec_unlisted_same_conv),
        ],
    );
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-skip-pq", &fake.endpoint));
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    input: {stream: survey_memos}\n",
        "    input: {stream: survey_memos}\n    skip:\n      path: analyzed_memos.parquet\n      input_key: memo_id\n      list_key: memo_id\n",
    );
    std::fs::write(&pipeline, text).unwrap();

    // Fixture with exact production columns: (pipeline, unit_id, survey_date, survey_id, memo_id).
    // Include rec_pollination_only with rec_unlisted_same_conv's survey_id (`conv-<rec>`) to prove
    // matching uses `memo_id` and does not skip a sibling memo in the same survey.
    let skip_path = world.dir.join("analyzed_memos.parquet");
    let shared_conv = format!("conv-{rec_unlisted_same_conv}");
    write_memo_skip_parquet(
        &skip_path,
        &[
            (
                "herbarium_growth_cause",
                rec_both,
                20_700,
                "conv-11111111-1111-4111-8111-111111111111",
                rec_both,
            ),
            (
                "herbarium_pollination_check",
                rec_both,
                20_700,
                "conv-11111111-1111-4111-8111-111111111111",
                rec_both,
            ),
            (
                "herbarium_pollination_check",
                rec_pollination_only,
                20_705,
                &shared_conv,
                rec_pollination_only,
            ),
        ],
    );

    // Plan reports 2 skipped by the skip list and 1 remaining item, with 0 provider calls.
    let (code, plan, stderr) = parsed(
        world
            .enrich(&["plan", "--json"], &pipeline)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{plan} {stderr}");
    assert_eq!(plan["items"], 1, "{plan}");
    assert_eq!(plan["skipped"], 2, "{plan}");
    assert_eq!(plan["skipped_reasons"]["skip_list"], 2, "{plan}");
    assert_eq!(generated.load(Ordering::SeqCst), 0);

    // Run makes provider calls ONLY for the unlisted memo (rec_unlisted_same_conv).
    let (code, result, stderr) = world.run(&pipeline, "skip-pq-run-1");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["items"], 1, "{result}");
    assert_eq!(result["skipped"], 2, "{result}");
    assert_eq!(result["skipped_reasons"]["skip_list"], 2, "{result}");
    assert_eq!(calls(&result), FULL_CALLS_A_ROW, "{result}");
    assert_eq!(generated.load(Ordering::SeqCst), FULL_CALLS_A_ROW as usize);
    let rows = view_rows(
        &world.destination(),
        "surveys-skip-pq--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["memo_id"], rec_unlisted_same_conv);

    // A second origin batch where every memo is listed makes zero provider calls.
    let rec_all_listed = "44444444-4444-4444-8444-444444444444";
    world.publish_origin("origin-2", &[Memo::stored(rec_all_listed)]);
    write_memo_skip_parquet(
        &skip_path,
        &[(
            "herbarium_growth_cause",
            rec_all_listed,
            20_710,
            "conv-44444444-4444-4444-8444-444444444444",
            rec_all_listed,
        )],
    );
    let (code, result2, stderr) = world.run(&pipeline, "skip-pq-run-2");
    assert_eq!(code, Some(0), "{result2} {stderr}");
    assert_eq!(result2["items"], 0, "{result2}");
    assert_eq!(result2["skipped"], 1, "{result2}");
    assert_eq!(result2["skipped_reasons"]["skip_list"], 1, "{result2}");
    assert_eq!(calls(&result2), 0, "{result2}");
    assert_eq!(generated.load(Ordering::SeqCst), FULL_CALLS_A_ROW as usize);
}

#[test]
fn backfill_commits_updated_output_rows_without_moving_input_cursor() {
    let world = World::new("backfill-commit");
    world.publish_origin("origin-1", &[Memo::stored("r1"), Memo::stored("r2")]);
    let (fake, generated) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-backfill", &fake.endpoint);
    settings.ops = Ops::Summaries;
    let base_pipeline = world.write_pipeline(&settings);
    let endpoint = &fake.endpoint;
    let destination = world.destination().display().to_string();
    let analysis_yaml = |extra_field: &str, extra_schema: &str| {
        format!(
            r#"api_version: runnel/v1
kind: pipeline
id: surveys-backfill
source:
  manifest: origin-view
destination:
  manifest: local
  config:
    path: {destination}
    format: parquet
streams:
  - name: survey_memos
    sync_mode: incremental
enrich:
  surveys-backfill:
    input: {{stream: survey_memos}}
    model:
      provider: vertex
      project: example-project
      location: us-central1
      name: gemini-2.5-flash
      thinking_budget: 0
      endpoint: {endpoint}
      pricing: {{input_text: 0.30, input_audio: 1.00, output: 2.50}}
    budget:
      max_tokens: 1000000000
    outputs:
      memo_enrichment:
        primary_key: [survey_id, memo_id]
        order_by: _runnel_enrich_enriched_at
        operations:
          analysis:
            kind: analysis
            from: audio
            automatic: [summary]
{extra_field}        schema:
          type: object
          required: [survey_id, memo_id, _runnel_enrich_status]
          properties:
            survey_id: {{type: string}}
            memo_id: {{type: string}}
            analysis_summary: {{type: [string, "null"]}}
{extra_schema}            _runnel_enrich_status: {{type: string}}
            _runnel_enrich_errors_json: {{type: string}}
            _runnel_enrich_cost_usd: {{type: number}}
            _runnel_enrich_enriched_at: {{type: string, format: date-time}}
"#
        )
    };
    std::fs::write(&base_pipeline, analysis_yaml("", "")).unwrap();
    let (code, first, stderr) = world.run(&base_pipeline, "key-1");
    assert_eq!(code, Some(0), "{first} {stderr}");
    assert_eq!(first["status"], "succeeded", "{first}");
    assert_eq!(calls(&first), 2);
    let input_pointer = control_file(
        &world.destination(),
        &runnel_core::commit::pointer_path("surveys-backfill"),
    );
    let pointer_before = std::fs::read(&input_pointer).expect("input pointer exists");

    // Add a new manual field and backfill only that field over the already-consumed input.
    std::fs::write(
        &base_pipeline,
        analysis_yaml(
            "            fields:\n              tone: {type: string, enum: [calm, upset]}\n",
            "            analysis_tone: {type: [string, \"null\"]}\n",
        ),
    )
    .unwrap();
    let (code, backfilled, stderr) = parsed(
        world
            .enrich(
                &[
                    "run",
                    "--backfill",
                    "tone",
                    "--idempotency-key",
                    "backfill-1",
                    "--json",
                ],
                &base_pipeline,
            )
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{backfilled} {stderr}");
    assert_eq!(backfilled["status"], "succeeded", "{backfilled}");
    assert_eq!(calls(&backfilled), 2, "{backfilled}");
    assert_eq!(generated.load(Ordering::SeqCst), 4);
    assert_eq!(
        std::fs::read(&input_pointer).expect("input pointer stays"),
        pointer_before,
        "backfill must not move or alter the input pipeline's commit pointer"
    );
    let rows = view_rows(
        &world.destination(),
        "surveys-backfill--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(rows.len(), 2, "{rows:?}");
    for row in &rows {
        assert!(row["analysis_summary"].is_string(), "{row}");
        assert!(row["analysis_tone"].is_string(), "{row}");
    }

    // Normal incremental run afterwards still sees the input cursor at the end (idle).
    let (code, idle, stderr) = world.run(&base_pipeline, "key-2");
    assert_eq!(code, Some(0), "{idle} {stderr}");
    assert_eq!(idle["idle"], true, "{idle}");
}

/// A start time a day ago, and one three years ago: inside and outside a 30-day window.
fn recent() -> String {
    (chrono::Utc::now() - chrono::Duration::days(1)).to_rfc3339()
}

#[test]
fn the_population_guards_are_counted_by_plan_and_run_before_any_model_call() {
    let world = World::new("population");
    world.publish_origin(
        "origin-1",
        &[
            Memo::stored("r1").started(&recent()),
            Memo::stored("r2").started(&recent()),
            Memo::failed("r3").started(&recent()),
            Memo::stored("r4").started("2023-01-01T00:00:00Z"),
        ],
    );
    std::fs::write(world.dir.join("listed_memos.csv"), "memo_id\nr1\nr3\nr4\n").unwrap();
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-population", &fake.endpoint));
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    input: {stream: survey_memos}\n",
        "    input: {stream: survey_memos}\n    only:\n      path: listed_memos.csv\n      input_key: memo_id\n      list_key: memo_id\n    recency:\n      column: started_at\n      max_age_days: 30\n",
    );
    std::fs::write(&pipeline, text).unwrap();

    let (code, plan, stderr) = parsed(
        world
            .enrich(&["plan", "--json"], &pipeline)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{plan} {stderr}");
    assert_eq!(plan["items"], 1, "{plan}");
    assert_eq!(plan["skipped"], 3, "{plan}");
    let reasons = &plan["skipped_reasons"];
    assert_eq!(reasons["not_in_population"], 1, "r2 is not in the list");
    assert_eq!(reasons["status"], 1, "r3 failed");
    assert_eq!(reasons["too_old"], 1, "r4 started in 2023");
    assert_eq!(reasons["over_run_cap"], 0);
    assert_eq!(reasons["skip_list"], 0);
    assert_eq!(reasons["media_too_small"], 0);
    assert_eq!(reasons["media_too_large"], 0);
    assert_eq!(generated.load(Ordering::SeqCst), 0, "a plan calls no model");

    let (code, result, stderr) = world.run(&pipeline, "population-run");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(
        result["skipped_reasons"], plan["skipped_reasons"],
        "{result}"
    );
    assert_eq!(result["items"], 1, "{result}");
    assert_eq!(calls(&result), FULL_CALLS_A_ROW, "{result}");
}

#[test]
fn a_run_cap_makes_the_plan_wait_and_the_runs_finish_the_window_within_the_cap() {
    let world = World::new("run-cap");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-capped", &fake.endpoint));
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    outputs:\n",
        "    limits:\n      max_calls_per_run: 5\n    outputs:\n",
    );
    std::fs::write(&pipeline, text).unwrap();

    let (code, plan, stderr) = parsed(
        world
            .enrich(&["plan", "--json"], &pipeline)
            .output()
            .unwrap(),
    );
    assert_eq!(code, Some(0), "{plan} {stderr}");
    assert_eq!(plan["calls"], 12, "{plan}");
    assert_eq!(plan["max_calls_per_run"], 5, "{plan}");
    assert_eq!(plan["over_max_calls_per_run"], true, "{plan}");
    // Each row needs four calls: the first fits the cap of five, the next two wait for later runs.
    assert_eq!(plan["skipped_reasons"]["over_run_cap"], 2, "{plan}");
    assert_eq!(generated.load(Ordering::SeqCst), 0);

    let mut paid = 0;
    let mut finished = false;
    for attempt in 0..6 {
        let (code, result, stderr) = world.run(&pipeline, &format!("capped-{attempt}"));
        let made = generated.load(Ordering::SeqCst) - paid;
        assert!(made <= 5, "attempt {attempt} made {made} calls: {result}");
        paid += made;
        if code == Some(0) {
            finished = true;
            break;
        }
        assert_eq!(code, Some(3), "{result} {stderr}");
        assert!(stderr.contains("ENR-BUDGET-EXHAUSTED"), "{stderr}");
    }
    assert!(finished, "the window never finished under the cap");
    assert_eq!(paid, 12, "every call was made once");
}

#[test]
fn a_population_list_that_cannot_be_read_is_refused_under_its_code_before_any_model_call() {
    let world = World::new("population-invalid");
    world.publish_origin("origin-1", &[Memo::stored("r1")]);
    let (fake, generated) = responder::start(Script::default());
    let pipeline = world.write_pipeline(&Settings::new("surveys-invalid-only", &fake.endpoint));
    let text = std::fs::read_to_string(&pipeline).unwrap().replace(
        "    input: {stream: survey_memos}\n",
        "    input: {stream: survey_memos}\n    only:\n      path: missing.csv\n      input_key: memo_id\n      list_key: memo_id\n",
    );
    std::fs::write(&pipeline, text).unwrap();
    let (code, result, stderr) = world.run(&pipeline, "invalid-only");
    assert_ne!(code, Some(0), "{result} {stderr}");
    assert!(stderr.contains("ENR-ONLY-LIST-INVALID"), "{stderr}");
    assert_eq!(generated.load(Ordering::SeqCst), 0);
}

/// `runnel-enrich run --json` with the environment `vars` set.
fn run_with_env(
    world: &World,
    pipeline: &Path,
    key: &str,
    vars: &[(&str, &std::ffi::OsStr)],
) -> (Option<i32>, Value, String) {
    let mut command = world.enrich(&["run", "--json", "--idempotency-key", key], pipeline);
    for (name, value) in vars {
        command.env(name, value);
    }
    parsed(command.output().expect("run runnel-enrich"))
}

/// A window larger than one period's total completes over several periods and publishes once. A new
/// period of the installation total is a new ledger folder; the test names a new ledger directory
/// for each, because the clock cannot be moved through the binary. What a stage's own `period`
/// does at a day's end is covered where the clock is a parameter (`spent_in`, and the executor's
/// prior tokens).
#[test]
fn a_window_over_one_periods_total_completes_over_several_periods_and_publishes_once() {
    let world = World::new("periods");
    world.publish_origin("origin-1", &survey_memos(5));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-periods", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.max_concurrency = 1;
    let pipeline = world.write_pipeline(&settings);

    let mut paid = Vec::new();
    for period in 1..=3 {
        let ledger = world.dir.join(format!("ledger-{period}"));
        let vars: [(&str, &std::ffi::OsStr); 2] = [
            // A call reserves about 8,300 and bills 1,100: a period of 10,250 holds two answers.
            ("RUNNEL_TOKEN_LIMIT", "10250".as_ref()),
            ("RUNNEL_TOKEN_LEDGER", ledger.as_os_str()),
        ];
        let (code, result, stderr) = run_with_env(&world, &pipeline, &format!("p-{period}"), &vars);
        assert_eq!(code, Some(0), "{result} {stderr}");
        paid.push(generate_calls(&fake));
        if period < 3 {
            assert_eq!(result["status"], "limit_reached", "{result}");
            assert!(
                !output_pointer(&world, "surveys-periods").exists(),
                "nothing is published before the window is complete"
            );
            // The same period again pays nothing: its two answers count, and the cached ones are
            // not paid, nor counted, a second time.
            let (code, again, stderr) =
                run_with_env(&world, &pipeline, &format!("p-{period}-again"), &vars);
            assert_eq!(code, Some(0), "{again} {stderr}");
            assert_eq!(again["status"], "limit_reached", "{again}");
            assert_eq!(generate_calls(&fake), *paid.last().unwrap());
        } else {
            assert_eq!(result["status"], "succeeded", "{result}");
        }
    }
    assert_eq!(
        paid,
        [2, 4, 5],
        "two, two and one call: each answer paid once"
    );
    assert!(output_pointer(&world, "surveys-periods").exists());
    let rows = view_rows(
        &world.destination(),
        "surveys-periods--memo_enrichment",
        "memo_enrichment",
    );
    assert_eq!(rows.len(), 5, "the window published once, with every row");
}

#[test]
fn the_installation_total_stops_every_pipeline_that_shares_the_ledger() {
    let world = World::new("global");
    world.publish_origin("origin-1", &survey_memos(3));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-global", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    settings.max_concurrency = 1;
    let pipeline = world.write_pipeline(&settings);
    let ledger = world.dir.join("ledger");
    let ledger_text = ledger.to_str().unwrap().to_owned();
    let vars = |limit: &'static str| {
        [
            ("RUNNEL_TOKEN_LIMIT", std::ffi::OsString::from(limit)),
            (
                "RUNNEL_TOKEN_LEDGER",
                std::ffi::OsString::from(&ledger_text),
            ),
        ]
    };
    let with = |limit: &'static str| {
        let owned = vars(limit);
        let borrowed: Vec<(&str, &std::ffi::OsStr)> = owned
            .iter()
            .map(|(name, value)| (*name, value.as_os_str()))
            .collect();
        run_with_env(&world, &pipeline, &format!("global-{limit}"), &borrowed)
    };

    let (code, result, stderr) = with("10250");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert_eq!(result["limit"]["level"], "global", "{result}");
    assert_eq!(result["limit"]["key"], "RUNNEL_TOKEN_LIMIT", "{result}");
    assert_eq!(result["limit"]["limit"], 10_250, "{result}");
    assert_eq!(result["limit"]["used"], 2 * 1_100, "{result}");
    assert_eq!(result["limit"]["items_done"], 2, "{result}");
    assert!(stderr.contains("RUNNEL_TOKEN_LIMIT"), "{stderr}");
    assert!(stderr.contains("runnel_enrich_ledger_entry"), "{stderr}");
    assert!(stderr.contains("\"ledger_entry\""), "{stderr}");
    assert_eq!(generate_calls(&fake), 2);
    assert!(!output_pointer(&world, "surveys-global").exists());

    // The same total, another run: the ledger holds the 2,200 paid tokens. The cached answers cost
    // nothing against it, and no call is made.
    let (code, result, stderr) = with("10260");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "limit_reached", "{result}");
    assert_eq!(result["cache_hits"], 2, "{result}");
    assert_eq!(generate_calls(&fake), 2);

    // The total is raised: the missing answer is paid, and the window publishes once.
    let (code, result, stderr) = with("1000000");
    assert_eq!(code, Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    assert_eq!(generate_calls(&fake), 3);
    assert!(output_pointer(&world, "surveys-global").exists());
    let config = runnel_enrich_cli::ledger::GlobalConfig::from_env(|name| match name {
        "RUNNEL_TOKEN_LIMIT" => Some("1000000".to_owned()),
        "RUNNEL_TOKEN_LEDGER" => Some(ledger_text.clone()),
        _ => None,
    })
    .unwrap()
    .unwrap();
    let usage = runnel_enrich_cli::ledger::usage(&config, chrono::Utc::now()).unwrap();
    assert_eq!(usage.used, 3 * 1_100, "each answer counted once");
}

#[cfg(unix)]
#[test]
fn a_ledger_that_cannot_be_written_stops_the_run_before_any_call() {
    use std::os::unix::fs::PermissionsExt;
    let world = World::new("ledger-down");
    world.publish_origin("origin-1", &survey_memos(2));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-down", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);
    let ledger = world.dir.join("ledger-down");
    std::fs::create_dir_all(&ledger).unwrap();
    std::fs::set_permissions(&ledger, std::fs::Permissions::from_mode(0o500)).unwrap();
    let ledger_text = ledger.to_str().unwrap().to_owned();
    let (code, result, stderr) = run_with_env(
        &world,
        &pipeline,
        "down-1",
        &[
            ("RUNNEL_TOKEN_LIMIT", "1000000".as_ref()),
            ("RUNNEL_TOKEN_LEDGER", ledger_text.as_ref()),
        ],
    );
    std::fs::set_permissions(&ledger, std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(code, Some(3), "{result} {stderr}");
    assert!(stderr.contains("ENR-TOKEN-LEDGER-UNREACHABLE"), "{stderr}");
    assert_eq!(
        generate_calls(&fake),
        0,
        "no call is made without the ledger"
    );
    assert!(!output_pointer(&world, "surveys-down").exists());
}

#[test]
fn a_limit_without_a_ledger_does_not_start() {
    let world = World::new("ledger-missing");
    world.publish_origin("origin-1", &survey_memos(1));
    let (fake, _) = responder::start(Script::default());
    let settings = Settings::new("surveys-nolegder", &fake.endpoint);
    let pipeline = world.write_pipeline(&settings);
    let (code, result, stderr) = run_with_env(
        &world,
        &pipeline,
        "missing-1",
        &[("RUNNEL_TOKEN_LIMIT", "1000".as_ref())],
    );
    assert_eq!(code, Some(2), "{result} {stderr}");
    assert!(stderr.contains("ENR-TOKEN-LEDGER-REQUIRED"), "{stderr}");
    assert_eq!(generate_calls(&fake), 0);
}

/// An output pipeline as 0.1.7 left it: a commit pointer that holds a view and no version record,
/// which reads as output contract version 2.
fn commit_version_two_output(world: &World, pipeline: &str) {
    use runnel_core::commit::{
        CasResult, CommitControlPort, CommitPointer, ObjectRef, POINTER_SCHEMA_VERSION, StreamView,
        pointer_path, stream_key,
    };
    let output = format!("{pipeline}--memo_enrichment");
    let part = ObjectRef {
        path: format!("raw/{output}/memo_enrichment/part-0.parquet"),
        generation: 1,
        sha256: "3".repeat(64),
        bytes: 10,
        records: 1,
    };
    let pointer = CommitPointer {
        schema_version: POINTER_SCHEMA_VERSION,
        streams: [(
            stream_key(None, "memo_enrichment"),
            StreamView {
                identity: runnel_core::mapping::OutputIdentity {
                    schema: "1".repeat(64),
                    format: "2".repeat(64),
                },
                objects: vec![part],
                segments: Vec::new(),
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        )]
        .into(),
        ..CommitPointer::default()
    };
    let mut store = runnel_local::LocalObjectStore::new(world.destination()).unwrap();
    let written = CommitControlPort::compare_and_swap(
        &mut store,
        &pointer_path(&output),
        None,
        serde_json::to_vec(&pointer).unwrap(),
        Duration::from_secs(5),
    )
    .unwrap();
    assert!(matches!(written, CasResult::Written { .. }));
}

#[test]
fn an_output_on_version_two_refuses_the_run_before_the_first_model_call() {
    let world = World::new("output-version-two");
    world.publish_origin("origin-1", &survey_memos(2));
    let (fake, _) = responder::start(Script::default());
    let mut settings = Settings::new("surveys-v2", &fake.endpoint);
    settings.ops = Ops::TranscriptOnly;
    let pipeline = world.write_pipeline(&settings);
    // The stage's own pipeline is new (current); only its output is on version 2.
    commit_version_two_output(&world, "surveys-v2");
    let pointer = output_pointer(&world, "surveys-v2");
    let before = std::fs::read(&pointer).unwrap();

    let (code, result, stderr) = world.run(&pipeline, "v2-1");

    assert_ne!(code, Some(0), "{result} {stderr}");
    let rendered = format!("{result} {stderr}");
    assert!(
        rendered.contains("RNL-CONTRACT-MIGRATION-REQUIRED"),
        "{rendered}"
    );
    assert!(rendered.contains("runnel-ops migrate"), "{rendered}");
    // No model call was paid for, and no token count was asked for.
    assert_eq!(generate_calls(&fake), 0, "{rendered}");
    assert_eq!(fake.seen().len(), 0, "{rendered}");
    // Nothing was written: the output pointer is as it was, and no version was recorded for the
    // output or for the stage.
    assert_eq!(std::fs::read(&pointer).unwrap(), before);
    for pipeline in ["surveys-v2", "surveys-v2--memo_enrichment"] {
        let record = control_file(
            &world.destination(),
            &runnel_core::commit::output_contract_version_path(
                pipeline,
                runnel_core::output_contract::CONTRACT_VERSION,
            ),
        );
        assert!(!record.exists(), "a version was recorded for {pipeline}");
    }
}

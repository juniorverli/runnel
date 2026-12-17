//! The executor: dependency order, parallel operations, the cache, item errors and their status,
//! caps on one item, the metrics columns, and the structured kind and the metadata template.

mod common;

use std::sync::atomic::AtomicBool;

use common::fake::{
    self, AUDIO_BYTES, Fake, INPUT_TOKENS, MODEL_VERSION, OUTPUT_TOKENS, error, errors_of, items,
};
use runnel_enrich::{
    Clock, EnrichedRow, Executor, MemoryCache, ModelErrorKind, RetryReason, RunContext, RunOptions,
    RunOutcome, StopReason, VirtualClock,
};
use serde_json::{Value, json};

const ENRICHED_AT: &str = "2026-11-20T10:00:00Z";

fn run_with(
    block: &runnel_enrich::EnrichBlock,
    items: &[runnel_enrich::ExecItem],
    fake: &Fake,
    cache: &MemoryCache,
    clock: &VirtualClock,
) -> RunOutcome {
    let executor = Executor::new(
        block,
        "memo_enrichment",
        fake::plans(block),
        RunOptions::new("herbarium-memos-enriched", ENRICHED_AT),
    )
    .expect("a plan");
    let cancel = AtomicBool::new(false);
    let make = || fake.model();
    let ctx = RunContext {
        make_model: &make,
        cache,
        clock,
        spend: None,
        cancel: &cancel,
    };
    executor.run(items, &ctx, &mut |_| Ok(()))
}

fn run(block: &runnel_enrich::EnrichBlock, count: usize, fake: &Fake) -> RunOutcome {
    run_with(
        block,
        &items(count),
        fake,
        &MemoryCache::new(),
        &VirtualClock::new(),
    )
}

fn serial(block: runnel_enrich::EnrichBlock) -> runnel_enrich::EnrichBlock {
    let mut block = block;
    block.rate.max_concurrency = 1;
    block
}

fn row(outcome: &RunOutcome, index: usize) -> &EnrichedRow {
    &outcome.rows[index]
}

#[test]
fn operations_run_after_the_operation_they_read() {
    let fake = Fake::new();
    let mut block = fake::example_block();
    block.rate.max_concurrency = 4;
    let outcome = run(&block, 3, &fake);
    assert_eq!(outcome.stop, None);
    assert_eq!(outcome.rows.len(), 3);
    let calls = fake.calls();
    let text_of = |call: &common::fake::Call| match &call.request.parts[0] {
        runnel_enrich::ModelPart::Text(text) => text.clone(),
        runnel_enrich::ModelPart::Audio { uri, .. } => uri.clone(),
    };
    for index in 0..3 {
        let uri = format!("gs://example-bucket/audio/{index}.wav");
        // The transcription is the only call that carries this item's audio.
        let transcript = calls
            .iter()
            .position(|c| c.operation == "transcript" && text_of(c) == uri)
            .expect("transcribed");
        for dependent in ["summary", "sentiment", "visit_reason", "growth_topic"] {
            let position = calls
                .iter()
                .position(|c| c.operation == dependent && text_of(c).contains(&uri))
                .expect("the dependent ran");
            assert!(
                position > transcript,
                "{dependent} ran before the transcript"
            );
        }
        let summary = calls
            .iter()
            .position(|c| c.operation == "summary" && text_of(c).contains(&uri))
            .unwrap();
        let topic = calls
            .iter()
            .position(|c| c.operation == "growth_topic" && text_of(c).contains(&uri))
            .unwrap();
        assert!(topic > summary, "the topic ran before the summary it reads");
    }
    for call in fake.calls_of("growth_topic") {
        assert!(text_of(&call).starts_with("summary "), "{}", text_of(&call));
    }
    for call in fake.calls_of("summary") {
        assert!(
            text_of(&call).starts_with("transcript "),
            "{}",
            text_of(&call)
        );
    }
}

#[test]
fn independent_operations_run_in_parallel() {
    let fake = Fake::new();
    *fake.0.overlap.lock().unwrap() = vec!["summary".to_owned(), "sentiment".to_owned()];
    let mut block = fake::only_operations(&["transcript", "summary", "sentiment"]);
    block.rate.max_concurrency = 4;
    let outcome = run(&block, 1, &fake);
    assert_eq!(outcome.rows.len(), 1);
    assert_eq!(row(&outcome, 0).status(), "succeeded");
    assert!(
        fake.0
            .max_in_flight
            .load(std::sync::atomic::Ordering::SeqCst)
            >= 2,
        "the summary and the sentiment never ran at the same time"
    );
}

#[test]
fn a_cache_hit_makes_no_model_call_and_the_cache_is_written_before_the_row_returns() {
    let fake = Fake::new();
    let block = serial(fake::example_block());
    let cache = MemoryCache::new();
    let items = items(2);
    let executor = Executor::new(
        &block,
        "memo_enrichment",
        fake::plans(&block),
        RunOptions::new("herbarium-memos-enriched", ENRICHED_AT),
    )
    .unwrap();
    let operations = block.outputs[0].operations.len();
    let cancel = AtomicBool::new(false);
    let clock = VirtualClock::new();
    let make = || fake.model();
    let ctx = RunContext {
        make_model: &make,
        cache: &cache,
        clock: &clock,
        spend: None,
        cancel: &cancel,
    };
    let mut seen = Vec::new();
    let first = executor.run(&items, &ctx, &mut |checkpoint| {
        // The row of this item is built, and everything it holds is already in the cache.
        seen.push((checkpoint.items_done, cache.len()));
        Ok(())
    });
    assert_eq!(seen, [(1, operations), (2, operations * 2)]);
    assert_eq!(first.stats.provider_calls, (operations * 2) as u64);
    assert_eq!(first.stats.cache_hits, 0);
    let calls_before = fake.call_count();
    let second = executor.run(&items, &ctx, &mut |_| Ok(()));
    assert_eq!(fake.call_count(), calls_before, "a hit paid again");
    assert_eq!(second.stats.provider_calls, 0);
    assert_eq!(second.stats.cache_hits, (operations * 2) as u64);
    assert_eq!(second.rows, first.rows);
    // The operations add up to the run: each paid its own calls, then each hit its own cache entry.
    assert_eq!(first.operations.len(), operations);
    let paid = |outcome: &RunOutcome| {
        outcome
            .operations
            .values()
            .fold((0, 0, 0), |(calls, hits, tokens), op| {
                (
                    calls + op.provider_calls,
                    hits + op.cache_hits,
                    tokens + op.input_tokens + op.output_tokens,
                )
            })
    };
    let (calls, hits, tokens) = paid(&first);
    assert_eq!((calls, hits), (first.stats.provider_calls, 0));
    assert_eq!(tokens, first.stats.input_tokens + first.stats.output_tokens);
    assert_eq!(paid(&second), (0, second.stats.cache_hits, 0));
    assert!(second.operations.values().all(|op| op.cost_usd == 0.0));
}

#[test]
fn a_moved_audio_file_hits_the_cache_because_the_key_is_the_content() {
    let fake = Fake::new();
    let block = serial(fake::only_operations(&["transcript"]));
    let cache = MemoryCache::new();
    let clock = VirtualClock::new();
    run_with(&block, &items(1), &fake, &cache, &clock);
    let mut moved = items(1);
    moved[0].audio.as_mut().unwrap().uri = "gs://example-bucket/elsewhere/0.wav".to_owned();
    let outcome = run_with(&block, &moved, &fake, &cache, &clock);
    assert_eq!(fake.call_count(), 1);
    assert_eq!(outcome.stats.cache_hits, 1);
}

#[test]
fn a_changed_operation_digest_pays_again() {
    let fake = Fake::new();
    let block = serial(fake::only_operations(&["transcript"]));
    let cache = MemoryCache::new();
    let clock = VirtualClock::new();
    run_with(&block, &items(1), &fake, &cache, &clock);
    let mut plans = fake::plans(&block);
    plans[0].digest = "another-digest".to_owned();
    let executor = Executor::new(
        &block,
        "memo_enrichment",
        plans,
        RunOptions::new("c", ENRICHED_AT),
    )
    .unwrap();
    let cancel = AtomicBool::new(false);
    let make = || fake.model();
    let ctx = RunContext {
        make_model: &make,
        cache: &cache,
        clock: &clock,
        spend: None,
        cancel: &cancel,
    };
    executor.run(&items(1), &ctx, &mut |_| Ok(()));
    assert_eq!(fake.call_count(), 2);
}

#[test]
fn a_successful_row_holds_the_operation_columns_and_the_metrics() {
    let fake = Fake::new();
    let block = serial(fake::example_block());
    let outcome = run(&block, 1, &fake);
    let row = row(&outcome, 0);
    assert_eq!(row.key, "c0/r0");
    assert_eq!(row.status(), "succeeded");
    let columns = &row.columns;
    assert_eq!(columns["_runnel_enrich_errors_json"], "[]");
    assert_eq!(columns["_runnel_enrich_model"], "gemini-2.5-flash");
    assert_eq!(columns["_runnel_enrich_model_version"], MODEL_VERSION);
    assert_eq!(columns["_runnel_enrich_mode"], "online");
    assert_eq!(columns["_runnel_enrich_enriched_at"], ENRICHED_AT);
    let operations = block.outputs[0].operations.len() as u64;
    assert_eq!(
        columns["_runnel_enrich_input_tokens"],
        INPUT_TOKENS * operations
    );
    assert_eq!(
        columns["_runnel_enrich_output_tokens"],
        OUTPUT_TOKENS * operations
    );
    let cost = columns["_runnel_enrich_cost_usd"].as_f64().unwrap();
    assert!(cost > 0.0);
    assert!((outcome.stats.cost_usd - cost).abs() < 1e-12);
    assert!(columns["_runnel_enrich_digest"].as_str().unwrap().len() == 64);
    assert_eq!(
        columns["transcript"],
        "transcript transcript gs://example-bucket/audio/0.wav"
    );
    assert_eq!(columns["transcript_duration_seconds"], 0.5);
    assert_eq!(columns["sentiment"], "positive");
    assert_eq!(columns["visit_reason"], "catalogue_question");
    assert_eq!(columns["visit_reason_taxonomy_version"], "survey-reason@2");
    assert_eq!(columns["growth_topic"], "permit_card");
    assert_eq!(columns["growth_topic_taxonomy_version"], "growth-topic@3");
    // Every column of every operation is there.
    for plan in fake::plans(&block) {
        for column in runnel_enrich::operation_columns(&plan.operation) {
            assert!(columns.contains_key(&column.name), "{}", column.name);
        }
    }
    for column in runnel_enrich::row_columns() {
        assert!(columns.contains_key(*column), "{column}");
    }
}

#[test]
fn the_row_digest_is_the_output_digest() {
    let fake = Fake::new();
    let block = serial(fake::example_block());
    let plans = fake::plans(&block);
    let outcome = run(&block, 1, &fake);
    let digests: std::collections::BTreeMap<_, _> = plans
        .iter()
        .map(|p| (p.operation.name.clone(), p.digest.clone()))
        .collect();
    let expected = runnel_enrich::output_digest(&block, &block.outputs[0], &|_| None, &|_| None);
    // `output_digest` recomputes the operation digests without the prompt and taxonomy texts the
    // plans were built with, so compare against a digest of the plans' own.
    let own = {
        use sha2::{Digest, Sha256};
        let list: Vec<Value> = digests.iter().map(|(n, d)| json!([n, d])).collect();
        hex::encode(Sha256::digest(
            runnel_enrich::canonical_json(&Value::Array(list)).as_bytes(),
        ))
    };
    assert_eq!(row(&outcome, 0).columns["_runnel_enrich_digest"], own);
    assert_ne!(expected, own, "the fixture must exercise the prompt text");
}

#[test]
fn a_permanent_error_marks_the_row_partial_and_its_dependents_fail_with_it() {
    let fake = Fake::scripted(|request, _| {
        (request.operation == "summary").then(|| Err(error(ModelErrorKind::Permanent)))
    });
    let outcome = run(&serial(fake::example_block()), 1, &fake);
    let row = row(&outcome, 0);
    assert_eq!(row.status(), "partial");
    assert_eq!(
        errors_of(row),
        [
            ("summary".to_owned(), "permanent".to_owned(), false),
            (
                "growth_topic".to_owned(),
                "dependency_failed".to_owned(),
                false
            ),
        ]
    );
    assert_eq!(row.columns["summary"], Value::Null);
    assert_eq!(row.columns["growth_topic"], Value::Null);
    assert_eq!(row.columns["sentiment"], "positive");
    // The batch goes on: the failed operation was asked once, not retried.
    assert_eq!(fake.calls_of("summary").len(), 1);
}

#[test]
fn every_permanent_kind_is_recorded_with_its_code() {
    for (kind, code) in [
        (ModelErrorKind::Blocked, "blocked"),
        (ModelErrorKind::OutputTruncated, "output_truncated"),
        (ModelErrorKind::InvalidRequest, "invalid_request"),
    ] {
        let fake = Fake::scripted(move |request, _| {
            (request.operation == "sentiment").then(|| Err(error(kind)))
        });
        let outcome = run(
            &serial(fake::only_operations(&["transcript", "sentiment"])),
            1,
            &fake,
        );
        assert_eq!(row(&outcome, 0).status(), "partial", "{code}");
        assert_eq!(
            errors_of(row(&outcome, 0)),
            [("sentiment".to_owned(), code.to_owned(), false)]
        );
        assert_eq!(fake.calls_of("sentiment").len(), 1, "{code} was retried");
    }
}

#[test]
fn a_transcription_that_fails_fails_the_row_and_every_operation_after_it() {
    let fake = Fake::scripted(|request, _| {
        (request.operation == "transcript").then(|| Err(error(ModelErrorKind::Blocked)))
    });
    let outcome = run(
        &serial(fake::only_operations(&[
            "transcript",
            "summary",
            "sentiment",
        ])),
        1,
        &fake,
    );
    let row = row(&outcome, 0);
    assert_eq!(row.status(), "failed");
    assert_eq!(
        errors_of(row),
        [
            ("transcript".to_owned(), "blocked".to_owned(), false),
            (
                "sentiment".to_owned(),
                "dependency_failed".to_owned(),
                false
            ),
            ("summary".to_owned(), "dependency_failed".to_owned(), false),
        ]
    );
    assert_eq!(fake.call_count(), 1);
}

#[test]
fn a_retryable_error_is_retried_up_to_max_attempts_and_then_recorded_as_retryable() {
    let fake = Fake::scripted(|request, _| {
        (request.operation == "sentiment").then(|| Err(error(ModelErrorKind::Unavailable)))
    });
    let mut block = serial(fake::only_operations(&["transcript", "sentiment"]));
    block.rate.max_attempts = 3;
    let clock = VirtualClock::new();
    let outcome = run_with(&block, &items(1), &fake, &MemoryCache::new(), &clock);
    assert_eq!(fake.calls_of("sentiment").len(), 3);
    assert_eq!(outcome.stats.retries, 2);
    assert_eq!(
        outcome.stats.retry_reasons.get(RetryReason::Unavailable),
        2,
        "the retries are counted under the class of the error"
    );
    assert_eq!(outcome.stats.retry_reasons.get(RetryReason::RateLimited), 0);
    let row = row(&outcome, 0);
    assert_eq!(row.status(), "partial");
    assert_eq!(
        errors_of(row),
        [("sentiment".to_owned(), "unavailable".to_owned(), true)]
    );
    assert!(
        clock.now() > std::time::Duration::ZERO,
        "no backoff was waited"
    );
}

#[test]
fn a_retryable_error_that_clears_costs_a_retry_and_no_error() {
    let fake = Fake::scripted(|request, index| {
        (request.operation == "sentiment" && index < 3)
            .then(|| Err(error(ModelErrorKind::Transport)))
    });
    let outcome = run(
        &serial(fake::only_operations(&["transcript", "sentiment"])),
        1,
        &fake,
    );
    assert_eq!(row(&outcome, 0).status(), "succeeded");
    assert!(fake.calls_of("sentiment").len() >= 2);
}

#[test]
fn retry_after_is_waited() {
    let fake = Fake::scripted(|request, _| {
        static FIRST: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(true);
        (request.operation == "transcript"
            && FIRST.swap(false, std::sync::atomic::Ordering::SeqCst))
        .then(|| {
            let mut e = error(ModelErrorKind::Unavailable);
            e.retry_after = Some(std::time::Duration::from_secs(45));
            Err(e)
        })
    });
    let clock = VirtualClock::new();
    run_with(
        &serial(fake::only_operations(&["transcript"])),
        &items(1),
        &fake,
        &MemoryCache::new(),
        &clock,
    );
    assert!(clock.now() >= std::time::Duration::from_secs(45));
}

#[test]
fn a_recitation_block_is_retried_once() {
    let fake = Fake::scripted(|request, index| {
        (request.operation == "transcript" && index == 0)
            .then(|| Err(error(ModelErrorKind::Recitation)))
    });
    let outcome = run(&serial(fake::only_operations(&["transcript"])), 1, &fake);
    assert_eq!(row(&outcome, 0).status(), "succeeded");
    assert_eq!(fake.call_count(), 2);
    assert_eq!(outcome.stats.retry_reasons.get(RetryReason::Recitation), 1);
    assert_eq!(outcome.stats.retries, 1);

    let always = Fake::scripted(|_, _| Some(Err(error(ModelErrorKind::Recitation))));
    let outcome = run(&serial(fake::only_operations(&["transcript"])), 1, &always);
    assert_eq!(always.call_count(), 2);
    assert_eq!(
        errors_of(row(&outcome, 0)),
        [("transcript".to_owned(), "recitation".to_owned(), false)]
    );
    assert_eq!(row(&outcome, 0).status(), "failed");
}

#[test]
fn an_answer_that_does_not_fit_the_schema_is_asked_for_once_more() {
    let fake = Fake::scripted(|request, index| {
        (request.operation == "sentiment" && index % 2 == 1).then(|| {
            Ok(fake::response_for(
                request,
                json!({"sentiment": "bogus", "score": 0}),
            ))
        })
    });
    let outcome = run(
        &serial(fake::only_operations(&["transcript", "sentiment"])),
        1,
        &fake,
    );
    assert_eq!(row(&outcome, 0).status(), "succeeded");
    assert_eq!(
        outcome.stats.retry_reasons.get(RetryReason::InvalidOutput),
        1
    );

    let always = Fake::scripted(|request, _| {
        (request.operation == "sentiment").then(|| {
            Ok(fake::response_for(
                request,
                json!({"sentiment": "bogus", "score": 0}),
            ))
        })
    });
    let outcome = run(
        &serial(fake::only_operations(&["transcript", "sentiment"])),
        1,
        &always,
    );
    assert_eq!(always.calls_of("sentiment").len(), 2);
    assert_eq!(
        errors_of(row(&outcome, 0)),
        [("sentiment".to_owned(), "invalid_output".to_owned(), false)]
    );
    // A bad answer is not cached: it would be replayed forever.
    let cache = MemoryCache::new();
    let block = serial(fake::only_operations(&["transcript", "sentiment"]));
    run_with(&block, &items(1), &always, &cache, &VirtualClock::new());
    assert_eq!(cache.len(), 1);
}

#[test]
fn a_label_outside_the_taxonomy_is_invalid_output() {
    let fake = Fake::scripted(|request, _| {
        (request.operation == "visit_reason").then(|| {
            Ok(fake::response_for(
                request,
                json!({"label": "not_a_label", "confidence": 0.5, "rationale": "x"}),
            ))
        })
    });
    let outcome = run(
        &serial(fake::only_operations(&["transcript", "visit_reason"])),
        1,
        &fake,
    );
    assert_eq!(
        errors_of(row(&outcome, 0)),
        [(
            "visit_reason".to_owned(),
            "invalid_output".to_owned(),
            false
        )]
    );
}

#[test]
fn other_carries_its_suggestion() {
    let fake = Fake::scripted(|request, _| {
        (request.operation == "visit_reason").then(|| {
            Ok(fake::response_for(
                request,
                json!({"label": "other", "confidence": 0.4, "rationale": "x", "other_suggestion": "permit_card"}),
            ))
        })
    });
    let outcome = run(
        &serial(fake::only_operations(&["transcript", "visit_reason"])),
        1,
        &fake,
    );
    let columns = &row(&outcome, 0).columns;
    assert_eq!(columns["visit_reason"], "other");
    assert_eq!(columns["visit_reason_other_suggestion"], "permit_card");
}

#[test]
fn an_item_over_its_input_cap_is_skipped_too_large_without_a_generate_call() {
    let fake = Fake::new();
    *fake.0.count_total.lock().unwrap() = Some(INPUT_TOKENS);
    let mut block = serial(fake::example_block());
    block.budget.as_mut().unwrap().max_input_tokens_per_item = Some(INPUT_TOKENS - 1);
    let outcome = run(&block, 2, &fake);
    assert_eq!(fake.call_count(), 0);
    assert_eq!(outcome.rows.len(), 2);
    for row in &outcome.rows {
        assert_eq!(row.status(), "skipped_too_large");
        assert!(
            errors_of(row)
                .iter()
                .all(|(_, code, retryable)| code == "skipped_too_large" && !retryable)
        );
        assert_eq!(row.columns["_runnel_enrich_cost_usd"], 0.0);
    }
    assert_eq!(outcome.stats.items_skipped_too_large, 2);
    assert_eq!(outcome.stop, None);
}

#[test]
fn an_item_at_its_input_cap_runs() {
    let fake = Fake::new();
    let mut block = serial(fake::only_operations(&["transcript"]));
    block.budget.as_mut().unwrap().max_input_tokens_per_item = Some(INPUT_TOKENS);
    let outcome = run(&block, 1, &fake);
    assert_eq!(row(&outcome, 0).status(), "succeeded");
    assert_eq!(
        fake.0
            .token_counts
            .load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[test]
fn audio_over_max_bytes_is_skipped_too_large_before_any_call() {
    let fake = Fake::new();
    let mut block = serial(fake::example_block());
    block.audio.max_bytes = AUDIO_BYTES - 1;
    let outcome = run(&block, 1, &fake);
    assert_eq!(fake.call_count(), 0);
    assert_eq!(row(&outcome, 0).status(), "skipped_too_large");
}

#[test]
fn the_output_cap_limits_the_call() {
    let fake = Fake::new();
    let mut block = serial(fake::only_operations(&["transcript"]));
    block.budget.as_mut().unwrap().max_output_tokens_per_item = Some(321);
    run(&block, 1, &fake);
    assert_eq!(fake.calls()[0].request.max_output_tokens, 321);
}

#[test]
fn an_authentication_error_stops_the_run() {
    let fake = Fake::scripted(|_, _| Some(Err(error(ModelErrorKind::Auth))));
    let outcome = run(&serial(fake::only_operations(&["transcript"])), 3, &fake);
    assert_eq!(outcome.stop, Some(StopReason::Auth));
    assert!(outcome.rows.is_empty());
    assert_eq!(fake.call_count(), 1);
}

struct BrokenCache;

impl runnel_enrich::ResultCache for BrokenCache {
    fn get(
        &self,
        _: &runnel_enrich::CacheKey,
    ) -> Result<Option<runnel_enrich::CachedResult>, runnel_enrich::CacheError> {
        Ok(None)
    }

    fn put(
        &self,
        _: &runnel_enrich::CacheKey,
        _: &runnel_enrich::CachedResult,
    ) -> Result<(), runnel_enrich::CacheError> {
        Err(runnel_enrich::CacheError("the store is down".to_owned()))
    }
}

#[test]
fn a_cache_failure_stops_the_run_and_returns_no_row_for_the_result_it_could_not_keep() {
    let fake = Fake::new();
    let block = serial(fake::only_operations(&["transcript"]));
    let executor = Executor::new(
        &block,
        "memo_enrichment",
        fake::plans(&block),
        RunOptions::new("c", ENRICHED_AT),
    )
    .unwrap();
    let cancel = AtomicBool::new(false);
    let clock = VirtualClock::new();
    let make = || fake.model();
    let ctx = RunContext {
        make_model: &make,
        cache: &BrokenCache,
        clock: &clock,
        spend: None,
        cancel: &cancel,
    };
    let outcome = executor.run(&items(3), &ctx, &mut |_| Ok(()));
    assert_eq!(
        outcome.stop,
        Some(StopReason::Cache("the store is down".to_owned()))
    );
    assert!(outcome.rows.is_empty());
    assert_eq!(fake.call_count(), 1);
}

#[test]
fn a_custom_prompt_template_is_rendered_with_the_text_and_the_row() {
    let fake = Fake::new();
    run(
        &serial(fake::only_operations(&["transcript", "summary"])),
        1,
        &fake,
    );
    let summary = &fake.calls_of("summary")[0].request;
    assert!(
        summary
            .system_instruction
            .starts_with("Summarize this survey memo in three sentences.")
    );
    assert!(summary.system_instruction.contains("transcript transcript"));
}

/// The request every kind without its own test file sends: the whole instruction and the whole
/// response schema, as they reach the provider. A change of either changes what a pipeline pays
/// for again, so it must be a change somebody means.
#[test]
fn each_kind_sends_its_documented_instruction() {
    let fake = Fake::new();
    run(
        &serial(fake::only_operations(&[
            "transcript",
            "summary",
            "sentiment",
        ])),
        1,
        &fake,
    );
    let sent = |operation: &str| {
        let calls = fake.calls_of(operation);
        assert_eq!(calls.len(), 1, "{operation}");
        calls[0].request.clone()
    };

    let transcription = sent("transcript");
    assert_eq!(
        transcription.system_instruction,
        "Transcribe the audio exactly as spoken. Return the full text in `transcript`, the main \
         language as a BCP-47 tag in `language`, the length of the audio in seconds in \
         `duration_seconds`, and the segments with their start and end times in seconds. Do not \
         summarize, translate or add anything that was not said. Label each segment with its \
         speaker (`speaker_1`, `speaker_2`, and so on, in order of first appearance). The audio is \
         probably in en-US."
    );
    assert_eq!(
        transcription.response_schema,
        json!({
            "type": "OBJECT",
            "properties": {
                "transcript": {"type": "STRING"},
                "language": {"type": "STRING"},
                "duration_seconds": {"type": "NUMBER"},
                "segments": {
                    "type": "ARRAY",
                    "items": {
                        "type": "OBJECT",
                        "properties": {
                            "start": {"type": "NUMBER"},
                            "end": {"type": "NUMBER"},
                            "text": {"type": "STRING"},
                            "speaker": {"type": "STRING"}
                        },
                        "required": ["start", "end", "text"]
                    }
                }
            },
            "required": ["transcript", "language", "duration_seconds"]
        })
    );

    let summary = sent("summary");
    assert_eq!(
        summary.system_instruction,
        "Summarize this survey memo in three sentences. Name the visitor's request and how it \
         ended.\n\ntranscript transcript gs://example-bucket/audio/0.wav"
    );
    assert_eq!(
        summary.response_schema,
        json!({
            "type": "OBJECT",
            "properties": {"summary": {"type": "STRING"}},
            "required": ["summary"]
        })
    );

    let sentiment = sent("sentiment");
    assert_eq!(
        sentiment.system_instruction,
        "Judge the sentiment of the speaker in the input as positive, neutral, negative or mixed. \
         Give a score from -1 (most negative) to 1 (most positive)."
    );
    assert_eq!(
        sentiment.response_schema,
        json!({
            "type": "OBJECT",
            "properties": {
                "sentiment": {
                    "type": "STRING",
                    "enum": ["positive", "neutral", "negative", "mixed"]
                },
                "score": {"type": "NUMBER"}
            },
            "required": ["sentiment", "score"]
        })
    );
}

fn structured_block() -> runnel_enrich::EnrichBlock {
    fake::block_with(|c| {
        let ops = c
            .pointer_mut("/enrich/outputs/memo_enrichment/operations")
            .unwrap()
            .as_object_mut()
            .unwrap();
        ops.retain(|name, _| name == "transcript");
        ops.insert(
            "analysis".to_owned(),
            json!({
                "kind": "structured",
                "from": "transcript",
                "instructions": ["../prompts/a.md"],
                "metadata": "Visitor {{ visitor_name }}, call {{ survey_id }}.",
                "response_schema": {
                    "type": "object",
                    "properties": {
                        "curator_greeted": {"type": "boolean"},
                        "empathy_score": {"type": "integer"},
                        "resolution": {"type": ["string", "null"]},
                        "topics": {"type": "array", "items": {"type": "string"}}
                    },
                    "required": ["curator_greeted", "empathy_score"]
                },
                "version_field": "prompt_version"
            }),
        );
        c["output"]["stream_schemas"]["memo_enrichment"]["properties"] = json!({});
    })
}

#[test]
fn a_structured_operation_is_one_call_whose_answer_fills_its_columns() {
    let fake = Fake::scripted(|request, _| {
        (request.operation == "analysis").then(|| {
            Ok(fake::response_for(
                request,
                json!({"curator_greeted": true, "empathy_score": 4, "resolution": null, "topics": ["permit", "pay"]}),
            ))
        })
    });
    let block = serial(structured_block());
    let outcome = run(&block, 1, &fake);
    let row = row(&outcome, 0);
    assert_eq!(row.status(), "succeeded", "{:?}", errors_of(row));
    let c = &row.columns;
    assert_eq!(c["analysis_curator_greeted"], true);
    assert_eq!(c["analysis_empathy_score"], 4);
    assert_eq!(c["analysis_resolution"], Value::Null);
    assert_eq!(c["analysis_topics_json"], "[\"permit\",\"pay\"]");
    let version = c["analysis_prompt_version"].as_str().unwrap();
    let digest = fake::plans(&block)
        .into_iter()
        .find(|p| p.operation.name == "analysis")
        .unwrap()
        .digest;
    assert_eq!(version, &digest[..12]);
    // One call; the request carries the instructions, the transcript, the rendered metadata and
    // the schema in the provider's dialect.
    let calls = fake.calls_of("analysis");
    assert_eq!(calls.len(), 1);
    let request = &calls[0].request;
    assert_eq!(
        request.system_instruction,
        "Analyse the call.\n\nBe precise."
    );
    assert_eq!(request.parts.len(), 2);
    assert_eq!(
        request.parts[1],
        runnel_enrich::ModelPart::Text(
            "Context about this item:\nVisitor Visitor 0, call c0.".to_owned()
        )
    );
    assert_eq!(
        request.response_schema["properties"]["resolution"],
        json!({"type": "STRING", "nullable": true})
    );
    assert_eq!(
        request.response_schema["properties"]["curator_greeted"]["type"],
        "BOOLEAN"
    );
    assert_eq!(
        request.response_schema["required"],
        json!(["curator_greeted", "empathy_score"])
    );
}

#[test]
fn a_structured_answer_missing_a_required_field_is_invalid_output() {
    let fake = Fake::scripted(|request, _| {
        (request.operation == "analysis").then(|| {
            Ok(fake::response_for(
                request,
                json!({"curator_greeted": true}),
            ))
        })
    });
    let outcome = run(&serial(structured_block()), 1, &fake);
    assert_eq!(
        errors_of(row(&outcome, 0)),
        [("analysis".to_owned(), "invalid_output".to_owned(), false)]
    );
    assert_eq!(fake.calls_of("analysis").len(), 2);
}

#[test]
fn metadata_that_names_a_column_the_row_lacks_fails_the_operation_without_a_call() {
    let block = fake::block_with(|c| {
        c.pointer_mut("/enrich/outputs/memo_enrichment/operations")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .retain(|name, _| name == "transcript" || name == "summary");
        c["enrich"]["outputs"]["memo_enrichment"]["operations"]["summary"]["metadata"] =
            json!("Queue {{ queue }}");
    });
    let fake = Fake::new();
    let outcome = run(&serial(block), 1, &fake);
    assert_eq!(
        errors_of(row(&outcome, 0)),
        [("summary".to_owned(), "invalid_request".to_owned(), false)]
    );
    assert!(fake.calls_of("summary").is_empty());
}

#[test]
fn an_operation_that_reads_an_input_column_uses_its_text() {
    let block = fake::block_with(|c| {
        let ops = c
            .pointer_mut("/enrich/outputs/memo_enrichment/operations")
            .unwrap()
            .as_object_mut()
            .unwrap();
        ops.retain(|name, _| name == "sentiment");
        ops.get_mut("sentiment").unwrap()["from"] = json!("input.note");
    });
    let mut items = items(1);
    items[0]
        .columns
        .insert("note".to_owned(), json!("the visitor was upset"));
    let fake = Fake::new();
    let outcome = run_with(
        &serial(block),
        &items,
        &fake,
        &MemoryCache::new(),
        &VirtualClock::new(),
    );
    assert_eq!(row(&outcome, 0).status(), "succeeded");
    assert_eq!(
        fake.calls()[0].request.parts[0],
        runnel_enrich::ModelPart::Text("the visitor was upset".to_owned())
    );

    let outcome = run(
        &serial(fake::block_with(|c| {
            let ops = c
                .pointer_mut("/enrich/outputs/memo_enrichment/operations")
                .unwrap()
                .as_object_mut()
                .unwrap();
            ops.retain(|name, _| name == "sentiment");
            ops.get_mut("sentiment").unwrap()["from"] = json!("input.note");
        })),
        1,
        &Fake::new(),
    );
    assert_eq!(
        errors_of(row(&outcome, 0)),
        [("sentiment".to_owned(), "input_missing".to_owned(), false)]
    );
}

#[test]
fn billing_labels_name_the_pipeline_and_the_operation() {
    let fake = Fake::new();
    run(&serial(fake::only_operations(&["transcript"])), 1, &fake);
    let request = &fake.calls()[0].request;
    assert_eq!(request.pipeline, "herbarium-memos-enriched");
    assert_eq!(request.operation, "transcript");
    assert_eq!(request.seed, runnel_enrich::GENERATION_SEED);
}

#[test]
fn every_stop_has_a_closed_name_that_carries_no_text_of_the_failure() {
    let names: Vec<&str> = [
        StopReason::Cancelled,
        StopReason::CallsExhausted(3),
        StopReason::Ledger("canary text".to_owned()),
        StopReason::CircuitOpen,
        StopReason::Auth,
        StopReason::Cache("canary text".to_owned()),
        StopReason::Spend("canary text".to_owned()),
        StopReason::Checkpoint("canary text".to_owned()),
    ]
    .iter()
    .map(StopReason::name)
    .collect();
    assert_eq!(
        names,
        [
            "cancelled",
            "calls_exhausted",
            "ledger_unreachable",
            "circuit_open",
            "auth_failed",
            "cache_failed",
            "spend_failed",
            "checkpoint_failed",
        ]
    );
    assert!(names.iter().all(|name| !name.contains("canary")));
}

#[test]
fn the_retry_reasons_are_closed_and_each_has_its_own_count() {
    let mut counts = runnel_enrich::RetryReasons::default();
    for reason in RetryReason::ALL {
        counts.note(reason);
    }
    counts.note(RetryReason::Transport);
    let named: Vec<(&str, u64)> = RetryReason::ALL
        .iter()
        .map(|reason| (reason.name(), counts.get(*reason)))
        .collect();
    assert_eq!(
        named,
        [
            ("rate_limited", 1),
            ("unavailable", 1),
            ("transport", 2),
            ("invalid_output", 1),
            ("recitation", 1),
        ]
    );
    assert_eq!(RetryReason::of_kind(ModelErrorKind::Auth), None);
    assert_eq!(
        RetryReason::of_kind(ModelErrorKind::RateLimited),
        Some(RetryReason::RateLimited)
    );
}

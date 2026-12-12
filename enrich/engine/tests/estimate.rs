//! The estimate behind `runnel-enrich plan`: calls, cache hits and the dollar upper bound over a window,
//! with the executor's own cache keys, so that a run's results are hits here.

mod common;

use std::sync::atomic::AtomicBool;

use common::fake::{self, Fake, INPUT_TOKENS, items};
use runnel_enrich::{Executor, MemoryCache, RunContext, RunOptions, VirtualClock};

fn executor(block: &runnel_enrich::EnrichBlock) -> Executor {
    Executor::new(
        block,
        "memo_enrichment",
        fake::plans(block),
        RunOptions::new("herbarium-memos-enriched", "2026-11-20T10:00:00Z"),
    )
    .expect("a plan")
}

#[test]
fn a_cold_window_counts_a_call_per_operation_and_item_and_prices_the_most_they_may_return() {
    let block = fake::only_operations(&["transcript", "summary"]);
    let estimate = executor(&block)
        .estimate(&items(3), &MemoryCache::new(), None)
        .expect("an estimate");
    assert_eq!(estimate.items, 3);
    assert_eq!(estimate.calls(), 6);
    assert_eq!(estimate.cache_hits(), 0);
    assert_eq!(estimate.count_token_calls, 0);
    assert!(estimate.usd() > 0.0);
    let transcript = &estimate.operations[0];
    assert_eq!(transcript.operation, "transcript");
    assert_eq!(transcript.calls, 3);
    // A minute of audio is 32 tokens a second.
    assert_eq!(transcript.audio_tokens, 3 * 60 * 32);
}

#[test]
fn a_run_leaves_a_warm_cache_that_the_estimate_reads_as_no_calls() {
    let block = fake::only_operations(&["transcript", "summary"]);
    let exec = executor(&block);
    let fake = Fake::new();
    let cache = MemoryCache::new();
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
    let window = items(3);
    let outcome = exec.run(&window, &ctx, &mut |_| Ok(()));
    assert_eq!(outcome.stop, None);
    let estimate = exec.estimate(&window, &cache, None).expect("an estimate");
    assert_eq!(estimate.calls(), 0);
    assert_eq!(estimate.cache_hits(), 6);
    assert_eq!(estimate.usd(), 0.0);
}

#[test]
fn a_model_measures_the_input_with_count_tokens() {
    let block = fake::only_operations(&["transcript"]);
    let fake = Fake::new();
    let mut model = fake.model();
    let estimate = executor(&block)
        .estimate(&items(2), &MemoryCache::new(), Some(model.as_mut()))
        .expect("an estimate");
    assert_eq!(estimate.count_token_calls, 2);
    assert_eq!(estimate.input_tokens(), 2 * INPUT_TOKENS);
    assert_eq!(fake.call_count(), 0, "estimating pays for no generation");
}

#[test]
fn audio_over_the_byte_cap_is_skipped_not_counted() {
    let mut block = fake::only_operations(&["transcript"]);
    block.audio.max_bytes = 10;
    let estimate = executor(&block)
        .estimate(&items(2), &MemoryCache::new(), None)
        .expect("an estimate");
    assert_eq!(estimate.items_skipped_too_large, 2);
    assert_eq!(estimate.calls(), 0);
}

#[test]
fn the_text_an_operation_reads_is_the_cached_result_of_the_one_before_it() {
    let block = fake::only_operations(&["transcript", "summary"]);
    let exec = executor(&block);
    let window = items(2);
    // Nothing is cached: there is no text, and no call is made to get one.
    let cold = MemoryCache::new();
    assert_eq!(
        exec.cached_input_text(&window[0], "summary", &cold)
            .unwrap(),
        None
    );

    let fake = Fake::new();
    let cache = MemoryCache::new();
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
    assert_eq!(exec.run(&window, &ctx, &mut |_| Ok(())).stop, None);
    let calls = fake.call_count();
    let first = exec
        .cached_input_text(&window[0], "summary", &cache)
        .unwrap()
        .expect("the transcript of the first item");
    let second = exec
        .cached_input_text(&window[1], "summary", &cache)
        .unwrap()
        .expect("the transcript of the second item");
    assert_ne!(first, second, "each item has its own transcript");
    // The first operation reads audio, the table has no operation of this name.
    assert_eq!(
        exec.cached_input_text(&window[0], "transcript", &cache)
            .unwrap(),
        None
    );
    assert_eq!(
        exec.cached_input_text(&window[0], "nope", &cache).unwrap(),
        None
    );
    assert_eq!(
        fake.call_count(),
        calls,
        "reading the text pays for nothing"
    );
}

#[test]
fn a_run_cap_leaves_the_rows_past_the_cap_for_later_runs_in_the_estimate() {
    let block = {
        let mut block = fake::only_operations(&["transcript"]);
        block.limits = Some(runnel_enrich::LimitsConfig {
            max_calls_per_run: Some(2),
            ..runnel_enrich::LimitsConfig::default()
        });
        block
    };
    let estimate = executor(&block)
        .estimate(&items(5), &MemoryCache::new(), None)
        .expect("an estimate");
    assert_eq!(estimate.calls(), 5, "the calls the window would make");
    assert_eq!(
        estimate.over_run_cap, 3,
        "rows 2, 3 and 4 wait for later runs"
    );
}

#[test]
fn a_run_cap_does_not_count_the_rows_that_are_cached_or_have_no_call() {
    let block = {
        let mut block = fake::only_operations(&["transcript"]);
        block.limits = Some(runnel_enrich::LimitsConfig {
            max_calls_per_run: Some(2),
            ..runnel_enrich::LimitsConfig::default()
        });
        block
    };
    let exec = executor(&block);
    let cache = MemoryCache::new();
    let fake = Fake::new();
    let window = items(5);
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
    // Items 0 and 1 are paid for by an earlier run, with no cap.
    let mut uncapped = block.clone();
    uncapped.limits = None;
    executor(&uncapped).run(&window[..2], &ctx, &mut |_| Ok(()));
    let estimate = exec.estimate(&window, &cache, None).expect("an estimate");
    assert_eq!(estimate.calls(), 3);
    assert_eq!(
        estimate.over_run_cap, 1,
        "only item 4 waits: 2 and 3 fit the cap"
    );
}

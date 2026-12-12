//! The calls a batch job carries: the requests that the result cache cannot answer, with the keys
//! their answers belong under, found by the executor's own walk.

mod common;

use std::collections::BTreeSet;
use std::sync::atomic::AtomicBool;

use common::fake::{self, Fake, items};
use runnel_enrich::{
    CachedResult, Executor, MemoryCache, ModelRequest, ResultCache, RunContext, RunOptions,
    StopReason, VirtualClock, call_key,
};

const ENRICHED_AT: &str = "2026-11-20T10:00:00Z";

/// The example block with only `keep` operations and the given `budget` block.
fn capped(keep: &[&str], budget: serde_json::Value) -> runnel_enrich::EnrichBlock {
    fake::block_with(|c| {
        c["enrich"]["budget"] = budget;
        c.pointer_mut("/enrich/outputs/memo_enrichment/operations")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .retain(|name, _| keep.contains(&name.as_str()));
    })
}

fn executor(block: &runnel_enrich::EnrichBlock) -> Executor {
    executor_with(
        block,
        RunOptions::new("herbarium-memos-enriched", ENRICHED_AT),
    )
}

fn executor_with(block: &runnel_enrich::EnrichBlock, options: RunOptions) -> Executor {
    Executor::new(block, "memo_enrichment", fake::plans(block), options).expect("a plan")
}

/// Answers `call` in `cache` the way the fake model would.
fn answer(cache: &MemoryCache, call: &runnel_enrich::PendingCall) {
    let output = fake::fabricate(
        &call.request.response_schema,
        "",
        &call.request.operation,
        &fake::request_tag(&call.request),
    );
    let response = fake::response_for(&call.request, output);
    cache
        .put(&call.cache_key, &CachedResult::from_response(&response))
        .unwrap();
}

#[test]
fn an_empty_cache_leaves_the_calls_that_read_audio_and_waits_on_the_rest() {
    let block = fake::only_operations(&["transcript", "summary", "sentiment"]);
    let executor = executor(&block);
    let cache = MemoryCache::new();
    let pending = executor.pending_calls(&items(2), &cache).unwrap();
    // The summary and the sentiment read the transcript, which nothing has answered yet, so they
    // have no text to send.
    let operations: Vec<&str> = pending
        .iter()
        .map(|c| c.request.operation.as_str())
        .collect();
    assert_eq!(operations, ["transcript", "transcript"]);
}

#[test]
fn an_answered_call_unlocks_the_calls_that_read_it_and_leaves_the_pending_list() {
    let block = fake::only_operations(&["transcript", "summary"]);
    let executor = executor(&block);
    let cache = MemoryCache::new();
    let items = items(1);
    let first = executor.pending_calls(&items, &cache).unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].request.operation, "transcript");
    answer(&cache, &first[0]);
    let second = executor.pending_calls(&items, &cache).unwrap();
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].request.operation, "summary");
    answer(&cache, &second[0]);
    assert!(executor.pending_calls(&items, &cache).unwrap().is_empty());
}

#[test]
fn the_keys_are_the_ones_a_run_looks_up_so_a_run_over_a_full_cache_calls_nobody() {
    let block = fake::only_operations(&["transcript", "summary"]);
    let executor = executor(&block);
    let cache = MemoryCache::new();
    let items = items(3);
    loop {
        let pending = executor.pending_calls(&items, &cache).unwrap();
        if pending.is_empty() {
            break;
        }
        for call in &pending {
            answer(&cache, call);
        }
    }
    let model = Fake::new();
    let make = || model.model();
    let cancel = AtomicBool::new(false);
    let clock = VirtualClock::new();
    let ctx = RunContext {
        make_model: &make,
        cache: &cache,
        clock: &clock,
        spend: None,
        cancel: &cancel,
    };
    let outcome = executor.run(&items, &ctx, &mut |_| Ok(()));
    assert_eq!(model.call_count(), 0, "a model call was made");
    assert_eq!(outcome.stats.provider_calls, 0);
    assert_eq!(outcome.stats.cache_hits, 6);
    assert!(outcome.rows.iter().all(|row| row.status() == "succeeded"));
}

#[test]
fn an_item_over_the_audio_cap_has_no_call() {
    let mut block = fake::only_operations(&["transcript"]);
    block.audio.max_bytes = 10;
    let executor = executor(&block);
    let pending = executor
        .pending_calls(&items(2), &MemoryCache::new())
        .unwrap();
    assert!(pending.is_empty());
}

#[test]
fn an_item_over_the_input_token_cap_has_no_call() {
    let block = capped(
        &["transcript"],
        serde_json::json!({"max_input_tokens_per_item": 1}),
    );
    let executor = executor(&block);
    let pending = executor
        .pending_calls(&items(1), &MemoryCache::new())
        .unwrap();
    assert!(pending.is_empty());
}

#[test]
fn a_call_has_an_estimate_and_a_stable_key() {
    let block = fake::only_operations(&["transcript"]);
    let executor = executor(&block);
    let cache = MemoryCache::new();
    let a = executor.pending_calls(&items(2), &cache).unwrap();
    let b = executor.pending_calls(&items(2), &cache).unwrap();
    assert_eq!(a, b);
    assert!(a[0].estimated_usd > 0.0);
    assert!(a[0].estimated_tokens() > a[0].max_output_tokens);
    let keys: BTreeSet<String> = a.iter().map(|c| c.call_key()).collect();
    assert_eq!(keys.len(), 2, "two items, two keys");
    assert!(keys.iter().all(|key| key.len() == 32));
    assert_eq!(a[0].call_key(), call_key(&a[0].request));
}

#[test]
fn the_key_changes_with_any_part_of_the_request() {
    let block = fake::only_operations(&["transcript"]);
    let calls = executor(&block)
        .pending_calls(&items(1), &MemoryCache::new())
        .unwrap();
    let base: ModelRequest = calls[0].request.clone();
    let mut changed = base.clone();
    changed.system_instruction.push('!');
    assert_ne!(call_key(&base), call_key(&changed));
    let mut changed = base.clone();
    changed.max_output_tokens += 1;
    assert_ne!(call_key(&base), call_key(&changed));
    let mut changed = base.clone();
    changed.connection.push('x');
    assert_ne!(call_key(&base), call_key(&changed));
    assert_eq!(call_key(&base), call_key(&base.clone()));
}

#[test]
fn the_calls_are_checked_against_the_stage_total() {
    let block = capped(&["transcript"], serde_json::json!({"max_tokens": 100}));
    let executor = executor(&block);
    let calls = executor
        .pending_calls(&items(2), &MemoryCache::new())
        .unwrap();
    assert!(matches!(
        executor.check_budget(&calls, 0),
        Err(StopReason::TokenLimit(_))
    ));
    let roomy = capped(
        &["transcript"],
        serde_json::json!({"max_tokens": 100_000_000}),
    );
    let executor = self::executor(&roomy);
    let calls = executor
        .pending_calls(&items(2), &MemoryCache::new())
        .unwrap();
    assert_eq!(executor.check_budget(&calls, 0), Ok(()));
}

/// A global total in memory: `left` tokens remain, and `down` is a ledger that cannot be read.
#[derive(Debug)]
struct Total {
    left: u64,
    down: bool,
}

impl runnel_enrich::GlobalTokens for Total {
    fn reserve(&self, _: u64) -> Result<(), runnel_enrich::GlobalError> {
        unreachable!("a batch job reserves nothing")
    }

    fn settle(&self, _: u64, _: u64) -> Result<(), String> {
        unreachable!("a batch job settles nothing")
    }

    fn check(&self, tokens: u64) -> Result<(), runnel_enrich::GlobalError> {
        if self.down {
            return Err(runnel_enrich::GlobalError::Unreachable("down".to_owned()));
        }
        if tokens > self.left {
            return Err(runnel_enrich::GlobalError::Over(
                runnel_enrich::LimitReached {
                    level: runnel_enrich::Level::Global,
                    key: "RUNNEL_TOKEN_LIMIT".to_owned(),
                    pointer: String::new(),
                    used: 0,
                    limit: self.left,
                    needed: tokens,
                    period: None,
                    ledger: "/ledger".to_owned(),
                },
            ));
        }
        Ok(())
    }

    fn record(&self, _: u64) -> Result<(), String> {
        Ok(())
    }
}

#[test]
fn a_submission_is_checked_against_the_installation_total_after_the_stage_total() {
    let block = capped(
        &["transcript"],
        serde_json::json!({"max_tokens": 100_000_000}),
    );
    let submit = |total: Total| {
        let mut options = RunOptions::new("herbarium-memos-enriched", ENRICHED_AT);
        options.global = Some(std::sync::Arc::new(total));
        let executor = executor_with(&block, options);
        let calls = executor
            .pending_calls(&items(1), &MemoryCache::new())
            .unwrap();
        executor.check_budget(&calls, 0)
    };
    assert_eq!(
        submit(Total {
            left: u64::MAX,
            down: false
        }),
        Ok(())
    );
    let Err(StopReason::TokenLimit(reached)) = submit(Total {
        left: 10,
        down: false,
    }) else {
        panic!("the installation total refuses the job");
    };
    assert_eq!(reached.level, runnel_enrich::Level::Global);
    assert_eq!(reached.key, "RUNNEL_TOKEN_LIMIT");
    assert!(matches!(
        submit(Total {
            left: u64::MAX,
            down: true
        }),
        Err(StopReason::Ledger(_))
    ));
}

#[test]
fn what_jobs_in_flight_may_cost_counts_against_the_period() {
    let block = capped(&["transcript"], serde_json::json!({"max_tokens": 100_000}));
    let executor = executor(&block);
    let calls = executor
        .pending_calls(&items(1), &MemoryCache::new())
        .unwrap();
    assert_eq!(executor.check_budget(&calls, 0), Ok(()));
    let Err(StopReason::TokenLimit(reached)) = executor.check_budget(&calls, 100_000) else {
        panic!("a period with nothing left takes no call");
    };
    assert_eq!(reached.used, 100_000);
}

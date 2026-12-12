use super::*;

const PRICING: Pricing = Pricing {
    input_text: 0.30,
    input_audio: 1.0,
    output: 2.50,
};

#[test]
fn cost_prices_text_audio_and_billed_output_apart() {
    let usage = Usage {
        input_tokens: 1000,
        input_audio_tokens: 800,
        output_tokens: 100,
        thoughts_tokens: 20,
    };
    assert!((usage.cost_usd(&PRICING).unwrap() - 0.00116).abs() < 1e-12);
}

#[test]
fn audio_only_input_costs_the_audio_price_alone() {
    let usage = Usage {
        input_tokens: 32,
        input_audio_tokens: 32,
        ..Usage::default()
    };
    assert!((usage.cost_usd(&PRICING).unwrap() - 32.0 / 1_000_000.0).abs() < 1e-15);
}

#[test]
fn inconsistent_counts_have_no_cost() {
    let audio_over_total = Usage {
        input_tokens: 1,
        input_audio_tokens: 2,
        ..Usage::default()
    };
    let overflow = Usage {
        output_tokens: u64::MAX,
        thoughts_tokens: 1,
        ..Usage::default()
    };
    assert_eq!(audio_over_total.cost_usd(&PRICING), None);
    assert_eq!(overflow.cost_usd(&PRICING), None);
}

#[test]
fn only_rate_limit_unavailable_and_transport_retry() {
    for (kind, retryable) in [
        (ModelErrorKind::RateLimited, true),
        (ModelErrorKind::Unavailable, true),
        (ModelErrorKind::Transport, true),
        (ModelErrorKind::Auth, false),
        (ModelErrorKind::Permanent, false),
        (ModelErrorKind::Blocked, false),
        (ModelErrorKind::Recitation, false),
        (ModelErrorKind::OutputTruncated, false),
        (ModelErrorKind::InvalidOutput, false),
        (ModelErrorKind::InvalidRequest, false),
    ] {
        assert_eq!(ModelError::new(kind).retryable(), retryable, "{kind:?}");
    }
}

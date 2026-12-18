use super::*;
use serde_json::json;

const PRICES: Pricing = Pricing {
    input_text: 0.3,
    input_audio: 1.0,
    output: 2.5,
};

fn cost(mode: Mode, pricing: Option<Pricing>, overridden: bool) -> OperationCost {
    OperationCost {
        model: "model-a".to_owned(),
        overridden,
        mode,
        pricing,
        stage: "surveys".to_owned(),
    }
}

#[test]
fn an_online_block_prices_the_online_rate_and_declares_no_batch_rate() {
    let cost = cost(Mode::Online, Some(PRICES), false);
    assert_eq!(
        cost.to_json(),
        json!({
            "model": "model-a",
            "model_overridden": false,
            "mode": "online",
            "online": {
                "input_text_per_million": 0.3,
                "input_audio_per_million": 1.0,
                "output_per_million": 2.5,
            },
            "batch": null,
            "price_source": "enrich.surveys.model.pricing",
        })
    );
    assert_eq!(
        cost.line(),
        "model-a, online USD 0.3 text in, 1 audio in, 2.5 out per million tokens; batch no price declared"
    );
}

#[test]
fn a_batch_block_prices_the_batch_rate_and_keeps_the_online_rate_apart() {
    let cost = cost(Mode::Batch, Some(PRICES), false);
    let json = cost.to_json();
    assert_eq!(json["online"], serde_json::Value::Null);
    assert_eq!(json["batch"]["output_per_million"], 2.5);
    assert_eq!(
        cost.line(),
        "model-a, batch USD 0.3 text in, 1 audio in, 2.5 out per million tokens; online no price declared"
    );
}

#[test]
fn a_block_without_a_price_list_says_unknown_and_invents_nothing() {
    let cost = cost(Mode::Online, None, false);
    let json = cost.to_json();
    assert_eq!(json["online"], serde_json::Value::Null);
    assert_eq!(json["batch"], serde_json::Value::Null);
    assert_eq!(json["price_source"], serde_json::Value::Null);
    assert_eq!(
        cost.line(),
        "model-a, online price unknown; batch no price declared"
    );
}

#[test]
fn an_operation_with_its_own_model_is_marked() {
    let cost = cost(Mode::Online, Some(PRICES), true);
    assert_eq!(cost.to_json()["model_overridden"], true);
    assert!(
        cost.line()
            .ends_with("; the operation's own model, priced by the stage's list")
    );
}

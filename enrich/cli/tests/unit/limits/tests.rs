use std::path::PathBuf;

use serde_json::json;

use super::*;
use crate::ledger::{GlobalConfig, Location};
use crate::validate::{ValidateArgs, check};

fn example() -> crate::validate::Valid {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../examples/herbarium-memos/pipelines/herbarium-memos-enriched.yaml");
    check(&ValidateArgs {
        pipeline: Some(path),
        ..ValidateArgs::default()
    })
    .expect("the example is valid")
}

fn global() -> GlobalConfig {
    GlobalConfig {
        limit: 200_000_000,
        period: Some(Period::Month),
        location: Location::Gcs {
            bucket: "shared".to_owned(),
            prefix: "ledgers".to_owned(),
        },
    }
}

#[test]
fn without_usage_the_view_is_the_limits_only() {
    let valid = example();
    let view = View {
        block: &valid.block,
        key: "enrich.surveys.budget.max_tokens".to_owned(),
        stage_usage: None,
        global: None,
        global_usage: None,
    };
    assert_eq!(
        view.to_json(),
        json!({
            "call": {"max_input_tokens_per_item": null, "max_output_tokens_per_item": 8192},
            "pipeline": {
                "key": "enrich.surveys.budget.max_tokens",
                "max_tokens": 50000000,
                "period": "day",
                "used": null,
                "remaining": null,
            },
            "global": null,
        })
    );
    assert_eq!(
        view.lines(),
        [
            "Per call: input not limited, output at most 8,192 tokens a call.",
            "Stage (enrich.surveys.budget.max_tokens): 50,000,000 tokens, period day.",
            "Installation: no total set (RUNNEL_TOKEN_LIMIT is not set).",
        ]
    );
}

#[test]
fn with_usage_each_total_shows_what_is_used_and_what_remains() {
    let valid = example();
    let config = global();
    let usage = Usage {
        config: config.clone(),
        used: 4_980_000,
    };
    let view = View {
        block: &valid.block,
        key: "enrich.surveys.budget.max_tokens".to_owned(),
        stage_usage: Some(StageUsage {
            tokens: 1_250_000,
            usd: 0.5,
        }),
        global: Some(&config),
        global_usage: Some(&usage),
    };
    assert_eq!(
        view.to_json(),
        json!({
            "call": {"max_input_tokens_per_item": null, "max_output_tokens_per_item": 8192},
            "pipeline": {
                "key": "enrich.surveys.budget.max_tokens",
                "max_tokens": 50000000,
                "period": "day",
                "used": 1250000,
                "remaining": 48750000,
                "used_usd": 0.5,
            },
            "global": {
                "key": "RUNNEL_TOKEN_LIMIT",
                "limit": 200000000,
                "period": "month",
                "ledger": "gs://shared/ledgers",
                "used": 4980000,
                "remaining": 195020000,
            },
        })
    );
    assert_eq!(
        view.lines(),
        [
            "Per call: input not limited, output at most 8,192 tokens a call.",
            "Stage (enrich.surveys.budget.max_tokens): 50,000,000 tokens, period day; used 1,250,000, remaining 48,750,000 (about USD 0.50 used).",
            "Installation (RUNNEL_TOKEN_LIMIT): 200,000,000 tokens, period month, ledger gs://shared/ledgers; used 4,980,000, remaining 195,020,000.",
        ]
    );
}

#[test]
fn thousands_groups_digits_in_threes() {
    for (number, text) in [
        (0, "0"),
        (999, "999"),
        (1_000, "1,000"),
        (12_345_678, "12,345,678"),
    ] {
        assert_eq!(thousands(number), text);
    }
}

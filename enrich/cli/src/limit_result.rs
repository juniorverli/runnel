//! The result of a run that stopped at a token total: the `limit` object, the log event and the
//! printed result. Nothing was published, and it is not a failure (exit code 0).

use runnel_runtime::log;
use runnel_runtime::result::Console;
use serde_json::{Value, json};

use crate::enrich::{LimitStop, Totals, limit_message};
use crate::run::add_totals;

/// The status of a run that stopped at a token total.
pub const LIMIT_REACHED: &str = "limit_reached";

/// The `limit` object of a run that stopped at a token total, as the result and `status` carry it.
pub fn limit_value(found: &LimitStop) -> Value {
    let reached = &found.reached;
    let mut value = json!({
        "level": reached.level.name(),
        "key": reached.key,
        "used": reached.used,
        "limit": reached.limit,
        "remaining": reached.remaining(),
        "needed": reached.needed,
        "period": reached.period.map(runnel_enrich::Period::name),
        "reached": true,
        "items_done": found.done,
        "items_remaining": found.remaining,
    });
    if !reached.ledger.is_empty() {
        value["ledger"] = json!(reached.ledger);
    }
    value
}

pub(crate) fn emit_limit_event(pipeline: &str, run_id: &str, found: &LimitStop) {
    log::emit(&json!({
        "severity": "WARNING",
        "event": "enrich.limit_reached",
        "pipeline_id": pipeline,
        "run_id": run_id,
        "limit": limit_value(found),
    }));
}

/// The result of a run that stopped at a token total: nothing published, exit code 0.
pub(crate) fn print_limit(
    console: &mut dyn Console,
    json: bool,
    run_id: &str,
    idempotency_key: Option<&str>,
    found: &LimitStop,
    totals: &Totals,
) {
    if json {
        let mut value = json!({
            "run_id": run_id,
            "status": LIMIT_REACHED,
            "reused": false,
            "published": false,
            "outputs": [],
            "limit": limit_value(found),
        });
        if let Some(key) = idempotency_key {
            value["idempotency_key"] = json!(key);
        }
        add_totals(&mut value, totals, &[]);
        console.out(&value.to_string());
    } else {
        console.out(&format!(
            "Limit reached ({}): {}",
            found.reached.level.name(),
            limit_message(
                &found.reached,
                Some((found.done, found.remaining)),
                chrono::Utc::now().date_naive()
            )
        ));
    }
}

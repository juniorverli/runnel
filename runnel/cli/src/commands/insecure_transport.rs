//! What plain HTTP means, said every time it is in use. A connection that lists hosts in
//! `insecure_http_hosts` gets this warning from `runnel validate` and, on stderr, from `read`,
//! `check`, `discover`, `dry-run` and the protocol commands. A run emits one
//! `runnel_insecure_transport` event (forwarded by `serve`) and sets `insecure_transport: true`
//! in its result.
//!
//! Nothing here carries a URL path, a query or a secret: only the host entries the operator wrote.
use serde_json::{Value, json};

/// The one sentence the event and the JSON report carry.
pub(crate) const WARNING: &str = "Plain HTTP is enabled for the listed hosts: credentials and data travel unencrypted, the identity of the server is not verified, and anyone on the network path can read or change them. Use it for a proof of concept, a test or a private network; production should use HTTPS.";

/// The warning block of `runnel validate`, one line per entry. `hosts` is not empty.
pub(crate) fn warning_lines(hosts: &[String]) -> Vec<String> {
    let mut lines = vec![
        "Warning: plain HTTP is enabled (insecure_http_hosts). It is for a proof of concept, a test or a private network. Production should use HTTPS.".to_owned(),
    ];
    lines.extend(hosts.iter().map(|host| format!("  Insecure host: {host}")));
    lines.extend(
        [
            "  Credentials and data sent to these hosts, including the credentials of the authenticator, travel unencrypted.",
            "  The identity of the server is not verified: whatever answers at the address is trusted.",
            "  Anyone on the network path can read or change the requests and the responses.",
            "  Every other host still requires HTTPS, and redirects are never followed.",
        ]
        .map(str::to_owned),
    );
    lines
}

/// Prints the warning block to stderr when the loaded plan lists hosts, so a command that sends
/// requests says so every time without touching its stdout or its JSON output.
pub(crate) fn warn_on_stderr(hosts: &runnel_core::InsecureHttpHosts) {
    if hosts.is_empty() {
        return;
    }
    for line in warning_lines(&hosts.entries()) {
        eprintln!("{line}");
    }
}

/// The `insecure_transport` block of `runnel validate --json`.
pub(crate) fn report(hosts: &[String]) -> Value {
    json!({"insecure_http_hosts": hosts, "warning": WARNING})
}

/// The event a run emits once, before its first lifecycle event. WARNING severity, so it shows at
/// the default level and at `warn`.
pub(crate) fn run_event(run_id: &str, connection_id: &str, hosts: &[String]) -> Value {
    json!({
        "severity": "WARNING",
        "message": "runnel_insecure_transport",
        "run_id": run_id,
        "connection_id": connection_id,
        "insecure_http_hosts": hosts,
        "insecure_transport_warning": WARNING,
    })
}

/// Marks a run result that was produced with plain HTTP enabled.
pub(crate) fn mark_result(result: &mut Value, insecure: bool) {
    if insecure {
        result["insecure_transport"] = json!(true);
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/insecure_transport/tests.rs"]
mod tests;

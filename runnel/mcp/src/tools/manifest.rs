//! The tools that print a manifest and report on standard error: `manifest_import` and
//! `manifest_create`.
use super::*;

pub(super) fn manifest_import(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["manifest", "import", "--report-json"]);
    arguments.flag("from", "--from", &mut argv);
    arguments.flag("id", "--id", &mut argv);
    argv.push(admitted.path("input").into());
    Ok(manifest_with_report(runnel(server, id, admitted, argv)?))
}

pub(super) fn manifest_create(
    server: &Server,
    arguments: &Arguments<'_>,
    id: &Value,
    admitted: &Admitted,
) -> Result<Reply, Stop> {
    let mut argv = words(&["manifest", "create", "--report-json"]);
    for name in [
        "id",
        "base_url",
        "stream",
        "records_path",
        "primary_key",
        "auth",
        "auth_header",
        "auth_param",
        "documentation",
    ] {
        arguments.flag(name, &format!("--{}", name.replace('_', "-")), &mut argv);
    }
    Ok(manifest_with_report(runnel(server, id, admitted, argv)?))
}

/// The reply of a command that prints a manifest and, with `--report-json`, one JSON object on
/// standard error: the manifest text, and that object as `report`. Any other structured event of
/// standard error, such as a telemetry warning, stays under `events`.
pub(super) fn manifest_with_report(captured: Captured) -> Reply {
    let mut reply = report(captured, Shape::Text("manifest"));
    if let Some(body) = reply.body.as_object_mut()
        && let Some(Value::Array(mut events)) = body.remove("events")
    {
        if let Some(at) = events.iter().position(is_command_report) {
            body.insert("report".to_owned(), events.remove(at));
        }
        if !events.is_empty() {
            body.insert("events".to_owned(), Value::Array(events));
        }
    }
    reply
}

/// The report of a manifest command by its contract: an object with a `status` of `ok` or `error`
/// that no log event carries (a log event has a `severity`).
fn is_command_report(event: &Value) -> bool {
    event.get("severity").is_none()
        && event.get("level").is_none()
        && matches!(
            event.get("status").and_then(Value::as_str),
            Some("ok" | "error")
        )
}

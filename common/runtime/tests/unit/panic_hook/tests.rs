use super::*;
use serde_json::Value;
use std::sync::Arc;

/// The hook is process-wide: the tests that replace it run one at a time.
static HOOK: Mutex<()> = Mutex::new(());

/// The stderr text one panic produces through the hook, with the panic's own result.
fn line_for(panic: impl FnOnce() + std::panic::UnwindSafe) -> String {
    let _serial = HOOK.lock().unwrap_or_else(PoisonError::into_inner);
    line_for_locked(panic)
}

/// Like `line_for`, for a caller that already holds `HOOK`.
fn line_for_locked(panic: impl FnOnce() + std::panic::UnwindSafe) -> String {
    let captured = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let mut bytes = sink.lock().unwrap_or_else(PoisonError::into_inner);
        write_panic_line(info, &mut *bytes).unwrap();
    }));
    let result = std::panic::catch_unwind(panic);
    std::panic::set_hook(previous);
    assert!(result.is_err());
    String::from_utf8(captured.lock().unwrap().clone()).unwrap()
}

/// The events a test's own panics wrote. Another test may panic while the hook is replaced, so
/// only the events whose location is this file are read.
fn own_events(text: &str) -> Vec<Value> {
    text.lines()
        .map(|line| serde_json::from_str::<Value>(line).expect("one JSON object per line"))
        .filter(|event| {
            event["location"]
                .as_str()
                .is_some_and(|location| location.contains(concat!(file!(), ":")))
        })
        .collect()
}

fn reset_context() {
    *CONTEXT.lock().unwrap_or_else(PoisonError::into_inner) = Context::default();
}

#[test]
fn a_literal_panic_writes_one_line_with_its_text_and_location() {
    let text = line_for(|| panic!("panic-hook literal text"));
    let events = own_events(&text);
    assert_eq!(events.len(), 1, "{text}");
    let event = &events[0];
    assert_eq!(event["message"], "runnel_panic");
    assert_eq!(event["severity"], "ERROR");
    assert_eq!(event["panic_payload"], "static");
    assert_eq!(event["panic_message"], "panic-hook literal text");
    assert!(!text.contains("panicked at"), "{text}");
}

#[test]
fn a_formatted_panic_names_its_location_and_withholds_its_text() {
    let secret = "canary-formatted-7f3a";
    let text = line_for(move || panic!("formatted {secret}"));
    let events = own_events(&text);
    assert_eq!(events.len(), 1, "{text}");
    assert_eq!(events[0]["panic_payload"], "formatted");
    assert!(events[0]["panic_message"].is_null(), "{text}");
    assert!(!text.contains(secret), "{text}");
}

#[test]
fn a_non_text_payload_is_named_by_kind_only() {
    let text = line_for(|| std::panic::panic_any(42_u32));
    let events = own_events(&text);
    assert_eq!(events.len(), 1, "{text}");
    assert_eq!(events[0]["panic_payload"], "other");
    assert!(events[0]["panic_message"].is_null());
}

#[test]
fn a_long_literal_is_cut_to_the_limit_on_a_character_boundary() {
    // One ASCII byte, then 300 two-byte characters: 601 bytes. The limit falls inside a character.
    let long: &'static str = Box::leak(format!("a{}", "é".repeat(300)).into_boxed_str());
    let text = line_for(move || std::panic::panic_any(long));
    let events = own_events(&text);
    assert_eq!(events.len(), 1, "{text}");
    let message = events[0]["panic_message"].as_str().unwrap();
    assert_eq!(message.len(), 511);
    assert!(long.starts_with(message));
    assert!(message.len() <= PANIC_MESSAGE_LIMIT);
}

#[test]
fn the_event_names_the_connection_and_run_once_they_are_known() {
    let _serial = HOOK.lock().unwrap_or_else(PoisonError::into_inner);
    reset_context();
    set_connection("orders-prod");
    set_run("run-7");
    let text = line_for_locked(|| panic!("context literal"));
    reset_context();
    let events = own_events(&text);
    assert_eq!(events.len(), 1, "{text}");
    assert_eq!(events[0]["connection_id"], "orders-prod");
    assert_eq!(events[0]["run_id"], "run-7");
}

#[test]
fn a_panic_outside_a_run_carries_no_connection_or_run() {
    let _serial = HOOK.lock().unwrap_or_else(PoisonError::into_inner);
    reset_context();
    let text = line_for_locked(|| panic!("no context literal"));
    let events = own_events(&text);
    assert_eq!(events.len(), 1, "{text}");
    assert!(events[0]["connection_id"].is_null());
    assert!(events[0]["run_id"].is_null());
}

/// Set in a child process, which runs only this test, so the panic happens in a process of its own.
const CHILD_MARKER: &str = "RUNNEL_PANIC_HOOK_CHILD";

#[test]
fn a_panic_in_a_child_process_writes_one_line_and_exits_101() {
    if std::env::var_os(CHILD_MARKER).is_some() {
        install();
        panic!("child process literal panic");
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "panic_hook::tests::a_panic_in_a_child_process_writes_one_line_and_exits_101",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_MARKER, "1")
        .output()
        .unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    let events: Vec<Value> = stderr
        .lines()
        .filter(|line| line.contains("runnel_panic"))
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(events.len(), 1, "{stderr}");
    assert_eq!(events[0]["panic_message"], "child process literal panic");
    assert_eq!(output.status.code(), Some(101), "{stderr}");
}

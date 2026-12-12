use super::*;
use opentelemetry::trace::TraceContextExt;

const CHILD_TRACEPARENT: &str = "RUNNEL_TRACEPARENT";
const CHILD_TRACESTATE: &str = "RUNNEL_TRACESTATE";

/// Request headers, repeated names kept as they are sent.
fn header_map(pairs: &[(&str, &str)]) -> hyper::header::HeaderMap {
    let mut headers = hyper::header::HeaderMap::new();
    for (name, value) in pairs {
        headers.append(
            hyper::header::HeaderName::from_bytes(name.as_bytes()).unwrap(),
            value.parse().unwrap(),
        );
    }
    headers
}

const PARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

#[test]
fn valid_w3c_context_preserves_ids_flags_and_tracestate() {
    let context = remote_context(Some(PARENT), Some("vendor=value"));
    let span = context.span();
    let sc = span.span_context();
    assert_eq!(
        sc.trace_id().to_string(),
        "4bf92f3577b34da6a3ce929d0e0e4736"
    );
    assert_eq!(sc.span_id().to_string(), "00f067aa0ba902b7");
    assert!(sc.is_remote());
    assert!(sc.is_sampled());
    assert_eq!(sc.trace_state().header(), "vendor=value");
}

#[test]
fn missing_malformed_zero_and_non_version_00_context_is_ignored() {
    for parent in [
        None,
        Some(""),
        Some("malformed"),
        Some("00-00000000000000000000000000000000-00f067aa0ba902b7-01"),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01"),
        Some("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        Some("00-4BF92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-gg"),
        Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra"),
        Some(" 00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    ] {
        assert!(
            !remote_context(parent, Some("vendor=value"))
                .span()
                .span_context()
                .is_valid()
        );
    }
}

#[test]
fn invalid_tracestate_does_not_discard_a_valid_parent() {
    let context = remote_context(Some(PARENT), Some("not a valid state"));
    assert!(context.span().span_context().is_valid());
    assert!(
        context
            .span()
            .span_context()
            .trace_state()
            .header()
            .is_empty()
    );
}

#[test]
fn headers_win_over_pubsub_attributes_even_when_malformed() {
    let body = serde_json::json!({"message":{"attributes":{"traceparent":PARENT,"tracestate":"vendor=attribute"}}}).to_string();
    let valid = request_context(&hyper::header::HeaderMap::new(), Some(body.as_bytes()));
    assert!(valid.span().span_context().is_valid());
    assert_eq!(
        valid.span().span_context().trace_state().header(),
        "vendor=attribute"
    );
    let headers = header_map(&[("TraceParent", PARENT), ("TraceState", "vendor=header")]);
    assert_eq!(
        request_context(&headers, Some(body.as_bytes()))
            .span()
            .span_context()
            .trace_state()
            .header(),
        "vendor=header"
    );
    let malformed = header_map(&[("traceparent", "bad")]);
    assert!(
        !request_context(&malformed, Some(body.as_bytes()))
            .span()
            .span_context()
            .is_valid()
    );
    assert!(
        !request_context(&hyper::header::HeaderMap::new(), None)
            .span()
            .span_context()
            .is_valid()
    );
    assert!(
        !request_context(&hyper::header::HeaderMap::new(), Some(b"not json"))
            .span()
            .span_context()
            .is_valid()
    );
}

#[test]
fn child_context_is_scoped_to_the_command_and_cleared_when_missing() {
    let _guard = remote_context(Some(PARENT), Some("vendor=value")).attach();
    let mut command = std::process::Command::new("runnel");
    configure_child(&mut command);
    let variables: std::collections::BTreeMap<_, _> = command
        .get_envs()
        .map(|(key, value)| {
            (
                key.to_str().unwrap(),
                value.and_then(|value| value.to_str()),
            )
        })
        .collect();
    assert_eq!(variables[CHILD_TRACEPARENT], Some(PARENT));
    assert_eq!(variables[CHILD_TRACESTATE], Some("vendor=value"));
    let _empty = Context::new().attach();
    configure_child(&mut command);
    assert!(command.get_envs().all(|(_, value)| value.is_none()));
}

#[test]
fn duplicate_http_parents_are_ignored_and_tracestate_is_bounded() {
    let headers = header_map(&[("traceparent", PARENT), ("traceparent", PARENT)]);
    assert!(
        !request_context(&headers, None)
            .span()
            .span_context()
            .is_valid()
    );
    for state in [
        "vendor=a,vendor=b".to_owned(),
        format!("vendor={}", "a".repeat(513)),
        "vendor=".to_owned(),
        "1vendor=value".to_owned(),
        "vendor@=value".to_owned(),
        "vendor==value".to_owned(),
    ] {
        let context = remote_context(Some(PARENT), Some(&state));
        assert!(context.span().span_context().is_valid());
        assert!(
            context
                .span()
                .span_context()
                .trace_state()
                .header()
                .is_empty()
        );
    }
}

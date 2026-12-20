//! W3C context admitted by the service and carried to its run child.
use opentelemetry::Context;
use opentelemetry::trace::{SpanContext, SpanId, TraceContextExt, TraceFlags, TraceId, TraceState};

const CHILD_TRACEPARENT: &str = runnel_core::product::env::TRACEPARENT;
const CHILD_TRACESTATE: &str = runnel_core::product::env::TRACESTATE;

/// Only the exact, lowercase version 00 wire form is admitted. Invalid input is never an error.
pub fn remote_context(parent: Option<&str>, state: Option<&str>) -> Context {
    let parse = || {
        let parent = parent?;
        if parent.len() != 55 {
            return None;
        }
        let parts: Vec<_> = parent.split('-').collect();
        let [version, trace, span, flags] = parts.as_slice() else {
            return None;
        };
        if *version != "00"
            || trace.len() != 32
            || span.len() != 16
            || flags.len() != 2
            || ![trace, span, flags].into_iter().all(|part| {
                part.bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            })
        {
            return None;
        }
        let trace = TraceId::from_hex(trace).ok()?;
        let span = SpanId::from_hex(span).ok()?;
        if trace == TraceId::INVALID || span == SpanId::INVALID {
            return None;
        }
        Some(SpanContext::new(
            trace,
            span,
            TraceFlags::new(u8::from_str_radix(flags, 16).ok()?),
            true,
            state.and_then(valid_tracestate).unwrap_or_default(),
        ))
    };
    parse().map_or_else(Context::new, |sc| {
        Context::new().with_remote_span_context(sc)
    })
}

fn valid_tracestate(value: &str) -> Option<TraceState> {
    if value.len() > 512 {
        return None;
    }
    let mut keys = std::collections::BTreeSet::new();
    let members: Vec<_> = value.split(',').map(str::trim).collect();
    if members.len() > 32
        || !members.iter().all(|member| {
            let Some((key, value)) = member.split_once('=') else {
                return false;
            };
            valid_state_key(key)
                && !value.is_empty()
                && keys.insert(key)
                && value
                    .bytes()
                    .all(|byte| (0x20..=0x7e).contains(&byte) && byte != b'=' && byte != b',')
        })
    {
        return None;
    }
    members.join(",").parse().ok()
}

fn valid_state_key(key: &str) -> bool {
    let characters = |part: &str| {
        part.bytes().all(|byte| {
            byte.is_ascii_lowercase()
                || byte.is_ascii_digit()
                || matches!(byte, b'_' | b'-' | b'*' | b'/')
        })
    };
    if let Some((tenant, system)) = key.split_once('@') {
        (1..=241).contains(&tenant.len())
            && (1..=14).contains(&system.len())
            && tenant.as_bytes()[0].is_ascii_alphanumeric()
            && system.as_bytes()[0].is_ascii_lowercase()
            && characters(tenant)
            && characters(system)
    } else {
        (1..=256).contains(&key.len()) && key.as_bytes()[0].is_ascii_lowercase() && characters(key)
    }
}

pub fn child_parent() -> Context {
    remote_context(
        std::env::var(CHILD_TRACEPARENT).ok().as_deref(),
        std::env::var(CHILD_TRACESTATE).ok().as_deref(),
    )
}

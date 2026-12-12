//! The wire helpers of the fake GCS: replies, query and path decoding, multipart splitting.

use serde_json::json;
use std::collections::HashMap;

pub(super) struct Reply {
    pub(super) status: u16,
    pub(super) headers: Vec<(&'static str, String)>,
    pub(super) body: Vec<u8>,
}

pub(super) fn reply(status: u16, headers: Vec<(&'static str, String)>, body: Vec<u8>) -> Reply {
    Reply {
        status,
        headers,
        body,
    }
}

pub(super) fn error(status: u16, message: &str) -> Reply {
    let body = json!({"error": {"code": status, "message": message}}).to_string();
    reply(
        status,
        vec![("Content-Type", "application/json".into())],
        body.into_bytes(),
    )
}

pub(super) fn parse_query(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            (percent_decode(key), percent_decode(value))
        })
        .collect()
}

pub(super) fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = bytes
            .get(i + 1..i + 3)
            .and_then(|h| std::str::from_utf8(h).ok());
        match (bytes[i], hex.and_then(|h| u8::from_str_radix(h, 16).ok())) {
            (b'%', Some(byte)) => {
                out.push(byte);
                i += 3;
            }
            (b'+', _) => {
                out.push(b' ');
                i += 1;
            }
            (byte, _) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

pub(super) fn find(hay: &[u8], needle: &[u8], from: usize) -> Option<usize> {
    let end = hay.len().checked_sub(needle.len())?;
    (from..=end).find(|&i| hay[i] == needle[0] && hay[i..].starts_with(needle))
}

/// The content range of each part of a `multipart/related` body, headers excluded.
pub(super) fn split_multipart(body: &[u8], boundary: &str) -> Option<Vec<(usize, usize)>> {
    let open = format!("--{boundary}");
    if !body.starts_with(open.as_bytes()) {
        return None;
    }
    let delimiter = format!("\r\n--{boundary}");
    let (mut parts, mut cursor) = (Vec::new(), open.len());
    while !body[cursor..].starts_with(b"--") {
        if !body[cursor..].starts_with(b"\r\n") {
            return None;
        }
        let start = cursor + 2;
        let next = find(body, delimiter.as_bytes(), start)?;
        let content = if body[start..].starts_with(b"\r\n") {
            start + 2
        } else {
            find(&body[..next], b"\r\n\r\n", start)? + 4
        };
        parts.push((content.min(next), next));
        cursor = next + delimiter.len();
    }
    Some(parts)
}

pub(super) fn boundary_of(content_type: &str) -> Option<String> {
    let value = content_type.split("boundary=").nth(1)?;
    Some(value.split(';').next()?.trim().trim_matches('"').to_owned())
}

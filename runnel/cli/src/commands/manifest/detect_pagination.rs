//! `runnel manifest detect-pagination`: GET-only bounded pagination detector.
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use runnel_core::execution::{
    ExecutionError, HttpMethod, HttpPort, HttpRequest, HttpResponse, Limits,
};
use runnel_core::read_document_value;
use serde_json::{Value, json};

const MAX_REQUESTS_CAP: usize = 3;

#[derive(clap::Args)]
pub(crate) struct DetectPaginationArgs {
    /// The Connection document: the manifest it names, under `manifests/<id>/manifest.yaml` of its bundle, is read and annotated.
    #[arg(long)]
    connection: PathBuf,
    /// Target stream to probe and annotate: its name, or `NAMESPACE/NAME` when streams of several
    /// namespaces share the name.
    #[arg(long)]
    stream: String,
    /// Maximum GET requests allowed (default 2, max 3).
    #[arg(long, default_value_t = 2)]
    max_requests: usize,
    /// Update the Connection's manifest in place.
    #[arg(long, conflicts_with = "output")]
    write: bool,
    /// Write the updated manifest to this path instead of stdout.
    #[arg(long)]
    output: Option<PathBuf>,
}

pub(super) fn run(args: DetectPaginationArgs) -> Result<(), String> {
    if args.max_requests == 0 || args.max_requests > MAX_REQUESTS_CAP {
        return Err(format!(
            "RNL-MANIFEST-DETECT-LIMIT: --max-requests must be between 1 and {MAX_REQUESTS_CAP}."
        ));
    }

    let (source, selected) = super::connection_manifest(&args.connection)?;
    let mut connection = selected.clone();
    let mut manifest =
        read_document_value(&source, "source").map_err(|failure| failure.to_string())?;
    runnel_core::adapters::require_runnel_manifest(&manifest).map_err(|error| {
        runnel_core::ValidationFailure(vec![error])
            .to_string()
            .trim_end()
            .to_owned()
    })?;
    let is_native = manifest.get("kind").and_then(Value::as_str) == Some("manifest");
    let (namespace, stream_name, position) = super::locate_stream(&manifest, &args.stream)?;
    ensure_get_only_stream(&manifest, position, &stream_name, is_native)?;

    let limits = Limits {
        pages: 1,
        records: 500,
        requests: args.max_requests,
        ..Limits::default()
    };

    let inner_http = crate::commands::source_client(runnel_core::read_connection_transport(Some(
        &args.connection,
    )))
    .map_err(|error| error.to_string())?;
    let mut http = GetProbeHttpPort::new(inner_http, args.max_requests);
    let mut secrets = crate::commands::composition::secrets().map_err(|error| error.to_string())?;
    let mut clock = runnel_core::execution::SystemClock::default();

    let mut selection = json!({"name": stream_name, "sync_mode": "full_refresh"});
    if let Some(namespace) = &namespace {
        selection["namespace"] = json!(namespace);
    }
    connection["streams"] = json!([selection]);

    let loaded = runnel_core::load_source_execution_with_ports(
        &source,
        connection,
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|failure| failure.to_string())?;
    crate::commands::insecure_transport::warn_on_stderr(loaded.plan.insecure_http_hosts());

    let _ = crate::commands::read::execute_source_only_read(
        &loaded,
        BTreeMap::new(),
        &mut http,
        &mut secrets,
        &mut clock,
        &limits,
    )
    .map_err(|error| error.to_string())?;

    let captured = http.first_exchange.take().ok_or_else(|| {
        "RNL-MANIFEST-DETECT-NO-RESPONSE: stream probe did not issue a GET request.".to_owned()
    })?;

    let body_json: Value = serde_json::from_slice(&captured.response_body).map_err(|_| {
        "RNL-MANIFEST-DETECT-NON-JSON: first page response is not valid JSON.".to_owned()
    })?;

    let mut detected = detect_paginator(&captured.response_headers, &body_json, is_native);
    if let Some(candidate) = &detected
        && let Some(probe_query) = &candidate.verify_query
        && http.requests_sent < args.max_requests
        && !verify_followup_get(&mut http, &captured, probe_query, &limits)
    {
        detected = None;
    }

    let mut gap_header = String::new();
    match detected {
        Some(found) => {
            let streams = manifest
                .get_mut("streams")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| "RNL-MANIFEST-INVALID: streams must be an array.".to_owned())?;
            let stream_obj = streams.get_mut(position).ok_or_else(|| {
                format!(
                    "RNL-MANIFEST-STREAM-NOT-FOUND: stream '{}' is not declared.",
                    args.stream
                )
            })?;
            if is_native {
                stream_obj["pagination"] = found.paginator;
            } else {
                stream_obj["retriever"]["paginator"] = found.paginator;
            }
            eprintln!(
                "detected pagination '{}' for stream '{}' using {} GET request(s)",
                found.label, args.stream, http.requests_sent
            );
        }
        None => {
            gap_header = format!(
                "# GAP: pagination for stream '{}' was not detected (tried: Link rel=\"next\" header, body next URL, body cursor token, offset/limit, page/total_pages)\n",
                args.stream
            );
            eprintln!(
                "pagination for stream '{}' was not detected after {} GET request(s); emitted # GAP comment",
                args.stream, http.requests_sent
            );
        }
    }

    let body_yaml = super::serialize_yaml_clean(&manifest)?;
    let yaml_text = format!("{gap_header}{body_yaml}");
    super::validate_manifest_offline(&yaml_text, &selected)?;
    super::write_or_print_manifest(&source, args.output.as_deref(), args.write, &yaml_text)
}

fn ensure_get_only_stream(
    manifest: &Value,
    position: usize,
    stream_name: &str,
    is_native: bool,
) -> Result<(), String> {
    let stream = manifest
        .get("streams")
        .and_then(Value::as_array)
        .and_then(|streams| streams.get(position))
        .ok_or_else(|| {
            format!("RNL-MANIFEST-STREAM-NOT-FOUND: stream '{stream_name}' is not declared in the manifest.")
        })?;
    let stream = super::resolve_local_ref(manifest, stream);
    let method = if is_native {
        stream
            .get("method")
            .and_then(Value::as_str)
            .unwrap_or("GET")
    } else {
        let retriever = stream
            .get("retriever")
            .map(|r| super::resolve_local_ref(manifest, r))
            .ok_or_else(|| {
                format!("RNL-MANIFEST-INVALID: stream '{stream_name}' has no retriever.")
            })?;
        let requester = retriever
            .get("requester")
            .map(|r| super::resolve_local_ref(manifest, r))
            .ok_or_else(|| {
                format!("RNL-MANIFEST-INVALID: stream '{stream_name}' has no requester.")
            })?;
        requester
            .get("http_method")
            .and_then(Value::as_str)
            .unwrap_or("GET")
    }
    .trim()
    .to_ascii_uppercase();
    if method != "GET" {
        return Err(format!(
            "RNL-MANIFEST-DETECT-GET-ONLY: detect-pagination only probes GET streams; stream '{stream_name}' uses {method}."
        ));
    }
    Ok(())
}

struct CapturedExchange {
    request_url: String,
    request_headers: BTreeMap<String, String>,
    request_transport: runnel_core::execution::HttpTransportOptions,
    response_headers: BTreeMap<String, String>,
    response_body: Vec<u8>,
}

struct GetProbeHttpPort<H> {
    inner: H,
    max_requests: usize,
    requests_sent: usize,
    first_exchange: Option<CapturedExchange>,
}

impl<H> GetProbeHttpPort<H> {
    fn new(inner: H, max_requests: usize) -> Self {
        Self {
            inner,
            max_requests,
            requests_sent: 0,
            first_exchange: None,
        }
    }
}

impl<H: HttpPort> HttpPort for GetProbeHttpPort<H> {
    fn supports_transport_options(
        &self,
        options: &runnel_core::execution::HttpTransportOptions,
    ) -> bool {
        self.inner.supports_transport_options(options)
    }

    fn send(
        &mut self,
        request: &HttpRequest,
        max_bytes: usize,
        timeout: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        if request.method != HttpMethod::Get {
            return Err(ExecutionError::Configuration);
        }
        if self.requests_sent >= self.max_requests {
            return Err(ExecutionError::Budget);
        }
        self.requests_sent += 1;
        let response = self.inner.send(request, max_bytes, timeout)?;
        if self.first_exchange.is_none() {
            self.first_exchange = Some(CapturedExchange {
                request_url: request.url.clone(),
                request_headers: request.headers.clone(),
                request_transport: request.transport,
                response_headers: response.headers.clone(),
                response_body: response.body.clone(),
            });
        }
        Ok(response)
    }
}

fn verify_followup_get<H: HttpPort>(
    http: &mut GetProbeHttpPort<H>,
    base: &CapturedExchange,
    query_pairs: &[(&str, String)],
    limits: &Limits,
) -> bool {
    let url = append_query_params(&base.request_url, query_pairs);
    let followup = HttpRequest {
        url,
        method: HttpMethod::Get,
        headers: base.request_headers.clone(),
        body: None,
        json_rpc_id: None,
        transport: base.request_transport,
    };
    matches!(
        http.send(&followup, limits.response_bytes, limits.elapsed),
        Ok(resp) if (200..300).contains(&resp.status)
    )
}

fn append_query_params(base_url: &str, pairs: &[(&str, String)]) -> String {
    if pairs.is_empty() {
        return base_url.to_owned();
    }
    let (without_fragment, fragment) = match base_url.split_once('#') {
        Some((left, right)) => (left, Some(right)),
        None => (base_url, None),
    };
    let mut out = without_fragment.to_owned();
    let mut has_query = without_fragment.contains('?');
    for (k, v) in pairs {
        out.push(if has_query { '&' } else { '?' });
        has_query = true;
        out.push_str(k);
        out.push('=');
        out.push_str(&percent_encode_query(v));
    }
    if let Some(frag) = fragment {
        out.push('#');
        out.push_str(frag);
    }
    out
}

fn percent_encode_query(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            use std::fmt::Write;
            let _ = write!(&mut out, "%{byte:02X}");
        }
    }
    out
}

struct DetectedPaginator {
    label: &'static str,
    paginator: Value,
    verify_query: Option<Vec<(&'static str, String)>>,
}

fn detect_paginator(
    headers: &BTreeMap<String, String>,
    body: &Value,
    is_native: bool,
) -> Option<DetectedPaginator> {
    if has_link_next(headers) {
        let paginator = if is_native {
            json!({ "type": "link_header" })
        } else {
            json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": "{{ headers.get('link', {}).get('next', {}).get('url', '') }}",
                    "stop_condition": "{{ not headers.get('link', {}).get('next', {}).get('url') }}"
                },
                "page_token_option": {
                    "type": "RequestPath"
                }
            })
        };
        return Some(DetectedPaginator {
            label: "Link rel=next",
            paginator,
            verify_query: None,
        });
    }

    if let Some(expr) = find_next_url_expr(body) {
        let paginator = if is_native {
            json!({
                "type": "next_url",
                "expression": format!("{{{{ {expr} }}}}"),
                "stop_condition": format!("{{{{ not {expr} }}}}"),
            })
        } else {
            json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": format!("{{{{ {expr} }}}}"),
                    "stop_condition": format!("{{{{ not {expr} }}}}")
                },
                "page_token_option": {
                    "type": "RequestPath"
                }
            })
        };
        return Some(DetectedPaginator {
            label: "body next URL",
            paginator,
            verify_query: None,
        });
    }

    if let Some((expr, param_name, token_val)) = find_cursor_token(body) {
        let paginator = if is_native {
            json!({
                "type": "cursor",
                "expression": format!("{{{{ {expr} }}}}"),
                "stop_condition": format!("{{{{ not {expr} }}}}"),
                "param": param_name,
                "inject_into": "request_parameter",
            })
        } else {
            json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "CursorPagination",
                    "cursor_value": format!("{{{{ {expr} }}}}"),
                    "stop_condition": format!("{{{{ not {expr} }}}}")
                },
                "page_token_option": {
                    "type": "RequestOption",
                    "inject_into": "request_parameter",
                    "field_name": param_name
                }
            })
        };
        return Some(DetectedPaginator {
            label: "cursor token",
            paginator,
            verify_query: Some(vec![(param_name, token_val)]),
        });
    }

    if let Some(page_size) = find_offset_limit(body) {
        let paginator = if is_native {
            json!({
                "type": "offset",
                "page_size": page_size,
                "offset_param": "offset",
                "limit_param": "limit",
                "inject_into": "request_parameter",
            })
        } else {
            json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "OffsetIncrement",
                    "page_size": page_size
                },
                "page_token_option": {
                    "type": "RequestOption",
                    "inject_into": "request_parameter",
                    "field_name": "offset"
                },
                "page_size_option": {
                    "type": "RequestOption",
                    "inject_into": "request_parameter",
                    "field_name": "limit"
                }
            })
        };
        return Some(DetectedPaginator {
            label: "offset/limit",
            paginator,
            verify_query: Some(vec![
                ("offset", page_size.to_string()),
                ("limit", page_size.to_string()),
            ]),
        });
    }

    if let Some((page_param, page_size)) = find_page_increment(body) {
        let paginator = if is_native {
            json!({
                "type": "page_number",
                "page_size": page_size,
                "start_page": 1,
                "page_param": page_param,
                "inject_into": "request_parameter",
            })
        } else {
            json!({
                "type": "DefaultPaginator",
                "pagination_strategy": {
                    "type": "PageIncrement",
                    "page_size": page_size,
                    "start_from_page": 1
                },
                "page_token_option": {
                    "type": "RequestOption",
                    "inject_into": "request_parameter",
                    "field_name": page_param
                }
            })
        };
        return Some(DetectedPaginator {
            label: "page increment",
            paginator,
            verify_query: Some(vec![(page_param, "2".to_owned())]),
        });
    }

    None
}

fn has_link_next(headers: &BTreeMap<String, String>) -> bool {
    headers.iter().any(|(k, v)| {
        k.eq_ignore_ascii_case("link")
            && v.split(',').any(|part| {
                part.contains('<')
                    && part.contains('>')
                    && (part.contains("rel=\"next\"")
                        || part.contains("rel='next'")
                        || part.contains("rel=next"))
            })
    })
}

fn candidate_containers(body: &Value) -> Vec<(String, &serde_json::Map<String, Value>)> {
    let mut out = Vec::new();
    let Some(root) = body.as_object() else {
        return out;
    };
    out.push(("response".to_owned(), root));
    for wrapper in [
        "meta",
        "pagination",
        "page_info",
        "pageInfo",
        "links",
        "_links",
    ] {
        if let Some(obj) = root.get(wrapper).and_then(Value::as_object) {
            out.push((format!("response['{wrapper}']"), obj));
        }
    }
    out
}

fn looks_like_url(s: &str) -> bool {
    s.starts_with("https://") || s.starts_with("http://") || s.starts_with('/')
}

fn find_next_url_expr(body: &Value) -> Option<String> {
    const URL_KEYS: &[&str] = &[
        "next",
        "next_url",
        "nextUrl",
        "next_page_url",
        "nextPageUrl",
        "nextUri",
        "next_uri",
    ];
    for (prefix, map) in candidate_containers(body) {
        for key in URL_KEYS {
            if let Some(val) = map.get(*key).and_then(Value::as_str)
                && looks_like_url(val)
            {
                return Some(format!("{prefix}['{key}']"));
            }
            if let Some(href) = map
                .get(*key)
                .and_then(Value::as_object)
                .and_then(|o| o.get("href"))
                .and_then(Value::as_str)
                && looks_like_url(href)
            {
                return Some(format!("{prefix}['{key}']['href']"));
            }
        }
    }
    None
}

fn find_cursor_token(body: &Value) -> Option<(String, &'static str, String)> {
    const CURSOR_KEYS: &[(&str, &str)] = &[
        ("next_cursor", "cursor"),
        ("nextCursor", "cursor"),
        ("next_page_token", "page_token"),
        ("nextPageToken", "pageToken"),
        ("next_token", "cursor"),
        ("cursor", "cursor"),
        ("after", "after"),
        ("endCursor", "after"),
    ];
    for (prefix, map) in candidate_containers(body) {
        for (key, param_name) in CURSOR_KEYS {
            if let Some(val) = map.get(*key).and_then(Value::as_str)
                && !val.is_empty()
                && !looks_like_url(val)
            {
                return Some((format!("{prefix}['{key}']"), *param_name, val.to_owned()));
            }
        }
    }
    None
}

fn find_offset_limit(body: &Value) -> Option<u64> {
    for (_, map) in candidate_containers(body) {
        let Some(_offset) = map.get("offset").and_then(Value::as_u64) else {
            continue;
        };
        let limit = map.get("limit").and_then(Value::as_u64).filter(|n| *n > 0);
        if let Some(page_size) = limit {
            return Some(page_size);
        }
        let has_total = ["total", "total_count", "totalCount", "count"]
            .iter()
            .any(|k| map.get(*k).and_then(Value::as_u64).is_some());
        if has_total {
            return Some(inferred_array_len(body).max(1));
        }
    }
    None
}

fn find_page_increment(body: &Value) -> Option<(&'static str, u64)> {
    for (_, map) in candidate_containers(body) {
        let page_key = if map.get("page").and_then(Value::as_u64).is_some() {
            Some("page")
        } else if map.get("pageNumber").and_then(Value::as_u64).is_some() {
            Some("pageNumber")
        } else if map.get("current_page").and_then(Value::as_u64).is_some() {
            Some("page")
        } else {
            None
        };
        let Some(param) = page_key else {
            continue;
        };
        let has_total_pages = ["total_pages", "totalPages", "pageCount", "total"]
            .iter()
            .any(|k| map.get(*k).and_then(Value::as_u64).is_some());
        if !has_total_pages {
            continue;
        }
        let page_size = ["page_size", "pageSize", "per_page", "perPage", "limit"]
            .iter()
            .find_map(|k| map.get(*k).and_then(Value::as_u64))
            .filter(|n| *n > 0)
            .unwrap_or_else(|| inferred_array_len(body).max(1));
        return Some((param, page_size));
    }
    None
}

fn inferred_array_len(body: &Value) -> u64 {
    if let Some(arr) = body.as_array() {
        return arr.len() as u64;
    }
    if let Some(obj) = body.as_object() {
        for key in ["data", "items", "results", "records", "entries", "rows"] {
            if let Some(arr) = obj.get(key).and_then(Value::as_array) {
                return arr.len() as u64;
            }
        }
        for val in obj.values() {
            if let Some(arr) = val.as_array() {
                return arr.len() as u64;
            }
        }
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detect_paginator_emits_native_and_airbyte_formats() {
        let headers = BTreeMap::new();
        let body = json!({
            "offset": 0,
            "limit": 25,
            "data": [{"id": 1}]
        });

        let native = detect_paginator(&headers, &body, true).expect("native offset");
        assert_eq!(native.paginator["type"], "offset");
        assert_eq!(native.paginator["page_size"], 25);
        assert_eq!(native.paginator["offset_param"], "offset");
        assert_eq!(native.paginator["limit_param"], "limit");
        assert!(native.paginator.get("pagination_strategy").is_none());

        let airbyte = detect_paginator(&headers, &body, false).expect("airbyte offset");
        assert_eq!(airbyte.paginator["type"], "DefaultPaginator");
        assert_eq!(
            airbyte.paginator["pagination_strategy"]["type"],
            "OffsetIncrement"
        );
    }
}

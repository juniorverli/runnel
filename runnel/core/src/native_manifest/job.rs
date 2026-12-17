//! Translation of the request lifecycle declared by a native stream's job block.
use serde_json::{Value, json};

#[cfg(feature = "airbyte-import")]
use super::import;
use super::{copy_fields, invalid, lower_job_decoder, lower_pagination, lower_requester};
use crate::Diagnostic;

const MANAGEMENT_REQUESTS: &[(&str, &str)] = &[
    ("create", "creation_requester"),
    ("abort", "abort_requester"),
    ("delete", "delete_requester"),
];

fn extractor(path: &Value) -> Value {
    json!({"type": "DpathExtractor", "field_path": path})
}

pub(super) fn lower_job(
    document: &Value,
    stream: &Value,
    job: &Value,
    stream_path: &str,
) -> Result<Value, Diagnostic> {
    for key in [
        "url",
        "base_url",
        "path",
        "method",
        "params",
        "headers",
        "body",
        "auth",
        "auth_header_shorthand",
        "retry",
        "pagination",
        "decoder",
        "records_path",
    ] {
        if stream.get(key).is_some() {
            return Err(invalid(
                format!("{stream_path}/{key}"),
                "Move this field into the applicable job request or job download stage.",
            ));
        }
    }

    let path = format!("{stream_path}/job");
    let poll = &job["poll"];
    let download = &job["download"];
    if let Some(timeout) = poll.get("timeout_minutes")
        && !valid_wait(timeout, 1440, false)
    {
        return Err(invalid(
            format!("{path}/poll/timeout_minutes"),
            "Use 1 to 1440 minutes or a template that resolves to that range.",
        ));
    }
    if let Some(wait) = job.get("failed_retry_wait_seconds")
        && !valid_wait(wait, 86400, true)
    {
        return Err(invalid(
            format!("{path}/failed_retry_wait_seconds"),
            "Use 1 to 86400 seconds or a direct reference to a config field.",
        ));
    }
    // The engine reads a status map without a `type`, so the lowering writes none.
    let statuses = poll["statuses"].clone();
    crate::execution::AsyncJobStatusMap::compile(&statuses).map_err(|_| {
        invalid(
            format!("{path}/poll/statuses"),
            "Assign each non-empty status to one outcome, ignoring letter case.",
        )
    })?;

    let mut retriever = json!({
        "type": "AsyncRetriever",
        "status_mapping": statuses,
        "status_extractor": extractor(&poll["status_path"]),
        "polling_requester": job_request(document, &poll["request"], &format!("{path}/poll/request"), false)?,
    });
    let download_path = format!("{path}/download");
    let requester = job_request(
        &Value::Null,
        &download["request"],
        &format!("{download_path}/request"),
        true,
    )?;
    let names_id =
        |text: &str| text.contains("download_target") || text.contains("creation_response");
    let request_path = requester["path"].as_str().unwrap_or_default();
    let base = requester["url_base"].as_str().unwrap_or_default();
    let by_id = requester.get("url").is_none()
        && !base.is_empty()
        && !names_id(base)
        && !crate::execution::is_download_target(request_path)
        && names_id(request_path);
    if let Some(target_path) = job.get("target_path") {
        retriever["download_target_extractor"] = extractor(target_path);
    } else if !by_id || job.get("resolve_target").is_some() {
        return Err(invalid(
            format!("{path}/target_path"),
            "Set target_path to the location of the download target in the poll response.",
        ));
    }
    if !by_id
        && !request_path.is_empty()
        && !(base.is_empty() && crate::execution::is_download_target(request_path))
    {
        return Err(invalid(
            format!("{download_path}/request/path"),
            "Use a complete URL for a URL target, or put the target identifier inside a path under a fixed base_url.",
        ));
    }
    retriever["download_requester"] = requester;

    if let Some(csv_result) = download.get("csv_result") {
        for key in ["decoder", "records_path"] {
            if download.get(key).is_some() {
                return Err(invalid(
                    format!("{download_path}/{key}"),
                    "csv_result reads the entire CSV download with its own decoder.",
                ));
            }
        }
        let mut extractor = json!({"type": "ResponseToFileExtractor"});
        copy_fields(
            csv_result,
            &mut extractor,
            &[("preserve_na_values", "preserve_na_values")],
        );
        retriever["download_extractor"] = extractor;
    }

    // The job runner emits the download's paginator and nothing beside it, so a recovery policy
    // written here would be dropped: refuse it by name.
    for key in ["reduce_page_size", "reset"] {
        if download.pointer(&format!("/pagination/{key}")).is_some() {
            return Err(invalid(
                format!("{download_path}/pagination/{key}"),
                "A job download has no recovery policy: pagination takes neither reduce_page_size nor reset.",
            ));
        }
    }
    if let Some(options) = download.get("pagination")
        && let Some(paginator) = lower_pagination(
            options,
            &format!("{download_path}/pagination"),
            download.pointer("/request/body"),
        )?
    {
        if paginator["type"] != "NoPagination" {
            if download.get("csv_result").is_some() {
                return Err(invalid(
                    format!("{download_path}/pagination"),
                    "csv_result requires an unpaginated download.",
                ));
            }
            if download.get("decoder").is_some() && download["decoder"] != "json" {
                return Err(invalid(
                    format!("{download_path}/decoder"),
                    "Use the JSON decoder for paginated job downloads.",
                ));
            }
            if download["records_path"].as_array().is_some_and(|parts| {
                parts
                    .iter()
                    .any(|part| part.as_str().unwrap().parse::<usize>().is_ok())
            }) {
                return Err(invalid(
                    format!("{download_path}/records_path"),
                    "Use object keys for the records path of a paginated job download.",
                ));
            }
        }
        retriever["download_paginator"] = paginator;
    }
    if let Some(records_path) = download.get("records_path") {
        retriever["download_extractor"] = extractor(records_path);
    }
    if let Some(decoder) = download.get("decoder") {
        retriever["download_decoder"] = lower_job_decoder(decoder);
    }
    if let Some(decoder) = job.get("response_decoder") {
        retriever["decoder"] = lower_job_decoder(decoder);
    }
    copy_fields(
        poll,
        &mut retriever,
        &[("timeout_minutes", "polling_job_timeout")],
    );
    copy_fields(
        job,
        &mut retriever,
        &[(
            "failed_retry_wait_seconds",
            "failed_retry_wait_time_in_seconds",
        )],
    );

    for &(key, target) in MANAGEMENT_REQUESTS {
        if let Some(request) = job.get(key) {
            retriever[target] = job_request(document, request, &format!("{path}/{key}"), false)?;
        }
    }
    if let Some(request) = job.get("resolve_target") {
        retriever["download_target_requester"] = job_request(
            &Value::Null,
            request,
            &format!("{path}/resolve_target"),
            false,
        )?;
    }
    Ok(retriever)
}

fn valid_wait(value: &Value, max: u64, direct_config_only: bool) -> bool {
    let text = value.as_str().unwrap_or_default();
    if let Some(number) = value.as_u64().or_else(|| text.parse().ok()) {
        return (1..=max).contains(&number);
    }
    text.starts_with("{{")
        && crate::expression::Template::parse(text)
            .is_ok_and(|template| !direct_config_only || template.sole_config_key().is_some())
}

fn job_request(
    defaults: &Value,
    request: &Value,
    path: &str,
    allow_target_only_path: bool,
) -> Result<Value, Diagnostic> {
    if request.get("url").is_none()
        && request
            .get("base_url")
            .or_else(|| defaults.get("base_url"))
            .is_none()
    {
        return Err(invalid(path, "Set url or base_url for this job request."));
    }
    if request["base_url"] == ""
        && !(allow_target_only_path
            && request["path"]
                .as_str()
                .is_some_and(crate::execution::is_download_target))
    {
        return Err(invalid(
            format!("{path}/base_url"),
            "Set a non-empty base_url or use url for the complete download target.",
        ));
    }
    lower_requester(defaults, request, path)
}

#[cfg(feature = "airbyte-import")]
pub(super) fn convert_job(retriever: &Value, path: &str) -> Result<Value, Diagnostic> {
    let extract_path = |key: &str| format!("{path}/{key}");
    let dpath = |key: &str| {
        import::kind(&retriever[key], "DpathExtractor", &extract_path(key))?;
        Ok::<_, Diagnostic>(retriever[key]["field_path"].clone())
    };
    let request =
        |key: &str| import::convert_requester(&retriever[key], &Value::Null, &extract_path(key));
    let statuses = &retriever["status_mapping"];
    let mut native_statuses = json!({});
    copy_fields(
        statuses,
        &mut native_statuses,
        &[
            ("running", "running"),
            ("completed", "completed"),
            ("failed", "failed"),
            ("timeout", "timeout"),
            ("skipped", "skipped"),
        ],
    );
    let mut job = json!({
        "poll": {
            "request": request("polling_requester")?,
            "status_path": dpath("status_extractor")?,
            "statuses": native_statuses
        },
        "download": {"request": request("download_requester")?}
    });
    copy_fields(
        retriever,
        &mut job["poll"],
        &[("polling_job_timeout", "timeout_minutes")],
    );
    copy_fields(
        retriever,
        &mut job,
        &[(
            "failed_retry_wait_time_in_seconds",
            "failed_retry_wait_seconds",
        )],
    );
    for &(key, target) in MANAGEMENT_REQUESTS
        .iter()
        .chain(&[("resolve_target", "download_target_requester")])
    {
        if retriever.get(target).is_some() {
            job[key] = request(target)?;
        }
    }
    if retriever.get("download_target_extractor").is_some() {
        job["target_path"] = dpath("download_target_extractor")?;
    }
    if retriever
        .get("download_extractor")
        .is_some_and(|value| !value.is_null())
    {
        let extractor = &retriever["download_extractor"];
        if extractor["type"] == "ResponseToFileExtractor" {
            let mut csv_result = json!({});
            copy_fields(
                extractor,
                &mut csv_result,
                &[("preserve_na_values", "preserve_na_values")],
            );
            job["download"]["csv_result"] = csv_result;
        } else {
            job["download"]["records_path"] = dpath("download_extractor")?;
        }
    } else if retriever["record_selector"]["extractor"]["field_path"]
        .as_array()
        .is_some_and(|segments| !segments.is_empty())
    {
        // The engine takes a job's records from its download extractor only. A path that names
        // the records in the selector alone would be lost, so the import refuses it.
        return Err(import::unsupported(format!(
            "{path}/record_selector/extractor"
        )));
    }
    if let Some(paginator) = retriever.get("download_paginator") {
        job["download"]["pagination"] =
            import::convert_pagination(paginator, &extract_path("download_paginator"))?;
    }
    if let Some(decoder) = retriever.get("decoder") {
        job["response_decoder"] = convert_decoder(decoder, &extract_path("decoder"), true)?;
    }
    if let Some(decoder) = retriever.get("download_decoder") {
        job["download"]["decoder"] =
            convert_decoder(decoder, &extract_path("download_decoder"), false)?;
    }
    Ok(job)
}

#[cfg(feature = "airbyte-import")]
fn convert_decoder(decoder: &Value, path: &str, management: bool) -> Result<Value, Diagnostic> {
    let format = match decoder["type"].as_str() {
        Some("JsonDecoder") => "json",
        Some("XmlDecoder") => "xml",
        Some("CsvDecoder") if !management => "csv",
        Some("JsonlDecoder") if !management => "jsonl",
        Some("GzipDecoder") if management && decoder["decoder"]["type"] == "JsonDecoder" => {
            "gzip_json"
        }
        _ => return Err(import::unsupported(format!("{path}/type"))),
    };
    Ok(json!(format))
}

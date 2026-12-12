//! Native file landing describes the file of each record: its URL (a field of the record, or a
//! template over the record), its request parameters and headers, its authenticator, and its name.
//! The native `files` block lowers to the manifest `file_uploader`, and an imported `file_uploader`
//! reads back as a `files` block. Anything the block cannot say is refused by name on import.
use serde_json::{Value, json};

#[cfg(feature = "airbyte-import")]
use super::import;
use super::{copy_fields, invalid, lower_auth};
use crate::Diagnostic;

const TARGET_URL: &str = "{{ download_target }}";

/// Lower a stream's `files` block to a `file_uploader`. `inherited` is the stream's own lowered
/// authenticator, which `auth: "inherit"` names.
pub(super) fn lower_files(
    files: &Value,
    path: &str,
    inherited: Option<&Value>,
) -> Result<Value, Diagnostic> {
    let url_path = files.get("url_path");
    let request = files.get("request");
    let list_path = files.get("list_path");
    if list_path.is_some() && request.is_some() {
        return Err(invalid(
            format!("{path}/list_path"),
            "A list of files takes url_path, the URL of each file in its element: it takes no request.",
        ));
    }
    let mut requester = json!({"type": "HttpRequester"});
    let mut inherit = false;
    if files.get("method").is_some() && url_path.is_none() {
        return Err(invalid(
            format!("{path}/method"),
            "method belongs to url_path, which has no request block: a request names its own method.",
        ));
    }
    match (url_path, request) {
        (Some(_), None) => {
            requester["url_base"] = json!(TARGET_URL);
            // GET is the only method the form has, and the graph names it only when `method` does.
            if files.get("method").is_some() {
                requester["http_method"] = json!("GET");
            }
        }
        (None, Some(request)) => {
            requester["url_base"] = request["url"].clone();
            copy_fields(
                request,
                &mut requester,
                &[
                    ("method", "http_method"),
                    ("params", "request_parameters"),
                    ("headers", "request_headers"),
                ],
            );
        }
        _ => {
            return Err(invalid(
                path,
                "Choose one way to find the file: url_path, or request with its url.",
            ));
        }
    }
    match files.get("auth") {
        None => {}
        // The file takes the stream's own authenticator, at run time: the same declaration, so
        // the same token. A stream with none has nothing to inherit.
        Some(auth) if auth == "inherit" => {
            if inherited.is_none() {
                return Err(invalid(
                    format!("{path}/auth"),
                    "The stream has no auth to inherit: write the auth of the file itself.",
                ));
            }
            inherit = true;
        }
        Some(auth) => {
            requester["authenticator"] = lower_auth(auth, &format!("{path}/auth"), false)?;
        }
    }
    let mut uploader = json!({
        "type": "FileUploader",
        "requester": requester,
        "filename_extractor": files["filename"]
    });
    if let Some(url_path) = url_path {
        uploader["download_target_extractor"] =
            json!({"type": "DpathExtractor", "field_path": url_path});
    }
    if let Some(list_path) = list_path {
        uploader["list_extractor"] = json!({"type": "DpathExtractor", "field_path": list_path});
    }
    if inherit {
        uploader["inherit_authenticator"] = json!(true);
    }
    crate::files::FileUploader::parse(&uploader, path).map_err(|errors| {
        let diagnostic = &errors[0];
        if diagnostic.path.ends_with("/filename_extractor") {
            invalid(
                format!("{path}/filename"),
                "Use a filename template that reads the record and, optionally, non-secret config fields.",
            )
        } else if diagnostic.path.contains("/download_target_extractor") {
            invalid(format!("{path}/url_path"), "Use a list of literal record field names.")
        } else if diagnostic.path.contains("/list_extractor") {
            invalid(format!("{path}/list_path"), "Use a list of literal record field names, and a url_path for each file.")
        } else if diagnostic.path.contains("/authenticator") {
            invalid(
                format!("{path}/auth"),
                "Use an API key in a header, basic or bearer for a file, or inherit the stream's own.",
            )
        } else if diagnostic.path.contains("/requester/url_base") {
            invalid(
                format!("{path}/request/url"),
                "Use a URL template that reads record, with a literal scheme and host.",
            )
        } else {
            invalid(
                format!("{path}/request"),
                "Use a GET request whose parameters and headers are text templates over the record.",
            )
        }
    })?;
    Ok(uploader)
}

#[cfg(feature = "airbyte-import")]
/// Read a manifest `file_uploader` back as a stream's `files` block. `stream_authenticator` is the
/// stream's own lowered authenticator: a requester that names it reads `auth: "inherit"`.
pub(super) fn convert_files(
    uploader: &Value,
    path: &str,
    stream_authenticator: Option<&Value>,
) -> Result<Value, Diagnostic> {
    import::kind(uploader, "FileUploader", path)?;
    // A key the native block cannot say (a body, an error handler, a file embedded in JSON) would
    // change the download, so the import refuses it instead of dropping it.
    import::only_keys(
        uploader,
        path,
        &[
            "type",
            "requester",
            "download_target_extractor",
            "list_extractor",
            "inherit_authenticator",
            "filename_extractor",
        ],
    )?;
    let requester = &uploader["requester"];
    let requester_path = format!("{path}/requester");
    import::kind(requester, "HttpRequester", &requester_path)?;
    import::only_keys(
        requester,
        &requester_path,
        &[
            "type",
            "url",
            "url_base",
            "http_method",
            "request_parameters",
            "request_headers",
            "authenticator",
        ],
    )?;
    if let Some(extractor) = uploader.get("download_target_extractor") {
        import::only_keys(
            extractor,
            &format!("{path}/download_target_extractor"),
            &["type", "field_path"],
        )?;
    }
    if let Some(extractor) = uploader.get("list_extractor") {
        import::only_keys(
            extractor,
            &format!("{path}/list_extractor"),
            &["type", "field_path"],
        )?;
    }
    // The stream's own authenticator, written on the requester, is the inherited one: the file
    // takes it at run time, as `auth: "inherit"` says. The marker form and that form are one.
    let own = requester.get("authenticator");
    let inherits = uploader.get("inherit_authenticator").is_some()
        || (own.is_some() && own == stream_authenticator);
    let mut parsed = uploader.clone();
    if inherits {
        if let Some(requester) = parsed["requester"].as_object_mut() {
            requester.remove("authenticator");
        }
        parsed["inherit_authenticator"] = json!(true);
    }
    if crate::files::FileUploader::parse(&parsed, path).is_err() {
        return Err(import::unsupported(path));
    }
    let url = requester
        .get("url_base")
        .or_else(|| requester.get("url"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut files = json!({"filename": uploader["filename_extractor"]});
    if crate::execution::is_download_target(url) {
        // The native url_path form has no request block, so parameters and headers have no spelling.
        for key in ["request_parameters", "request_headers"] {
            if requester.get(key).is_some() {
                return Err(import::unsupported(format!("{requester_path}/{key}")));
            }
        }
        // An explicit GET is part of the stream's identity, so it is written down.
        if requester
            .get("http_method")
            .is_some_and(|method| method == "GET")
        {
            files["method"] = json!("GET");
        }
        files["url_path"] = uploader["download_target_extractor"]["field_path"].clone();
        if let Some(list) = uploader.get("list_extractor") {
            files["list_path"] = list["field_path"].clone();
        }
    } else {
        let mut request = json!({"url": url});
        copy_fields(
            requester,
            &mut request,
            &[
                ("http_method", "method"),
                ("request_parameters", "params"),
                ("request_headers", "headers"),
            ],
        );
        files["request"] = request;
    }
    if inherits {
        files["auth"] = json!("inherit");
    } else if let Some(auth) = own {
        files["auth"] = import::convert_auth(auth, &format!("{requester_path}/authenticator"))?;
    }
    Ok(files)
}

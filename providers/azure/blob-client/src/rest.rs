//! One request to the Blob service and its reply: the request's parts, its URL, and the reply's
//! status, headers and body.
use crate::endpoint::{BlobEndpoint, percent_encode};
use crate::errors::Kind;
use runnel_core::execution::{HttpMethod, HttpResponse};
use std::collections::BTreeMap;

/// The version of the Blob service REST API that every request names. It supports the conditional
/// headers, block uploads and Copy Blob with a source condition that the client relies on.
pub(crate) const API_VERSION: &str = "2023-11-03";

/// A request before it is signed and sent.
pub(crate) struct Call {
    pub method: HttpMethod,
    /// The encoded path, from `BlobEndpoint::resource_path`.
    pub path: String,
    /// The query parameters with decoded names and values, in the order they are sent.
    pub query: Vec<(String, String)>,
    /// The request headers with lower-case names: conditions and `x-ms-*` headers.
    pub headers: BTreeMap<String, String>,
    /// The body. A PUT always has one, even an empty one, so that it carries a `Content-Length`.
    pub body: Option<Vec<u8>>,
}

/// A reply from the service: any status is an answer, judged by the caller.
pub(crate) struct Reply {
    pub status: u16,
    /// Header names in lower case; a repeated header is joined with `, `.
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl Reply {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    pub fn etag(&self) -> Option<&str> {
        self.header("etag")
    }

    /// The `Code` element of an error body; `None` for a success or a body without one.
    pub fn code(&self) -> Option<String> {
        if self.status < 300 {
            return None;
        }
        crate::xml::text_of(&String::from_utf8_lossy(&self.body), "Code")
    }

    /// The class of this answer.
    pub fn kind(&self) -> Kind {
        crate::errors::kind(self.status, self.code().as_deref())
    }
}

/// The reply of a response from the HTTP port.
pub(crate) fn reply(response: HttpResponse) -> Reply {
    Reply {
        status: response.status,
        headers: response.headers,
        body: response.body,
    }
}

/// The absolute URL of a call: the endpoint, the path, the query, and a shared access signature's
/// query when the client carries one.
pub(crate) fn url(
    endpoint: &BlobEndpoint,
    path: &str,
    query: &[(String, String)],
    shared_access_signature: Option<&str>,
) -> String {
    let mut parts: Vec<String> = query
        .iter()
        .map(|(name, value)| {
            format!(
                "{}={}",
                percent_encode(name, false),
                percent_encode(value, false)
            )
        })
        .collect();
    if let Some(signature) = shared_access_signature {
        parts.push(signature.to_owned());
    }
    let mut url = endpoint.url(path);
    if !parts.is_empty() {
        url.push('?');
        url.push_str(&parts.join("&"));
    }
    url
}

/// The `x-ms-date` value: the RFC 1123 date of the request, in GMT.
pub(crate) fn http_date(now: chrono::DateTime<chrono::Utc>) -> String {
    now.format("%a, %d %b %Y %H:%M:%S GMT").to_string()
}

#[cfg(test)]
#[path = "../tests/unit/rest.rs"]
mod tests;

//! The settings of an `s3` destination document that the shared object rules do not read, and the
//! client they name. The bucket is the destination's namespace; the rest of the document is the
//! object contract's.
use std::sync::Arc;

use runnel_core::Diagnostic;
use runnel_core::execution::ExecutionError;
use runnel_http::EgressPolicy;
use runnel_s3_client::{DefaultCredentialsChain, S3Config, S3StorageClient, check_endpoint};
use serde_json::Value;

/// The document field that names the bucket: the destination's data namespace.
pub const BUCKET_FIELD: &str = "bucket";
/// The fields of this destination beside the object fields.
pub const S3_FIELDS: &[&str] = &["region", "endpoint", "allow_insecure_loopback"];

const CONFIG_INVALID: &str = "RNL-DESTINATION-CONFIG-INVALID";
const BUCKET_INVALID: &str = "RNL-DESTINATION-BUCKET-INVALID";

/// A diagnostic about one field of the destination document.
fn invalid(code: &'static str, path: &str, message: &'static str) -> Diagnostic {
    Diagnostic {
        http_error: None,
        code,
        document: "destination",
        path: path.into(),
        message,
    }
}

/// Whether `name` is a bucket name: 3 to 63 characters, lowercase letters, digits, dots and hyphens,
/// starting and ending with a letter or a digit, with no two dots in a row and not an IPv4 address.
pub fn valid_bucket_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes.iter().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'-')
        })
        && bytes.first().is_some_and(u8::is_ascii_alphanumeric)
        && bytes.last().is_some_and(u8::is_ascii_alphanumeric)
        && !name.contains("..")
        && name.parse::<std::net::Ipv4Addr>().is_err()
}

/// Whether `name` is a region name such as `eu-west-1`: 1 to 32 lowercase letters, digits and hyphens,
/// starting with a letter.
pub fn valid_region_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=32).contains(&bytes.len())
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
        && bytes.first().is_some_and(u8::is_ascii_lowercase)
}

/// The settings of an `s3` destination, read from its document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3DestinationConfig {
    bucket: String,
    region: String,
    endpoint: Option<String>,
    allow_insecure_loopback: bool,
}

impl S3DestinationConfig {
    /// Reads and checks the settings of a destination document. `region` is optional: without it the
    /// standard AWS environment (`AWS_REGION`, then `AWS_DEFAULT_REGION`) decides, else `us-east-1`.
    ///
    /// # Errors
    /// The diagnostic of the first field that is missing or invalid, with its path in the document.
    pub fn parse(document: &Value) -> Result<Self, Diagnostic> {
        let bucket = document
            .get(BUCKET_FIELD)
            .and_then(Value::as_str)
            .filter(|bucket| valid_bucket_name(bucket))
            .ok_or_else(|| {
                invalid(
                    BUCKET_INVALID,
                    "/bucket",
                    "S3 destination requires a bucket name of 3 to 63 lowercase letters, digits, dots or hyphens.",
                )
            })?;
        let region = match document.get("region") {
            None => S3Config::default().region,
            Some(value) => value
                .as_str()
                .filter(|region| valid_region_name(region))
                .ok_or_else(|| {
                    invalid(
                        CONFIG_INVALID,
                        "/region",
                        "region must be an AWS region name such as eu-west-1.",
                    )
                })?
                .to_owned(),
        };
        let allow_insecure_loopback = match document.get("allow_insecure_loopback") {
            None => false,
            Some(value) => value.as_bool().ok_or_else(|| {
                invalid(
                    CONFIG_INVALID,
                    "/allow_insecure_loopback",
                    "allow_insecure_loopback must be true or false.",
                )
            })?,
        };
        let endpoint = match document.get("endpoint") {
            None => None,
            Some(value) => {
                let endpoint = value.as_str().ok_or_else(|| {
                    invalid(CONFIG_INVALID, "/endpoint", "endpoint must be a string.")
                })?;
                check_endpoint(endpoint, allow_insecure_loopback).map_err(|_| {
                    invalid(
                        CONFIG_INVALID,
                        "/endpoint",
                        "endpoint must be an https origin, or plain http on a loopback address when allow_insecure_loopback is true.",
                    )
                })?;
                Some(endpoint.to_owned())
            }
        };
        Ok(Self {
            bucket: bucket.to_owned(),
            region,
            endpoint,
            allow_insecure_loopback,
        })
    }

    /// The bucket: the destination's data namespace.
    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    /// The host name a client calls for `bucket`: the endpoint's host, or the bucket's virtual host
    /// on Amazon S3. This is what the egress policy names.
    ///
    /// # Errors
    /// `Configuration` when the endpoint has no host (parsing already refuses it).
    pub fn egress_host(&self, bucket: &str) -> Result<String, ExecutionError> {
        match &self.endpoint {
            None => Ok(format!("{bucket}.s3.{}.amazonaws.com", self.region)),
            Some(endpoint) => url::Url::parse(endpoint)
                .ok()
                .and_then(|url| url.host_str().map(str::to_owned))
                .ok_or(ExecutionError::Configuration),
        }
    }

    /// The client of one bucket of this destination, with the credential chain and the egress
    /// policy `egress` gives for the host the bucket names. Each store gets its own client.
    ///
    /// # Errors
    /// `Configuration` for an unusable endpoint, `Http` when the client cannot be built.
    pub fn build_client(
        &self,
        bucket: &str,
        egress: fn(Vec<String>) -> EgressPolicy,
    ) -> Result<S3StorageClient, ExecutionError> {
        let host = self.egress_host(bucket)?;
        let config = S3Config {
            region: self.region.clone(),
            endpoint: self.endpoint.clone(),
            // A custom endpoint is an emulator or an S3-compatible store, which takes path-style URLs.
            path_style: self.endpoint.is_some(),
            allow_insecure_loopback: self.allow_insecure_loopback,
            ..S3Config::default()
        };
        S3StorageClient::new(
            config,
            Arc::new(DefaultCredentialsChain),
            egress(vec![host]),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn bucket_names_follow_the_s3_rules() {
        assert!(valid_bucket_name("runnel-data.2026"));
        assert!(!valid_bucket_name("ab"));
        assert!(!valid_bucket_name("Upper"));
        assert!(!valid_bucket_name("-lead"));
        assert!(!valid_bucket_name("a..b"));
        assert!(!valid_bucket_name("192.168.0.1"));
    }

    #[test]
    fn endpoint_must_be_an_origin_and_loopback_http_needs_the_switch() {
        let base = |endpoint: &str, insecure: bool| {
            S3DestinationConfig::parse(&json!({
                "bucket": "runnel-data", "endpoint": endpoint,
                "allow_insecure_loopback": insecure,
            }))
        };
        assert!(base("https://s3.example.test", false).is_ok());
        assert!(base("https://s3.example.test/bucket", false).is_err());
        assert!(base("http://127.0.0.1:4566", false).is_err());
        assert!(base("http://127.0.0.1:4566", true).is_ok());
        assert!(base("http://example.test:4566", true).is_err());
    }
}

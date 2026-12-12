//! AWS credential providers: static, environment, shared config, web identity (OIDC/IRSA),
//! and EC2 Instance Metadata Service v2 (IMDSv2).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use crate::xml::extract_tag;

/// Resolved AWS credentials for SigV4 signing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

/// Source of S3 credentials.
pub trait CredentialsProvider: Send + Sync {
    fn credentials(&self) -> Result<S3Credentials, String>;
}

/// Static access key / secret key credentials (e.g. from a secret reference).
#[derive(Clone, Debug)]
pub struct StaticCredentials(pub S3Credentials);

impl StaticCredentials {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        Self(S3Credentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token,
        })
    }
}

impl CredentialsProvider for StaticCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        Ok(self.0.clone())
    }
}

/// Credentials read from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`.
#[derive(Clone, Debug, Default)]
pub struct EnvCredentials;

impl CredentialsProvider for EnvCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID")
            .map_err(|_| "AWS_ACCESS_KEY_ID not set".to_owned())?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY")
            .map_err(|_| "AWS_SECRET_ACCESS_KEY not set".to_owned())?;
        if access_key_id.is_empty() || secret_access_key.is_empty() {
            return Err("empty AWS credentials in environment".to_owned());
        }
        let session_token = std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|s| !s.is_empty());
        Ok(S3Credentials {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

/// Credentials read from `~/.aws/credentials` (or `AWS_SHARED_CREDENTIALS_FILE`) and
/// `~/.aws/config` (or `AWS_CONFIG_FILE`) for `AWS_PROFILE` (default `"default"`).
#[derive(Clone, Debug, Default)]
pub struct SharedConfigCredentials {
    pub profile: Option<String>,
}

impl CredentialsProvider for SharedConfigCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        let profile = self
            .profile
            .clone()
            .or_else(|| std::env::var("AWS_PROFILE").ok())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "default".to_owned());

        let home = std::env::var("HOME").unwrap_or_default();
        let creds_path = std::env::var("AWS_SHARED_CREDENTIALS_FILE")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from(&home).join(".aws").join("credentials"));
        let config_path = std::env::var("AWS_CONFIG_FILE")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from(&home).join(".aws").join("config"));

        for path in [creds_path, config_path] {
            if let Ok(contents) = std::fs::read_to_string(&path)
                && let Some(creds) = parse_ini_profile(&contents, &profile)
            {
                return Ok(creds);
            }
        }
        Err(format!(
            "no shared-config credentials for profile {profile}"
        ))
    }
}

fn parse_ini_profile(contents: &str, profile: &str) -> Option<S3Credentials> {
    let mut active = false;
    let mut values = BTreeMap::new();
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let section = line[1..line.len() - 1].trim();
            let normalized = section.strip_prefix("profile ").unwrap_or(section).trim();
            active = normalized == profile;
            continue;
        }
        if active && let Some((k, v)) = line.split_once('=') {
            values.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let access_key_id = values.remove("aws_access_key_id")?;
    let secret_access_key = values.remove("aws_secret_access_key")?;
    let session_token = values.remove("aws_session_token");
    Some(S3Credentials {
        access_key_id,
        secret_access_key,
        session_token,
    })
}

/// Web Identity credentials for Kubernetes service accounts (`AWS_WEB_IDENTITY_TOKEN_FILE`,
/// `AWS_ROLE_ARN`, `AWS_ROLE_SESSION_NAME`) using STS `AssumeRoleWithWebIdentity`.
#[derive(Clone, Debug, Default)]
pub struct WebIdentityCredentials;

impl CredentialsProvider for WebIdentityCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        let token_file = std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE")
            .map_err(|_| "AWS_WEB_IDENTITY_TOKEN_FILE not set".to_owned())?;
        let role_arn =
            std::env::var("AWS_ROLE_ARN").map_err(|_| "AWS_ROLE_ARN not set".to_owned())?;
        let session_name =
            std::env::var("AWS_ROLE_SESSION_NAME").unwrap_or_else(|_| "runnel-s3".to_owned());
        let token = std::fs::read_to_string(&token_file)
            .map_err(|e| format!("failed to read web identity token file: {e}"))?;

        let region = std::env::var("AWS_REGION")
            .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|_| "us-east-1".to_owned());
        let sts_url = format!("https://sts.{region}.amazonaws.com/");
        let client = runnel_http::hardened_blocking_client(&runnel_http::HardenedOptions {
            connect_timeout: Some(Duration::from_secs(5)),
            read_timeout: Some(Duration::from_secs(10)),
            ..runnel_http::HardenedOptions::https()
        })
        .map_err(|_| "failed to build STS HTTP client".to_owned())?;

        let form_body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("Action", "AssumeRoleWithWebIdentity")
            .append_pair("Version", "2011-06-15")
            .append_pair("RoleArn", role_arn.as_str())
            .append_pair("RoleSessionName", session_name.as_str())
            .append_pair("WebIdentityToken", token.trim())
            .finish();
        let resp = client
            .post(sts_url)
            .header("content-type", "application/x-www-form-urlencoded")
            .body(form_body)
            .send()
            .map_err(|e| format!("STS AssumeRoleWithWebIdentity failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("STS returned status {}", resp.status()));
        }
        let body = resp
            .text()
            .map_err(|e| format!("failed to read STS response: {e}"))?;
        let access_key_id = extract_tag(&body, "AccessKeyId")
            .ok_or_else(|| "STS response missing AccessKeyId".to_owned())?;
        let secret_access_key = extract_tag(&body, "SecretAccessKey")
            .ok_or_else(|| "STS response missing SecretAccessKey".to_owned())?;
        let session_token = extract_tag(&body, "SessionToken");
        Ok(S3Credentials {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

/// EC2 Instance Metadata Service v2 (IMDSv2) credential provider.
#[derive(Clone, Debug, Default)]
pub struct ImdsV2Credentials;

impl CredentialsProvider for ImdsV2Credentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        let client = runnel_http::hardened_blocking_client(&runnel_http::HardenedOptions {
            https_only: false,
            connect_timeout: Some(Duration::from_secs(2)),
            read_timeout: Some(Duration::from_secs(2)),
            ..runnel_http::HardenedOptions::https()
        })
        .map_err(|_| "failed to build IMDSv2 client".to_owned())?;

        let token = client
            .put("http://169.254.169.254/latest/api/token")
            .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
            .send()
            .map_err(|e| format!("IMDSv2 token request failed: {e}"))?
            .text()
            .map_err(|e| format!("IMDSv2 token read failed: {e}"))?;

        let role = client
            .get("http://169.254.169.254/latest/meta-data/iam/security-credentials/")
            .header("X-aws-ec2-metadata-token", &token)
            .send()
            .map_err(|e| format!("IMDSv2 role list failed: {e}"))?
            .text()
            .map_err(|e| format!("IMDSv2 role read failed: {e}"))?;
        let role_name = role.lines().next().unwrap_or("").trim();
        if role_name.is_empty() {
            return Err("IMDSv2 returned no IAM role".to_owned());
        }

        let creds_text = client
            .get(format!(
                "http://169.254.169.254/latest/meta-data/iam/security-credentials/{role_name}"
            ))
            .header("X-aws-ec2-metadata-token", &token)
            .send()
            .map_err(|e| format!("IMDSv2 credentials request failed: {e}"))?
            .text()
            .map_err(|e| format!("IMDSv2 credentials read failed: {e}"))?;
        let creds_json: serde_json::Value = serde_json::from_str(&creds_text)
            .map_err(|e| format!("IMDSv2 credentials JSON parse failed: {e}"))?;

        let access_key_id = creds_json["AccessKeyId"]
            .as_str()
            .ok_or_else(|| "IMDSv2 missing AccessKeyId".to_owned())?
            .to_owned();
        let secret_access_key = creds_json["SecretAccessKey"]
            .as_str()
            .ok_or_else(|| "IMDSv2 missing SecretAccessKey".to_owned())?
            .to_owned();
        let session_token = creds_json["Token"].as_str().map(str::to_owned);
        Ok(S3Credentials {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

/// Standard AWS credential chain: Environment -> Shared Config -> Web Identity -> IMDSv2.
#[derive(Clone, Debug, Default)]
pub struct DefaultCredentialsChain;

impl CredentialsProvider for DefaultCredentialsChain {
    fn credentials(&self) -> Result<S3Credentials, String> {
        if let Ok(c) = EnvCredentials.credentials() {
            return Ok(c);
        }
        if let Ok(c) = SharedConfigCredentials::default().credentials() {
            return Ok(c);
        }
        if let Ok(c) = WebIdentityCredentials.credentials() {
            return Ok(c);
        }
        ImdsV2Credentials.credentials()
    }
}

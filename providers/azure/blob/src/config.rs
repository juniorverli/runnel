//! The settings of an `azure_blob` destination document that the shared object rules do not read,
//! and the client they name. The container is the destination's namespace; the rest of the
//! document is the object contract's.
use runnel_azure_blob_client::{
    AzureBlobClient, BlobCredential, BlobEndpoint, ManagedIdentity, WorkloadIdentity,
    valid_account_name,
};
use runnel_core::Diagnostic;
use runnel_core::InsecureHttpHosts;
use runnel_core::execution::ExecutionError;
use runnel_http::{ClientSettings, EgressPolicy};
use serde_json::Value;

/// The document field that names the storage account.
pub const ACCOUNT_FIELD: &str = "account";
/// The document field that names the container: the destination's data namespace.
pub const CONTAINER_FIELD: &str = "container";
/// The fields of this destination beside the object fields.
pub const AZURE_FIELDS: &[&str] = &[
    CONTAINER_FIELD,
    ACCOUNT_FIELD,
    "endpoint",
    "allow_insecure_loopback",
    "auth",
    "secret",
    "client_id",
];
/// The object fields that name a bucket or a raw path, which this destination does not use. The
/// `table` and `iceberg` fields are used: an Iceberg table lives in the container, at an `abfss://`
/// location that names the container and the storage account.
pub const EXCLUDED_OBJECT_FIELDS: &[&str] = &["bucket", "raw_path"];

const CONFIG_INVALID: &str = "RNL-DESTINATION-CONFIG-INVALID";
const CONTAINER_INVALID: &str = "RNL-DESTINATION-BUCKET-INVALID";
const SECRET_REQUIRED: &str = "RNL-SECRET-REFERENCE-REQUIRED";
const SECRET_INVALID: &str = "RNL-SECRET-REFERENCE-INVALID";

/// How requests to the Blob service are authorized.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthKind {
    /// The account key, held by a secret reference.
    SharedKey,
    /// A shared access signature query, held by a secret reference.
    SharedAccessSignature,
    /// Microsoft Entra ID through a federated token file (Kubernetes workload identity).
    WorkloadIdentity,
    /// Microsoft Entra ID through the instance metadata service.
    ManagedIdentity,
}

impl AuthKind {
    fn parse(text: &str) -> Option<Self> {
        match text {
            "shared_key" => Some(Self::SharedKey),
            "sas" => Some(Self::SharedAccessSignature),
            "workload_identity" => Some(Self::WorkloadIdentity),
            "managed_identity" => Some(Self::ManagedIdentity),
            _ => None,
        }
    }
}

/// The settings of an `azure_blob` destination, read from its document.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AzureBlobConfig {
    container: String,
    account: String,
    endpoint: Option<String>,
    allow_insecure_loopback: bool,
    auth: AuthKind,
    secret: Option<String>,
    client_id: Option<String>,
}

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

/// Whether `name` is a container name: 3 to 63 characters, lowercase letters, digits and hyphens,
/// starting and ending with a letter or a digit, with no two hyphens in a row.
pub fn valid_container_name(name: &str) -> bool {
    let bytes = name.as_bytes();
    (3..=63).contains(&bytes.len())
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'-')
        && bytes.first().is_some_and(|byte| *byte != b'-')
        && bytes.last().is_some_and(|byte| *byte != b'-')
        && !name.contains("--")
}

impl AzureBlobConfig {
    /// Reads and checks the settings of a destination document.
    ///
    /// # Errors
    /// The diagnostic of the first field that is missing or invalid, with its path in the document.
    pub fn parse(document: &Value) -> Result<Self, Diagnostic> {
        let text = |field: &str| document.get(field).and_then(Value::as_str);
        let container = text(CONTAINER_FIELD)
            .filter(|container| valid_container_name(container))
            .ok_or_else(|| {
                invalid(
                    CONTAINER_INVALID,
                    "/container",
                    "Azure Blob Storage destination requires a container name of 3 to 63 lowercase letters, digits or hyphens.",
                )
            })?;
        let account = text(ACCOUNT_FIELD)
            .filter(|account| valid_account_name(account))
            .ok_or_else(|| {
                invalid(
                    CONFIG_INVALID,
                    "/account",
                    "Azure Blob Storage destination requires a storage account name of 3 to 24 lowercase letters or digits.",
                )
            })?;
        let endpoint = match document.get("endpoint") {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .ok_or_else(|| {
                        invalid(CONFIG_INVALID, "/endpoint", "endpoint must be a string.")
                    })?
                    .to_owned(),
            ),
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
        if let Some(endpoint) = &endpoint {
            BlobEndpoint::custom(endpoint, account, allow_insecure_loopback).map_err(|_| {
                invalid(
                    CONFIG_INVALID,
                    "/endpoint",
                    "endpoint must be an https origin, or plain http on a loopback address when allow_insecure_loopback is true.",
                )
            })?;
        }
        let auth = match document.get("auth") {
            None => AuthKind::SharedKey,
            Some(value) => value.as_str().and_then(AuthKind::parse).ok_or_else(|| {
                invalid(
                    CONFIG_INVALID,
                    "/auth",
                    "auth must be shared_key, sas, workload_identity or managed_identity.",
                )
            })?,
        };
        let secret = match document.get("secret") {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|reference| runnel_core::secrets::reference_is_valid(reference))
                    .ok_or_else(|| {
                        invalid(
                            SECRET_INVALID,
                            "/secret",
                            "secret must be a secret reference.",
                        )
                    })?
                    .to_owned(),
            ),
        };
        let client_id = match document.get("client_id") {
            None => None,
            Some(value) => Some(
                value
                    .as_str()
                    .filter(|id| !id.is_empty())
                    .ok_or_else(|| {
                        invalid(
                            CONFIG_INVALID,
                            "/client_id",
                            "client_id must be a non-empty string.",
                        )
                    })?
                    .to_owned(),
            ),
        };
        match auth {
            AuthKind::SharedKey | AuthKind::SharedAccessSignature if secret.is_none() => {
                return Err(invalid(
                    SECRET_REQUIRED,
                    "/secret",
                    "shared_key and sas authentication take the account key or the signature from a secret reference.",
                ));
            }
            AuthKind::WorkloadIdentity | AuthKind::ManagedIdentity if secret.is_some() => {
                return Err(invalid(
                    CONFIG_INVALID,
                    "/secret",
                    "secret applies only to shared_key and sas authentication.",
                ));
            }
            _ => {}
        }
        if client_id.is_some() && auth != AuthKind::ManagedIdentity {
            return Err(invalid(
                CONFIG_INVALID,
                "/client_id",
                "client_id applies only to managed_identity authentication.",
            ));
        }
        Ok(Self {
            container: container.to_owned(),
            account: account.to_owned(),
            endpoint,
            allow_insecure_loopback,
            auth,
            secret,
            client_id,
        })
    }

    /// The container: the destination's data namespace.
    pub fn container(&self) -> &str {
        &self.container
    }

    /// The secret reference of the account key or the signature, when the authorization takes one.
    pub fn secret_reference(&self) -> Option<&str> {
        self.secret.as_deref()
    }

    /// The Blob service endpoint: the account's public one, or the custom one the document names.
    ///
    /// # Errors
    /// `Configuration` when the custom endpoint is not acceptable (parsing already refuses it).
    pub fn endpoint(&self) -> Result<BlobEndpoint, ExecutionError> {
        match &self.endpoint {
            None => BlobEndpoint::public(&self.account),
            Some(endpoint) => {
                BlobEndpoint::custom(endpoint, &self.account, self.allow_insecure_loopback)
            }
        }
    }

    /// The client this destination writes through. `egress` gives the egress policy for the one
    /// host the endpoint names; the caller decides what that policy allows in its build.
    ///
    /// # Errors
    /// `Configuration` for an unusable endpoint, `Secret` when the secret the authorization needs is
    /// missing or the identity cannot be read, and `Http` or `Configuration` when the client cannot be built.
    pub fn build_client(
        &self,
        secret: Option<&str>,
        egress: fn(Vec<String>) -> EgressPolicy,
    ) -> Result<AzureBlobClient, ExecutionError> {
        let endpoint = self.endpoint()?;
        let url = url::Url::parse(&endpoint.url("")).map_err(|_| ExecutionError::Configuration)?;
        let host = url
            .host_str()
            .ok_or(ExecutionError::Configuration)?
            .to_owned();
        let mut settings = ClientSettings::new(egress(vec![host.clone()]));
        if endpoint.is_plain_http() {
            let port = url
                .port_or_known_default()
                .ok_or(ExecutionError::Configuration)?;
            let entry = format!("{host}:{port}");
            let hosts = InsecureHttpHosts::parse([entry.as_str()])
                .map_err(|_| ExecutionError::Configuration)?;
            settings = settings.insecure_http_hosts(hosts);
        }
        let credential = self.credential(secret)?;
        AzureBlobClient::new(endpoint, credential, settings)
    }

    fn credential(&self, secret: Option<&str>) -> Result<BlobCredential, ExecutionError> {
        match self.auth {
            AuthKind::SharedKey => {
                BlobCredential::shared_key(&self.account, secret.ok_or(ExecutionError::Secret)?)
            }
            AuthKind::SharedAccessSignature => {
                BlobCredential::shared_access_signature(secret.ok_or(ExecutionError::Secret)?)
            }
            AuthKind::WorkloadIdentity => Ok(BlobCredential::Token(Box::new(
                WorkloadIdentity::from_environment()?,
            ))),
            AuthKind::ManagedIdentity => Ok(BlobCredential::Token(Box::new(ManagedIdentity::new(
                self.client_id.clone(),
            )?))),
        }
    }
}

#[cfg(test)]
#[path = "../tests/unit/config.rs"]
mod tests;

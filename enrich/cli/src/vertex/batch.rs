//! Vertex batch prediction over REST: `batchPredictionJobs` create, list and get, with the same
//! token, hardened client and bounded answers as the model calls ([`VertexModel`]).
//!
//! A job reads a JSONL of `{"request": ...}` lines and writes a JSONL of `{"request": ..., "response":
//! ..., "status": ...}` lines in a folder below its output prefix. Each request carries its call key
//! as the label `enrich_call`, which the output echoes, so an answer is matched by key and not by
//! its place.

use runnel_enrich::{ModelError, ModelErrorKind, ModelRequest, ModelResponse};
use runnel_gcp_auth::GoogleTokenPort;
use serde_json::{Value, json};

use super::{VertexModel, parse_generation, response_validator, valid_component};
use crate::batch::port::{BatchPort, JobHandle, JobSpec, JobState, JobStatus};

/// The label that carries the call key of a request.
pub const CALL_LABEL: &str = "enrich_call";
/// The most jobs one search for a name reads.
const FIND_PAGE_SIZE: u32 = 20;

impl<A: GoogleTokenPort> VertexModel<A> {
    fn parent(&self) -> String {
        format!(
            "{}/projects/{}/locations/{}",
            self.root, self.config.project, self.config.location
        )
    }

    fn jobs_url(&self) -> String {
        format!("{}/batchPredictionJobs", self.parent())
    }

    /// A job name the provider returned, when it is a job of this project and location. The provider
    /// writes the project as its ID or as its number (digits), so both are this project.
    fn job_name(&self, value: &Value) -> Result<String, ModelError> {
        let invalid = || ModelError::new(ModelErrorKind::InvalidOutput);
        let name = value["name"].as_str().ok_or_else(invalid)?;
        let (project, rest) = name
            .strip_prefix("projects/")
            .and_then(|rest| rest.split_once('/'))
            .ok_or_else(invalid)?;
        let numbered = !project.is_empty() && project.bytes().all(|byte| byte.is_ascii_digit());
        if project != self.config.project && !numbered {
            return Err(invalid());
        }
        let location_prefix = format!("locations/{}/batchPredictionJobs/", self.config.location);
        let id = rest.strip_prefix(&location_prefix).ok_or_else(invalid)?;
        let plain = !id.is_empty()
            && id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
        plain.then(|| name.to_owned()).ok_or_else(invalid)
    }

    fn uri_is_acceptable(&self, uri: &str) -> bool {
        match uri.split_once("://") {
            Some(("gs", rest)) => !rest.is_empty() && !uri.chars().any(char::is_control),
            Some(("file", rest)) => self.loopback && rest.starts_with('/'),
            _ => false,
        }
    }
}

impl<A: GoogleTokenPort + Send> BatchPort for VertexModel<A> {
    fn create(&mut self, spec: &JobSpec<'_>) -> Result<JobHandle, ModelError> {
        let invalid = || ModelError::new(ModelErrorKind::InvalidRequest);
        if !valid_component(spec.model)
            || !self.uri_is_acceptable(spec.input_uri)
            || !self.uri_is_acceptable(spec.output_prefix)
        {
            return Err(invalid());
        }
        let body = json!({
            "displayName": spec.display_name,
            "model": format!("publishers/google/models/{}", spec.model),
            "inputConfig": {"instancesFormat": "jsonl", "gcsSource": {"uris": [spec.input_uri]}},
            "outputConfig": {"predictionsFormat": "jsonl",
                "gcsDestination": {"outputUriPrefix": spec.output_prefix}},
        });
        let url = self.jobs_url();
        let created = self.send(reqwest::Method::POST, url, Some(&body))?;
        Ok(JobHandle {
            name: self.job_name(&created)?,
        })
    }

    fn find(&mut self, display_name: &str) -> Result<Option<JobHandle>, ModelError> {
        let invalid = || ModelError::new(ModelErrorKind::InvalidRequest);
        // The name is ours (letters, digits, `-` and `_`): it goes into a filter unquoted by nothing
        // but the quotes of the filter itself.
        if display_name.is_empty()
            || !display_name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(invalid());
        }
        let url = format!(
            "{}?pageSize={FIND_PAGE_SIZE}&filter=display_name%3D%22{display_name}%22",
            self.jobs_url()
        );
        let listed = self.send(reqwest::Method::GET, url, None)?;
        for job in listed["batchPredictionJobs"]
            .as_array()
            .into_iter()
            .flatten()
        {
            if job["displayName"] == display_name {
                return Ok(Some(JobHandle {
                    name: self.job_name(job)?,
                }));
            }
        }
        Ok(None)
    }

    fn status(&mut self, job: &JobHandle) -> Result<JobStatus, ModelError> {
        let url = format!("{}/{}", self.root, job.name);
        let found = self.send(reqwest::Method::GET, url, None)?;
        if self.job_name(&found)? != job.name {
            return Err(ModelError::new(ModelErrorKind::InvalidOutput));
        }
        let state = match found["state"].as_str() {
            Some("JOB_STATE_SUCCEEDED" | "JOB_STATE_PARTIALLY_SUCCEEDED") => JobState::Succeeded,
            Some("JOB_STATE_EXPIRED") => JobState::Expired,
            Some("JOB_STATE_FAILED" | "JOB_STATE_CANCELLED" | "JOB_STATE_CANCELLING") => {
                JobState::Failed
            }
            Some(
                "JOB_STATE_QUEUED" | "JOB_STATE_PENDING" | "JOB_STATE_RUNNING" | "JOB_STATE_PAUSED"
                | "JOB_STATE_UPDATING",
            ) => JobState::Running,
            _ => return Err(ModelError::new(ModelErrorKind::InvalidOutput)),
        };
        let output_dir = found["outputInfo"]["gcsOutputDirectory"]
            .as_str()
            .filter(|dir| self.uri_is_acceptable(dir))
            .map(str::to_owned);
        Ok(JobStatus { state, output_dir })
    }

    fn input_line(&self, request: &ModelRequest, key: &str) -> Result<String, ModelError> {
        let mut body = self.generate_body(request)?;
        body["labels"][CALL_LABEL] = json!(key);
        serde_json::to_string(&json!({ "request": body }))
            .map_err(|_| ModelError::new(ModelErrorKind::InvalidRequest))
    }

    fn line_key(&self, line: &Value) -> Option<String> {
        line["request"]["labels"][CALL_LABEL]
            .as_str()
            .map(str::to_owned)
    }

    fn answer(&self, line: &Value, schema: &Value) -> Result<ModelResponse, ModelError> {
        let validator = response_validator(schema)?;
        if line["status"]
            .as_str()
            .is_some_and(|status| !status.is_empty())
            || line["response"].is_null()
        {
            return Err(ModelError::new(ModelErrorKind::Permanent));
        }
        parse_generation(&line["response"], &validator, self.config.pricing)
    }
}

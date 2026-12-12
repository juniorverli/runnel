//! The batch prediction port of the stage: the calls it makes to the provider's job API, and the two
//! functions that turn a request into a line of a job's input and a line of its output into an
//! answer. Vertex is the adapter ([`crate::vertex`]); the stage knows no HTTP.

use runnel_enrich::{ModelError, ModelRequest, ModelResponse};
use serde_json::Value;

/// What one job is made of: its name, where it reads its requests and where it writes its answers.
#[derive(Clone, Copy, Debug)]
pub struct JobSpec<'a> {
    /// The fixed name of the job, derived from its record, so that a job created before its record
    /// was updated can be found again.
    pub display_name: &'a str,
    /// The model used for every request in this job.
    pub model: &'a str,
    pub input_uri: &'a str,
    /// The prefix of the output: the provider writes its files in a folder below it.
    pub output_prefix: &'a str,
}

/// A job the provider holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobHandle {
    /// The provider's name of the job (the resource name), as the status calls take it.
    pub name: String,
}

/// Where a job is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobState {
    /// Queued, pending or running.
    Running,
    /// Finished: every answer, or some of them, are in the output.
    Succeeded,
    /// Failed or cancelled: there is no output to read.
    Failed,
    /// The provider's time limit passed: there is no output to read.
    Expired,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobStatus {
    pub state: JobState,
    /// The folder of the output, once the job has one, inside the spec's output prefix.
    pub output_dir: Option<String>,
}

/// The provider's batch API.
pub trait BatchPort: Send {
    /// Creates the job.
    fn create(&mut self, spec: &JobSpec<'_>) -> Result<JobHandle, ModelError>;
    /// The job with `display_name`, when the provider holds one.
    fn find(&mut self, display_name: &str) -> Result<Option<JobHandle>, ModelError>;
    fn status(&mut self, job: &JobHandle) -> Result<JobStatus, ModelError>;
    /// The line of the job's input that carries `request`, named by `key` so that its answer can be
    /// matched back.
    fn input_line(&self, request: &ModelRequest, key: &str) -> Result<String, ModelError>;
    /// The key of the request an output line answers, when the line names one.
    fn line_key(&self, line: &Value) -> Option<String>;
    /// The answer an output line holds, checked against `schema` and priced.
    fn answer(&self, line: &Value, schema: &Value) -> Result<ModelResponse, ModelError>;
}

use super::read_window::{BufferedPage, PageFlow, Window};
use super::reset::SplitCursor;
use super::*;
use crate::execution::Stream;
use chrono::{DateTime, Utc};

#[cfg(test)]
#[path = "../../../tests/unit/execution/tests/async_capacity.rs"]
mod capacity_tests;

#[derive(Clone, Copy, PartialEq, Eq)]
enum AsyncRequestPhase {
    Creation,
    Polling,
    DownloadTarget,
    Download,
    Abort,
}

fn rotating_static_credentials(
    auth: Option<&super::super::auth::Authenticator>,
    rotating_keys: &BTreeSet<String>,
) -> Vec<String> {
    use super::super::auth::{Authenticator, BasicPassword, BasicUser, TokenPart};
    let mut keys = match auth {
        Some(Authenticator::Bearer { token }) => vec![token.clone()],
        Some(Authenticator::ApiKeyBody { key, .. }) => vec![key.clone()],
        Some(Authenticator::ApiKey { parts, .. }) => parts
            .iter()
            .filter_map(|part| match part {
                TokenPart::Secret(key) => Some(key.clone()),
                TokenPart::Text(_) => None,
            })
            .collect(),
        Some(Authenticator::Basic { username, password }) => {
            let mut keys = Vec::new();
            if let BasicUser::Config(key) = username {
                keys.push(key.clone());
            }
            if let Some(BasicPassword::Config(key)) = password {
                keys.push(key.clone());
            }
            keys
        }
        _ => Vec::new(),
    };
    keys.retain(|key| rotating_keys.contains(key));
    keys.sort();
    keys.dedup();
    keys
}

/// Reserve the response before the request quota, refunding it if that quota refuses the call.
fn reserve_async_request<'a>(
    usage: &super::super::concurrency::RunUsage,
    limits: &Limits,
    reservation: super::super::concurrency::ResponseReservation<'a>,
) -> Result<super::super::concurrency::ResponseReservation<'a>> {
    usage.reserve_request(limits.requests)?;
    Ok(reservation)
}

mod request;
use request::bounded_send;

/// What a finished job's download gave the window that reads it.
pub(super) struct AsyncDownload<'p> {
    /// The download's body: all of a single file, or the first page of a paged download.
    pub(super) body: Vec<u8>,
    /// Set for a paged download: how to ask for the pages after the first.
    pub(super) paging: Option<PagedDownload<'p>>,
}

/// An open paged download: the job's results are read one page at a time, each page going to the
/// sink before the next is asked for, so memory follows the page and not the job.
pub(super) struct PagedDownload<'p> {
    plan: &'p super::super::plan::AsyncRetrieverPlan,
    /// Where the records of a download page sit.
    records_path: &'p [String],
    /// The headers of the first page, which the body of the download is.
    first_headers: BTreeMap<String, String>,
    job_id: String,
    target: String,
    /// The download requester's token, primed with the job's other requesters'.
    token: Option<super::super::auth::Token>,
}

/// The first page of a paged download, noted by the download step of the job.
struct FirstPage {
    headers: BTreeMap<String, String>,
    job_id: String,
    target: String,
}

/// `{path[0]: {path[1]: ... [records]}}`: the shape a page's records take for the stream's own
/// record selector, as the pages of a paged download once were joined into one document.
fn records_document(path: &[String], records: Vec<Value>) -> Value {
    path.iter().rev().fold(Value::Array(records), |inner, key| {
        let mut object = Map::new();
        object.insert(key.clone(), inner);
        Value::Object(object)
    })
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    pub(super) fn run_async_retriever<'p>(
        &mut self,
        async_plan: &'p super::super::plan::AsyncRetrieverPlan,
        stream_index: usize,
        partition: &Map<String, Value>,
        interval: &Map<String, Value>,
        state: &Map<String, Value>,
    ) -> Result<Option<AsyncDownload<'p>>> {
        let run_id = self
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::SourceJobControl)?
            .source_job_run_id()
            .map(str::to_owned)
            .ok_or(ExecutionError::SourceJobControl)?;
        let now = self.now;
        let failed_retry_wait = if let Some(key) = &async_plan.failed_retry_wait_config_key {
            let value = self.config.get(key).ok_or(ExecutionError::Configuration)?;
            let seconds = value
                .as_u64()
                .or_else(|| value.as_str().and_then(|value| value.parse().ok()))
                .filter(|seconds: &u64| (1..=86_400).contains(seconds))
                .ok_or(ExecutionError::Configuration)?;
            Duration::from_secs(seconds)
        } else {
            async_plan.failed_retry_wait
        };
        let creation_digest = |config: &Map<String, Value>| -> Result<String> {
            let context = Context {
                config,
                partition,
                interval,
                state,
                now,
            };
            let request = async_plan
                .creation
                .request(&context, &PageState::default(), None)?;
            let shape = serde_json::json!({
                "url":request.url,
                "method":request.method.as_str(),
                "headers":request.headers,
                "body":request.body,
                "json_rpc_id":request.json_rpc_id,
            });
            let bytes = super::super::numeric_identity::legacy_identity_bytes(&shape)?;
            Ok(crate::digest::sha256_hex(bytes))
        };
        let request_digest = creation_digest(&self.config)?;
        let partition_bytes = super::super::numeric_identity::legacy_identity_bytes(
            &Value::Object(partition.clone()),
        )?;
        let partition_key = crate::digest::sha256_hex(partition_bytes);
        let selection_index = self
            .plan
            .selected
            .iter()
            .position(|selected| *selected == stream_index)
            .ok_or(ExecutionError::Configuration)?;
        let mut identity = super::super::source_job::SourceJobIdentity {
            run_id,
            stream_key: self
                .plan
                .selected_stream_keys
                .get(selection_index)
                .cloned()
                .ok_or(ExecutionError::Configuration)?,
            partition_key,
            request_digest,
        };
        let rotating_creation_keys = rotating_static_credentials(
            async_plan.creation.auth.as_ref(),
            &self.plan.rotating_keys,
        );
        let locator_key = if rotating_creation_keys.is_empty() {
            None
        } else {
            let mut normalized = self.config.clone();
            let mut credential_secrets = BTreeMap::new();
            for (index, key) in rotating_creation_keys.iter().enumerate() {
                if !crate::secret_paths::insert(
                    &mut normalized,
                    key,
                    Value::String(format!("runnelrotating{index}")),
                ) {
                    return Err(ExecutionError::Configuration);
                }
                let resource = self
                    .plan
                    .secrets
                    .resource(key)
                    .ok_or(ExecutionError::Configuration)?;
                let secret = crate::secrets::secret_of(resource);
                credential_secrets.insert(key.clone(), secret);
            }
            Some(super::super::source_job::async_job_locator_key(
                &identity,
                &creation_digest(&normalized)?,
                &credential_secrets,
            )?)
        };
        let located = if let Some(key) = &locator_key {
            let timeout = self.remaining()?;
            super::super::source_job::read_async_job_locator(
                self.lease_supervisor
                    .as_deref_mut()
                    .ok_or(ExecutionError::SourceJobControl)?,
                self.clock,
                self.cancellation,
                key,
                &identity,
                timeout,
            )?
        } else {
            None
        };
        let has_locator = located.is_some();
        if let Some(located) = located {
            identity = located;
        }
        let run_remaining = self
            .limits
            .elapsed
            .checked_sub(self.clock.elapsed().saturating_sub(self.start))
            .filter(|remaining| !remaining.is_zero())
            .ok_or(ExecutionError::Deadline)?;
        let preflight = super::super::source_job::async_job_preflight(
            self.lease_supervisor
                .as_deref_mut()
                .ok_or(ExecutionError::SourceJobControl)?,
            self.clock,
            self.cancellation,
            &identity,
            run_remaining,
        )?;
        use super::super::source_job::AsyncJobPreflight;
        if has_locator && preflight == AsyncJobPreflight::Absent {
            return Err(ExecutionError::SourceJobControl);
        }
        if !has_locator
            && preflight != AsyncJobPreflight::Absent
            && let Some(key) = &locator_key
        {
            let timeout = self.remaining()?;
            super::super::source_job::record_async_job_locator(
                self.lease_supervisor
                    .as_deref_mut()
                    .ok_or(ExecutionError::SourceJobControl)?,
                self.clock,
                self.cancellation,
                key,
                &identity,
                timeout,
            )?;
        }
        match preflight {
            AsyncJobPreflight::Skipped => return Ok(None),
            AsyncJobPreflight::Creating => return Err(ExecutionError::SourceJobControl),
            AsyncJobPreflight::Failed => return Err(ExecutionError::Response),
            _ => {}
        }
        let max_polls = self.limits.pages.saturating_sub(self.usage.async_polls());
        let max_bytes = self.limits.response_bytes;
        if max_polls == 0 || max_bytes == 0 {
            return Err(ExecutionError::Budget);
        }
        // Resolve durable terminal/ambiguous outcomes before a token exchange.
        // Active phases still obtain their tokens while `self` is whole; a
        // token that expires before dispatch fails instead of sending without it.
        let aux: Vec<&Stream> = [
            Some(&*async_plan.creation),
            Some(&*async_plan.polling),
            async_plan.download_target_requester.as_deref(),
            async_plan.abort_requester.as_deref(),
            async_plan.delete_requester.as_deref(),
            Some(&*async_plan.download),
        ]
        .into_iter()
        .flatten()
        .collect();
        let primed = self.prime_tokens(&aux)?;
        // A rotating auxiliary authenticator can update config used by the
        // creation request's static auth. Fresh work hashes the request it will
        // send. Existing jobs keep their original identity through refresh,
        // including a failed job whose retry has not yet been claimed.
        if preflight == AsyncJobPreflight::Absent {
            identity.request_digest = creation_digest(&self.config)?;
            if let Some(key) = &locator_key {
                let timeout = self.remaining()?;
                super::super::source_job::record_async_job_locator(
                    self.lease_supervisor
                        .as_deref_mut()
                        .ok_or(ExecutionError::SourceJobControl)?,
                    self.clock,
                    self.cancellation,
                    key,
                    &identity,
                    timeout,
                )?;
            }
        }
        let authorize_aux = |stream: &Stream,
                             at: DateTime<Utc>,
                             context: &Context<'_>,
                             request: &mut HttpRequest|
         -> Result<Option<DateTime<Utc>>> {
            let Some(auth) = stream.auth.as_ref().filter(|auth| auth.dynamic()) else {
                return Ok(None);
            };
            let position = aux
                .iter()
                .position(|candidate| std::ptr::eq(*candidate, stream))
                .ok_or(ExecutionError::Configuration)?;
            let token = primed
                .iter()
                .find(|(index, _)| *index == position)
                .map(|(_, token)| token)
                .ok_or(ExecutionError::Configuration)?;
            if !token.fresh(at) {
                return Err(ExecutionError::AsyncTokenExpired);
            }
            super::super::auth::apply_token(auth, &token.value, context, request)?;
            Ok(token.refresh_at)
        };
        // Authentication consumes the same run deadline as provider requests.
        let run_deadline = self
            .limits
            .elapsed
            .checked_sub(self.clock.elapsed().saturating_sub(self.start))
            .filter(|remaining| !remaining.is_zero())
            .ok_or(ExecutionError::Deadline)?;
        let job_deadline = run_deadline.min(async_plan.job_timeout);
        let supervisor = self
            .lease_supervisor
            .as_deref_mut()
            .ok_or(ExecutionError::SourceJobControl)?;
        let limits = self.limits;
        let config = self.config.clone();
        let http = RefCell::new(&mut *self.http);
        let report = RefCell::new(&mut self.report);
        let usage = &self.usage;
        let retry_delay = &self.retry_delay;
        let budget = self.plan.budget.as_ref();
        let budget_state = &self.budget;
        #[cfg(feature = "otel")]
        let metric_stream = self.plan.streams[stream_index].metric_stream.as_str();
        let observation = self.plan.request_observer.as_deref().map(|observer| {
            (
                observer,
                self.plan.streams[stream_index].metric_stream.as_str(),
            )
        });
        let cancellation = self.cancellation;
        let pending_cleanup = RefCell::new(None);
        let first_page = RefCell::new(None);

        let result = super::super::source_job::execute_async_job_with_context(
            supervisor,
            self.clock,
            cancellation,
            identity,
            &async_plan.statuses,
            job_deadline,
            run_deadline,
            failed_retry_wait,
            async_plan.poll_interval,
            max_polls,
            super::super::limits::async_report_bytes(limits, 0),
            async_plan.download_by_id,
            |control, clock, timeout| {
                let context = Context {
                    config: &config,
                    partition,
                    interval,
                    state,
                    now,
                };
                let mut request =
                    async_plan
                        .creation
                        .request(&context, &PageState::default(), None)?;
                let auth_refresh_at =
                    authorize_aux(&async_plan.creation, clock.now(), &context, &mut request)?;
                let response = bounded_send(
                    #[cfg(feature = "otel")]
                    metric_stream,
                    observation,
                    control,
                    clock,
                    cancellation,
                    budget,
                    budget_state,
                    &mut **http.borrow_mut(),
                    &mut report.borrow_mut(),
                    usage,
                    limits,
                    &request,
                    AsyncRequestPhase::Creation,
                    &async_plan.creation.rules,
                    retry_delay,
                    max_bytes,
                    timeout,
                    auth_refresh_at,
                )?;
                let json = async_plan.response_decoder.decode(
                    &response.body,
                    1,
                    limits.response_bytes,
                    &mut 0,
                )?;
                if async_plan.creation_id_path.is_empty() {
                    return Ok("job".to_owned());
                }
                let job_id = value_at_path(&json, &async_plan.creation_id_path)
                    .ok_or(ExecutionError::Response)?;
                crate::expression::scalar(job_id)
            },
            |control, clock, job_id, timeout| {
                usage.reserve_async_poll(limits.pages)?;
                let mut poll_config = config.clone();
                poll_config.insert(
                    async_plan.request_context_key.clone(),
                    Value::String(job_id.into()),
                );
                let context = Context {
                    config: &poll_config,
                    partition,
                    interval,
                    state,
                    now,
                };
                let mut request =
                    async_plan
                        .polling
                        .request(&context, &PageState::default(), None)?;
                let auth_refresh_at =
                    authorize_aux(&async_plan.polling, clock.now(), &context, &mut request)?;
                let response = bounded_send(
                    #[cfg(feature = "otel")]
                    metric_stream,
                    observation,
                    control,
                    clock,
                    cancellation,
                    budget,
                    budget_state,
                    &mut **http.borrow_mut(),
                    &mut report.borrow_mut(),
                    usage,
                    limits,
                    &request,
                    AsyncRequestPhase::Polling,
                    &async_plan.polling.rules,
                    retry_delay,
                    max_bytes,
                    timeout,
                    auth_refresh_at,
                )?;
                let json = async_plan.response_decoder.decode(
                    &response.body,
                    1,
                    limits.response_bytes,
                    &mut 0,
                )?;
                let status = value_at_path(&json, &async_plan.status_path)
                    .ok_or(ExecutionError::Response)?;
                let status = crate::expression::scalar(status)?;
                let download_target = if async_plan.statuses.classify(&status)?
                    == super::super::source_job::SourceJobStatus::Completed
                {
                    let target_response = if let Some(target_requester) =
                        &async_plan.download_target_requester
                    {
                        let mut target_config = config.clone();
                        for path in &async_plan.target_response_paths {
                            let value =
                                value_at_path(&json, path).ok_or(ExecutionError::Response)?;
                            let value = crate::expression::scalar(value)?;
                            let key =
                                super::super::compile_async::polling_response_config_key(path)?;
                            target_config.insert(key, Value::String(value));
                        }
                        let context = Context {
                            config: &target_config,
                            partition,
                            interval,
                            state,
                            now,
                        };
                        let mut request =
                            target_requester.request(&context, &PageState::default(), None)?;
                        let auth_refresh_at =
                            authorize_aux(target_requester, clock.now(), &context, &mut request)?;
                        let response = bounded_send(
                            #[cfg(feature = "otel")]
                            metric_stream,
                            observation,
                            control,
                            clock,
                            cancellation,
                            budget,
                            budget_state,
                            &mut **http.borrow_mut(),
                            &mut report.borrow_mut(),
                            usage,
                            limits,
                            &request,
                            AsyncRequestPhase::DownloadTarget,
                            &target_requester.rules,
                            retry_delay,
                            max_bytes,
                            timeout,
                            auth_refresh_at,
                        )?;
                        async_plan.response_decoder.decode(
                            &response.body,
                            1,
                            limits.response_bytes,
                            &mut 0,
                        )?
                    } else {
                        json
                    };
                    let target = match &async_plan.target_path {
                        Some(path) => value_at_path(&target_response, path)
                            .and_then(Value::as_str)
                            .ok_or(ExecutionError::Response)?,
                        // The job's own id: what the creation response gave.
                        None => job_id,
                    };
                    // Refused before it is stored for recovery, not only before it is used.
                    // An id names no host: the manifest alone fixes where the request goes.
                    if !async_plan.download_by_id {
                        async_plan.download_origins.check(target)?;
                    }
                    Some(target.to_owned())
                } else {
                    None
                };
                Ok(super::super::source_job::AsyncPollResult {
                    status,
                    download_target,
                })
            },
            |control, clock, job_id, target, download_limit, timeout| {
                // Before the request is built: a recovered job's stored target is checked too.
                if !async_plan.download_by_id {
                    async_plan.download_origins.check(target)?;
                }
                let mut download_config = config.clone();
                download_config.insert(
                    "__runnel_async_download_target".into(),
                    Value::String(target.into()),
                );
                // A download requester may read the creation response's id too.
                download_config.insert(
                    async_plan.request_context_key.clone(),
                    Value::String(job_id.into()),
                );
                let context = Context {
                    config: &download_config,
                    partition,
                    interval,
                    state,
                    now,
                };
                let mut downloader = (*async_plan.download).clone();
                downloader.async_retriever = None;
                if !async_plan.download_by_id {
                    // The target comes from the provider: reference it as a value
                    // instead of parsing it, so `{{ ... }}` in it is never evaluated
                    // against the configuration.
                    downloader.url = crate::expression::Template::parse(
                        "{{ config['__runnel_async_download_target'] }}",
                    )?;
                    downloader.path = crate::expression::Template::parse("")?;
                }
                let body = if async_plan.paged_download.is_some() {
                    // The first page is asked for here, so a download the provider answers with an
                    // ignored status ends the job as it always did. The pages after it are read
                    // by the window, one at a time (see `read_paged_download`).
                    if downloader.pagination.is_none() {
                        return Err(ExecutionError::Configuration);
                    }
                    let page_limit = download_limit.min(limits.response_bytes);
                    usage.reserve_async_poll(limits.pages)?;
                    let mut request = downloader.request(&context, &PageState::default(), None)?;
                    let auth_refresh_at =
                        authorize_aux(&async_plan.download, clock.now(), &context, &mut request)?;
                    let response = bounded_send(
                        #[cfg(feature = "otel")]
                        metric_stream,
                        observation,
                        control,
                        clock,
                        cancellation,
                        budget,
                        budget_state,
                        &mut **http.borrow_mut(),
                        &mut report.borrow_mut(),
                        usage,
                        limits,
                        &request,
                        AsyncRequestPhase::Download,
                        &async_plan.download.rules,
                        retry_delay,
                        page_limit,
                        timeout,
                        auth_refresh_at,
                    )?;
                    *first_page.borrow_mut() = Some(FirstPage {
                        headers: response.headers,
                        job_id: job_id.into(),
                        target: target.into(),
                    });
                    response.body
                } else {
                    let mut request = downloader.request(&context, &PageState::default(), None)?;
                    let auth_refresh_at =
                        authorize_aux(&async_plan.download, clock.now(), &context, &mut request)?;
                    bounded_send(
                        #[cfg(feature = "otel")]
                        metric_stream,
                        observation,
                        control,
                        clock,
                        cancellation,
                        budget,
                        budget_state,
                        &mut **http.borrow_mut(),
                        &mut report.borrow_mut(),
                        usage,
                        limits,
                        &request,
                        AsyncRequestPhase::Download,
                        &async_plan.download.rules,
                        retry_delay,
                        download_limit,
                        timeout,
                        auth_refresh_at,
                    )?
                    .body
                };
                if let Some(requester) = &async_plan.delete_requester {
                    let mut delete_config = config.clone();
                    delete_config.insert(
                        async_plan.request_context_key.clone(),
                        Value::String(job_id.into()),
                    );
                    let context = Context {
                        config: &delete_config,
                        partition,
                        interval,
                        state,
                        now,
                    };
                    let mut request = requester.request(&context, &PageState::default(), None)?;
                    authorize_aux(requester, clock.now(), &context, &mut request)?;
                    *pending_cleanup.borrow_mut() = Some(request);
                }
                Ok(body)
            },
            |control, clock, job_id, timeout| {
                let Some(requester) = &async_plan.abort_requester else {
                    return Ok(());
                };
                let mut abort_config = config.clone();
                abort_config.insert(
                    async_plan.request_context_key.clone(),
                    Value::String(job_id.into()),
                );
                let context = Context {
                    config: &abort_config,
                    partition,
                    interval,
                    state,
                    now,
                };
                let mut request = requester.request(&context, &PageState::default(), None)?;
                let auth_refresh_at =
                    authorize_aux(requester, clock.now(), &context, &mut request)?;
                bounded_send(
                    #[cfg(feature = "otel")]
                    metric_stream,
                    observation,
                    control,
                    clock,
                    cancellation,
                    budget,
                    budget_state,
                    &mut **http.borrow_mut(),
                    &mut report.borrow_mut(),
                    usage,
                    limits,
                    &request,
                    AsyncRequestPhase::Abort,
                    &requester.rules,
                    retry_delay,
                    max_bytes,
                    timeout,
                    auth_refresh_at,
                )?;
                Ok(())
            },
        );
        let body = result?;
        if body.is_some()
            && let Some(request) = pending_cleanup.into_inner()
        {
            let rules = async_plan
                .delete_requester
                .as_ref()
                .map_or_else(Vec::new, |requester| requester.rules.clone());
            self.async_cleanup_requests
                .push(super::super::runner::AsyncCleanupRequest {
                    #[cfg(feature = "otel")]
                    stream: metric_stream.to_owned(),
                    request,
                    rules,
                    memory: std::sync::Arc::clone(self.usage.memory()),
                });
        }
        let Some(body) = body else { return Ok(None) };
        let paging = match (first_page.into_inner(), &async_plan.paged_download) {
            (Some(first), Some(records_path)) => {
                let position = aux
                    .iter()
                    .position(|candidate| std::ptr::eq(*candidate, &*async_plan.download));
                let token = position.and_then(|position| {
                    primed
                        .into_iter()
                        .find(|(index, _)| *index == position)
                        .map(|(_, token)| token)
                });
                Some(PagedDownload {
                    plan: async_plan,
                    records_path,
                    first_headers: first.headers,
                    job_id: first.job_id,
                    target: first.target,
                    token,
                })
            }
            _ => None,
        };
        Ok(Some(AsyncDownload { body, paging }))
    }
}

impl<H: HttpPort + ?Sized, C: Clock + ?Sized, S: RecordSink + ?Sized> Runner<'_, '_, '_, H, C, S> {
    /// Read a paged download page by page. `first` is the body of the first page; each later page
    /// is asked for only after the records of the one before it reached the sink, so what the run
    /// holds is one page, however many pages the job has. A page is decoded under the run's memory
    /// budget, its records are picked out at the download's path and passed on as the stream's own
    /// page (see [`records_document`]); the paginator reads the page as the provider sent it.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn read_paged_download(
        &mut self,
        window: &Window<'_>,
        interval: &mut Map<String, Value>,
        page_state: &mut PageState,
        split: &mut SplitCursor,
        reset_attempts: &mut usize,
        records_since_reset: &mut usize,
        collected: &mut super::parent_rows::ParentRows,
        first: Vec<u8>,
        paging: PagedDownload<'_>,
    ) -> Result<PageFlow> {
        let observation = self
            .plan
            .request_observer
            .as_deref()
            .map(|observer| (observer, window.stream.metric_stream.as_str()));
        let PagedDownload {
            plan: async_plan,
            records_path,
            first_headers,
            job_id,
            target,
            token,
        } = paging;
        let mut download_config = self.config.clone();
        download_config.insert(
            "__runnel_async_download_target".into(),
            Value::String(target),
        );
        download_config.insert(
            async_plan.request_context_key.clone(),
            Value::String(job_id),
        );
        let mut downloader = (*async_plan.download).clone();
        downloader.async_retriever = None;
        if !async_plan.download_by_id {
            downloader.url = crate::expression::Template::parse(
                "{{ config['__runnel_async_download_target'] }}",
            )?;
            downloader.path = crate::expression::Template::parse("")?;
        }
        let pagination = downloader
            .pagination
            .as_ref()
            .ok_or(ExecutionError::Configuration)?;
        let download_limit = super::super::limits::async_report_bytes(self.limits, 0);
        let page_limit = download_limit.min(self.limits.response_bytes);
        let memory = Arc::clone(self.usage.memory());
        // What the job's earlier pages took out of the record quota: the quota is spent on what
        // the extractor yields, as it was when the pages were joined.
        let records_before = self.usage.records();
        let mut yielded = 0usize;
        let mut page_state_of_download = PageState::default();
        let mut next = Some((first, first_headers));
        let mut counts_page = true;
        loop {
            let (body, headers) = match next.take() {
                Some(page) => page,
                None => {
                    self.usage.reserve_async_poll(self.limits.pages)?;
                    let timeout = self.remaining()?;
                    let context = Context {
                        config: &download_config,
                        partition: window.partition,
                        interval,
                        state: window.state,
                        now: self.now,
                    };
                    let mut request =
                        downloader.request(&context, &page_state_of_download, None)?;
                    let mut auth_refresh_at = None;
                    if let Some(auth) = async_plan.download.auth.as_ref().filter(|a| a.dynamic()) {
                        let token = token.as_ref().ok_or(ExecutionError::Configuration)?;
                        if !token.fresh(self.clock.now()) {
                            return Err(ExecutionError::AsyncTokenExpired);
                        }
                        super::super::auth::apply_token(
                            auth,
                            &token.value,
                            &context,
                            &mut request,
                        )?;
                        auth_refresh_at = token.refresh_at;
                    }
                    let control = self
                        .lease_supervisor
                        .as_deref_mut()
                        .ok_or(ExecutionError::SourceJobControl)?;
                    let response = bounded_send(
                        #[cfg(feature = "otel")]
                        &window.stream.metric_stream,
                        observation,
                        control,
                        &mut *self.clock,
                        self.cancellation,
                        self.plan.budget.as_ref(),
                        &self.budget,
                        &mut *self.http,
                        &mut self.report,
                        &self.usage,
                        self.limits,
                        &request,
                        AsyncRequestPhase::Download,
                        &async_plan.download.rules,
                        &self.retry_delay,
                        page_limit,
                        timeout,
                        auth_refresh_at,
                    )?;
                    (response.body, response.headers)
                }
            };
            let body_permit = memory.acquire_forced(body.len())?;
            let (json, tree) = downloader.decoder.decode_budgeted(
                &body,
                self.limits.records,
                download_limit,
                &mut 0,
                &memory,
            )?;
            drop(body);
            drop(body_permit);
            let (records, items) = downloader.extraction.extract_counted(
                &json,
                self.limits
                    .records
                    .saturating_sub(records_before)
                    .saturating_sub(yielded),
            )?;
            yielded += records.len();
            let more = {
                let context = Context {
                    config: &download_config,
                    partition: window.partition,
                    interval,
                    state: window.state,
                    now: self.now,
                };
                let base = super::super::safe_url(&downloader.url.render(&context)?)?;
                pagination.next_page(
                    &mut page_state_of_download,
                    &context,
                    super::super::pagination::PageResponse {
                        body: &json,
                        headers: &headers,
                        last_record: records.last().unwrap_or(&Value::Null),
                        records: records.len(),
                        items,
                        base: &base,
                    },
                    true,
                )?
            };
            drop(json);
            drop(tree);
            let document = records_document(records_path, records);
            let page_permit =
                memory.acquire_forced(super::super::limits::retained_value_bytes(&document))?;
            let flow = self.handle_buffered_page(
                window,
                interval,
                page_state,
                split,
                reset_attempts,
                records_since_reset,
                collected,
                BufferedPage {
                    response: HttpResponse {
                        status: 200,
                        headers: BTreeMap::new(),
                        body: Vec::new(),
                    },
                    json_override: Some(document),
                    request_id: None,
                    counts_page,
                },
            )?;
            drop(page_permit);
            counts_page = false;
            if !more || !matches!(flow, PageFlow::Done) {
                return Ok(flow);
            }
        }
    }
}

#[cfg(test)]
#[path = "../../../tests/unit/execution/runner/async_retriever/tests.rs"]
mod tests;

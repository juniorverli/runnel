//! Requester transport validation and effect-free capability preflight.
use super::compile_common::fields_of;
use super::request::QueryParameter;
use super::{ExecutionError, ExecutionPlan, HttpPort, HttpTransportOptions, Result, Stream};
use serde_json::{Map, Value};
use std::{collections::BTreeSet, time::Duration};

/// Validate the supported requester fields before compiling its transport settings.
pub(super) fn check_fields(requester: &Value) -> Result<()> {
    fields_of(requester, "HttpRequester")
}

pub(crate) fn parse(object: &Map<String, Value>) -> Result<HttpTransportOptions> {
    fn seconds(object: &Map<String, Value>, key: &str) -> Result<Option<Duration>> {
        let Some(value) = object.get(key) else {
            return Ok(None);
        };
        let seconds = value
            .as_f64()
            .filter(|n| n.is_finite() && *n > 0.0 && *n <= 1_000_000.0)
            .ok_or(ExecutionError::Configuration)?;
        let duration =
            Duration::try_from_secs_f64(seconds).map_err(|_| ExecutionError::Configuration)?;
        if duration.is_zero() {
            return Err(ExecutionError::Configuration);
        }
        Ok(Some(duration))
    }
    let tcp_keepalive = object
        .get("use_tcp_keepalive")
        .map(|value| value.as_bool().ok_or(ExecutionError::Configuration))
        .transpose()?;
    Ok(HttpTransportOptions {
        connect_timeout: seconds(object, "connect_timeout_in_seconds")?,
        read_timeout: seconds(object, "read_timeout_in_seconds")?,
        tcp_keepalive,
        total_timeout: seconds(object, "total_timeout_in_seconds")?,
    })
}

pub(super) fn ensure_supported(
    http: &(impl HttpPort + ?Sized),
    options: &HttpTransportOptions,
) -> Result<()> {
    if options.validate() && http.supports_transport_options(options) {
        Ok(())
    } else {
        Err(ExecutionError::Unsupported)
    }
}

impl ExecutionPlan {
    /// Dynamic discovery can contact a resolver before the final selected graph exists.
    /// Check its offline template probes too, before that first source effect.
    pub(crate) fn check_all_transport_support(
        &self,
        http: &(impl HttpPort + ?Sized),
    ) -> Result<()> {
        self.check_transport_support(
            http,
            &self
                .streams
                .indexed()
                .map(|(index, _)| index)
                .collect::<Vec<_>>(),
        )
    }

    /// Include every requester that may be used by these streams, before resolving source secrets.
    pub(super) fn check_transport_support(
        &self,
        http: &(impl HttpPort + ?Sized),
        roots: &[usize],
    ) -> Result<()> {
        let mut pending_indices = roots.to_vec();
        let mut visited = BTreeSet::new();
        let mut pending = Vec::<&Stream>::new();
        while !pending_indices.is_empty() || !pending.is_empty() {
            while let Some(index) = pending_indices.pop() {
                if visited.insert(index) {
                    pending.push(
                        self.streams
                            .get(index)
                            .ok_or(ExecutionError::Configuration)?,
                    );
                    if let Some(delegate) = self.delegated_incremental.get(&index) {
                        pending.push(&delegate.incremental);
                    }
                }
            }
            let Some(stream) = pending.pop() else {
                continue;
            };
            ensure_supported(http, &stream.transport)?;
            if let Some(auth) = &stream.auth
                && let Some(options) = auth.session_transport()
            {
                ensure_supported(http, &options)?;
            }
            if let Some(partition) = &stream.partition {
                pending_indices.extend(partition.parent_indices());
            }
            for (_, parameter) in &stream.query {
                if let QueryParameter::DynamicProperties { fetcher, .. } = parameter {
                    pending.push(fetcher);
                }
            }
            if let Some(dynamic) = &stream.dynamic_schema {
                pending.push(&dynamic.fetcher);
            }
            if let Some(plan) = &stream.async_retriever {
                pending.extend(
                    [
                        Some(&*plan.creation),
                        Some(&*plan.polling),
                        Some(&*plan.download),
                        plan.download_target_requester.as_deref(),
                        plan.abort_requester.as_deref(),
                        plan.delete_requester.as_deref(),
                    ]
                    .into_iter()
                    .flatten(),
                );
            }
        }
        Ok(())
    }
}

use chrono::{DateTime, Utc};
use serde_json::{Map, Value};

use super::super::cursor::{CursorKind, Partition};
use super::super::pagination::{PageState, Pagination};
use super::super::request::QueryParameter;
use super::super::{ExecutionError, ExecutionPlan, Result, Stream};
use super::body_secret_unsafe;
use super::placeholders::{extra_placeholder, nest_placeholder, parent_slice_placeholder};
use crate::expression::Context;

impl ExecutionPlan {
    pub(in crate::execution) fn preflight(&self, now: DateTime<Utc>) -> Result<()> {
        self.preflight_locating(now, &mut None)
    }

    /// Render every stream's request once with placeholders. When one fails, `failed_stream` holds
    /// the index of the stream whose request it was (a property fetcher counts as its owner's).
    pub(in crate::execution) fn preflight_locating(
        &self,
        now: DateTime<Utc>,
        failed_stream: &mut Option<usize>,
    ) -> Result<()> {
        let mut config = self.config.clone();
        for key in self.secrets.paths() {
            crate::secret_paths::insert(&mut config, key, "secret-reference".into());
        }
        let empty = Map::new();
        let mut pending: Vec<(usize, &Stream)> = self.streams.indexed().collect();
        while let Some((owner, stream)) = pending.pop() {
            let verdict = (|| -> Result<()> {
                for (_, parameter) in &stream.query {
                    if let QueryParameter::DynamicProperties { fetcher, .. } = parameter {
                        pending.push((owner, fetcher));
                    }
                }
                let routers: Vec<&Partition> = stream
                    .partition
                    .iter()
                    .flat_map(Partition::routers)
                    .collect();
                let mut fields: Vec<&str> =
                    routers.iter().filter_map(|router| router.field()).collect();
                // The paths a parent copies into the slice, each read as a placeholder.
                let extra_paths: Vec<String> = routers
                    .iter()
                    .filter_map(|router| match router {
                        Partition::Parent { extras, .. }
                        | Partition::ParentGrouped { extras, .. } => Some(extras),
                        _ => None,
                    })
                    .flatten()
                    .flatten()
                    .map(|path| path.join("."))
                    .collect();
                let grouped_extras = routers
                    .iter()
                    .any(|router| matches!(router, Partition::ParentGrouped { .. }));
                if !extra_paths.is_empty() {
                    fields.push(crate::expression::EXTRA_FIELDS);
                }
                if parent_slice_placeholder(&self.streams, &routers, 0).is_some() {
                    fields.push(crate::expression::PARENT_SLICE);
                }
                // A grouped partition is a list of values; a plain one is a single value.
                let mut partition: Map<String, Value> = routers
                    .iter()
                    .filter_map(|router| {
                        let grouped = match router {
                            Partition::ParentGrouped { .. } => true,
                            Partition::List { values, .. } => values.iter().any(Value::is_array),
                            _ => false,
                        };
                        let placeholder: Value = if grouped {
                            Value::Array(vec!["0".into()])
                        } else {
                            "0".into()
                        };
                        router.field().map(|field| (field.to_owned(), placeholder))
                    })
                    .collect();
                if let Some(slice) = parent_slice_placeholder(&self.streams, &routers, 0) {
                    partition.insert(crate::expression::PARENT_SLICE.to_owned(), slice);
                }
                if !extra_paths.is_empty() {
                    partition.insert(
                        crate::expression::EXTRA_FIELDS.to_owned(),
                        Value::Object(
                            extra_paths
                                .into_iter()
                                .map(|path| (path, extra_placeholder(grouped_extras)))
                                .collect(),
                        ),
                    );
                }
                // A template reading into an object value (`stream_partition.parent.id`) finds a
                // placeholder there.
                for template in [&stream.url, &stream.path]
                    .into_iter()
                    .chain(stream.query.iter().filter_map(|(_, value)| match value {
                        QueryParameter::Template(template) => Some(template),
                        _ => None,
                    }))
                    .chain(stream.headers.iter().map(|(_, template)| template))
                    .chain(stream.pagination.iter().flat_map(Pagination::templates))
                {
                    for key in template
                        .slice_reads()
                        .0
                        .iter()
                        .filter(|key| key.contains('.'))
                    {
                        nest_placeholder(&mut partition, key);
                    }
                }
                let mut interval = Map::new();
                if let Some(c) = &stream.cursor
                    && c.kind == CursorKind::Datetime
                {
                    for t in c
                        .start
                        .templates()
                        .chain(c.end.iter().flat_map(|b| b.templates()))
                    {
                        if !t.permits_context(None, false)
                            || t.config_keys().iter().any(|k| self.secrets.contains_key(k))
                        {
                            return Err(ExecutionError::Template);
                        }
                    }
                    // Each bound is read in the format it declares, as the run reads it.
                    let bound_context = Context {
                        config: &config,
                        partition: &empty,
                        interval: &empty,
                        state: &empty,
                        now,
                    };
                    c.start.resolve(&bound_context)?;
                    if let Some(end) = &c.end {
                        end.resolve(&bound_context)?;
                    }
                    interval.insert(
                        "start_time".into(),
                        super::super::cursor::write_cursor_datetime(c, now).into(),
                    );
                    interval.insert(
                        "end_time".into(),
                        super::super::cursor::write_cursor_datetime(c, now).into(),
                    );
                }
                // A template may read a slice key the stream does not declare: it reads as nothing, as
                // an undefined name does in the CDK, so there is nothing to refuse here.
                if body_secret_unsafe(stream, &self.secrets) {
                    return Err(ExecutionError::UnsafeRequest);
                }
                let context = Context {
                    config: &config,
                    partition: &partition,
                    interval: &interval,
                    state: &empty,
                    now,
                };
                let mut request_stream = stream.clone();
                for (_, parameter) in &mut request_stream.query {
                    if let QueryParameter::DynamicProperties { always, .. } = parameter {
                        let mut values = always.clone();
                        values.push("runnel_property_probe".into());
                        *parameter = QueryParameter::StaticValues(values);
                    }
                }
                request_stream.request(&context, &PageState::default(), None)?;
                request_stream
                    .request(&context, &PageState::preflight(), None)
                    .or_else(|_| {
                        request_stream.request(&context, &PageState::preflight_numeric(), None)
                    })?;
                if let Some(auth) = &stream.auth {
                    auth.preflight(&context)?;
                }
                Ok(())
            })();
            if let Err(error) = verdict {
                *failed_stream = Some(owner);
                return Err(error);
            }
        }
        Ok(())
    }
}

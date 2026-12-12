//! The load-time half of raw-file landing: which selected streams declare `files`, with the
//! manifest `file_uploader` each one pairs with, and the plan that lands them. The output schema
//! side (the `_runnel_file_*` columns) is `object_destination::attach_stream_schemas`.
use super::*;
use std::collections::BTreeMap;

/// What a stream that lands files carries: its `files` block and the manifest's `file_uploader`.
type Landing = (crate::files::FilesConfig, crate::files::FileUploader);

/// The streams of the connection that land files, by full descriptor: two streams of one name in
/// different namespaces each have their own policy. A stream name that cannot be one layout segment
/// is refused.
pub(super) fn file_selections(
    source: &Value,
    connection: &Value,
) -> Result<BTreeMap<crate::StreamDescriptor, Landing>, ValidationFailure> {
    let mut found = BTreeMap::new();
    let selections = connection.get("streams").and_then(Value::as_array);
    for (index, selection) in selections.into_iter().flatten().enumerate() {
        let Some(files) = selection.get(crate::files::FILES_FIELD) else {
            continue;
        };
        let at = format!("/streams/{index}");
        let refuse = |code, document, path: String, message| {
            ValidationFailure(vec![diagnostic(code, document, path, message)])
        };
        let name_refused = || {
            refuse(
                "RNL-FILES-CONFIG-INVALID",
                "connection",
                format!("{at}/name"),
                "A stream that lands files needs a name of letters, digits, dot, underscore and hyphen: it is a directory name.",
            )
        };
        let descriptor = crate::stream_descriptor(selection)
            .filter(|descriptor| execution::valid_layout_segment(&descriptor.name))
            .ok_or_else(name_refused)?;
        let config = crate::files::FilesConfig::parse(files, &format!("{at}/files"))
            .map_err(ValidationFailure)?;
        let uploader = crate::validation::declared_stream(source, &descriptor)
            .and_then(|stream| stream.get(crate::files::FILE_UPLOADER_FIELD))
            .and_then(|uploader| crate::document::resolve_local_ref(source, uploader))
            .ok_or_else(|| {
                refuse(
                    "RNL-FILES-UPLOADER-MISSING",
                    "connection",
                    format!("{at}/files"),
                    "The stream declares files, but its manifest stream has no file_uploader.",
                )
            })?;
        let uploader =
            crate::files::FileUploader::parse(uploader, &format!("/streams/{index}/file_uploader"))
                .map_err(ValidationFailure)?;
        found.insert(descriptor, (config, uploader));
    }
    Ok(found)
}

/// Install the streams that land files on the plan. Each lands under
/// `raw/<raw_path>/_files/<raw_name>/` of the destination (see `crate::raw_names`).
pub(super) fn attach_file_landing(
    plan: &mut execution::ExecutionPlan,
    raw_path: &str,
    connection: &serde_json::Value,
    selections: BTreeMap<crate::StreamDescriptor, Landing>,
) -> Result<(), ValidationFailure> {
    if selections.is_empty() {
        return Ok(());
    }
    let discovered = plan.discover_streams_by_index();
    let selected = plan
        .selected_stream_descriptors()
        .into_iter()
        .map(|stream| stream.source_index)
        .collect::<std::collections::BTreeSet<_>>();
    let invalid = || {
        ValidationFailure(vec![diagnostic(
            "RNL-FILES-CONFIG-INVALID",
            "connection",
            "/streams",
            "The files block or the file_uploader of a stream could not be compiled.",
        )])
    };
    let mut streams = BTreeMap::new();
    for (descriptor, (config, uploader)) in selections {
        // A static credential is read from the connection's config and secrets, once per stream. A
        // form that cannot authenticate a file, or a secret the connection does not name, refuses the
        // run. An inherited credential is the stream's own requester authenticator, per stream.
        let static_credential = uploader
            .authenticator
            .as_ref()
            .map(|authenticator| execution::compile_file_credential(authenticator, connection))
            .transpose()
            .map_err(|_| invalid())?;
        for (&index, stream) in &discovered {
            if stream.name == descriptor.name
                && stream.namespace == descriptor.namespace
                && selected.contains(&index)
            {
                let credential = if uploader.inherits_authenticator {
                    // A stream with no requester authenticator (an async stream, or `auth: none`)
                    // has nothing to inherit, and the file refuses the run.
                    Some(
                        plan.inherited_file_credential(index)
                            .map_err(|_| invalid())?,
                    )
                } else {
                    static_credential.clone()
                };
                let namespace = stream.namespace.as_deref();
                let raw_name = crate::raw_names::raw_name_of(
                    crate::raw_names::stream_entry(connection, namespace, &descriptor.name),
                    namespace,
                    &descriptor.name,
                );
                streams.insert(
                    index,
                    execution::StreamFiles::new(
                        &raw_name,
                        config.clone(),
                        uploader.clone(),
                        plan.insecure_http_hosts().clone(),
                        credential.clone(),
                    )
                    .map_err(|_| invalid())?,
                );
            }
        }
    }
    plan.set_file_landing(execution::FileLanding::new(raw_path, streams));
    plan.adopt_sole_stream_identity();
    Ok(())
}

#[cfg(test)]
#[path = "../../tests/unit/load/file_landing/tests.rs"]
mod tests;

/// The destination schema each stream that lands files gets, by name: whether its files are one
/// list column. The output schema of a stream is keyed by its name, so the streams of one name in
/// different namespaces share it: they either all land files in the same form, or none does.
pub(super) fn file_output_forms(
    selections: &BTreeMap<crate::StreamDescriptor, Landing>,
    connection: &Value,
) -> Result<BTreeMap<String, bool>, ValidationFailure> {
    let mut forms = BTreeMap::new();
    for (descriptor, (_, uploader)) in selections {
        let listed = uploader.list_path.is_some();
        if forms
            .insert(descriptor.name.clone(), listed)
            .is_some_and(|other| other != listed)
        {
            return Err(shared_schema_refusal());
        }
    }
    // A stream of the same name that lands no files would take the file columns as well.
    for selection in connection
        .get("streams")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if selection.get(crate::files::FILES_FIELD).is_none()
            && crate::stream_descriptor(selection)
                .is_some_and(|descriptor| forms.contains_key(&descriptor.name))
        {
            return Err(shared_schema_refusal());
        }
    }
    Ok(forms)
}

fn shared_schema_refusal() -> ValidationFailure {
    ValidationFailure(vec![diagnostic(
        "RNL-FILES-CONFIG-INVALID",
        "connection",
        "/streams",
        "Streams of one name share an output schema: all of them land files in the same form, or none does.",
    )])
}

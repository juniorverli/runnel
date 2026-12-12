//! Descriptor files of gRPC streams: `streaming.grpc.descriptor_file` names a compiled
//! `FileDescriptorSet` next to the manifest. It is read here, confined to the manifest's folder
//! like every other linked file, and replaced by `streaming.grpc.descriptor`, its bytes in base64,
//! so that a plan carries everything it needs and the transport never reads a path.
use crate::diagnostics::{ValidationFailure, diagnostic};
use base64::Engine as _;
use serde_json::Value;
use std::io::Read;
use std::path::{Component, Path};

fn refuse(code: &'static str, path: &str, message: &'static str) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(code, "source", path, message)])
}

/// Read the descriptor file of every gRPC stream of `source`. `bundle` is the canonical folder of
/// the manifest.
pub(super) fn hydrate(source: &mut Value, bundle: &Path) -> Result<(), ValidationFailure> {
    let Some(streams) = source.get_mut("streams").and_then(Value::as_array_mut) else {
        return Ok(());
    };
    for (index, stream) in streams.iter_mut().enumerate() {
        let path = format!("/streams/{index}/streaming/grpc/descriptor_file");
        let Some(grpc) = stream
            .get_mut("streaming")
            .and_then(|streaming| streaming.get_mut("grpc"))
            .and_then(Value::as_object_mut)
        else {
            continue;
        };
        let Some(file) = grpc.get("descriptor_file").and_then(Value::as_str) else {
            continue;
        };
        let relative = Path::new(file);
        if relative.is_absolute()
            || relative.components().any(|component| {
                matches!(
                    component,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
        {
            return Err(refuse(
                "RNL-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE",
                &path,
                "The descriptor file must stay inside the source manifest bundle.",
            ));
        }
        let unreadable = || {
            refuse(
                "RNL-GRPC-DESCRIPTOR-READ",
                &path,
                "The descriptor file could not be read.",
            )
        };
        let canonical = std::fs::canonicalize(bundle.join(relative)).map_err(|_| unreadable())?;
        if !canonical.starts_with(bundle) {
            return Err(refuse(
                "RNL-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE",
                &path,
                "The descriptor file must stay inside the source manifest bundle.",
            ));
        }
        let limit = crate::streaming::grpc_settings::MAX_DESCRIPTOR_BYTES;
        let mut bytes = Vec::new();
        std::fs::File::open(canonical)
            .and_then(|file| file.take(limit as u64 + 1).read_to_end(&mut bytes))
            .map_err(|_| unreadable())?;
        if bytes.len() > limit {
            return Err(refuse(
                "RNL-GRPC-DESCRIPTOR-TOO-LARGE",
                &path,
                "The descriptor file is larger than 4 MiB.",
            ));
        }
        if bytes.is_empty() {
            return Err(refuse(
                "RNL-GRPC-DESCRIPTOR-READ",
                &path,
                "The descriptor file is empty.",
            ));
        }
        grpc.remove("descriptor_file");
        grpc.insert(
            "descriptor".into(),
            Value::String(base64::engine::general_purpose::STANDARD.encode(bytes)),
        );
    }
    Ok(())
}

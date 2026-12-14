//! Descriptor files of gRPC streams and of `protobuf` response decoders: `streaming.grpc.
//! descriptor_file` and a `ProtobufDecoder`'s `descriptor_file` name a compiled
//! `FileDescriptorSet` next to the manifest. It is read here, confined to the manifest's folder
//! like every other linked file, and replaced by `descriptor`, its bytes in base64, so that a plan
//! carries everything it needs and nothing at run time reads a path. One reader serves both; only
//! the diagnostic codes differ.
use crate::diagnostics::{ValidationFailure, diagnostic};
use base64::Engine as _;
use serde_json::Value;
use std::io::Read;
use std::path::{Component, Path};

fn refuse(code: &'static str, path: &str, message: &'static str) -> ValidationFailure {
    ValidationFailure(vec![diagnostic(code, "source", path, message)])
}

/// The three diagnostics of a descriptor file that cannot be used.
struct Codes {
    outside: &'static str,
    read: &'static str,
    too_large: &'static str,
}

const GRPC: Codes = Codes {
    outside: "RNL-GRPC-DESCRIPTOR-OUTSIDE-BUNDLE",
    read: "RNL-GRPC-DESCRIPTOR-READ",
    too_large: "RNL-GRPC-DESCRIPTOR-TOO-LARGE",
};

const PROTOBUF: Codes = Codes {
    outside: "RNL-PROTOBUF-DESCRIPTOR-OUTSIDE-BUNDLE",
    read: "RNL-PROTOBUF-DESCRIPTOR-READ",
    too_large: "RNL-PROTOBUF-DESCRIPTOR-TOO-LARGE",
};

/// The bytes of the descriptor file `file` of the bundle, in base64. `path` is where the manifest
/// names the file, for the diagnostic.
fn read_descriptor(
    bundle: &Path,
    file: &str,
    path: &str,
    codes: &Codes,
) -> Result<String, ValidationFailure> {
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
            codes.outside,
            path,
            "The descriptor file must stay inside the source manifest bundle.",
        ));
    }
    let unreadable = || refuse(codes.read, path, "The descriptor file could not be read.");
    let canonical = std::fs::canonicalize(bundle.join(relative)).map_err(|_| unreadable())?;
    if !canonical.starts_with(bundle) {
        return Err(refuse(
            codes.outside,
            path,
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
            codes.too_large,
            path,
            "The descriptor file is larger than 4 MiB.",
        ));
    }
    if bytes.is_empty() {
        return Err(refuse(codes.read, path, "The descriptor file is empty."));
    }
    Ok(base64::engine::general_purpose::STANDARD.encode(bytes))
}

/// Read the descriptor file of every `protobuf` response decoder of `source`, wherever it sits
/// (a stream's decoder, or one inside a `gzip` or `zip` decoder). `bundle` is the canonical folder
/// of the manifest and `path` the JSON pointer of `value` in the source.
pub(super) fn hydrate_decoders(
    value: &mut Value,
    bundle: &Path,
    path: &str,
) -> Result<(), ValidationFailure> {
    match value {
        Value::Object(object) => {
            if object.get("type").and_then(Value::as_str) == Some("ProtobufDecoder") {
                if let Some(file) = object
                    .get("descriptor_file")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                {
                    let encoded = read_descriptor(
                        bundle,
                        &file,
                        &format!("{path}/descriptor_file"),
                        &PROTOBUF,
                    )?;
                    object.remove("descriptor_file");
                    object.insert("descriptor".into(), Value::String(encoded));
                }
                return Ok(());
            }
            for (key, child) in object.iter_mut() {
                hydrate_decoders(
                    child,
                    bundle,
                    &format!("{path}/{}", key.replace('~', "~0").replace('/', "~1")),
                )?;
            }
        }
        Value::Array(items) => {
            for (index, child) in items.iter_mut().enumerate() {
                hydrate_decoders(child, bundle, &format!("{path}/{index}"))?;
            }
        }
        _ => {}
    }
    Ok(())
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
        let encoded = read_descriptor(bundle, file, &path, &GRPC)?;
        grpc.remove("descriptor_file");
        grpc.insert("descriptor".into(), Value::String(encoded));
    }
    Ok(())
}

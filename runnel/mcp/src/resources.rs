//! The read-only resources: the published JSON Schemas of the documents, the manifest reference,
//! the guide to writing a connector from documentation and the glossary, compiled into the binary so an agent reads the contract of this version.
use serde_json::{Value, json};

pub(crate) struct Resource {
    pub(crate) uri: &'static str,
    pub(crate) name: &'static str,
    pub(crate) title: &'static str,
    pub(crate) description: &'static str,
    pub(crate) mime_type: &'static str,
    pub(crate) text: &'static str,
}

const SCHEMA: &str = "application/schema+json";
const MARKDOWN: &str = "text/markdown";

pub(crate) const RESOURCES: &[Resource] = &[
    Resource {
        uri: runnel_core::resource_uri!("schemas/runnel-manifest.schema.json"),
        name: "runnel-manifest.schema.json",
        title: "Manifest schema",
        description: "JSON Schema of a `kind: manifest` document: the description of one HTTP API.",
        mime_type: SCHEMA,
        text: include_str!("../../../schemas/runnel-manifest.schema.json"),
    },
    Resource {
        uri: runnel_core::resource_uri!("schemas/runnel-pipeline.schema.json"),
        name: "runnel-pipeline.schema.json",
        title: "Pipeline schema",
        description: "JSON Schema of a `kind: pipeline` document: it links a source to a destination and selects streams.",
        mime_type: SCHEMA,
        text: include_str!("../../../schemas/runnel-pipeline.schema.json"),
    },
    Resource {
        uri: runnel_core::resource_uri!("docs/reference/runnel-manifest.md"),
        name: "runnel-manifest.md",
        title: "Manifest reference",
        description: "The manifest reference: authentication, pagination, incremental reads and worked examples.",
        mime_type: MARKDOWN,
        text: include_str!("../../../docs/reference/runnel-manifest.md"),
    },
    Resource {
        uri: crate::prompts::GUIDE_URI,
        name: "connector-from-documentation.md",
        title: "Create a connector from documentation",
        description: "How to write a connector from documentation of an API: the order of the tools and what to extract, with the manifest key each item becomes.",
        mime_type: MARKDOWN,
        text: include_str!("../../../docs/operations/connector-from-documentation.md"),
    },
    Resource {
        uri: runnel_core::resource_uri!("docs/reference/glossary.md"),
        name: "glossary.md",
        title: "Glossary",
        description: "One term for each concept of the product, and the terms not to use.",
        mime_type: MARKDOWN,
        text: include_str!("../../../docs/reference/glossary.md"),
    },
];

/// The `resources/list` result.
pub(crate) fn list() -> Value {
    let resources: Vec<Value> = RESOURCES
        .iter()
        .map(|resource| {
            json!({
                "uri": resource.uri,
                "name": resource.name,
                "title": resource.title,
                "description": resource.description,
                "mimeType": resource.mime_type,
                "size": resource.text.len(),
            })
        })
        .collect();
    json!({ "resources": resources })
}

/// The `resources/read` result of `uri`, or `None` when no resource has it.
pub(crate) fn read(uri: &str) -> Option<Value> {
    let resource = RESOURCES.iter().find(|resource| resource.uri == uri)?;
    Some(json!({
        "contents": [{
            "uri": resource.uri,
            "mimeType": resource.mime_type,
            "text": resource.text,
        }]
    }))
}

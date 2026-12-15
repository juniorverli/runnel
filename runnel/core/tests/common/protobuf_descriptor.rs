//! A small descriptor set built in code, and bodies encoded through it, for the protobuf tests.
//!
//! The package `feed.v1` has a `Feed` with a `Header` and a repeated `Item`, the same shape a
//! snapshot feed has. Nothing here is generated, and no `protoc` runs.
#![allow(dead_code)]
use prost_reflect::prost::Message;
use prost_reflect::prost_types::{
    DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
    field_descriptor_proto::{Label, Type},
};
use prost_reflect::{DescriptorPool, DynamicMessage};
use serde_json::Value;

/// The full name of the root message.
pub const FEED: &str = "feed.v1.Feed";

fn field(
    name: &str,
    number: i32,
    kind: Type,
    label: Label,
    type_name: Option<&str>,
) -> FieldDescriptorProto {
    FieldDescriptorProto {
        name: Some(name.to_owned()),
        number: Some(number),
        label: Some(label as i32),
        r#type: Some(kind as i32),
        type_name: type_name.map(str::to_owned),
        ..FieldDescriptorProto::default()
    }
}

fn message(name: &str, fields: Vec<FieldDescriptorProto>) -> DescriptorProto {
    DescriptorProto {
        name: Some(name.to_owned()),
        field: fields,
        ..DescriptorProto::default()
    }
}

/// The serialized `FileDescriptorSet` of `feed.v1`:
/// `Header { uint64 timestamp = 1; string version = 2; }`,
/// `Item { string id = 1; int64 value = 2; }` and
/// `Feed { Header header = 1; repeated Item entity = 2; }`.
pub fn feed_descriptor() -> Vec<u8> {
    let file = FileDescriptorProto {
        name: Some("feed.proto".to_owned()),
        package: Some("feed.v1".to_owned()),
        message_type: vec![
            message(
                "Header",
                vec![
                    field("timestamp", 1, Type::Uint64, Label::Optional, None),
                    field("version", 2, Type::String, Label::Optional, None),
                ],
            ),
            message(
                "Item",
                vec![
                    field("id", 1, Type::String, Label::Optional, None),
                    field("value", 2, Type::Int64, Label::Optional, None),
                ],
            ),
            message(
                "Feed",
                vec![
                    field(
                        "header",
                        1,
                        Type::Message,
                        Label::Optional,
                        Some(".feed.v1.Header"),
                    ),
                    field(
                        "entity",
                        2,
                        Type::Message,
                        Label::Repeated,
                        Some(".feed.v1.Item"),
                    ),
                ],
            ),
        ],
        ..FileDescriptorProto::default()
    };
    FileDescriptorSet { file: vec![file] }.encode_to_vec()
}

/// The wire bytes of a `Feed` written as JSON (proto field names).
pub fn feed_body(json: Value) -> Vec<u8> {
    body(&feed_descriptor(), FEED, json)
}

/// The wire bytes of the message `name` of `descriptor`, written as JSON.
pub fn body(descriptor: &[u8], name: &str, json: Value) -> Vec<u8> {
    let pool = DescriptorPool::decode(descriptor).expect("the descriptor is valid");
    let message = pool.get_message_by_name(name).expect("the message exists");
    DynamicMessage::deserialize(message, json)
        .expect("the JSON fits the message")
        .encode_to_vec()
}

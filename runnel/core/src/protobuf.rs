//! Protobuf messages as JSON, from descriptors alone. Behind the `protobuf` feature.
//!
//! This is the one conversion the product has between a protobuf message and a JSON record. The
//! `protobuf` response decoder of an HTTP stream (a body that is one message) and the gRPC
//! streaming form (one message per event, read by `runnel-http`) both call it, so a record has the
//! same shape in both: proto field names, 64-bit integers as numbers, enums by name, bytes as
//! base64, well-known types in their canonical JSON form, and a field with its default value
//! present, so every record has the same shape.
//!
//! No code is generated per API. A descriptor set (a serialized `FileDescriptorSet`, as
//! `protoc --include_imports --descriptor_set_out` writes it) and a full message name say what the
//! bytes mean.
//!
//! Without the feature the types of this module exist, so a manifest that names a protobuf
//! message loads and validates in every build. A [`MessageSchema`] then holds only the message
//! name and [`MessageSchema::decode`] answers [`ProtobufFailure::NotCompiled`].
use serde_json::Value;

/// Why a descriptor or a body could not be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProtobufFailure {
    /// The descriptor is empty, or is not a valid `FileDescriptorSet` (a file it imports may be
    /// missing from the set).
    Descriptor,
    /// The message name is not defined in the descriptor.
    Message,
    /// The bytes are not a message of that type.
    Body,
    /// This build does not carry the `protobuf` feature.
    NotCompiled,
}

/// A descriptor pool from a serialized `FileDescriptorSet`.
#[cfg(feature = "protobuf")]
pub fn pool_from_descriptor(
    bytes: &[u8],
) -> Result<prost_reflect::DescriptorPool, ProtobufFailure> {
    prost_reflect::DescriptorPool::decode(bytes).map_err(|_| ProtobufFailure::Descriptor)
}

/// One message as a JSON value: proto field names, 64-bit integers as numbers, enums as names,
/// and a field with its default value present.
#[cfg(feature = "protobuf")]
pub fn message_to_json(
    descriptor: &prost_reflect::MessageDescriptor,
    bytes: &[u8],
) -> Result<Value, ProtobufFailure> {
    let message = prost_reflect::DynamicMessage::decode(descriptor.clone(), bytes)
        .map_err(|_| ProtobufFailure::Body)?;
    let options = prost_reflect::SerializeOptions::new()
        .stringify_64_bit_integers(false)
        .use_proto_field_name(true)
        .skip_default_fields(false);
    message
        .serialize_with_options(serde_json::value::Serializer, &options)
        .map_err(|_| ProtobufFailure::Body)
}

/// A value of the message that goes into every element of one of its repeated fields: a value a
/// record needs and its own message does not carry, such as the time a snapshot was taken. The
/// copy is made on the JSON the conversion produced, so it names fields as the record has them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Carry {
    /// Where the value is read: field names from the root of the message.
    pub from: Vec<String>,
    /// The repeated field whose elements get the value: field names from the root.
    pub into: Vec<String>,
    /// The field each element gets.
    pub name: String,
}

impl Carry {
    /// Copy the value at `from` into each object element of the array at `into`. A path that is
    /// not there (a field the message does not have) copies nothing. Returns `false` when an
    /// element already has a field of that name: the value is never written over a field.
    pub fn apply(&self, document: &mut Value) -> bool {
        let mut at = &*document;
        for key in &self.from {
            match at.get(key) {
                Some(next) => at = next,
                None => return true,
            }
        }
        let value = at.clone();
        let mut target = document;
        for key in &self.into {
            match target.get_mut(key) {
                Some(next) => target = next,
                None => return true,
            }
        }
        let Some(items) = target.as_array_mut() else {
            return true;
        };
        for item in items {
            let Some(object) = item.as_object_mut() else {
                continue;
            };
            if object.contains_key(&self.name) {
                return false;
            }
            object.insert(self.name.clone(), value.clone());
        }
        true
    }
}

/// The message type a `protobuf` decoder reads, found in its descriptor when the manifest loads.
#[derive(Clone)]
pub struct MessageSchema {
    name: String,
    #[cfg(feature = "protobuf")]
    descriptor: prost_reflect::MessageDescriptor,
}

impl MessageSchema {
    /// The message `message` (its full name, `package.Name`) of the serialized
    /// `FileDescriptorSet` `descriptor`.
    #[cfg(feature = "protobuf")]
    pub fn new(descriptor: &[u8], message: &str) -> Result<Self, ProtobufFailure> {
        if descriptor.is_empty() {
            return Err(ProtobufFailure::Descriptor);
        }
        let pool = pool_from_descriptor(descriptor)?;
        let descriptor = pool
            .get_message_by_name(message)
            .ok_or(ProtobufFailure::Message)?;
        Ok(Self {
            name: message.to_owned(),
            descriptor,
        })
    }

    /// Without the feature the descriptor is not read: a manifest loads and validates, and a run
    /// that reaches the decoder fails as unsupported.
    #[cfg(not(feature = "protobuf"))]
    pub fn new(descriptor: &[u8], message: &str) -> Result<Self, ProtobufFailure> {
        if descriptor.is_empty() {
            return Err(ProtobufFailure::Descriptor);
        }
        Ok(Self {
            name: message.to_owned(),
        })
    }

    /// The full name of the message.
    pub fn message_name(&self) -> &str {
        &self.name
    }

    /// One body as a JSON record.
    #[cfg(feature = "protobuf")]
    pub fn decode(&self, body: &[u8]) -> Result<Value, ProtobufFailure> {
        message_to_json(&self.descriptor, body)
    }

    #[cfg(not(feature = "protobuf"))]
    pub fn decode(&self, _body: &[u8]) -> Result<Value, ProtobufFailure> {
        Err(ProtobufFailure::NotCompiled)
    }
}

#[cfg(all(test, feature = "protobuf"))]
#[path = "../tests/unit/protobuf/tests.rs"]
mod tests;

/// The descriptor and the bodies the tests of this crate encode, shared with the integration tests.
#[cfg(all(test, feature = "protobuf"))]
#[path = "../tests/common/protobuf_descriptor.rs"]
pub(crate) mod test_descriptor;

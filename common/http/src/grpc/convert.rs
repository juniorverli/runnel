//! Between JSON and protobuf messages, from descriptors alone.
use prost::Message;
use prost_reflect::{
    DescriptorPool, DeserializeOptions, DynamicMessage, MessageDescriptor, SerializeOptions,
};
use runnel_core::execution::GrpcFailure;
use serde_json::Value;

/// The method a call names, found in a descriptor pool.
pub(super) struct Method {
    /// `/package.Service/Method`.
    pub(super) path: String,
    pub(super) input: MessageDescriptor,
    pub(super) output: MessageDescriptor,
}

/// Find `package.Service/Method`. A method that is not defined, or is not server-streaming, is
/// `MethodUnknown`.
pub(super) fn find_method(pool: &DescriptorPool, name: &str) -> Result<Method, GrpcFailure> {
    let (service, method) = name.split_once('/').ok_or(GrpcFailure::MethodUnknown)?;
    let method = pool
        .get_service_by_name(service)
        .and_then(|service| {
            service
                .methods()
                .find(|candidate| candidate.name() == method)
        })
        .filter(|method| method.is_server_streaming() && !method.is_client_streaming())
        .ok_or(GrpcFailure::MethodUnknown)?;
    Ok(Method {
        path: format!("/{name}"),
        input: method.input(),
        output: method.output(),
    })
}

/// The request message: the JSON of the manifest as the method's request type. A field the type
/// does not have, or a value of the wrong type, is a descriptor mismatch.
pub(super) fn encode_request(
    input: &MessageDescriptor,
    json: Value,
) -> Result<Vec<u8>, GrpcFailure> {
    let message = DynamicMessage::deserialize_with_options(
        input.clone(),
        json,
        &DeserializeOptions::new().deny_unknown_fields(true),
    )
    .map_err(|_| GrpcFailure::Descriptor)?;
    Ok(message.encode_to_vec())
}

/// One response message as a JSON record: proto field names, 64-bit integers as numbers, enums as
/// names, and a field with its default value present, so every record has the same shape.
pub(super) fn decode_response(
    output: &MessageDescriptor,
    bytes: &[u8],
) -> Result<Value, GrpcFailure> {
    let message =
        DynamicMessage::decode(output.clone(), bytes).map_err(|_| GrpcFailure::Descriptor)?;
    let options = SerializeOptions::new()
        .stringify_64_bit_integers(false)
        .use_proto_field_name(true)
        .skip_default_fields(false);
    message
        .serialize_with_options(serde_json::value::Serializer, &options)
        .map_err(|_| GrpcFailure::Descriptor)
}

/// A pool from a compiled `FileDescriptorSet`.
pub(super) fn pool_from_descriptor(bytes: &[u8]) -> Result<DescriptorPool, GrpcFailure> {
    DescriptorPool::decode(bytes).map_err(|_| GrpcFailure::Descriptor)
}

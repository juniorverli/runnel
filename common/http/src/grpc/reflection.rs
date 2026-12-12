//! Message types from the server's reflection service (`grpc.reflection.v1`, then the older
//! `v1alpha` that many servers still serve), when the manifest asks for it.
//!
//! The service is called like any other call, with the same metadata: ask for the file that
//! defines the stream's service, then for every file it imports that has not arrived yet, and
//! build a descriptor pool from what came back. The exchange is bounded in files, bytes and time.
use super::codec::RawCodec;
use bytes::Bytes;
use prost::Message;
use prost_reflect::DescriptorPool;
use prost_types::FileDescriptorProto;
use runnel_core::execution::GrpcFailure;
use std::{
    collections::{BTreeMap, BTreeSet},
    str::FromStr,
    time::Duration,
};
use tonic::{Request, client::Grpc, metadata::MetadataMap, transport::Channel};

const MAX_FILES: usize = 256;
const MAX_REQUESTS: usize = 64;
const MAX_BYTES: usize = 8 * 1024 * 1024;
const EXCHANGE_TIMEOUT: Duration = Duration::from_secs(30);
const PATHS: [&str; 2] = [
    "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
    "/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
];

#[derive(Clone, PartialEq, Message)]
struct ServerReflectionRequest {
    #[prost(string, tag = "1")]
    host: String,
    #[prost(oneof = "request::MessageRequest", tags = "3, 4")]
    message_request: Option<request::MessageRequest>,
}

mod request {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub(super) enum MessageRequest {
        #[prost(string, tag = "3")]
        FileByFilename(String),
        #[prost(string, tag = "4")]
        FileContainingSymbol(String),
    }
}

#[derive(Clone, PartialEq, Message)]
struct ServerReflectionResponse {
    #[prost(oneof = "response::MessageResponse", tags = "4, 7")]
    message_response: Option<response::MessageResponse>,
}

mod response {
    #[derive(Clone, PartialEq, prost::Oneof)]
    pub(super) enum MessageResponse {
        #[prost(message, tag = "4")]
        FileDescriptorResponse(super::FileDescriptorResponse),
        #[prost(message, tag = "7")]
        ErrorResponse(super::ErrorResponse),
    }
}

#[derive(Clone, PartialEq, Message)]
struct FileDescriptorResponse {
    #[prost(bytes = "vec", repeated, tag = "1")]
    file_descriptor_proto: Vec<Vec<u8>>,
}

#[derive(Clone, PartialEq, Message)]
struct ErrorResponse {
    #[prost(int32, tag = "1")]
    error_code: i32,
    #[prost(string, tag = "2")]
    error_message: String,
}

fn query(message: request::MessageRequest) -> Bytes {
    ServerReflectionRequest {
        host: String::new(),
        message_request: Some(message),
    }
    .encode_to_vec()
    .into()
}

/// The descriptor pool of the file that defines `service`, and everything it imports.
pub(super) async fn pool_for(
    channel: &Channel,
    metadata: &MetadataMap,
    service: &str,
) -> Result<DescriptorPool, GrpcFailure> {
    let attempt = |path: &'static str| exchange(channel, metadata, path, service);
    let files = match tokio::time::timeout(EXCHANGE_TIMEOUT, attempt(PATHS[0])).await {
        Err(_) => return Err(GrpcFailure::Transient),
        // A server that only serves the older name answers "unimplemented" to the first.
        Ok(Err(GrpcFailure::MethodUnknown)) => {
            match tokio::time::timeout(EXCHANGE_TIMEOUT, attempt(PATHS[1])).await {
                Err(_) => return Err(GrpcFailure::Transient),
                Ok(Err(GrpcFailure::MethodUnknown)) => return Err(GrpcFailure::Descriptor),
                Ok(result) => result?,
            }
        }
        Ok(result) => result?,
    };
    let mut pool = DescriptorPool::new();
    pool.add_file_descriptor_protos(files)
        .map_err(|_| GrpcFailure::Descriptor)?;
    Ok(pool)
}

async fn exchange(
    channel: &Channel,
    metadata: &MetadataMap,
    path: &'static str,
    service: &str,
) -> Result<Vec<FileDescriptorProto>, GrpcFailure> {
    let (send, receive) = tokio::sync::mpsc::channel::<Bytes>(4);
    let first = query(request::MessageRequest::FileContainingSymbol(
        service.to_owned(),
    ));
    send.send(first).await.map_err(|_| GrpcFailure::Transient)?;
    let mut call = Request::new(tokio_stream::wrappers::ReceiverStream::new(receive));
    *call.metadata_mut() = metadata.clone();
    let mut grpc = Grpc::new(channel.clone());
    grpc.ready().await.map_err(|_| GrpcFailure::Transient)?;
    let mut responses = grpc
        .streaming(
            call,
            http::uri::PathAndQuery::from_str(path).map_err(|_| GrpcFailure::Descriptor)?,
            RawCodec,
        )
        .await
        .map_err(|status| super::status::classify_status(&status))?
        .into_inner();
    let mut files: BTreeMap<String, FileDescriptorProto> = BTreeMap::new();
    let mut asked: BTreeSet<String> = BTreeSet::new();
    let mut bytes = 0usize;
    let mut requests = 1usize;
    loop {
        let Some(message) = responses
            .message()
            .await
            .map_err(|status| super::status::classify_status(&status))?
        else {
            break;
        };
        let response =
            ServerReflectionResponse::decode(message).map_err(|_| GrpcFailure::Descriptor)?;
        match response.message_response {
            Some(response::MessageResponse::FileDescriptorResponse(found)) => {
                for raw in found.file_descriptor_proto {
                    bytes = bytes.saturating_add(raw.len());
                    let file = FileDescriptorProto::decode(raw.as_slice())
                        .map_err(|_| GrpcFailure::Descriptor)?;
                    files.insert(file.name().to_owned(), file);
                }
            }
            // The server does not know the symbol: the method cannot be there.
            Some(response::MessageResponse::ErrorResponse(_)) => {
                return Err(GrpcFailure::MethodUnknown);
            }
            None => return Err(GrpcFailure::Descriptor),
        }
        if files.len() > MAX_FILES || bytes > MAX_BYTES {
            return Err(GrpcFailure::Descriptor);
        }
        let missing: Vec<String> = files
            .values()
            .flat_map(|file| file.dependency.iter().cloned())
            .filter(|name| !files.contains_key(name) && !asked.contains(name))
            .collect();
        if missing.is_empty() {
            break;
        }
        for name in missing {
            requests += 1;
            if requests > MAX_REQUESTS {
                return Err(GrpcFailure::Descriptor);
            }
            asked.insert(name.clone());
            send.send(query(request::MessageRequest::FileByFilename(name)))
                .await
                .map_err(|_| GrpcFailure::Transient)?;
        }
    }
    Ok(files.into_values().collect())
}

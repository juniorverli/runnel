#![allow(dead_code, unused_imports)]
use super::*;
#[cfg(feature = "gcs")]
use runnel_core::commit::CommitPointer;
use runnel_core::commit::TerminalStatus;
use runnel_core::execution::NeverCancelled;
use serde_json::json;

struct SourceRows {
    empty_second: bool,
    calls: usize,
}
impl HttpPort for SourceRows {
    fn send(
        &mut self,
        request: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        self.calls += 1;
        let rows = if self.empty_second && request.url.ends_with("/second") {
            json!([])
        } else {
            json!([{"id": 1}])
        };
        Ok(HttpResponse {
            status: 200,
            headers: Default::default(),
            body: serde_json::to_vec(&json!({"items": rows})).unwrap(),
        })
    }
}

fn source() -> serde_json::Value {
    let streams = ["first","second"].into_iter().map(|name| json!({
            "type":"DeclarativeStream", "name":name, "primary_key":"id",
            "schema_loader":{"type":"InlineSchemaLoader","schema":{
                "type":"object","required":["id"],"properties":{"id":{"type":"integer"}}
            }},
            "retriever":{"type":"SimpleRetriever",
                "requester":{"type":"HttpRequester","url":format!("https://example.invalid/{name}")},
                "record_selector":{"type":"RecordSelector","extractor":{"type":"DpathExtractor","field_path":["items"]}}
            }
        })).collect::<Vec<_>>();
    json!({
        "type":"DeclarativeSource", "version":"7.32.0",
        "check":{"type":"CheckStream","stream_names":["first"]},
        "streams":streams
    })
}

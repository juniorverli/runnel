//! A loopback JSON API that stores objects and checks resumable upload framing. It keeps every
//! object of its one bucket (create-only uploads, resumable or multipart, listing and exact
//! generation reads), and `object` mirrors the one last created, patched or deleted, for the tests
//! that follow a single object. Faults and the hosts of the requests it saw are scripted and
//! recorded in [`State`]; the `put`, `insert`, `body` and `names` helpers let a test stand in for the
//! provider that reads and writes the same bucket.
#![allow(dead_code)]
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread::JoinHandle,
    time::Duration,
};

/// One stored object: its JSON metadata and its bytes.
pub struct Stored {
    pub json: Value,
    pub body: Vec<u8>,
}

/// The most bytes the fake keeps for one object. A larger resumable upload keeps only its size and
/// checksum, so a test that streams hundreds of MiB through the fake measures the code under test,
/// not the fake. Reading such an object back answers no bytes.
const RETAINED_BODY_LIMIT: usize = 8 * 1024 * 1024;

/// The generation of the first object a fake stores; each later one is one higher.
const FIRST_GENERATION: u64 = 42;
/// The bucket name the objects of the fake report.
pub const BUCKET: &str = "example-bucket";

#[derive(Default)]
pub struct State {
    pub object: Option<Value>,
    pub objects: BTreeMap<String, Stored>,
    /// The `Host` header of every request, to prove that nothing left loopback.
    pub hosts: Vec<String>,
    /// Statuses the next upload starts answer, in order, before any is stored.
    pub fail_uploads: Vec<u16>,
    pub fail_metadata_reads: Vec<u16>,
    pub fail_media_reads: Vec<u16>,
    pub fail_patches: Vec<u16>,
    /// A PATCH can take effect even though its response is a transient error.
    pub lose_patch_response: bool,
    pub chunks: Vec<(usize, bool)>,
    pub requests: Vec<(String, HashMap<String, String>, Value)>,
    pub corrupt_crc: bool,
    pub reject_crc: bool,
    pub complete_race: bool,
    session: Value,
    session_generation: u64,
    data: Vec<u8>,
    created: u64,
    size: usize,
    crc: u32,
}

impl State {
    /// Stores `body` under `name` as the next generation, replacing any object there: the write of
    /// a provider that is not bound by the create-only rule.
    pub fn insert(&mut self, name: &str, body: &[u8]) -> u64 {
        let generation = FIRST_GENERATION + self.created;
        self.created += 1;
        let crc = crc32c::crc32c(body);
        let json = json!({
            "name": name,
            "bucket": BUCKET,
            "generation": generation.to_string(),
            "metageneration": "1",
            "updated": "2026-01-01T00:00:00Z",
            "size": body.len().to_string(),
            "crc32c": STANDARD.encode(crc.to_be_bytes()),
        });
        self.object = Some(json.clone());
        self.objects.insert(
            name.to_owned(),
            Stored {
                json,
                body: body.to_vec(),
            },
        );
        generation
    }

    /// The bytes of the object `name`.
    pub fn body(&self, name: &str) -> Option<Vec<u8>> {
        self.objects.get(name).map(|stored| stored.body.clone())
    }

    /// The names of the objects, in order.
    pub fn names(&self) -> Vec<String> {
        self.objects.keys().cloned().collect()
    }
}

pub struct FakeGcs {
    pub state: Arc<Mutex<State>>,
    endpoint: String,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}
impl FakeGcs {
    pub fn start() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", server.server_addr());
        let state = Arc::new(Mutex::new(State::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let worker = {
            let (state, stop, endpoint) = (state.clone(), stop.clone(), endpoint.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    if let Some(request) = server.recv_timeout(Duration::from_millis(10)).unwrap() {
                        serve(request, &state, &endpoint);
                    }
                }
            })
        };
        Self {
            state,
            endpoint,
            stop,
            worker: Some(worker),
        }
    }
    /// The `http://127.0.0.1:<port>` origin the fake listens on.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }
    pub fn client(&self) -> runnel_gcs_client::GoogleStorageClient {
        // Uploads use the SDK's real JSON transport. Its metadata transport is gRPC, so
        // an injected SDK control stub forwards those typed requests to the JSON fake.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let storage = runtime
            .block_on(
                google_cloud_storage::client::Storage::builder()
                    .with_endpoint(&self.endpoint)
                    .with_credentials(
                        google_cloud_auth::credentials::anonymous::Builder::new().build(),
                    )
                    .build(),
            )
            .unwrap();
        let control = google_cloud_storage::client::StorageControl::from_stub(JsonControl {
            endpoint: self.endpoint.clone(),
            http: reqwest::Client::new(),
        });
        runnel_gcs_client::GoogleStorageClient::from_bound_clients(runtime, storage, control)
    }
}
impl Drop for FakeGcs {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        self.worker.take().unwrap().join().unwrap();
    }
}

/// The metadata part and the media part of a `multipart/related` upload body.
fn split_multipart<'a>(body: &'a [u8], boundary: &str) -> (&'a [u8], &'a [u8]) {
    let delimiter = format!("\r\n--{boundary}").into_bytes();
    let find = |from: usize| {
        (from..body.len().saturating_sub(delimiter.len() - 1))
            .find(|at| body[*at..].starts_with(&delimiter))
            .expect("a multipart delimiter")
    };
    // Each part is `\r\n<headers>\r\n\r\n<content>` between two delimiters.
    let content = |from: usize, end: usize| {
        let headers_end = (from..end)
            .find(|at| body[*at..].starts_with(b"\r\n\r\n"))
            .expect("part headers");
        &body[headers_end + 4..end]
    };
    let opening = format!("--{boundary}").len();
    let first = find(opening);
    let second = find(first + delimiter.len());
    (
        content(opening, first),
        content(first + delimiter.len(), second),
    )
}

fn percent_decode(segment: &str) -> String {
    let bytes = segment.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while at < bytes.len() {
        let hex = bytes
            .get(at + 1..at + 3)
            .and_then(|pair| std::str::from_utf8(pair).ok())
            .and_then(|pair| u8::from_str_radix(pair, 16).ok());
        match (bytes[at], hex) {
            (b'%', Some(byte)) => {
                out.push(byte);
                at += 3;
            }
            (byte, _) => {
                out.push(byte);
                at += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn serve(mut request: tiny_http::Request, state: &Mutex<State>, endpoint: &str) {
    let url = url::Url::parse(&format!("{endpoint}{}", request.url())).unwrap();
    let query: HashMap<_, _> = url
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    let method = request.method().as_str().to_owned();
    let range = request
        .headers()
        .iter()
        .find(|h| h.field.equiv("Content-Range"))
        .map(|h| h.value.as_str().to_owned())
        .unwrap_or_default();
    let hash = request
        .headers()
        .iter()
        .find(|h| h.field.equiv("x-goog-hash"))
        .map(|h| h.value.as_str().to_owned())
        .unwrap_or_default();
    let mut body = Vec::new();
    request.as_reader().read_to_end(&mut body).unwrap();
    let content_type = request
        .headers()
        .iter()
        .find(|h| h.field.equiv("Content-Type"))
        .map(|h| h.value.as_str().to_owned())
        .unwrap_or_default();
    let host = request
        .headers()
        .iter()
        .find(|h| h.field.equiv("Host"))
        .map(|h| h.value.as_str().to_owned())
        .unwrap_or_default();
    let json: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
    let segments: Vec<String> = url
        .path_segments()
        .map(|parts| parts.map(percent_decode).collect())
        .unwrap_or_default();
    // `/storage/v1/b/<bucket>/o[/<object>]` names the object after `o`; an upload names it in the
    // query or the metadata.
    let named = segments
        .iter()
        .position(|segment| segment == "o")
        .map(|at| segments[at + 1..].join("/"));
    let mut state = state.lock().unwrap();
    state.hosts.push(host);
    state
        .requests
        .push((method.clone(), query.clone(), json.clone()));
    let mut headers = vec![("Content-Type", "application/json".to_owned())];
    let mut raw: Option<Vec<u8>> = None;
    let (status, answer) = match method.as_str() {
        "GET"
            if query.get("alt").is_some_and(|value| value == "media")
                && !state.fail_media_reads.is_empty() =>
        {
            (state.fail_media_reads.remove(0), Value::Null)
        }
        "GET" if !query.contains_key("alt") && !state.fail_metadata_reads.is_empty() => {
            (state.fail_metadata_reads.remove(0), Value::Null)
        }
        "PATCH" if !state.fail_patches.is_empty() => (state.fail_patches.remove(0), Value::Null),
        "POST" if !state.fail_uploads.is_empty() => (state.fail_uploads.remove(0), Value::Null),
        "POST" if query.get("uploadType").map(String::as_str) == Some("multipart") => {
            let boundary = content_type.split("boundary=").nth(1).unwrap_or_default();
            let (metadata, media) = split_multipart(&body, boundary.trim_matches('"'));
            let metadata: Value = serde_json::from_slice(metadata).unwrap_or(Value::Null);
            let name = query
                .get("name")
                .cloned()
                .or_else(|| metadata["name"].as_str().map(str::to_owned))
                .unwrap_or_default();
            if state.objects.contains_key(&name) {
                (412, Value::Null)
            } else {
                state.insert(&name, media);
                let object = state.objects[&name].json.clone();
                (200, object)
            }
        }
        "POST" => {
            assert_eq!(
                query.get("uploadType").map(String::as_str),
                Some("resumable")
            );
            let generation = query
                .get("ifGenerationMatch")
                .and_then(|value| value.parse::<u64>().ok())
                .expect("generation precondition");
            let name = json["name"]
                .as_str()
                .map(str::to_owned)
                .or_else(|| query.get("name").cloned())
                .unwrap_or_default();
            let actual = state
                .objects
                .get(&name)
                .and_then(|object| object.json["generation"].as_str())
                .and_then(|value| value.parse::<u64>().ok());
            if (generation == 0 && actual.is_some())
                || (generation != 0 && actual != Some(generation))
            {
                (412, Value::Null)
            } else {
                state.session = json;
                state.session_generation = generation;
                if state.session["name"].is_null() {
                    state.session["name"] = json!(name);
                }
                state.size = 0;
                state.crc = 0;
                state.data.clear();
                headers.push(("Location", format!("{endpoint}/session")));
                (200, Value::Null)
            }
        }
        "PUT" => {
            let (span, total) = range
                .strip_prefix("bytes ")
                .unwrap()
                .split_once('/')
                .unwrap();
            let final_chunk = total != "*";
            if span != "*" {
                let (start, end) = span.split_once('-').unwrap();
                assert_eq!(start.parse::<usize>().unwrap(), state.size);
                assert_eq!(end.parse::<usize>().unwrap() + 1, state.size + body.len());
            } else {
                assert!(body.is_empty());
            }
            if !final_chunk {
                assert_eq!(body.len() % (256 * 1024), 0);
            }
            state.chunks.push((body.len(), final_chunk));
            if state.size + body.len() <= RETAINED_BODY_LIMIT {
                state.data.extend_from_slice(&body);
            } else if !state.data.is_empty() {
                state.data = Vec::new();
            }
            state.crc = crc32c::crc32c_append(state.crc, &body);
            state.size += body.len();
            if final_chunk {
                assert_eq!(total.parse::<usize>().unwrap(), state.size);
                let expected = format!("crc32c={}", STANDARD.encode(state.crc.to_be_bytes()));
                assert_eq!(hash, expected, "final chunk carries the in-flight CRC32C");
                if state.reject_crc {
                    (400, Value::Null)
                } else if state.complete_race || {
                    let name = state.session["name"].as_str().unwrap_or_default();
                    let actual = state
                        .objects
                        .get(name)
                        .and_then(|object| object.json["generation"].as_str())
                        .and_then(|value| value.parse::<u64>().ok());
                    (state.session_generation == 0 && actual.is_some())
                        || (state.session_generation != 0
                            && actual != Some(state.session_generation))
                } {
                    (412, Value::Null)
                } else {
                    let mut object = state.session.clone();
                    object["bucket"] = json!(BUCKET);
                    let generation = FIRST_GENERATION + state.created;
                    state.created += 1;
                    object["generation"] = json!(generation.to_string());
                    object["metageneration"] = json!("1");
                    object["updated"] = json!("2026-01-01T00:00:00Z");
                    object["size"] = json!(state.size.to_string());
                    let crc = if state.corrupt_crc {
                        state.crc ^ 1
                    } else {
                        state.crc
                    };
                    object["crc32c"] = json!(STANDARD.encode(crc.to_be_bytes()));
                    let name = object["name"].as_str().unwrap_or_default().to_owned();
                    let body = std::mem::take(&mut state.data);
                    state.object = Some(object.clone());
                    state.objects.insert(
                        name,
                        Stored {
                            json: object.clone(),
                            body,
                        },
                    );
                    (200, object)
                }
            } else {
                if state.size > 0 {
                    headers.push(("Range", format!("bytes=0-{}", state.size - 1)));
                }
                (308, Value::Null)
            }
        }
        "GET" if named.as_deref() == Some("") => {
            let prefix = query.get("prefix").cloned().unwrap_or_default();
            let items: Vec<Value> = state
                .objects
                .iter()
                .filter(|(name, _)| name.starts_with(&prefix))
                .map(|(_, stored)| stored.json.clone())
                .collect();
            (200, json!({"items": items}))
        }
        "GET" => match named.as_deref().and_then(|name| state.objects.get(name)) {
            Some(stored)
                if query
                    .get("generation")
                    .is_some_and(|wanted| *wanted != stored.json["generation"]) =>
            {
                (404, Value::Null)
            }
            Some(stored) if query.get("alt").map(String::as_str) == Some("media") => {
                let crc = STANDARD.encode(crc32c::crc32c(&stored.body).to_be_bytes());
                headers = vec![
                    ("Content-Type", "application/octet-stream".to_owned()),
                    (
                        "x-goog-generation",
                        stored.json["generation"].as_str().unwrap().to_owned(),
                    ),
                    ("x-goog-metageneration", "1".to_owned()),
                    (
                        "x-goog-stored-content-length",
                        stored.body.len().to_string(),
                    ),
                    ("x-goog-stored-content-encoding", "identity".to_owned()),
                    ("x-goog-hash", format!("crc32c={crc}")),
                ];
                raw = Some(stored.body.clone());
                (200, Value::Null)
            }
            Some(stored) => (200, stored.json.clone()),
            None => (404, Value::Null),
        },
        "PATCH" => match named
            .as_deref()
            .and_then(|name| state.objects.get_mut(name))
            .map(|stored| &mut stored.json)
        {
            None => (404, Value::Null),
            Some(object) => {
                let matches = query
                    .get("ifGenerationMatch")
                    .is_none_or(|v| v == object["generation"].as_str().unwrap())
                    && query.get("ifMetagenerationMatch").map(String::as_str)
                        == object["metageneration"].as_str();
                if !matches {
                    (412, Value::Null)
                } else {
                    for (key, value) in json["metadata"].as_object().unwrap() {
                        object["metadata"][key] = value.clone();
                    }
                    let next = object["metageneration"]
                        .as_str()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
                        + 1;
                    object["metageneration"] = json!(next.to_string());
                    let object = object.clone();
                    state.object = Some(object.clone());
                    if std::mem::take(&mut state.lose_patch_response) {
                        (503, Value::Null)
                    } else {
                        (200, object)
                    }
                }
            }
        },
        "DELETE" => match named
            .as_deref()
            .and_then(|name| state.objects.get(name))
            .map(|stored| stored.json.clone())
        {
            None => (404, Value::Null),
            Some(object) => {
                assert_eq!(query.get("generation"), query.get("ifGenerationMatch"));
                let matches = query.get("ifGenerationMatch").map(String::as_str)
                    == object["generation"].as_str()
                    && query
                        .get("ifMetagenerationMatch")
                        .is_none_or(|v| v == object["metageneration"].as_str().unwrap());
                if matches {
                    state.objects.remove(named.as_deref().unwrap_or_default());
                    state.object = None;
                    (204, Value::Null)
                } else {
                    (412, Value::Null)
                }
            }
        },
        _ => panic!("unexpected fake request: {method} {}", url.path()),
    };
    let answer = if status >= 400 {
        json!({"error": {"code": status, "message": "fake failure"}})
    } else {
        answer
    };
    drop(state);
    let body = if let Some(raw) = raw {
        raw
    } else if status == 204 || answer.is_null() {
        Vec::new()
    } else {
        serde_json::to_vec(&answer).unwrap()
    };
    let mut response = tiny_http::Response::from_data(body).with_status_code(status);
    for (name, value) in headers {
        response.add_header(tiny_http::Header::from_bytes(name, value).unwrap());
    }
    request.respond(response).unwrap();
}

#[derive(Debug)]
struct JsonControl {
    endpoint: String,
    http: reqwest::Client,
}
impl JsonControl {
    async fn request(
        &self,
        method: reqwest::Method,
        bucket: &str,
        object: &str,
        query: Vec<(&str, String)>,
        body: Option<Value>,
    ) -> google_cloud_storage::Result<Value> {
        let bucket = bucket.strip_prefix("projects/_/buckets/").unwrap();
        let mut url = url::Url::parse(&self.endpoint).unwrap();
        {
            let mut path = url.path_segments_mut().unwrap();
            path.extend(["storage", "v1", "b", bucket, "o"]);
            if !object.is_empty() {
                path.push(object);
            }
        }
        url.query_pairs_mut().extend_pairs(query);
        let patch = method == reqwest::Method::PATCH;
        let mut request = self.http.request(method, url);
        if let Some(body) = body {
            request = request
                .header("content-type", "application/json")
                .body(serde_json::to_vec(&body).unwrap());
        }
        let response = request
            .send()
            .await
            .map_err(google_cloud_gax::error::Error::io)?;
        let status = response.status().as_u16();
        let bytes = response
            .bytes()
            .await
            .map_err(google_cloud_gax::error::Error::io)?;
        if status == 412 && patch {
            use google_cloud_gax::error::{
                Error,
                rpc::{Code, Status},
            };
            return Err(Error::service(
                Status::default().set_code(Code::FailedPrecondition),
            ));
        }
        if status >= 400 {
            return Err(google_cloud_gax::error::Error::http(
                status,
                Default::default(),
                bytes,
            ));
        }
        Ok(if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap()
        })
    }
}
fn sdk_object(mut json: Value) -> google_cloud_storage::model::Object {
    // Map the JSON API names onto the SDK model's serde names.
    json["updateTime"] = json["updated"].clone();
    if let Some(crc) = json["crc32c"].as_str() {
        let crc: [u8; 4] = STANDARD.decode(crc).unwrap().try_into().unwrap();
        json["checksums"] = json!({"crc32c": u32::from_be_bytes(crc)});
    }
    serde_json::from_value(json).unwrap()
}
impl google_cloud_storage::stub::StorageControl for JsonControl {
    async fn list_objects(
        &self,
        request: google_cloud_storage::model::ListObjectsRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<
        google_cloud_gax::response::Response<google_cloud_storage::model::ListObjectsResponse>,
    > {
        // The fake answers the whole listing in one page.
        let json = self
            .request(
                reqwest::Method::GET,
                &request.parent,
                "",
                vec![("prefix", request.prefix.clone())],
                None,
            )
            .await?;
        let objects = json["items"]
            .as_array()
            .into_iter()
            .flatten()
            .cloned()
            .map(sdk_object);
        Ok(google_cloud_gax::response::Response::from(
            google_cloud_storage::model::ListObjectsResponse::new().set_objects(objects),
        ))
    }
    async fn get_object(
        &self,
        request: google_cloud_storage::model::GetObjectRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<
        google_cloud_gax::response::Response<google_cloud_storage::model::Object>,
    > {
        let json = self
            .request(
                reqwest::Method::GET,
                &request.bucket,
                &request.object,
                vec![],
                None,
            )
            .await?;
        Ok(google_cloud_gax::response::Response::from(sdk_object(json)))
    }
    async fn update_object(
        &self,
        request: google_cloud_storage::model::UpdateObjectRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<
        google_cloud_gax::response::Response<google_cloud_storage::model::Object>,
    > {
        let object = request.object.unwrap();
        assert_eq!(request.if_generation_match, Some(object.generation));
        let paths = request.update_mask.unwrap().paths;
        assert_eq!(paths.len(), object.metadata.len());
        for key in object.metadata.keys() {
            assert!(paths.contains(&format!("metadata.{key}")));
        }
        let query = vec![
            (
                "ifGenerationMatch",
                request.if_generation_match.unwrap().to_string(),
            ),
            (
                "ifMetagenerationMatch",
                request.if_metageneration_match.unwrap().to_string(),
            ),
        ];
        let json = self
            .request(
                reqwest::Method::PATCH,
                &object.bucket,
                &object.name,
                query,
                Some(json!({"metadata": object.metadata})),
            )
            .await?;
        Ok(google_cloud_gax::response::Response::from(sdk_object(json)))
    }
    async fn delete_object(
        &self,
        request: google_cloud_storage::model::DeleteObjectRequest,
        _: google_cloud_gax::options::RequestOptions,
    ) -> google_cloud_storage::Result<google_cloud_gax::response::Response<()>> {
        let mut query = vec![
            ("generation", request.generation.to_string()),
            (
                "ifGenerationMatch",
                request.if_generation_match.unwrap().to_string(),
            ),
        ];
        if let Some(meta) = request.if_metageneration_match {
            query.push(("ifMetagenerationMatch", meta.to_string()));
        }
        self.request(
            reqwest::Method::DELETE,
            &request.bucket,
            &request.object,
            query,
            None,
        )
        .await?;
        Ok(google_cloud_gax::response::Response::from(()))
    }
}

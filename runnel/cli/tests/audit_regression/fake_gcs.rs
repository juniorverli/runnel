//! A fake Cloud Storage JSON API on loopback HTTP with fault rules: modelled on the Python fake of the first harness.
//!
//! It serves what `runnel run` sends through `RUNNEL_GCS_LOOPBACK_ENDPOINT` to a `gcs`
//! destination in the `staging` layout: multipart and resumable uploads with
//! `ifGenerationMatch`, downloads of an exact generation, listing and deletion. Only the latest
//! generation of an object is kept. The wire helpers are the ones of the memory benchmark's
//! fake. The gRPC surface (`google.storage.v2.Storage`), which the `flat_parts` layout needs
//! for its rewrite, is not served: scenarios on that layout are not in this battery.
//!
//! A rule matches a request by method and object name and injects one fault:
//!   `Status`             answer the code without applying the write
//!   `AppliedThenStatus`  apply the write and answer the code (a lost acknowledgement)
//!   `Hang`               hold the request until `release`, then apply and answer
//!   `HangAfterApply`     apply the write, then hold the answer
//!   `Delay`              apply and answer after the delay (a slow server)

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use wire::{Reply, boundary_of, error, parse_query, percent_decode, reply, split_multipart};

#[path = "../../../../dev/benchmarks/memory/tests/memory/fake_gcs/wire.rs"]
mod wire;

#[derive(Clone, Copy, Debug)]
pub enum Action {
    Status(u16),
    AppliedThenStatus(u16),
    AppliedThenRejectReadback,
    Hang,
    HangAfterApply,
    Delay(Duration),
}

/// One fault rule: the `nth` matching request and the `times - 1` after it get `action`.
#[derive(Clone, Debug)]
pub struct Rule {
    method: &'static str,
    prefix: String,
    suffix: String,
    nth: usize,
    times: usize,
    action: Action,
    seen: usize,
}

impl Rule {
    /// A rule for requests of `method` on an object whose name starts with `prefix`.
    pub fn new(method: &'static str, prefix: impl Into<String>, action: Action) -> Self {
        Self {
            method,
            prefix: prefix.into(),
            suffix: String::new(),
            nth: 1,
            times: 1,
            action,
            seen: 0,
        }
    }

    /// Writes of the commit pointer of any pipeline under destination prefix `prefix`.
    pub fn pointer_write(prefix: &str, action: Action) -> Self {
        Self::new(
            "POST",
            format!("{prefix}/_runnel/control/pipelines/"),
            action,
        )
        .suffix("/commit-pointer.json")
    }

    pub fn suffix(mut self, suffix: &str) -> Self {
        self.suffix = suffix.to_owned();
        self
    }

    pub fn nth(mut self, nth: usize) -> Self {
        self.nth = nth;
        self
    }

    pub fn times(mut self, times: usize) -> Self {
        self.times = times;
        self
    }

    fn matches(&self, method: &str, object: &str) -> bool {
        self.method == method && object.starts_with(&self.prefix) && object.ends_with(&self.suffix)
    }
}

/// One logged request.
#[derive(Clone, Debug)]
pub struct Logged {
    pub method: String,
    pub object: String,
    /// The status answered; 0 while a held request has no answer yet.
    pub status: u16,
    #[allow(
        dead_code,
        reason = "logged for the cases that wait in wall time; none reads it now"
    )]
    pub if_generation_match: Option<i64>,
    /// Seconds since the server started.
    #[allow(
        dead_code,
        reason = "logged for the cases that wait in wall time; none reads it now"
    )]
    pub at: f64,
}

struct Stored {
    generation: i64,
    body: Vec<u8>,
    content_type: String,
}

struct Resumable {
    bucket: String,
    object: String,
    if_generation_match: Option<i64>,
    content_type: String,
    data: Vec<u8>,
}

struct State {
    objects: BTreeMap<(String, String), Stored>,
    uploads: HashMap<String, Resumable>,
    generation: i64,
    next_upload: u64,
    rules: Vec<Rule>,
    log: Vec<Logged>,
    /// The `METHOD object` of the request a hang rule holds.
    held: Option<String>,
    hold: bool,
    started: Instant,
}

fn object_json(bucket: &str, name: &str, stored: &Stored) -> Value {
    json!({
        "kind": "storage#object",
        "id": format!("{bucket}/{name}/{}", stored.generation),
        "name": name,
        "bucket": bucket,
        "generation": stored.generation.to_string(),
        "metageneration": "1",
        "size": stored.body.len().to_string(),
        "md5Hash": STANDARD.encode(md5::compute(&stored.body).0),
        "crc32c": STANDARD.encode(crc32c::crc32c(&stored.body).to_be_bytes()),
        "contentType": stored.content_type,
        "timeCreated": "2026-01-01T00:00:00.000Z",
        "updated": "2026-01-01T00:00:00.000Z",
        "storageClass": "STANDARD",
    })
}

fn ok_json(value: &Value) -> Reply {
    reply(
        200,
        vec![("Content-Type", "application/json".into())],
        value.to_string().into_bytes(),
    )
}

/// What a request carries, read before the state is locked.
struct Call {
    method: String,
    path: String,
    query: HashMap<String, String>,
    content_type: String,
    range: String,
    body: Vec<u8>,
}

impl State {
    fn store(
        &mut self,
        (bucket, name): (&str, &str),
        precondition: Option<i64>,
        content_type: &str,
        body: Vec<u8>,
    ) -> Reply {
        let key = (bucket.to_owned(), name.to_owned());
        let current = self.objects.get(&key).map_or(0, |stored| stored.generation);
        if precondition.is_some_and(|expected| expected != current) {
            return error(412, "Precondition Failed");
        }
        self.generation += 1;
        let stored = Stored {
            generation: self.generation,
            body,
            content_type: content_type.to_owned(),
        };
        let answer = ok_json(&object_json(bucket, name, &stored));
        self.objects.insert(key, stored);
        answer
    }

    /// The object a request names, for the rules and the log.
    fn object_of(&self, call: &Call) -> String {
        let segments: Vec<&str> = call.path.trim_start_matches('/').split('/').collect();
        match segments.as_slice() {
            ["upload", "resumable", id] => self
                .uploads
                .get(*id)
                .map(|upload| upload.object.clone())
                .unwrap_or_default(),
            ["upload", ..] => {
                if let Some(name) = call.query.get("name") {
                    return name.clone();
                }
                let metadata =
                    if call.query.get("uploadType").map(String::as_str) == Some("multipart") {
                        boundary_of(&call.content_type)
                            .and_then(|boundary| split_multipart(&call.body, &boundary))
                            .and_then(|parts| parts.first().copied())
                            .map(|(start, end)| call.body[start..end].to_vec())
                            .unwrap_or_default()
                    } else {
                        call.body.clone()
                    };
                serde_json::from_slice::<Value>(&metadata)
                    .ok()
                    .and_then(|value| value["name"].as_str().map(str::to_owned))
                    .unwrap_or_default()
            }
            ["storage", "v1", "b", _, "o", object, ..] => percent_decode(object),
            ["storage", "v1", "b", _, "o"] => format!(
                "prefix={}",
                call.query.get("prefix").map_or("", String::as_str)
            ),
            _ => String::new(),
        }
    }

    fn handle(&mut self, call: &Call, port: u16) -> Reply {
        let segments: Vec<&str> = call.path.trim_start_matches('/').split('/').collect();
        let precondition = call
            .query
            .get("ifGenerationMatch")
            .and_then(|generation| generation.parse().ok());
        match (call.method.as_str(), segments.as_slice()) {
            ("POST", ["upload", "storage", "v1", "b", bucket, "o"]) => {
                self.upload(&percent_decode(bucket), call, precondition, port)
            }
            ("PUT", ["upload", "resumable", id]) => self.resume(id, &call.range, &call.body),
            ("GET", ["storage", "v1", "b", bucket]) => {
                ok_json(&json!({"kind": "storage#bucket", "id": bucket, "name": bucket}))
            }
            ("GET", ["storage", "v1", "b", bucket, "o"]) => {
                self.list(&percent_decode(bucket), call)
            }
            ("GET", ["storage", "v1", "b", bucket, "o", object]) => self.download(
                &percent_decode(bucket),
                &percent_decode(object),
                &call.query,
            ),
            ("DELETE", ["storage", "v1", "b", bucket, "o", object]) => {
                let key = (percent_decode(bucket), percent_decode(object));
                let Some(current) = self.objects.get(&key).map(|stored| stored.generation) else {
                    return error(404, "No such object");
                };
                let wanted = call
                    .query
                    .get("generation")
                    .and_then(|generation| generation.parse::<i64>().ok());
                if precondition.is_some_and(|expected| expected != current) {
                    return error(412, "generation");
                }
                if wanted.is_some_and(|expected| expected != current) {
                    return error(404, "generation");
                }
                self.objects.remove(&key);
                reply(204, Vec::new(), Vec::new())
            }
            _ => error(
                501,
                &format!("fake GCS does not implement {} {}", call.method, call.path),
            ),
        }
    }

    fn upload(&mut self, bucket: &str, call: &Call, precondition: Option<i64>, port: u16) -> Reply {
        match call.query.get("uploadType").map(String::as_str) {
            Some("multipart") => {
                let Some(parts) = boundary_of(&call.content_type)
                    .and_then(|boundary| split_multipart(&call.body, &boundary))
                else {
                    return error(400, "malformed multipart body");
                };
                let Some(&(media_start, media_end)) = parts.get(1) else {
                    return error(400, "multipart body needs metadata and media parts");
                };
                let metadata: Value = serde_json::from_slice(&call.body[parts[0].0..parts[0].1])
                    .unwrap_or(Value::Null);
                let Some(name) = call
                    .query
                    .get("name")
                    .cloned()
                    .or_else(|| metadata["name"].as_str().map(str::to_owned))
                else {
                    return error(400, "object name missing");
                };
                let kind = metadata["contentType"]
                    .as_str()
                    .unwrap_or("application/octet-stream");
                self.store(
                    (bucket, &name),
                    precondition,
                    kind,
                    call.body[media_start..media_end].to_vec(),
                )
            }
            Some("resumable") => {
                let metadata: Value = serde_json::from_slice(&call.body).unwrap_or(Value::Null);
                let Some(object) = call
                    .query
                    .get("name")
                    .cloned()
                    .or_else(|| metadata["name"].as_str().map(str::to_owned))
                else {
                    return error(400, "object name missing");
                };
                self.next_upload += 1;
                let id = format!("u{}", self.next_upload);
                let upload = Resumable {
                    bucket: bucket.into(),
                    object,
                    if_generation_match: precondition,
                    content_type: metadata["contentType"]
                        .as_str()
                        .unwrap_or("application/octet-stream")
                        .to_owned(),
                    data: Vec::new(),
                };
                self.uploads.insert(id.clone(), upload);
                let location = format!("http://127.0.0.1:{port}/upload/resumable/{id}");
                reply(200, vec![("Location", location)], Vec::new())
            }
            other => error(501, &format!("unsupported uploadType {other:?}")),
        }
    }

    /// One `PUT` of a resumable upload: `bytes a-b/total|*` appends, `bytes */total|*` asks.
    fn resume(&mut self, id: &str, range: &str, body: &[u8]) -> Reply {
        let Some(upload) = self.uploads.get_mut(id) else {
            return error(404, "unknown upload");
        };
        let Some((span, total)) = range.strip_prefix("bytes ").and_then(|r| r.split_once('/'))
        else {
            return error(400, "malformed Content-Range");
        };
        if span != "*" {
            let start = span.split('-').next().and_then(|s| s.parse::<usize>().ok());
            if start != Some(upload.data.len()) {
                return error(400, "upload chunks must be sequential");
            }
            upload.data.extend_from_slice(body);
        }
        if total.parse::<usize>().ok() == Some(upload.data.len()) {
            let upload = self.uploads.remove(id).expect("present");
            return self.store(
                (&upload.bucket, &upload.object),
                upload.if_generation_match,
                &upload.content_type,
                upload.data,
            );
        }
        let persisted = upload.data.len();
        let headers = if persisted == 0 {
            Vec::new()
        } else {
            vec![("Range", format!("bytes=0-{}", persisted - 1))]
        };
        reply(308, headers, Vec::new())
    }

    fn list(&self, bucket: &str, call: &Call) -> Reply {
        let prefix = call.query.get("prefix").map_or("", String::as_str);
        let number = |name: &str, default: usize| {
            call.query
                .get(name)
                .and_then(|value| value.parse().ok())
                .unwrap_or(default)
        };
        let (start, limit) = (number("pageToken", 0), number("maxResults", 1000));
        let names: Vec<&(String, String)> = self
            .objects
            .keys()
            .filter(|(b, name)| b == bucket && name.starts_with(prefix))
            .collect();
        let items: Vec<Value> = names
            .iter()
            .skip(start)
            .take(limit)
            .map(|key| object_json(bucket, &key.1, &self.objects[*key]))
            .collect();
        let mut out = json!({"kind": "storage#objects", "items": items});
        if start + limit < names.len() {
            out["nextPageToken"] = json!((start + limit).to_string());
        }
        ok_json(&out)
    }

    fn download(&self, bucket: &str, name: &str, query: &HashMap<String, String>) -> Reply {
        let Some(stored) = self.objects.get(&(bucket.to_owned(), name.to_owned())) else {
            return error(404, "No such object");
        };
        if let Some(wanted) = query.get("generation").and_then(|g| g.parse::<i64>().ok())
            && wanted != stored.generation
        {
            return error(404, "No such generation");
        }
        if query.get("alt").map(String::as_str) != Some("media") {
            return ok_json(&object_json(bucket, name, stored));
        }
        let hash = format!(
            "crc32c={},md5={}",
            STANDARD.encode(crc32c::crc32c(&stored.body).to_be_bytes()),
            STANDARD.encode(md5::compute(&stored.body).0)
        );
        let headers = vec![
            ("Content-Type", "application/octet-stream".into()),
            ("x-goog-generation", stored.generation.to_string()),
            ("x-goog-metageneration", "1".into()),
            (
                "x-goog-stored-content-length",
                stored.body.len().to_string(),
            ),
            ("x-goog-stored-content-encoding", "identity".into()),
            ("x-goog-hash", hash),
        ];
        reply(200, headers, stored.body.clone())
    }
}

fn send(request: tiny_http::Request, answer: Reply) {
    let mut response = tiny_http::Response::from_data(answer.body).with_status_code(answer.status);
    for (name, value) in answer.headers {
        response.add_header(
            tiny_http::Header::from_bytes(name.as_bytes(), value.as_bytes()).expect("header"),
        );
    }
    let _ = request.respond(response);
}

/// Hold the calling request while the hold flag is up (at most 600 s).
fn hold(state: &Mutex<State>, key: String) {
    {
        let mut state = state.lock().unwrap();
        state.held = Some(key);
        state.hold = true;
    }
    let end = Instant::now() + Duration::from_secs(600);
    while state.lock().unwrap().hold && Instant::now() < end {
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn serve(state: &Mutex<State>, mut request: tiny_http::Request, port: u16) {
    let header = |request: &tiny_http::Request, name: &'static str| {
        request
            .headers()
            .iter()
            .find(|h| h.field.equiv(name))
            .map(|h| h.value.as_str().to_owned())
            .unwrap_or_default()
    };
    let url = request.url().to_owned();
    let (path, query) = url.split_once('?').unwrap_or((&url, ""));
    let mut call = Call {
        method: request.method().as_str().to_owned(),
        path: path.to_owned(),
        query: parse_query(query),
        content_type: header(&request, "Content-Type"),
        range: header(&request, "Content-Range"),
        body: Vec::new(),
    };
    if request.as_reader().read_to_end(&mut call.body).is_err() {
        return;
    }
    let (action, key, applied, entry) = {
        let mut state = state.lock().unwrap();
        let object = state.object_of(&call);
        let key = format!("{} {object}", call.method);
        let mut action = None;
        for rule in &mut state.rules {
            if rule.matches(&call.method, &object) {
                rule.seen += 1;
                if rule.nth <= rule.seen && rule.seen < rule.nth + rule.times {
                    action = Some(rule.action);
                    break;
                }
            }
        }
        let applied = match action {
            None
            | Some(
                Action::AppliedThenStatus(_)
                | Action::AppliedThenRejectReadback
                | Action::HangAfterApply
                | Action::Delay(_),
            ) => Some(state.handle(&call, port)),
            Some(Action::Status(_) | Action::Hang) => None,
        };
        if matches!(action, Some(Action::AppliedThenRejectReadback)) {
            state
                .rules
                .push(Rule::new("GET", &object, Action::Status(403)).times(100_000));
        }
        let status = match action {
            None | Some(Action::Delay(_)) => applied.as_ref().map_or(0, |answer| answer.status),
            Some(Action::Status(code) | Action::AppliedThenStatus(code)) => code,
            Some(Action::AppliedThenRejectReadback) => 403,
            Some(Action::Hang | Action::HangAfterApply) => 0,
        };
        let at = state.started.elapsed().as_secs_f64();
        state.log.push(Logged {
            method: call.method.clone(),
            object,
            status,
            if_generation_match: call
                .query
                .get("ifGenerationMatch")
                .and_then(|generation| generation.parse().ok()),
            at,
        });
        (action, key, applied, state.log.len() - 1)
    };
    let answer = match action {
        None => applied.expect("applied"),
        Some(Action::Delay(delay)) => {
            std::thread::sleep(delay);
            applied.expect("applied")
        }
        Some(Action::Status(code) | Action::AppliedThenStatus(code)) => {
            error(code, "injected failure")
        }
        Some(Action::AppliedThenRejectReadback) => error(403, "injected failure"),
        Some(Action::HangAfterApply) => {
            hold(state, key);
            applied.expect("applied")
        }
        Some(Action::Hang) => {
            hold(state, key);
            state.lock().unwrap().handle(&call, port)
        }
    };
    state.lock().unwrap().log[entry].status = answer.status;
    send(request, answer);
}

pub struct FakeGcs {
    port: u16,
    state: Arc<Mutex<State>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl FakeGcs {
    /// Bind an ephemeral loopback port and serve each request on its own thread.
    pub fn start() -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind a loopback port");
        let port = server.server_addr().to_ip().expect("an IP address").port();
        let state = Arc::new(Mutex::new(State {
            objects: BTreeMap::new(),
            uploads: HashMap::new(),
            generation: 0,
            next_upload: 0,
            rules: Vec::new(),
            log: Vec::new(),
            held: None,
            hold: false,
            started: Instant::now(),
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (state, stop) = (state.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::SeqCst) {
                    if let Ok(Some(request)) = server.recv_timeout(Duration::from_millis(25)) {
                        let state = state.clone();
                        std::thread::spawn(move || serve(&state, request, port));
                    }
                }
            })
        };
        Self {
            port,
            state,
            stop,
            thread: Some(thread),
        }
    }

    pub fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    /// Replace the fault rules.
    pub fn rules(&self, rules: Vec<Rule>) {
        self.state.lock().unwrap().rules = rules;
    }

    /// Wait until a hang rule holds a request, and return its `METHOD object`.
    pub fn wait_held(&self, timeout: Duration) -> Option<String> {
        let end = Instant::now() + timeout;
        while Instant::now() < end {
            if let Some(key) = self.state.lock().unwrap().held.clone() {
                return Some(key);
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        None
    }

    /// Let the held request go on.
    pub fn release(&self) {
        let mut state = self.state.lock().unwrap();
        state.hold = false;
        state.held = None;
    }

    /// Every object of `bucket`: name, generation and body.
    pub fn objects(&self, bucket: &str) -> BTreeMap<String, (i64, Vec<u8>)> {
        self.state
            .lock()
            .unwrap()
            .objects
            .iter()
            .filter(|((b, _), _)| b == bucket)
            .map(|((_, name), stored)| (name.clone(), (stored.generation, stored.body.clone())))
            .collect()
    }

    /// Remove, outside the protocol, the objects whose name `matches`. Returns how many.
    pub fn delete_matching(&self, matches: impl Fn(&str) -> bool) -> usize {
        let mut state = self.state.lock().unwrap();
        let before = state.objects.len();
        state.objects.retain(|(_, name), _| !matches(name));
        before - state.objects.len()
    }

    /// Flip one byte of the objects whose name `matches` and keep their generation: silent
    /// corruption. Returns how many.
    pub fn corrupt_matching(&self, matches: impl Fn(&str) -> bool) -> usize {
        let mut state = self.state.lock().unwrap();
        let mut count = 0;
        for ((_, name), stored) in &mut state.objects {
            if matches(name) && !stored.body.is_empty() {
                let middle = stored.body.len() / 2;
                stored.body[middle] ^= 0xFF;
                count += 1;
            }
        }
        count
    }

    pub fn log(&self) -> Vec<Logged> {
        self.state.lock().unwrap().log.clone()
    }
}

impl Drop for FakeGcs {
    fn drop(&mut self) {
        self.state.lock().unwrap().hold = false;
        self.stop.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

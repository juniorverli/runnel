//! Minimal in-memory loopback HTTP doubles for S3 and Azure Blob Storage, used by offline
//! integration tests of `runnel` and `runnel-ops` operator commands.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use tiny_http::{Header, Method, Request, Response, Server, StatusCode};

struct ObjectEntry {
    etag: String,
    body: Vec<u8>,
}

/// An in-memory S3-compatible loopback server supporting path-style GET, HEAD, PUT (with
/// `If-None-Match: *` and `If-Match`), DELETE, and `list-type=2` listing.
pub struct FakeS3 {
    endpoint: String,
    objects: Arc<Mutex<BTreeMap<String, ObjectEntry>>>,
    next_gen: Arc<Mutex<u64>>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl FakeS3 {
    pub fn start() -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind fake S3 server");
        let addr = server.server_addr().to_ip().expect("IPv4 loopback address");
        let endpoint = format!("http://{addr}");
        let objects: Arc<Mutex<BTreeMap<String, ObjectEntry>>> = Arc::default();
        let next_gen = Arc::new(Mutex::new(0u64));
        let stop = Arc::new(AtomicBool::new(false));
        let state = Arc::clone(&objects);
        let gen_counter = Arc::clone(&next_gen);
        let stop_flag = Arc::clone(&stop);
        let worker = thread::spawn(move || {
            while !stop_flag.load(Ordering::Relaxed) {
                match server.recv_timeout(Duration::from_millis(25)) {
                    Ok(Some(request)) => handle_s3(request, &state, &gen_counter),
                    Ok(None) => {}
                    Err(_) => break,
                }
            }
        });
        Self {
            endpoint,
            objects,
            next_gen,
            stop,
            worker: Some(worker),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn put(&self, bucket: &str, key: &str, body: Vec<u8>) -> String {
        let mut generation = self.next_gen.lock().unwrap();
        *generation += 1;
        let etag = format!("\"s3gen-{}\"", *generation);
        self.objects.lock().unwrap().insert(
            format!("{bucket}/{key}"),
            ObjectEntry {
                etag: etag.clone(),
                body,
            },
        );
        etag
    }

    pub fn get(&self, bucket: &str, key: &str) -> Option<Vec<u8>> {
        self.objects
            .lock()
            .unwrap()
            .get(&format!("{bucket}/{key}"))
            .map(|entry| entry.body.clone())
    }

    /// The name of every object held, with its bucket or its account and container first.
    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }
}

impl Drop for FakeS3 {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn header_value(request: &Request, name: &str) -> Option<String> {
    request
        .headers()
        .iter()
        .find(|header| header.field.as_str().as_str().eq_ignore_ascii_case(name))
        .map(|header| header.value.as_str().to_owned())
}

fn split_url(url: &str) -> (&str, BTreeMap<String, String>) {
    let mut parts = url.splitn(2, '?');
    let path = parts.next().unwrap_or("/");
    let mut query = BTreeMap::new();
    if let Some(raw) = parts.next() {
        for pair in raw.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                query.insert(k.to_owned(), percent_decode(v));
            } else if !pair.is_empty() {
                query.insert(pair.to_owned(), String::new());
            }
        }
    }
    (path, query)
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3])
            && let Ok(val) = u8::from_str_radix(hex, 16)
        {
            out.push(val);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn handle_s3(
    mut request: Request,
    objects: &Arc<Mutex<BTreeMap<String, ObjectEntry>>>,
    next_gen: &Arc<Mutex<u64>>,
) {
    let url = request.url().to_owned();
    let (raw_path, query) = split_url(&url);
    let path = percent_decode(raw_path.trim_start_matches('/'));
    let if_none_match = header_value(&request, "If-None-Match");
    let if_match = header_value(&request, "If-Match");

    match request.method() {
        Method::Get if query.get("list-type").map(String::as_str) == Some("2") => {
            let bucket = path.trim_end_matches('/');
            let prefix = query.get("prefix").map(String::as_str).unwrap_or("");
            let full_prefix = format!("{bucket}/{prefix}");
            let map = objects.lock().unwrap();
            let mut xml = String::from(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><IsTruncated>false</IsTruncated>",
            );
            for (k, entry) in map.iter() {
                if let Some(rel) = k.strip_prefix(&format!("{bucket}/"))
                    && k.starts_with(&full_prefix)
                {
                    xml.push_str(&format!(
                        "<Contents><Key>{rel}</Key><ETag>{}</ETag><LastModified>2026-01-01T00:00:00.000Z</LastModified><Size>{}</Size></Contents>",
                        entry.etag,
                        entry.body.len()
                    ));
                }
            }
            xml.push_str("</ListBucketResult>");
            let response = Response::from_string(xml).with_status_code(StatusCode(200));
            let _ = request.respond(response);
        }
        Method::Get => {
            let map = objects.lock().unwrap();
            if let Some(entry) = map.get(&path) {
                if let Some(expected) = if_match.as_deref()
                    && entry.etag != expected
                {
                    let _ = request.respond(
                        Response::from_string("<Error><Code>PreconditionFailed</Code></Error>")
                            .with_status_code(StatusCode(412)),
                    );
                    return;
                }
                let etag_header = Header::from_bytes("ETag", entry.etag.as_bytes()).unwrap();
                let response = Response::from_data(entry.body.clone())
                    .with_status_code(StatusCode(200))
                    .with_header(etag_header);
                let _ = request.respond(response);
            } else {
                let _ = request.respond(
                    Response::from_string("<Error><Code>NoSuchKey</Code></Error>")
                        .with_status_code(StatusCode(404)),
                );
            }
        }
        Method::Head => {
            let map = objects.lock().unwrap();
            if let Some(entry) = map.get(&path) {
                let etag_header = Header::from_bytes("ETag", entry.etag.as_bytes()).unwrap();
                let len_header =
                    Header::from_bytes("Content-Length", entry.body.len().to_string().as_bytes())
                        .unwrap();
                let response = Response::empty(StatusCode(200))
                    .with_header(etag_header)
                    .with_header(len_header);
                let _ = request.respond(response);
            } else {
                let _ = request.respond(Response::empty(StatusCode(404)));
            }
        }
        Method::Put => {
            let mut body = Vec::new();
            let _ = request.as_reader().read_to_end(&mut body);
            let mut map = objects.lock().unwrap();
            let existing = map.get(&path);
            if if_none_match.as_deref() == Some("*") && existing.is_some() {
                let _ = request.respond(
                    Response::from_string("<Error><Code>PreconditionFailed</Code></Error>")
                        .with_status_code(StatusCode(412)),
                );
                return;
            }
            if let Some(expected) = if_match.as_deref()
                && existing.map(|e| e.etag.as_str()) != Some(expected)
            {
                let _ = request.respond(
                    Response::from_string("<Error><Code>PreconditionFailed</Code></Error>")
                        .with_status_code(StatusCode(412)),
                );
                return;
            }
            let mut generation = next_gen.lock().unwrap();
            *generation += 1;
            let etag = format!("\"s3gen-{}\"", *generation);
            map.insert(
                path,
                ObjectEntry {
                    etag: etag.clone(),
                    body,
                },
            );
            let etag_header = Header::from_bytes("ETag", etag.as_bytes()).unwrap();
            let response = Response::empty(StatusCode(200)).with_header(etag_header);
            let _ = request.respond(response);
        }
        Method::Delete => {
            let mut map = objects.lock().unwrap();
            if let Some(expected) = if_match.as_deref()
                && map.get(&path).map(|e| e.etag.as_str()) != Some(expected)
            {
                let _ = request.respond(Response::empty(StatusCode(412)));
                return;
            }
            map.remove(&path);
            let _ = request.respond(Response::empty(StatusCode(204)));
        }
        _ => {
            let _ = request.respond(Response::empty(StatusCode(405)));
        }
    }
}

/// An in-memory Azure Blob Storage loopback server supporting account-path GET, HEAD, PUT (with
/// `If-None-Match: *` and `If-Match`), DELETE, and `comp=list` listing.
pub struct FakeAzureBlob {
    endpoint: String,
    objects: Arc<Mutex<BTreeMap<String, ObjectEntry>>>,
    next_gen: Arc<Mutex<u64>>,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl FakeAzureBlob {
    pub fn start() -> Self {
        let server = Server::http("127.0.0.1:0").expect("bind fake Azure Blob server");
        let addr = server.server_addr().to_ip().expect("IPv4 loopback address");
        let endpoint = format!("http://{addr}");
        let objects: Arc<Mutex<BTreeMap<String, ObjectEntry>>> = Arc::default();
        let next_gen = Arc::new(Mutex::new(0u64));
        let stop = Arc::new(AtomicBool::new(false));
        let state = Arc::clone(&objects);
        let gen_counter = Arc::clone(&next_gen);
        let stop_flag = Arc::clone(&stop);
        let worker = thread::spawn(move || {
            while !stop_flag.load(Ordering::Relaxed) {
                match server.recv_timeout(Duration::from_millis(25)) {
                    Ok(Some(request)) => handle_azure(request, &state, &gen_counter),
                    Ok(None) => {}
                    Err(_) => break,
                }
            }
        });
        Self {
            endpoint,
            objects,
            next_gen,
            stop,
            worker: Some(worker),
        }
    }

    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    pub fn put(&self, account: &str, container: &str, blob: &str, body: Vec<u8>) -> u64 {
        let mut generation = self.next_gen.lock().unwrap();
        *generation += 1;
        let current = *generation;
        let etag = format!("\"0x{current:X}\"");
        self.objects.lock().unwrap().insert(
            format!("{account}/{container}/{blob}"),
            ObjectEntry { etag, body },
        );
        current
    }

    pub fn get(&self, account: &str, container: &str, blob: &str) -> Option<Vec<u8>> {
        self.objects
            .lock()
            .unwrap()
            .get(&format!("{account}/{container}/{blob}"))
            .map(|entry| entry.body.clone())
    }

    /// The name of every object held, with its bucket or its account and container first.
    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }
}

impl Drop for FakeAzureBlob {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn handle_azure(
    mut request: Request,
    objects: &Arc<Mutex<BTreeMap<String, ObjectEntry>>>,
    next_gen: &Arc<Mutex<u64>>,
) {
    let url = request.url().to_owned();
    let (raw_path, query) = split_url(&url);
    let path = percent_decode(raw_path.trim_start_matches('/'));
    let if_none_match = header_value(&request, "If-None-Match");
    let if_match = header_value(&request, "If-Match");

    match request.method() {
        Method::Get if query.get("comp").map(String::as_str) == Some("list") => {
            let container_root = path.trim_end_matches('/');
            let prefix = query.get("prefix").map(String::as_str).unwrap_or("");
            let full_prefix = format!("{container_root}/{prefix}");
            let map = objects.lock().unwrap();
            let mut xml = String::from(
                "<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs>",
            );
            for (k, entry) in map.iter() {
                if let Some(rel) = k.strip_prefix(&format!("{container_root}/"))
                    && k.starts_with(&full_prefix)
                {
                    xml.push_str(&format!(
                        "<Blob><Name>{rel}</Name><Properties><Etag>{}</Etag><Last-Modified>Thu, 01 Jan 2026 00:00:00 GMT</Last-Modified><Content-Length>{}</Content-Length></Properties></Blob>",
                        entry.etag,
                        entry.body.len()
                    ));
                }
            }
            xml.push_str("</Blobs></EnumerationResults>");
            let response = Response::from_string(xml).with_status_code(StatusCode(200));
            let _ = request.respond(response);
        }
        Method::Get => {
            let map = objects.lock().unwrap();
            if let Some(entry) = map.get(&path) {
                if let Some(expected) = if_match.as_deref()
                    && entry.etag != expected
                {
                    let _ = request.respond(Response::empty(StatusCode(412)));
                    return;
                }
                let etag_header = Header::from_bytes("ETag", entry.etag.as_bytes()).unwrap();
                let response = Response::from_data(entry.body.clone())
                    .with_status_code(StatusCode(200))
                    .with_header(etag_header);
                let _ = request.respond(response);
            } else {
                let _ = request.respond(Response::empty(StatusCode(404)));
            }
        }
        Method::Head => {
            let map = objects.lock().unwrap();
            if let Some(entry) = map.get(&path) {
                let etag_header = Header::from_bytes("ETag", entry.etag.as_bytes()).unwrap();
                let len_header =
                    Header::from_bytes("Content-Length", entry.body.len().to_string().as_bytes())
                        .unwrap();
                let response = Response::empty(StatusCode(200))
                    .with_header(etag_header)
                    .with_header(len_header);
                let _ = request.respond(response);
            } else {
                let _ = request.respond(Response::empty(StatusCode(404)));
            }
        }
        Method::Put => {
            let mut body = Vec::new();
            let _ = request.as_reader().read_to_end(&mut body);
            let mut map = objects.lock().unwrap();
            let existing = map.get(&path);
            if if_none_match.as_deref() == Some("*") && existing.is_some() {
                let _ = request.respond(Response::empty(StatusCode(412)));
                return;
            }
            if let Some(expected) = if_match.as_deref()
                && existing.map(|e| e.etag.as_str()) != Some(expected)
            {
                let _ = request.respond(Response::empty(StatusCode(412)));
                return;
            }
            let mut generation = next_gen.lock().unwrap();
            *generation += 1;
            let etag = format!("\"0x{:X}\"", *generation);
            map.insert(
                path,
                ObjectEntry {
                    etag: etag.clone(),
                    body,
                },
            );
            let etag_header = Header::from_bytes("ETag", etag.as_bytes()).unwrap();
            let response = Response::empty(StatusCode(201)).with_header(etag_header);
            let _ = request.respond(response);
        }
        Method::Delete => {
            let mut map = objects.lock().unwrap();
            if let Some(expected) = if_match.as_deref()
                && map.get(&path).map(|e| e.etag.as_str()) != Some(expected)
            {
                let _ = request.respond(Response::empty(StatusCode(412)));
                return;
            }
            map.remove(&path);
            let _ = request.respond(Response::empty(StatusCode(202)));
        }
        _ => {
            let _ = request.respond(Response::empty(StatusCode(405)));
        }
    }
}

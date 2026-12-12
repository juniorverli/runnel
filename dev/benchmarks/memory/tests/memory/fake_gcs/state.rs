//! The object store behind the fake GCS: uploads, resumable sessions and downloads.

use super::wire::{Reply, boundary_of, error, reply, split_multipart};
use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use serde_json::{Value, json};
use std::collections::HashMap;

pub(super) struct Stored {
    generation: i64,
    pub(super) body: Vec<u8>,
}

struct Resumable {
    bucket: String,
    object: String,
    if_generation_match: Option<i64>,
    content_type: String,
    data: Vec<u8>,
}

#[derive(Default)]
pub(super) struct State {
    pub(super) objects: HashMap<(String, String), Stored>,
    uploads: HashMap<String, Resumable>,
    generation: i64,
    next_upload: u64,
    pub(super) log: Vec<String>,
    /// When each logged request arrived, in seconds since the first one of the process.
    pub(super) times: Vec<f64>,
    /// Each request the store answered with an error status, as `METHOD url -> status`.
    pub(super) errors: Vec<String>,
}

impl State {
    pub(super) fn object_json(
        &self,
        bucket: &str,
        name: &str,
        content_type: &str,
        stored: &Stored,
    ) -> Value {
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
            "contentType": content_type,
        })
    }

    /// Store `body` unless the `ifGenerationMatch` precondition fails (412).
    pub(super) fn store(
        &mut self,
        (bucket, name): (&str, &str),
        precondition: Option<i64>,
        content_type: &str,
        body: Vec<u8>,
    ) -> Reply {
        let current = self.objects.get(&(bucket.to_owned(), name.to_owned()));
        if let Some(expected) = precondition
            && current.map_or(0, |stored| stored.generation) != expected
        {
            return error(412, "Precondition Failed");
        }
        self.generation += 1;
        let stored = Stored {
            generation: self.generation,
            body,
        };
        let json = self.object_json(bucket, name, content_type, &stored);
        self.objects
            .insert((bucket.to_owned(), name.to_owned()), stored);
        let headers = vec![("Content-Type", "application/json".into())];
        reply(200, headers, json.to_string().into_bytes())
    }

    pub(super) fn upload(
        &mut self,
        bucket: &str,
        query: &HashMap<String, String>,
        content_type: &str,
        body: Vec<u8>,
        port: u16,
    ) -> Reply {
        let precondition = query.get("ifGenerationMatch").and_then(|g| g.parse().ok());
        match query.get("uploadType").map(String::as_str) {
            Some("multipart") => {
                let Some(parts) =
                    boundary_of(content_type).and_then(|b| split_multipart(&body, &b))
                else {
                    return error(400, "malformed multipart body");
                };
                let Some(&(media_start, media_end)) = parts.get(1) else {
                    return error(400, "multipart body needs metadata and media parts");
                };
                let metadata: Value =
                    serde_json::from_slice(&body[parts[0].0..parts[0].1]).unwrap_or(Value::Null);
                let Some(name) = query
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
                    body[media_start..media_end].to_vec(),
                )
            }
            Some("resumable") => {
                let metadata: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let Some(object) = query
                    .get("name")
                    .cloned()
                    .or_else(|| metadata["name"].as_str().map(str::to_owned))
                else {
                    return error(400, "object name missing");
                };
                self.next_upload += 1;
                let id = format!("u{}", self.next_upload);
                let content_type = metadata["contentType"]
                    .as_str()
                    .unwrap_or("application/octet-stream")
                    .to_owned();
                let upload = Resumable {
                    bucket: bucket.into(),
                    object,
                    if_generation_match: precondition,
                    content_type,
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
    pub(super) fn resume(&mut self, id: &str, range: &str, body: Vec<u8>) -> Reply {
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
            upload.data.extend_from_slice(&body);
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

    pub(super) fn download(
        &self,
        bucket: &str,
        name: &str,
        query: &HashMap<String, String>,
    ) -> Reply {
        let Some(stored) = self.objects.get(&(bucket.to_owned(), name.to_owned())) else {
            return error(404, "No such object");
        };
        if let Some(wanted) = query.get("generation").and_then(|g| g.parse::<i64>().ok())
            && wanted != stored.generation
        {
            return error(404, "No such generation");
        }
        if query.get("alt").map(String::as_str) != Some("media") {
            let json = self.object_json(bucket, name, "application/octet-stream", stored);
            return reply(
                200,
                vec![("Content-Type", "application/json".into())],
                json.to_string().into_bytes(),
            );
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

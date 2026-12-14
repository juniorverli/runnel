use super::*;
use crate::execution::HttpMethod;

const SECRET: &str = "s3cr3t-token-value";

/// A transport that answers each request from a list and keeps nothing.
struct Canned {
    answers: Vec<(u16, BTreeMap<String, String>, Vec<u8>)>,
}

impl HttpPort for Canned {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        let (status, headers, body) = self.answers.remove(0);
        Ok(HttpResponse {
            status,
            headers,
            body,
        })
    }
}

fn request(url: &str, body: Option<&str>, headers: &[(&str, &str)]) -> HttpRequest {
    HttpRequest {
        url: url.to_owned(),
        method: if body.is_some() {
            HttpMethod::Post
        } else {
            HttpMethod::Get
        },
        headers: headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        body: body.map(|text| text.as_bytes().to_vec()),
        json_rpc_id: None,
        transport: HttpTransportOptions::default(),
    }
}

fn answer(body: &str) -> (u16, BTreeMap<String, String>, Vec<u8>) {
    let mut headers = BTreeMap::new();
    headers.insert("content-type".to_owned(), "application/json".to_owned());
    headers.insert("set-cookie".to_owned(), "session=abc".to_owned());
    (200, headers, body.as_bytes().to_vec())
}

fn send(recorder: &mut Recorder<Canned>, request: &HttpRequest) {
    recorder
        .send(request, 1 << 20, Duration::from_secs(1))
        .unwrap();
}

fn files_of(
    recorder: Recorder<Canned>,
    secrets: &[&str],
) -> Result<Vec<(String, Vec<u8>)>, RecordingError> {
    let secrets: Vec<String> = secrets.iter().map(|secret| (*secret).to_owned()).collect();
    recorder.finish(&secrets, "dry-run", 1, &[])
}

fn text(files: &[(String, Vec<u8>)]) -> String {
    files
        .iter()
        .map(|(_, bytes)| String::from_utf8_lossy(bytes).into_owned())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn a_recording_keeps_no_credential_header_and_no_secret_value() {
    let mut recorder = Recorder::new(Canned {
        answers: vec![answer(&format!(r#"{{"echo":"{SECRET}","items":[1]}}"#))],
    });
    let auth = format!("Bearer {SECRET}");
    send(
        &mut recorder,
        &request(
            &format!("https://api.example/items?key={SECRET}&page=1"),
            None,
            &[
                ("Authorization", &auth),
                ("X-Api-Key", SECRET),
                ("Accept", "application/json"),
            ],
        ),
    );
    let files = files_of(recorder, &[SECRET]).unwrap();
    let written = text(&files);
    assert!(!written.contains(SECRET), "{written}");
    assert!(!written.contains("authorization"), "{written}");
    assert!(!written.contains("x-api-key"), "{written}");
    assert!(!written.contains("set-cookie"), "{written}");
    assert!(written.contains("https://api.example/items?key=redacted&page=1"));
    assert!(written.contains("\"accept\""));
    let names: Vec<&str> = files.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        ["index.json", "0001.request.json", "0001.response.json"]
    );
}

#[test]
fn every_spelling_of_a_secret_is_removed() {
    let secret = "pa ss&w/rd+1\"x";
    let mut recorder = Recorder::new(Canned {
        answers: vec![answer(&format!(
            r#"{{"a":{},"b":"{}"}}"#,
            serde_json::to_string(secret).unwrap(),
            STANDARD.encode(secret)
        ))],
    });
    send(
        &mut recorder,
        &request(
            &format!("https://api.example/x?q={}", percent_encode(secret)),
            None,
            &[],
        ),
    );
    let files = files_of(recorder, &[secret]).unwrap();
    let written = text(&files);
    let forms = SecretForms::new(&[secret.to_owned()]);
    assert!(!forms.found_in(written.as_bytes()), "{written}");
}

#[test]
fn a_short_secret_a_token_from_an_answer_and_a_big_body_are_refused() {
    // A secret too short to remove safely.
    let mut recorder = Recorder::new(Canned {
        answers: vec![answer("{}")],
    });
    send(&mut recorder, &request("https://api.example/a", None, &[]));
    let refused = files_of(recorder, &["short"]).unwrap_err();
    assert!(matches!(refused, RecordingError::Refused(_)), "{refused}");

    // A token the source handed out in one answer and the next request sends in a header.
    let mut recorder = Recorder::new(Canned {
        answers: vec![
            answer(r#"{"access_token":"tok_0123456789abcdef"}"#),
            answer("{}"),
        ],
    });
    send(
        &mut recorder,
        &request("https://api.example/token", Some("grant=client"), &[]),
    );
    send(
        &mut recorder,
        &request(
            "https://api.example/items",
            None,
            &[("authorization", "Bearer tok_0123456789abcdef")],
        ),
    );
    let refused = files_of(recorder, &[]).unwrap_err();
    assert!(matches!(refused, RecordingError::Refused(_)), "{refused}");
    assert!(!refused.message().contains("tok_0123456789abcdef"));

    // A body over the bound is refused, never cut.
    let big = "x".repeat(MAX_BODY_BYTES + 1);
    let mut recorder = Recorder::new(Canned {
        answers: vec![answer(&big)],
    });
    send(
        &mut recorder,
        &request("https://api.example/big", None, &[]),
    );
    let refused = files_of(recorder, &[]).unwrap_err();
    assert!(matches!(refused, RecordingError::Refused(_)), "{refused}");

    // A run that sent nothing has nothing to record.
    let refused = files_of(Recorder::new(Canned { answers: vec![] }), &[]).unwrap_err();
    assert!(matches!(refused, RecordingError::Refused(_)), "{refused}");
}

#[test]
fn a_secret_in_the_pipeline_document_beside_the_recording_is_refused() {
    let mut recorder = Recorder::new(Canned {
        answers: vec![answer("{}")],
    });
    send(&mut recorder, &request("https://api.example/a", None, &[]));
    let document = format!("config: {{key: {SECRET}}}");
    let refused = recorder
        .finish(&[SECRET.to_owned()], "dry-run", 1, &[document.as_bytes()])
        .unwrap_err();
    assert!(matches!(refused, RecordingError::Refused(_)), "{refused}");
}

fn recording_of_two_pages() -> Vec<(String, Vec<u8>)> {
    let mut recorder = Recorder::new(Canned {
        answers: vec![
            answer(r#"{"results":[1,2],"next":2}"#),
            answer(r#"{"results":[3]}"#),
        ],
    });
    send(
        &mut recorder,
        &request("https://api.example/items?page=1", None, &[]),
    );
    send(
        &mut recorder,
        &request("https://api.example/items?page=2", None, &[]),
    );
    files_of(recorder, &[]).unwrap()
}

fn replayer(files: &[(String, Vec<u8>)]) -> Result<Replayer, RecordingError> {
    let (_, exchanges) = from_files(|name| {
        files
            .iter()
            .find(|(file, _)| file == name)
            .map(|(_, bytes)| bytes.clone())
            .ok_or_else(|| format!("{name} is missing"))
    })?;
    Replayer::new(exchanges)
}

fn replay(replayer: &mut Replayer, url: &str) -> Result<HttpResponse, ExecutionError> {
    replayer.send(&request(url, None, &[]), 1 << 20, Duration::from_secs(1))
}

#[test]
fn a_replay_serves_the_recording_and_fails_on_an_unmatched_or_an_unused_exchange() {
    let files = recording_of_two_pages();
    let mut exact = replayer(&files).unwrap();
    let first = replay(&mut exact, "https://api.example/items?page=1").unwrap();
    assert_eq!(first.status, 200);
    assert_eq!(first.body, br#"{"results":[1,2],"next":2}"#);
    replay(&mut exact, "https://api.example/items?page=2").unwrap();
    exact.finish().unwrap();

    // A request the recording does not hold fails, and the failure names no query value.
    let mut other = replayer(&files).unwrap();
    assert!(replay(&mut other, "https://api.example/items?page=1&token=abc").is_err());
    let error = other.finish().unwrap_err();
    assert!(matches!(error, RecordingError::Unmatched(_)), "{error}");
    assert!(error.message().contains("page, token"), "{error}");
    assert!(!error.message().contains("abc"), "{error}");

    // The order of the query parameters decides nothing.
    let mut reordered = replayer(&files).unwrap();
    replay(&mut reordered, "https://api.example/items?page=1#top").unwrap();

    // The same request twice: the recording holds it once.
    let mut twice = replayer(&files).unwrap();
    replay(&mut twice, "https://api.example/items?page=1").unwrap();
    assert!(replay(&mut twice, "https://api.example/items?page=1").is_err());

    // A recorded exchange nobody asked for.
    let mut partial = replayer(&files).unwrap();
    replay(&mut partial, "https://api.example/items?page=1").unwrap();
    let error = partial.finish().unwrap_err();
    assert!(matches!(error, RecordingError::Unused(_)), "{error}");
}

#[test]
fn a_changed_or_foreign_file_is_not_a_recording() {
    let mut files = recording_of_two_pages();
    let position = files
        .iter()
        .position(|(name, _)| name == "0002.response.json")
        .unwrap();
    files[position].1.extend_from_slice(b" ");
    let error = replayer(&files).err().expect("a changed file is refused");
    assert!(matches!(error, RecordingError::Invalid(_)), "{error}");

    let mut files = recording_of_two_pages();
    files[0].1 =
        br#"{"format":"other/v9","command":"dry-run","sample_pages":1,"exchanges":[]}"#.to_vec();
    let error = replayer(&files).err().expect("another format is refused");
    assert!(matches!(error, RecordingError::Invalid(_)), "{error}");

    // The index names files of its own folder only.
    assert!(valid_file_name("0001.request.json"));
    assert!(!valid_file_name("../0001.request.json"));
    assert!(!valid_file_name("1.request.json"));
    assert!(!valid_file_name("0001.other.json"));
}

#[test]
fn recording_secrets_remember_values_and_never_rotate_and_replay_secrets_answer_one_word() {
    struct Fixed;
    impl SecretPort for Fixed {
        fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
            Ok(SecretValue {
                version: "1".to_owned(),
                value: SECRET.to_owned(),
            })
        }
    }
    let mut recording = RecordingSecrets::new(Fixed);
    recording.access("env:A", Duration::from_secs(1)).unwrap();
    recording.access("env:B", Duration::from_secs(1)).unwrap();
    assert_eq!(recording.seen(), [SECRET.to_owned()]);
    assert!(recording.writer().is_none());

    let value = ReplaySecrets
        .access("env:ANY", Duration::from_secs(1))
        .unwrap();
    assert_eq!(value.value, REDACTED);
}

mod common;
use common::*;
use serde_json::json;
use std::{
    fs,
    io::{Read, Write},
    net::TcpStream,
    process::{Child, Command, Stdio},
    sync::Arc,
    time::{Duration, Instant},
};
#[test]
fn cargo_selection_requires_one_executable_and_maps_container_paths() {
    let t = Temp::new();
    let log = t.0.join("cargo.jsonl");
    let destination = t.0.join("copied");
    let executable = t.0.join("memory");
    fs::write(&executable, b"fake executable").unwrap();
    let run = || {
        cli()
            .args([
                "cargo-executable",
                "--target",
                "memory",
                "--log",
                log.to_str().unwrap(),
                "--copy-to",
                destination.to_str().unwrap(),
                "--workspace-root",
                t.0.to_str().unwrap(),
            ])
            .output()
            .unwrap()
    };
    fs::write(&log,format!("not-json\n{}\n{}\n",json!({"reason":"compiler-artifact","target":{"name":"other"},"executable":"/workspace/other"}),json!({"reason":"compiler-artifact","target":{"name":"memory"},"executable":"/workspace/memory"}))).unwrap();
    code(&run(), 0);
    assert_eq!(fs::read(&destination).unwrap(), b"fake executable");
    fs::write(&log, "{}\n").unwrap();
    let r = run();
    code(&r, 1);
    contains(&r, "found 0");
    fs::write(&log,format!("{}\n{}\n",json!({"reason":"compiler-artifact","target":{"name":"memory"},"executable":"/workspace/memory"}),json!({"reason":"compiler-artifact","target":{"name":"memory"},"executable":"/workspace/other"}))).unwrap();
    let r = run();
    code(&r, 1);
    contains(&r, "found 2");
}
#[test]
fn json_lookup_handles_arrays_bools_missing_and_invalid_documents() {
    let t = Temp::new();
    let file = t.0.join("v.json");
    fs::write(&file, "{\"rows\":[{\"ok\":true}],\"n\":2}").unwrap();
    let r = cli()
        .args(["json-get", file.to_str().unwrap(), "rows.0.ok"])
        .output()
        .unwrap();
    code(&r, 0);
    assert_eq!(r.stdout, b"true\n");
    code(
        &cli()
            .args(["json-get", file.to_str().unwrap(), "rows.1.ok"])
            .output()
            .unwrap(),
        1,
    );
    let r = cli()
        .args([
            "json-get",
            file.to_str().unwrap(),
            "rows.1.ok",
            "--optional",
        ])
        .output()
        .unwrap();
    code(&r, 0);
    assert!(r.stdout.is_empty());
    fs::write(&file, "not-json").unwrap();
    code(
        &cli()
            .args(["json-get", file.to_str().unwrap(), "n"])
            .output()
            .unwrap(),
        1,
    );
}
#[test]
fn smoke_evidence_and_document_helpers_preserve_contract() {
    let t = Temp::new();
    let rows = t.0.join("rows.jsonl");
    let out = t.0.join("evidence.json");
    fs::write(
        &rows,
        "{\"scenario\":\"preflight\",\"status\":\"passed\",\"detail\":\"ok\"}\n",
    )
    .unwrap();
    code(
        &cli()
            .args([
                "smoke-evidence",
                rows.to_str().unwrap(),
                out.to_str().unwrap(),
                "owner",
                "preflight publish cleanup",
            ])
            .output()
            .unwrap(),
        0,
    );
    let e = json(&out);
    assert_eq!(e["complete"], false);
    assert_eq!(e["scenarios"][1]["status"], "not-run");
    assert_eq!(e["scenarios"].as_array().unwrap().len(), 3);
    let r = cli()
        .args([
            "smoke-record",
            "test",
            "failed",
            "quote \" and newline\n preserved",
        ])
        .output()
        .unwrap();
    code(&r, 0);
    let row: serde_json::Value = serde_json::from_slice(&r.stdout).unwrap();
    assert_eq!(row["detail"], "quote \" and newline\n preserved");
    code(
        &cli()
            .args([
                "smoke-documents",
                t.0.to_str().unwrap(),
                "12345",
                "runnel-smoke-t",
                "runnel-smoke/owner/",
                "disposable-proj-1",
                "runnel_smoke_t",
                "US",
                "smoke_0123456789ab",
            ])
            .output()
            .unwrap(),
        0,
    );
    let source = json(&t.0.join("source.json"));
    assert_eq!(source["streams"][0]["url"], "https://localhost:12345/items");
    assert_eq!(json(&t.0.join("pipeline-bq.json"))["id"], "OWNER-bq");
    let destination = json(&t.0.join("destination-bq.json"));
    assert_eq!(destination["write_mode"], "overwrite");
    assert_eq!(destination["schema"]["required"], json!(["id", "name"]));
}
struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
#[test]
fn loopback_https_fixture_serves_exact_rows_records_requests_and_preserves_delay() {
    let t = Temp::new();
    fs::write(t.0.join("openssl.cnf"),"[req]\ndistinguished_name=dn\nx509_extensions=ext\nprompt=no\n[dn]\nCN=localhost\n[ext]\nsubjectAltName=DNS:localhost\n").unwrap();
    assert!(
        Command::new("openssl")
            .current_dir(&t.0)
            .args([
                "req",
                "-x509",
                "-newkey",
                "rsa:2048",
                "-nodes",
                "-days",
                "1",
                "-config",
                "openssl.cnf",
                "-keyout",
                "key.pem",
                "-out",
                "ca.pem"
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .unwrap()
            .success()
    );
    let cert = Command::new("openssl")
        .current_dir(&t.0)
        .args(["x509", "-in", "ca.pem", "-outform", "DER"])
        .output()
        .unwrap();
    assert!(cert.status.success());
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(rustls::pki_types::CertificateDer::from(cert.stdout))
        .unwrap();
    let config = Arc::new(
        rustls::ClientConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth(),
    );
    let mut server = Server(
        cli()
            .args(["smoke-server", t.0.to_str().unwrap()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while !t.0.join("port").exists() {
        assert!(server.0.try_wait().unwrap().is_none(), "fixture exited");
        assert!(Instant::now() < deadline, "fixture did not listen");
        std::thread::sleep(Duration::from_millis(10));
    }
    let port = fs::read_to_string(t.0.join("port"))
        .unwrap()
        .parse::<u16>()
        .unwrap();
    for slow in [false, true] {
        if slow {
            fs::write(t.0.join("slow"), "").unwrap();
        }
        let stream = TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(15)))
            .unwrap();
        let conn = rustls::ClientConnection::new(
            config.clone(),
            rustls::pki_types::ServerName::try_from("localhost").unwrap(),
        )
        .unwrap();
        let mut tls = rustls::StreamOwned::new(conn, stream);
        let started = Instant::now();
        tls.write_all(b"GET /items HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        tls.flush().unwrap();
        let mut response = Vec::new();
        let mut buffer = [0; 1024];
        loop {
            let n = tls.read(&mut buffer).unwrap();
            assert!(n > 0);
            response.extend_from_slice(&buffer[..n]);
            if let Some(split) = response.windows(4).position(|w| w == b"\r\n\r\n") {
                let headers = std::str::from_utf8(&response[..split]).unwrap();
                assert!(headers.starts_with("HTTP/1.1 200 OK\r\n"));
                let length: usize = headers
                    .lines()
                    .find_map(|line| line.strip_prefix("Content-Length: "))
                    .unwrap()
                    .parse()
                    .unwrap();
                let body = &response[split + 4..];
                if body.len() >= length {
                    assert_eq!(body.len(), length);
                    let v: serde_json::Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(
                        v,
                        json!({"items":[{"id":1,"name":"a"},{"id":2,"name":"b"}]})
                    );
                    break;
                }
            }
        }
        if slow {
            assert!(started.elapsed() >= Duration::from_secs(8));
        }
    }
    assert_eq!(
        fs::read_to_string(t.0.join("requests.log")).unwrap(),
        "/items\n/items\n"
    );
}

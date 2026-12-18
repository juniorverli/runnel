//! A `runnel serve` child that binds port 0 and says which port it bound.
//!
//! A test that picks a free port by binding and releasing it leaves the port open to any other
//! process until the child binds it: a request can then reach a stranger, or be refused. Here the
//! child binds port 0 itself and logs the port in its `runnel_serve_listening` event; the test
//! waits for that event, so a connection to the port is a connection to this child.
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, ExitStatus, Output, Stdio};
use std::sync::mpsc;
use std::sync::{Arc, Mutex, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// A `runnel serve` child, killed when dropped. Its standard error is read as it comes, so the
/// child never stops on a full pipe, and is kept for the failure message.
pub struct Serve {
    child: Option<Child>,
    stderr: Arc<Mutex<Vec<u8>>>,
    reader: Option<JoinHandle<()>>,
    port: u16,
}

impl Serve {
    /// Start `command`, which must pass `--port 0`, and return once the child has announced the
    /// port it bound. The child's standard input and output are closed; its standard error is read.
    /// Panics, with what the child logged, if the child ends or stays silent for 30 s first.
    pub fn start(mut command: Command) -> Self {
        let mut child = command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn runnel serve");
        let pipe = child.stderr.take().expect("piped standard error");
        let stderr = Arc::new(Mutex::new(Vec::new()));
        let (announce, announced) = mpsc::channel();
        let kept = Arc::clone(&stderr);
        let reader = thread::spawn(move || {
            let mut reader = BufReader::new(pipe);
            let mut line = Vec::new();
            loop {
                line.clear();
                if !matches!(reader.read_until(b'\n', &mut line), Ok(read) if read > 0) {
                    break;
                }
                if let Some(port) = listening_port(&line) {
                    let _ = announce.send(port);
                }
                kept.lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .extend_from_slice(&line);
            }
        });
        let mut serve = Self {
            child: Some(child),
            stderr,
            reader: Some(reader),
            port: 0,
        };
        match announced.recv_timeout(Duration::from_secs(30)) {
            Ok(port) => serve.port = port,
            Err(_) => panic!(
                "runnel serve never announced its port\n{}",
                serve.stderr_text()
            ),
        }
        serve
    }

    /// The port the child bound.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The child's process ID.
    pub fn id(&self) -> u32 {
        self.child.as_ref().expect("the child is running").id()
    }

    /// The exit status, if the child has ended.
    pub fn exited(&mut self) -> Option<ExitStatus> {
        self.child
            .as_mut()
            .expect("the child is running")
            .try_wait()
            .unwrap()
    }

    /// Everything the child has written to standard error so far.
    pub fn stderr_text(&self) -> String {
        let bytes = self.stderr.lock().unwrap_or_else(PoisonError::into_inner);
        String::from_utf8_lossy(&bytes).into_owned()
    }

    /// Wait for the child to end, then return its status and all of its standard error.
    pub fn wait_with_output(mut self) -> Output {
        let status = self
            .child
            .take()
            .expect("the child is running")
            .wait()
            .expect("wait for runnel serve");
        if let Some(reader) = self.reader.take() {
            let _ = reader.join();
        }
        Output {
            status,
            stdout: Vec::new(),
            stderr: self
                .stderr
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone(),
        }
    }
}

impl Drop for Serve {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

/// The port a `runnel_serve_listening` event line says the service is bound to.
fn listening_port(line: &[u8]) -> Option<u16> {
    let event: serde_json::Value = serde_json::from_slice(line).ok()?;
    if event["event"] != "runnel_serve_listening" {
        return None;
    }
    u16::try_from(event["port"].as_u64()?).ok()
}

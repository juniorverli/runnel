//! One `runnel` child at a time: its output captured up to a cap, and the child ended when the
//! client cancels the request.
use std::io::Read;
use std::process::{Child, Command, Stdio};
use std::sync::Mutex;
use std::time::{Duration, Instant};

#[cfg(unix)]
use rustix::process::{Pid, Signal, WaitId, WaitIdOptions, kill_process_group, waitid};
#[cfg(unix)]
use std::os::unix::process::CommandExt;

use serde_json::Value;

/// The most bytes kept of a child's standard output. The rest is read and dropped, so the child
/// never blocks on a full pipe.
pub(crate) const STDOUT_CAP: usize = 1024 * 1024;
/// The most bytes kept of a child's standard error.
pub(crate) const STDERR_CAP: usize = 256 * 1024;

/// The longest a tool request may run before its child and the child's process group are killed.
const TOOL_TIMEOUT: Duration = Duration::from_secs(900);

/// The most cancelled request ids remembered for requests that have not started yet.
const CANCELLED_KEPT: usize = 256;

#[derive(Default)]
struct State {
    /// The request being served and its child.
    current: Option<(Value, Child)>,
    /// Requests the client cancelled, oldest first.
    cancelled: Vec<Value>,
}

/// The child of the request being served, shared with the thread that reads the client.
#[derive(Default)]
pub(crate) struct Running {
    state: Mutex<State>,
}

pub(crate) struct Captured {
    /// `None` when a signal ended the child.
    pub(crate) exit_code: Option<i32>,
    pub(crate) stdout: Vec<u8>,
    pub(crate) stderr: Vec<u8>,
    /// Output passed its cap and was cut.
    pub(crate) stdout_cut: bool,
    pub(crate) stderr_cut: bool,
    pub(crate) timed_out: bool,
}

pub(crate) enum Ended {
    Finished(Captured),
    /// The client cancelled the request.
    Cancelled,
    /// The executable did not start.
    NotStarted(std::io::Error),
}

impl Running {
    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The client cancelled request `id`: end its child, or remember the id when the request has
    /// not started.
    pub(crate) fn cancel(&self, id: &Value) {
        let mut state = self.state();
        if let Some((current, child)) = state.current.as_mut()
            && current == id
        {
            terminate(child);
        }
        if state.cancelled.len() == CANCELLED_KEPT {
            state.cancelled.remove(0);
        }
        state.cancelled.push(id.clone());
    }

    /// The process ends: stop the child of the request being served, if any.
    pub(crate) fn terminate_current(&self) {
        if let Some((_, child)) = self.state().current.as_mut() {
            terminate(child);
        }
    }

    /// Whether request `id` was cancelled; the id is forgotten.
    pub(crate) fn take_cancelled(&self, id: &Value) -> bool {
        let mut state = self.state();
        let before = state.cancelled.len();
        state.cancelled.retain(|cancelled| cancelled != id);
        state.cancelled.len() != before
    }

    /// Run `command` for request `id` and wait for it.
    pub(crate) fn run(&self, id: &Value, command: Command) -> Ended {
        self.run_with_timeout(id, command, TOOL_TIMEOUT)
    }

    pub(crate) fn run_with_timeout(
        &self,
        id: &Value,
        mut command: Command,
        timeout: Duration,
    ) -> Ended {
        #[cfg(unix)]
        command.process_group(0);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let (stdout, stderr) = {
            let mut state = self.state();
            let before = state.cancelled.len();
            state.cancelled.retain(|cancelled| cancelled != id);
            if state.cancelled.len() != before {
                return Ended::Cancelled;
            }
            let mut child = match command.spawn() {
                Ok(child) => child,
                Err(error) => return Ended::NotStarted(error),
            };
            let pipes = (child.stdout.take(), child.stderr.take());
            state.current = Some((id.clone(), child));
            pipes
        };
        let stdout = std::thread::spawn(move || capped(stdout, STDOUT_CAP));
        let stderr = std::thread::spawn(move || capped(stderr, STDERR_CAP));
        let started = Instant::now();
        let (status, timed_out) = loop {
            {
                let mut state = self.state();
                let (_, child) = state.current.as_mut().expect("the child of this request");
                let timed_out = started.elapsed() >= timeout;
                if timed_out || exited(child) {
                    terminate(child);
                    let status = child.wait().ok();
                    state.current = None;
                    break (status, timed_out);
                }
            }
            std::thread::sleep(Duration::from_millis(15));
        };
        let (stdout, stdout_cut) = stdout.join().unwrap_or_default();
        let (stderr, stderr_cut) = stderr.join().unwrap_or_default();
        if self.take_cancelled(id) {
            return Ended::Cancelled;
        }
        Ended::Finished(Captured {
            exit_code: status.and_then(|status| status.code()),
            stdout,
            stderr,
            stdout_cut,
            stderr_cut,
            timed_out,
        })
    }
}

/// Keep the group leader waitable until after signalling its group, so its PID cannot be reused.
#[cfg(unix)]
fn exited(child: &mut Child) -> bool {
    let pid = Pid::from_child(child);
    match waitid(
        WaitId::Pid(pid),
        WaitIdOptions::EXITED | WaitIdOptions::NOHANG | WaitIdOptions::NOWAIT,
    ) {
        Ok(status) => status.is_some(),
        Err(rustix::io::Errno::INTR) => false,
        Err(_) => true,
    }
}

#[cfg(not(unix))]
fn exited(child: &mut Child) -> bool {
    !matches!(child.try_wait(), Ok(None))
}

fn terminate(child: &mut Child) {
    #[cfg(unix)]
    let _ = kill_process_group(Pid::from_child(child), Signal::KILL);
    let _ = child.kill();
}

/// Read `pipe` to its end, keeping the first `cap` bytes. True when more came.
fn capped(pipe: Option<impl Read>, cap: usize) -> (Vec<u8>, bool) {
    let Some(mut pipe) = pipe else {
        return (Vec::new(), false);
    };
    let mut kept = Vec::new();
    let mut cut = false;
    let mut buffer = [0u8; 16 * 1024];
    loop {
        match pipe.read(&mut buffer) {
            Ok(0) | Err(_) => return (kept, cut),
            Ok(read) => {
                let room = cap - kept.len();
                kept.extend_from_slice(&buffer[..read.min(room)]);
                cut |= read > room;
            }
        }
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    fn shell(script: &str) -> Command {
        let mut command = Command::new("sh");
        command.args(["-c", script]);
        command
    }

    #[test]
    fn captures_both_streams_and_the_exit_code() {
        let running = Running::default();
        let Ended::Finished(captured) =
            running.run(&json!(1), shell("echo out; echo err >&2; exit 3"))
        else {
            panic!("the child finished");
        };
        assert_eq!(captured.exit_code, Some(3));
        assert_eq!(captured.stdout, b"out\n");
        assert_eq!(captured.stderr, b"err\n");
        assert!(!captured.stdout_cut && !captured.stderr_cut);
    }

    #[test]
    fn output_past_the_cap_is_cut_and_the_child_still_ends() {
        let running = Running::default();
        let script = format!("head -c {} /dev/zero", STDOUT_CAP + 70_000);
        let Ended::Finished(captured) = running.run(&json!("a"), shell(&script)) else {
            panic!("the child finished");
        };
        assert_eq!(captured.exit_code, Some(0));
        assert_eq!(captured.stdout.len(), STDOUT_CAP);
        assert!(captured.stdout_cut);
    }

    #[test]
    fn a_cancelled_request_ends_its_child() {
        let running = Arc::new(Running::default());
        let canceller = {
            let running = running.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                // Another request's id leaves the child alone.
                running.cancel(&json!(8));
                running.cancel(&json!(7));
            })
        };
        let started = Instant::now();
        let ended = running.run(&json!(7), shell("exec sleep 30"));
        canceller.join().unwrap();
        assert!(matches!(ended, Ended::Cancelled));
        assert!(started.elapsed() < Duration::from_secs(10));
        // The id of the other request is still remembered for when it starts.
        assert!(matches!(
            running.run(&json!(8), shell("true")),
            Ended::Cancelled
        ));
        assert!(matches!(
            running.run(&json!(9), shell("true")),
            Ended::Finished(_)
        ));
    }

    #[test]
    fn a_deadline_stops_the_process_group_and_closes_its_pipes() {
        let started = Instant::now();
        let ended = Running::default().run_with_timeout(
            &json!(1),
            shell("sleep 2 & wait"),
            Duration::from_millis(100),
        );
        let Ended::Finished(captured) = ended else {
            panic!("expected a captured result")
        };
        assert!(captured.timed_out);
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn an_exited_child_cannot_leave_its_pipes_open_through_a_descendant() {
        let started = Instant::now();
        let ended = Running::default().run(&json!(1), shell("sleep 2 & exit 3"));
        let Ended::Finished(captured) = ended else {
            panic!("expected a captured result")
        };
        assert_eq!(captured.exit_code, Some(3));
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn a_missing_executable_is_reported() {
        let running = Running::default();
        let command = Command::new("/nonexistent/runnel-mcp-test-binary");
        assert!(matches!(
            running.run(&json!(1), command),
            Ended::NotStarted(_)
        ));
    }
}

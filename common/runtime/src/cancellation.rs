//! Signal-driven cooperative cancellation shared by `runnel run` and `runnel-transform run`.
//!
//! Ctrl-C on Windows, or SIGINT, SIGTERM, or SIGHUP on Unix, sets the atomic flag so
//! running stages and workers can stop cooperatively at the next checkpoint or page boundary.
use std::sync::atomic::{AtomicBool, Ordering};

use runnel_core::execution::CancellationPort;

static SIGNAL_CANCELLED: AtomicBool = AtomicBool::new(false);

/// Reports the process cancellation flag; worker views read the same flag.
pub struct SignalCancellation;

impl CancellationPort for SignalCancellation {
    fn is_cancelled(&self) -> bool {
        is_cancelled()
    }

    fn fork_for_worker(&self) -> Option<Box<dyn CancellationPort + Send>> {
        Some(Box::new(Self))
    }
}

/// Returns whether a signal has requested cancellation of the active run.
pub fn is_cancelled() -> bool {
    SIGNAL_CANCELLED.load(Ordering::SeqCst)
}

/// Clears any prior signal cancellation before starting a run.
pub fn reset() {
    SIGNAL_CANCELLED.store(false, Ordering::SeqCst);
}

/// Marks the active run as cancelled.
pub fn mark_cancelled() {
    SIGNAL_CANCELLED.store(true, Ordering::SeqCst);
}

/// Installs the process handler that marks [`SignalCancellation`].
pub fn install_signal_handler() -> Result<(), ctrlc::Error> {
    ctrlc::set_handler(mark_cancelled)
}

/// Runs `handler` once on its own thread when SIGINT, SIGTERM, or SIGHUP arrives (Ctrl-C on
/// Windows). It replaces [`install_signal_handler`]: a process has one handler.
pub fn on_termination(handler: impl FnMut() + Send + 'static) -> Result<(), ctrlc::Error> {
    ctrlc::set_handler(handler)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workers_observe_cancellation_and_reset() {
        reset();
        let run = SignalCancellation;
        let worker = run.fork_for_worker().expect("worker cancellation view");
        assert!(!worker.is_cancelled());

        mark_cancelled();
        assert!(run.is_cancelled());
        assert!(worker.is_cancelled());

        reset();
        assert!(!run.is_cancelled());
        assert!(!worker.is_cancelled());
    }
}

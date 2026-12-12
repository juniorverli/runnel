//! Interrupt and termination handling for the operator commands. A signal sets a flag that the
//! commands read before their next storage call, so they stop without starting another one.
use std::sync::atomic::{AtomicBool, Ordering};

use runnel_core::execution::CancellationPort;

static CANCELLED: AtomicBool = AtomicBool::new(false);

/// Reports the flag that a Ctrl-C or termination signal sets.
pub(crate) struct HistoryCancellation;

impl HistoryCancellation {
    pub(crate) fn install() -> Result<(), ctrlc::Error> {
        ctrlc::set_handler(|| CANCELLED.store(true, Ordering::SeqCst))
    }
}

impl CancellationPort for HistoryCancellation {
    fn is_cancelled(&self) -> bool {
        CANCELLED.load(Ordering::SeqCst)
    }
}

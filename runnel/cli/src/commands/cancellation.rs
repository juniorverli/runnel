//! Interrupt handling for the read-only run inspection. A Ctrl-C sets a flag that the commit
//! pointer reads check before their next storage call.
use std::sync::atomic::{AtomicBool, Ordering};

use runnel_core::execution::CancellationPort;

static CANCELLED: AtomicBool = AtomicBool::new(false);

/// Reports the flag that a Ctrl-C sets.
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

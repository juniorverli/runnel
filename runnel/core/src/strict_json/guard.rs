//! What one strict-JSON parse may retain, and the memory it charges to the run's budget.
//!
//! Two kinds of bytes are charged:
//!
//! * **Retained** bytes stay as long as the parsed value does. They count against a local cap
//!   (a document, or one record) and, with a permit, against the run's shared budget.
//! * **Scratch** bytes exist only while one step of the parse runs: the keys an object has
//!   seen, held to detect a repeated one in a part of the document the parse does not keep.
//!   They count against the budget while they are held and are returned when the step ends.
//!   A parse without a budget does not bound them.

use crate::execution::{ExecutionError, MemoryBudget, MemoryPermit};
use serde_json::Value;
use std::{
    cell::{Cell, RefCell},
    sync::Arc,
};

/// Bytes charged to the shared budget at a time, so the budget's lock is not taken per node.
const FLUSH_BYTES: usize = 64 * 1024;

/// What one parse may retain. The local cap bounds a document or one record; the optional
/// permit charges the same bytes to the run's shared memory budget as the value is built.
/// Estimates follow [`retained_value_bytes`](crate::execution::retained_value_bytes).
pub(crate) struct RetainedGuard {
    cap: Cell<usize>,
    permit: Option<RefCell<MemoryPermit>>,
    pending: Cell<usize>,
    exceeded: Cell<bool>,
    scratch: Scratch,
}

#[derive(Default)]
struct Scratch {
    used: Cell<usize>,
    permit: Option<RefCell<MemoryPermit>>,
}

impl RetainedGuard {
    /// No bound: the behavior every caller had before retention was accounted.
    pub(crate) fn unlimited() -> Self {
        Self::capped(usize::MAX)
    }

    pub(crate) fn capped(cap: usize) -> Self {
        Self {
            cap: Cell::new(cap),
            permit: None,
            pending: Cell::new(0),
            exceeded: Cell::new(false),
            scratch: Scratch::default(),
        }
    }

    /// Charge the parse to `budget` as it grows, within `cap` bytes.
    pub(crate) fn budgeted(budget: &Arc<MemoryBudget>, cap: usize) -> Result<Self, ExecutionError> {
        Ok(Self {
            permit: Some(RefCell::new(budget.reserve_or_fail(0)?)),
            ..Self::capped(cap).with_scratch(budget)
        })
    }

    /// Charge the keys the parse holds while it checks an object for repeats to `budget`: a
    /// document whose skipped parts need more than the budget has fails with a budget error.
    pub(crate) fn with_scratch(mut self, budget: &Arc<MemoryBudget>) -> Self {
        self.scratch.permit = Some(RefCell::new(budget.empty_permit()));
        self
    }

    /// Start a new record under a fresh local cap.
    pub(crate) fn reset(&self, cap: usize) {
        self.cap.set(cap);
        self.exceeded.set(false);
    }

    pub(crate) fn exceeded(&self) -> bool {
        self.exceeded.get()
    }

    pub(super) fn charge(&self, bytes: usize) -> bool {
        let left = self.cap.get();
        if bytes > left {
            self.exceeded.set(true);
            return false;
        }
        self.cap.set(left - bytes);
        if self.permit.is_some() {
            self.pending.set(self.pending.get() + bytes);
            if self.pending.get() >= FLUSH_BYTES {
                return self.flush();
            }
        }
        true
    }

    fn flush(&self) -> bool {
        let pending = self.pending.replace(0);
        let Some(permit) = &self.permit else {
            return true;
        };
        if pending == 0 || permit.borrow_mut().try_grow(pending).is_ok() {
            return true;
        }
        self.exceeded.set(true);
        false
    }

    /// Charge `bytes` held only while a step of the parse runs. Pair with
    /// [`release_scratch`](Self::release_scratch) for every byte charged, even when this fails.
    pub(super) fn charge_scratch(&self, bytes: usize) -> bool {
        let used = self.scratch.used.get().saturating_add(bytes);
        self.scratch.used.set(used);
        let Some(permit) = &self.scratch.permit else {
            return true;
        };
        let mut permit = permit.borrow_mut();
        let held = permit.bytes();
        if used <= held || permit.try_grow_stepped(used - held, FLUSH_BYTES).is_ok() {
            return true;
        }
        self.exceeded.set(true);
        false
    }

    pub(super) fn release_scratch(&self, bytes: usize) {
        let used = self.scratch.used.get().saturating_sub(bytes);
        self.scratch.used.set(used);
        if let Some(permit) = &self.scratch.permit {
            let mut permit = permit.borrow_mut();
            // Keep a step of slack so a parse that charges and releases small amounts does not
            // take the budget's lock each time.
            if permit.bytes() >= used.saturating_add(2 * FLUSH_BYTES) {
                permit.shrink_to(used.saturating_add(FLUSH_BYTES));
            }
        }
    }

    /// Charge `bytes` retained by something other than a parse (a decompressed buffer).
    pub(crate) fn charge_bytes(&self, bytes: usize) -> Result<(), ExecutionError> {
        if self.charge(bytes) {
            Ok(())
        } else {
            Err(ExecutionError::Budget)
        }
    }

    /// Charge the estimated retained size of a value built outside the parse.
    pub(crate) fn charge_value(&self, value: &Value) -> Result<(), ExecutionError> {
        self.charge_bytes(crate::execution::retained_value_bytes(value))
    }

    /// The permit holding the parse's charge; keep it alive as long as the value is.
    pub(crate) fn into_permit(self) -> Result<Option<MemoryPermit>, ExecutionError> {
        if !self.flush() {
            return Err(ExecutionError::Budget);
        }
        Ok(self.permit.map(RefCell::into_inner))
    }
}

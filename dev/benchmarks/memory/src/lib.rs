//! Offline peak-heap measurement for each sync mode.
//!
//! The measurement lives in `tests/memory.rs`, which installs a counting global
//! allocator for that one test binary only. This library is intentionally empty:
//! Cargo requires a target, and no other crate may depend on this package.
